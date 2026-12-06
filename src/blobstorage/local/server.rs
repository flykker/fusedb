mod client;
mod gc;
mod replica;

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use protobuf::Message as _;
use raft::StateRole;
use raft::prelude::{Message, MessageType};

use super::metrics::{Failure, Timer};
use super::network::{self, Addresses, Lane};
use super::{CLIENT_TIMEOUT, Response, member_path};
use crate::blobstorage::raft_node::{Node, decode_snapshot, encode, other};
use crate::blobstorage::{
    Blob, BlobKey, Command, Member, Metadata, Rejection, Reply, SstCheckpoint,
};
use crate::invalid_data;
pub(super) use client::{Client, PeerRequest, PeerResponse};

const TICK: Duration = Duration::from_millis(50);
const RAFT_TIMEOUT: Duration = Duration::from_millis(250);
const OP_TIMEOUT: Duration = Duration::from_secs(2);
const PEER_QUEUE: usize = 32;
const CLIENT_QUEUE: usize = 32;
const PEER_RPC_WORKERS: usize = 16;
const WRITE_LOCKS: usize = 64;
type WriteLocks = [Mutex<()>; WRITE_LOCKS];

enum Control {
    Raft(Box<Message>),
    SnapshotDelivery {
        to: u64,
        term: u64,
        index: u64,
        delivered: bool,
    },
}

type SnapshotMessage = (Box<Message>, Metadata);

struct ClientEvent {
    operation: Operation,
    response: SyncSender<Result<Answer, Response>>,
    enqueued: Instant,
    claimed: Arc<AtomicBool>,
}

struct Inbox {
    control: Receiver<Control>,
    snapshots: Receiver<SnapshotMessage>,
    clients: Receiver<ClientEvent>,
}

enum Operation {
    Status,
    CheckpointRaft,
    PreparePut { key: BlobKey, snapshot: bool },
    AllocateId,
    Propose(Box<Command>),
    RetireUnpublished(Vec<u64>),
    Read(Query),
}

struct Outbound {
    bytes: Vec<u8>,
    snapshot: Option<(u64, u64)>, // term of the sender and index of the snapshot
}

struct Peer {
    member: Member,
    raft: SyncSender<Outbound>,
    snapshot: SyncSender<Outbound>,
}

enum Query {
    Key(BlobKey),
    PrepareExisting(BlobKey),
    Repair(Option<BlobKey>),
    Garbage(Option<u64>),
    TabletHead(u64),
}

enum Answer {
    Status {
        leader: Option<Member>,
        term: u64,
    },
    RaftCheckpoint(u64),
    Id(u64),
    Applied(Reply),
    Lookup(Option<Blob>),
    Page(Vec<(BlobKey, Blob)>),
    Garbage(Vec<u64>),
    TabletHead {
        epoch: u64,
        last_key: Option<u64>,
        snapshot_key: Option<u64>,
        checkpoint: Option<SstCheckpoint>,
        staged_blocks: usize,
    },
}

struct Pending {
    deadline: Instant,
    response: SyncSender<Result<Answer, Response>>,
    wait: Wait,
}

enum Wait {
    Apply {
        term: u64,
        index: u64,
    },
    Read {
        context: [u8; 8],
        submitted_at: Option<Instant>,
        index: Option<u64>,
        query: Query,
    },
}

struct StopOnExit<'a>(&'a AtomicBool);

impl Drop for StopOnExit<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

pub(super) fn serve(
    root: &Path,
    addresses: Arc<Addresses>,
    member: Member,
    options: super::ServeOptions,
    shutdown: &AtomicBool,
    companion: Option<impl FnOnce(super::Client, &AtomicBool) -> io::Result<()> + Send>,
) -> io::Result<()> {
    let super::ServeOptions {
        automatic_gc,
        workers,
        replica_batch,
    } = options;
    let check_migration = || {
        if root
            .join(crate::blobstorage::journal::MIGRATING)
            .try_exists()?
        {
            return Err(crate::invalid_input("journal migration did not finish"));
        }
        Ok(())
    };
    check_migration()?;
    let placement = crate::blobstorage::journal::Placement::read(root)?;
    for replica in placement.members() {
        addresses.get(replica, Lane::Peer)?;
    }
    if member == Member::Four && !placement.members().any(|node| node == member) {
        return Err(crate::invalid_input(
            "member 4 requires explicit journal placement",
        ));
    }
    let journal = Arc::new(crate::blobstorage::journal::Replica::open_placed(
        &member_path(root, member),
        member,
        placement,
    )?);
    check_migration()?;
    if member == Member::Four {
        return serve_journal_only(addresses, journal, workers, shutdown, companion);
    }
    let (node, disk) = Node::open_local(&member_path(root, member), member)?;
    let disk = Arc::new(Mutex::new(disk));
    let (writer, run_writer) = replica::open();
    let write_locks = Arc::new(std::array::from_fn(|_| Mutex::new(())));
    let (control, control_inbox) = mpsc::sync_channel(PEER_QUEUE);
    let (snapshots, snapshot_inbox) = mpsc::sync_channel(1);
    let (events, client_inbox) = mpsc::sync_channel(CLIENT_QUEUE);
    let raft_thread = thread::current();
    let client = client::Client {
        addresses: addresses.clone(),
        member,
        disk: disk.clone(),
        writer: writer.clone(),
        events,
        raft_thread: raft_thread.clone(),
        write_locks,
        slots: Arc::new(tokio::sync::Semaphore::new(workers)),
        peers: Arc::default(),
    };
    let mut listeners = Vec::new();
    {
        for (lane, count, timeout) in [
            (Lane::Raft, PEER_QUEUE, RAFT_TIMEOUT),
            (Lane::Snapshot, 1, network::BULK_TIMEOUT),
        ] {
            let control = control.clone();
            let snapshots = snapshots.clone();
            let raft_thread = raft_thread.clone();
            listeners.push(network::listen(
                addresses.get(member, lane)?,
                lane,
                count,
                timeout,
                move |bytes| {
                    let message = decode_raft(member, &bytes, lane == Lane::Snapshot)?;
                    if lane == Lane::Snapshot {
                        let metadata = validate_incoming_snapshot(&message).inspect_err(|_| {
                            Failure::InvalidSnapshot.increment();
                        })?;
                        snapshots.try_send((message, metadata)).map_err(other)?;
                    } else {
                        control.try_send(Control::Raft(message)).map_err(|error| {
                            if matches!(error, mpsc::TrySendError::Full(_)) {
                                Failure::RaftControlFull.increment();
                            }
                            other(error)
                        })?;
                    }
                    raft_thread.unpark();
                    Ok(Vec::new())
                },
            )?);
        }
        listeners.push(network::listen(
            addresses.get(member, Lane::Peer)?,
            Lane::Peer,
            PEER_RPC_WORKERS,
            network::BULK_TIMEOUT,
            client::peer_handler(disk.clone(), writer, journal.clone()),
        )?);
        let client = client.clone();
        listeners.push(network::listen_with_slots(
            addresses.get(member, Lane::Client)?,
            Lane::Client,
            client.slots.clone(),
            CLIENT_TIMEOUT,
            network::handler(move |request| client.handle(request)),
        )?);
    }

    thread::scope(|scope| {
        let addresses = &addresses;
        let replica_disk = &disk;
        scope.spawn(move || run_writer(replica_disk, replica_batch, shutdown));
        scope.spawn(|| gc::punch_journal(&journal, shutdown));
        if automatic_gc {
            let rpc = super::Client {
                addresses: addresses.clone(),
                local: Some(client.clone()),
                journal: Some(journal.clone()),
            };
            let disk = &disk;
            scope.spawn(move || gc::sweep_orphans(disk, rpc, member, shutdown));
        }
        let companion = companion.map(|serve| {
            let client = super::Client {
                addresses: addresses.clone(),
                local: Some(client),
                journal: Some(journal.clone()),
            };
            scope.spawn(move || {
                let _stop = StopOnExit(shutdown);
                serve(client, shutdown)
            })
        });
        let mut outbound = Vec::new();
        for peer in Member::ALL.into_iter().filter(|&peer| peer != member) {
            let sender = |capacity| {
                let (tx, rx) = mpsc::sync_channel::<Outbound>(capacity);
                let control = control.clone();
                let raft_thread = raft_thread.clone();
                scope.spawn(move || {
                    while !shutdown.load(Ordering::Relaxed) {
                        let Ok(message) = rx.recv() else { break };
                        let snapshot = message.snapshot.is_some();
                        let timeout = if snapshot {
                            network::BULK_TIMEOUT
                        } else {
                            RAFT_TIMEOUT
                        };
                        let delivered =
                            network::send_raft(addresses, peer, message.bytes, snapshot, timeout)
                                .is_ok();
                        if let Some((term, index)) = message.snapshot {
                            if control
                                .send(Control::SnapshotDelivery {
                                    to: peer.raft_id(),
                                    term,
                                    index,
                                    delivered,
                                })
                                .is_err()
                            {
                                break;
                            }
                            raft_thread.unpark();
                        }
                    }
                });
                tx
            };
            outbound.push(Peer {
                member: peer,
                raft: sender(PEER_QUEUE),
                snapshot: sender(1),
            });
        }

        let disk = &disk;
        let mut collection = automatic_gc.then(|| {
            let (jobs, pages) = mpsc::sync_channel(1);
            let (results, completed) = mpsc::channel();
            scope.spawn(move || gc::worker(disk, pages, results));
            gc::Scheduler::new(jobs, completed)
        });
        let result = run_raft(
            node,
            Inbox {
                control: control_inbox,
                snapshots: snapshot_inbox,
                clients: client_inbox,
            },
            &outbound,
            collection.as_mut(),
            workers,
            shutdown,
        );
        shutdown.store(true, Ordering::Relaxed);
        drop(listeners);
        drop(collection);
        drop(outbound);
        let companion = companion.map_or(Ok(()), |task| task.join().unwrap());
        result.and(companion)
    })
}

fn serve_journal_only(
    addresses: Arc<Addresses>,
    journal: Arc<crate::blobstorage::journal::Replica>,
    workers: usize,
    shutdown: &AtomicBool,
    companion: Option<impl FnOnce(super::Client, &AtomicBool) -> io::Result<()> + Send>,
) -> io::Result<()> {
    let member = journal.member();
    let replica = journal.clone();
    let _peer = network::listen(
        addresses.get(member, Lane::Peer)?,
        Lane::Peer,
        PEER_RPC_WORKERS,
        network::BULK_TIMEOUT,
        network::handler(move |request| match request {
            PeerRequest::PlacedTabletJournal(group, request) => {
                PeerResponse::TabletJournal(replica.respond_remote(Some(group), request))
            }
            _ => PeerResponse::Unavailable,
        }),
    )?;
    let _client = network::listen(
        addresses.get(member, Lane::Client)?,
        Lane::Client,
        workers,
        CLIENT_TIMEOUT,
        network::handler(|request| match request {
            super::Request::Metrics => Response::Metrics(super::Metrics::snapshot()),
            _ => Response::InvalidInput,
        }),
    )?;
    thread::scope(|scope| {
        scope.spawn(|| gc::punch_journal(&journal, shutdown));
        let _stop = StopOnExit(shutdown);
        if let Some(serve) = companion {
            serve(
                super::Client {
                    addresses,
                    local: None,
                    journal: Some(journal.clone()),
                },
                shutdown,
            )
        } else {
            while !shutdown.load(Ordering::Relaxed) {
                thread::park_timeout(TICK);
            }
            Ok(())
        }
    })
}

fn decode_raft(member: Member, bytes: &[u8], snapshot: bool) -> io::Result<Box<Message>> {
    let message = Message::parse_from_bytes(bytes).map_err(other)?;
    let is_snapshot = message.get_msg_type() == MessageType::MsgSnapshot;
    if message.to != member.raft_id()
        || message.from == message.to
        || !Member::from_id(message.from).is_some_and(|peer| Member::ALL.contains(&peer))
        || snapshot != is_snapshot
    {
        return Err(invalid_data("invalid Raft route or lane"));
    }
    Ok(Box::new(message))
}

fn validate_incoming_snapshot(message: &Message) -> io::Result<Metadata> {
    let snapshot = message.get_snapshot();
    if snapshot.get_metadata().term > message.term {
        return Err(invalid_data("Raft snapshot term exceeds sender term"));
    }
    decode_snapshot(snapshot)
}

fn run_raft(
    mut node: Node<()>,
    inbox: Inbox,
    outbound: &[Peer],
    mut collection: Option<&mut gc::Scheduler>,
    workers: usize,
    shutdown: &AtomicBool,
) -> io::Result<()> {
    let mut next_tick = Instant::now() + TICK;
    let mut read_id = 0_u64;
    let mut pending: Vec<Pending> = Vec::with_capacity(workers);
    let mut prefer_client = false;
    let mut prefer_snapshot = true;
    while !shutdown.load(Ordering::Relaxed) {
        let now = Instant::now();
        if now >= next_tick {
            node.raft.tick();
            next_tick = now + TICK;
        }
        pending.retain(|p| {
            if now < p.deadline {
                return true;
            }
            let error = match p.wait {
                Wait::Apply { .. } => Response::OutcomeUnknown,
                Wait::Read { .. } => Response::Unavailable,
            };
            let _ = p.response.send(Err(error));
            false
        });
        while node.raft.has_ready() {
            let output = node.ready()?;
            for message in output.messages {
                if let Some(peer) = outbound
                    .iter()
                    .find(|peer| peer.member.raft_id() == message.to)
                {
                    let snapshot = (message.get_msg_type() == MessageType::MsgSnapshot)
                        .then(|| (message.term, message.get_snapshot().get_metadata().index));
                    let bytes = message.write_to_bytes().map_err(other)?;
                    let tx = if snapshot.is_some() {
                        &peer.snapshot
                    } else {
                        &peer.raft
                    };
                    let fits = if snapshot.is_some() {
                        bytes.len() <= super::MAX_FRAME
                    } else {
                        bytes.len() <= network::MAX_CONTROL
                    };
                    if (!fits || tx.try_send(Outbound { bytes, snapshot }).is_err())
                        && let Some((term, index)) = snapshot
                    {
                        node.report_snapshot(message.to, term, index, false);
                    }
                }
            }
            pending.retain_mut(|request| {
                let answer = match &mut request.wait {
                    Wait::Apply { term, index } => {
                        output.applied.iter().copied().find_map(|(t, i, reply)| {
                            (t == *term && i == *index).then_some(Answer::Applied(reply))
                        })
                    }
                    Wait::Read {
                        context,
                        index,
                        query,
                        submitted_at,
                    } => {
                        if let Some(read) = output
                            .reads
                            .iter()
                            .find(|read| read.request_ctx == *context)
                        {
                            *index = Some(read.index);
                            if let Some(started) = submitted_at.take() {
                                Timer::RaftReadIndex.record(started);
                            }
                        }
                        index.filter(|&i| node.applied() >= i).map(|_| match query {
                            Query::Key(key) => Answer::Lookup(node.metadata.get(*key)),
                            Query::PrepareExisting(key) if node.metadata.is_retired(key.tablet) => {
                                Answer::Applied(Reply::Rejected(Rejection::TabletRetired))
                            }
                            Query::PrepareExisting(key) if node.metadata.is_compacted(*key) => {
                                Answer::Applied(Reply::Rejected(Rejection::Compacted))
                            }
                            Query::PrepareExisting(key) => Answer::Lookup(node.metadata.get(*key)),
                            Query::Repair(after) => Answer::Page(
                                node.metadata
                                    .publications_after(*after)
                                    .take(client::REPAIR_PAGE + 1)
                                    .collect(),
                            ),
                            Query::Garbage(after) => Answer::Garbage(
                                node.metadata
                                    .retired_after(*after)
                                    .take(client::GC_PAGE + 1)
                                    .collect(),
                            ),
                            Query::TabletHead(tablet) if node.metadata.is_retired(*tablet) => {
                                Answer::Applied(Reply::Rejected(Rejection::TabletRetired))
                            }
                            Query::TabletHead(tablet) => {
                                let (epoch, last_key) = node.metadata.tablet_head(*tablet);
                                let snapshot_key = node.metadata.snapshot_key(*tablet);
                                Answer::TabletHead {
                                    epoch,
                                    last_key,
                                    snapshot_key,
                                    checkpoint: node.metadata.sst_checkpoint(*tablet),
                                    staged_blocks: node.metadata.sst_staged_count(*tablet),
                                }
                            }
                        })
                    }
                };
                if let Some(answer) = answer {
                    let _ = request.response.send(Ok(answer));
                    false
                } else {
                    true
                }
            });
        }
        node.maybe_checkpoint()?;
        if let Some(collection) = &mut collection {
            collection.poll(&node.metadata, Instant::now());
        }
        let mut submitted_reads = false;
        pending.retain_mut(|request| {
            let Wait::Read {
                context,
                index,
                submitted_at,
                ..
            } = &mut request.wait
            else {
                return true;
            };
            if node.raft.raft.state != StateRole::Leader {
                let leader = Member::from_id(node.raft.raft.leader_id);
                let _ = request.response.send(Err(Response::NotLeader { leader }));
                return false;
            }
            if index.is_none() && submitted_at.is_none() && node.raft.raft.commit_to_current_term()
            {
                // raft-rs drops ReadIndex requests before the leader's first
                // current-term commit. Keep the request pending until then.
                *submitted_at = Some(Instant::now());
                node.raft.read_index(context.to_vec());
                submitted_reads = true;
            }
            true
        });
        if submitted_reads {
            continue;
        }
        // Alternate when both sides have work. Every step returns through
        // Ready and ticks before taking another event.
        let client = if prefer_client {
            inbox.clients.try_recv().ok()
        } else {
            None
        };
        if client.is_none() {
            if prefer_snapshot && let Ok((message, metadata)) = inbox.snapshots.try_recv() {
                node.step_snapshot(*message, metadata);
                prefer_snapshot = false;
                prefer_client = true;
                continue;
            }
            if let Ok(control) = inbox.control.try_recv() {
                match control {
                    Control::Raft(message) => {
                        let _ = node.raft.step(*message);
                    }
                    Control::SnapshotDelivery {
                        to,
                        term,
                        index,
                        delivered,
                    } => {
                        node.report_snapshot(to, term, index, delivered);
                    }
                }
                prefer_snapshot = true;
                prefer_client = true;
                continue;
            }
            if !prefer_snapshot && let Ok((message, metadata)) = inbox.snapshots.try_recv() {
                node.step_snapshot(*message, metadata);
                prefer_client = true;
                continue;
            }
        }
        if let Some(client) = client.or_else(|| inbox.clients.try_recv().ok()) {
            prefer_client = false;
            admit_client(client, &mut node, &mut read_id, &mut pending, workers)?;
        } else {
            thread::park_timeout(next_tick.saturating_duration_since(Instant::now()));
        }
    }
    Ok(())
}

fn admit_client(
    client: ClientEvent,
    node: &mut Node<()>,
    read_id: &mut u64,
    pending: &mut Vec<Pending>,
    workers: usize,
) -> io::Result<()> {
    let ClientEvent {
        operation,
        response,
        enqueued,
        claimed,
    } = client;
    Timer::RaftQueue.record(enqueued);
    let deadline = enqueued + OP_TIMEOUT;
    if Instant::now() >= deadline {
        Failure::RaftQueueExpired.increment();
        let _ = response.send(Err(Response::Unavailable));
    } else if pending.len() >= workers && operation.may_wait() {
        Failure::RaftPendingFull.increment();
        let _ = response.send(Err(Response::Unavailable));
    } else if !claimed.swap(true, Ordering::Relaxed) {
        if let Some(wait) = start(node, read_id, operation, &response)? {
            pending.push(Pending {
                deadline,
                response,
                wait,
            });
        }
    } else {
        Failure::RaftQueueExpired.increment();
    }
    Ok(())
}

impl Operation {
    fn may_wait(&self) -> bool {
        matches!(
            self,
            Self::PreparePut { .. } | Self::Propose(_) | Self::RetireUnpublished(_) | Self::Read(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(
        operation: Operation,
        enqueued: Instant,
        claimed: bool,
    ) -> (ClientEvent, Receiver<Result<Answer, Response>>) {
        let (response, replies) = mpsc::sync_channel(1);
        let client = ClientEvent {
            operation,
            response,
            enqueued,
            claimed: Arc::new(AtomicBool::new(claimed)),
        };
        (client, replies)
    }

    fn open_node() -> (tempfile::TempDir, Node<()>) {
        let dir = tempfile::tempdir().unwrap();
        let member = Member::One;
        drop(Node::open(dir.path(), member, true).unwrap());
        let (node, _) = Node::open_local(dir.path(), member).unwrap();
        (dir, node)
    }

    #[test]
    fn expired_and_cancelled_proposals_do_not_enter_raft() {
        let (_dir, mut node) = open_node();
        node.raft.raft.become_candidate();
        node.raft.raft.become_leader();
        let before = node.raft.raft.raft_log.last_index();
        let mut read_id = 0;
        let mut pending = Vec::new();
        for (enqueued, cancelled) in [(Instant::now() - OP_TIMEOUT, false), (Instant::now(), true)]
        {
            let (client, rx) = event(
                Operation::RetireUnpublished(vec![(1 << 62) | 1]),
                enqueued,
                cancelled,
            );
            admit_client(client, &mut node, &mut read_id, &mut pending, 1).unwrap();
            if cancelled {
                assert!(rx.try_recv().is_err());
            } else {
                assert!(matches!(rx.try_recv(), Ok(Err(Response::Unavailable))));
            }
        }
        assert!(pending.is_empty());
        assert_eq!(node.raft.raft.raft_log.last_index(), before);
    }

    #[test]
    fn caps_pending_reads_and_still_answers_status() {
        let (_dir, mut node) = open_node();
        node.raft.raft.become_candidate();
        node.raft.raft.become_leader();
        let mut read_id = 0;
        let mut pending = Vec::new();
        let (first, _first_reply) = event(
            Operation::Read(Query::TabletHead(100)),
            Instant::now(),
            false,
        );
        let (second, second_reply) = event(
            Operation::Read(Query::TabletHead(101)),
            Instant::now(),
            false,
        );
        let (status, status_reply) = event(Operation::Status, Instant::now(), false);
        for client in [first, second, status] {
            admit_client(client, &mut node, &mut read_id, &mut pending, 1).unwrap();
        }
        assert_eq!(read_id, 1);
        assert_eq!(pending.len(), 1);
        assert!(matches!(
            second_reply.try_recv(),
            Ok(Err(Response::Unavailable))
        ));
        assert!(matches!(
            status_reply.try_recv(),
            Ok(Ok(Answer::Status {
                leader: Some(Member::One),
                ..
            }))
        ));
    }

    #[test]
    fn full_client_queue_still_admits_a_raft_heartbeat() {
        let (_dir, node) = open_node();
        let (control, control_inbox) = mpsc::sync_channel(PEER_QUEUE);
        let (_snapshots, snapshots) = mpsc::sync_channel(1);
        let (clients, client_inbox) = mpsc::sync_channel(CLIENT_QUEUE);
        let (status, reply) = event(Operation::Status, Instant::now(), false);
        assert!(clients.try_send(status).is_ok());
        for _ in 1..CLIENT_QUEUE {
            let (client, _) = event(Operation::Status, Instant::now(), false);
            assert!(clients.try_send(client).is_ok());
        }
        let (extra, _) = event(Operation::Status, Instant::now(), false);
        assert!(matches!(
            clients.try_send(extra),
            Err(mpsc::TrySendError::Full(_))
        ));
        let term = node.raft.raft.term + 1;
        let mut heartbeat = Message::default();
        heartbeat.set_msg_type(MessageType::MsgHeartbeat);
        heartbeat.from = Member::Two.raft_id();
        heartbeat.to = Member::One.raft_id();
        heartbeat.term = term;
        assert!(control.try_send(Control::Raft(Box::new(heartbeat))).is_ok());
        let shutdown = AtomicBool::new(false);
        let result = thread::scope(|scope| {
            let raft = scope.spawn(|| {
                run_raft(
                    node,
                    Inbox {
                        control: control_inbox,
                        snapshots,
                        clients: client_inbox,
                    },
                    &[],
                    None,
                    1,
                    &shutdown,
                )
            });
            let answer = reply.recv_timeout(OP_TIMEOUT);
            shutdown.store(true, Ordering::Relaxed);
            raft.thread().unpark();
            raft.join().unwrap().unwrap();
            answer
        });
        assert!(
            matches!(result, Ok(Ok(Answer::Status { leader: Some(Member::Two), term: observed })) if observed == term)
        );
    }
}

fn start(
    node: &mut Node<()>,
    read_id: &mut u64,
    operation: Operation,
    response: &SyncSender<Result<Answer, Response>>,
) -> io::Result<Option<Wait>> {
    let raft = &node.raft.raft;
    let leader = Member::from_id(raft.leader_id);
    let term = raft.term;
    let answer = if matches!(operation, Operation::Status) {
        Ok(Answer::Status { leader, term })
    } else if matches!(operation, Operation::CheckpointRaft) {
        node.checkpoint()?
            .map(Answer::RaftCheckpoint)
            .ok_or(Response::RaftSnapshotTooLarge)
    } else if raft.state != StateRole::Leader {
        Err(Response::NotLeader { leader })
    } else {
        match operation {
            Operation::AllocateId => Ok(Answer::Id(node.allocate_blob_id()?)),
            Operation::PreparePut { key, snapshot }
                if !node.metadata.is_retired(key.tablet)
                    && !node.metadata.is_compacted(key)
                    && (snapshot || node.metadata.get(key).is_none()) =>
            {
                Ok(Answer::Id(node.allocate_blob_id()?))
            }
            Operation::Propose(_) | Operation::RetireUnpublished(_) => {
                let command = match operation {
                    Operation::Propose(command) => command,
                    Operation::RetireUnpublished(mut ids) => {
                        ids.retain(|&id| node.metadata.is_unpublished_candidate(id));
                        if ids.is_empty() {
                            let _ = response.send(Ok(Answer::Applied(Reply::UnpublishedRetired)));
                            return Ok(None);
                        }
                        Box::new(Command::RetireUnpublished { ids })
                    }
                    _ => unreachable!(),
                };
                let index = raft
                    .raft_log
                    .last_index()
                    .checked_add(1)
                    .ok_or_else(|| io::Error::other("Raft log indices exhausted"))?;
                if node.raft.propose(Vec::new(), encode(&command)?).is_ok()
                    && node.raft.raft.raft_log.last_index() == index
                {
                    return Ok(Some(Wait::Apply { term, index }));
                }
                Err(Response::OutcomeUnknown)
            }
            Operation::Read(_) | Operation::PreparePut { .. } => {
                let query = match operation {
                    Operation::Read(query) => query,
                    Operation::PreparePut { key, .. } => Query::PrepareExisting(key),
                    _ => unreachable!(),
                };
                *read_id = read_id
                    .checked_add(1)
                    .ok_or_else(|| io::Error::other("Raft read IDs exhausted"))?;
                let context = read_id.to_le_bytes();
                return Ok(Some(Wait::Read {
                    context,
                    submitted_at: None,
                    index: None,
                    query,
                }));
            }
            Operation::Status | Operation::CheckpointRaft => unreachable!(),
        }
    };
    let _ = response.send(answer);
    Ok(None)
}

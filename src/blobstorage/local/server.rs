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

use super::metrics::Timer;
use super::network::{self, Addresses, Lane};
use super::{CLIENT_TIMEOUT, Response, member_path};
use crate::blobstorage::raft_node::{Node, encode, other, validate_snapshot_header};
use crate::blobstorage::{Blob, BlobKey, Command, Member, Rejection, Reply, SstCheckpoint};
use crate::invalid_data;
pub(super) use client::Client;

const TICK: Duration = Duration::from_millis(50);
const RAFT_TIMEOUT: Duration = Duration::from_millis(250);
const OP_TIMEOUT: Duration = Duration::from_secs(2);
const PEER_QUEUE: usize = 32;
const PEER_RPC_WORKERS: usize = 16;
const WRITE_LOCKS: usize = 64;
type WriteLocks = [Mutex<()>; WRITE_LOCKS];

enum Event {
    Raft(Box<Message>),
    SnapshotDelivery {
        to: u64,
        term: u64,
        index: u64,
        delivered: bool,
    },
    Client(Operation, SyncSender<Result<Answer, Response>>, Instant),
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
        submitted: bool,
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
    let (node, disk) = Node::open_local(&member_path(root, member), member)?;
    let disk = Arc::new(Mutex::new(disk));
    let (writer, run_writer) = replica::open();
    let write_locks = Arc::new(std::array::from_fn(|_| Mutex::new(())));
    let (events, inbox) = mpsc::sync_channel(PEER_QUEUE);
    let (snapshots, snapshot_inbox) = mpsc::sync_channel(1);
    let client = client::Client {
        addresses: addresses.clone(),
        member,
        disk: disk.clone(),
        writer: writer.clone(),
        events: events.clone(),
        write_locks,
        slots: Arc::new(tokio::sync::Semaphore::new(workers)),
    };
    let mut listeners = Vec::new();
    {
        for (lane, count, timeout) in [
            (Lane::Raft, PEER_QUEUE, RAFT_TIMEOUT),
            (Lane::Snapshot, 1, network::BULK_TIMEOUT),
        ] {
            let events = events.clone();
            let snapshots = snapshots.clone();
            listeners.push(network::listen(
                addresses.get(member, lane),
                lane,
                count,
                timeout,
                move |bytes| {
                    let message = decode_raft(member, &bytes, lane == Lane::Snapshot)?;
                    if lane == Lane::Snapshot {
                        snapshots.try_send(message).map_err(other)?;
                    } else {
                        events.try_send(Event::Raft(message)).map_err(other)?;
                    }
                    Ok(Vec::new())
                },
            )?);
        }
        listeners.push(network::listen(
            addresses.get(member, Lane::Peer),
            Lane::Peer,
            PEER_RPC_WORKERS,
            network::BULK_TIMEOUT,
            client::peer_handler(disk.clone(), writer),
        )?);
        let client = client.clone();
        listeners.push(network::listen_with_slots(
            addresses.get(member, Lane::Client),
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
        if automatic_gc {
            let rpc = super::Client {
                addresses: addresses.clone(),
                local: Some(client.clone()),
            };
            let disk = &disk;
            scope.spawn(move || gc::sweep_orphans(disk, rpc, member, shutdown));
        }
        let companion = companion.map(|serve| {
            let client = super::Client {
                addresses: addresses.clone(),
                local: Some(client),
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
                let events = events.clone();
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
                        if let Some((term, index)) = message.snapshot
                            && events
                                .send(Event::SnapshotDelivery {
                                    to: peer.raft_id(),
                                    term,
                                    index,
                                    delivered,
                                })
                                .is_err()
                        {
                            break;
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
            inbox,
            snapshot_inbox,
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

fn decode_raft(member: Member, bytes: &[u8], snapshot: bool) -> io::Result<Box<Message>> {
    let message = Message::parse_from_bytes(bytes).map_err(other)?;
    let is_snapshot = message.get_msg_type() == MessageType::MsgSnapshot;
    if message.to != member.raft_id()
        || message.from == message.to
        || Member::from_id(message.from).is_none()
        || snapshot != is_snapshot
    {
        return Err(invalid_data("invalid Raft route or lane"));
    }
    if is_snapshot {
        validate_snapshot_header(message.get_snapshot())?;
    }
    Ok(Box::new(message))
}

fn run_raft(
    mut node: Node<()>,
    inbox: Receiver<Event>,
    snapshots: Receiver<Box<Message>>,
    outbound: &[Peer],
    mut collection: Option<&mut gc::Scheduler>,
    workers: usize,
    shutdown: &AtomicBool,
) -> io::Result<()> {
    let mut next_tick = Instant::now() + TICK;
    let mut read_id = 0_u64;
    let mut pending: Vec<Pending> = Vec::with_capacity(workers);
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
                        ..
                    } => {
                        if let Some(read) = output
                            .reads
                            .iter()
                            .find(|read| read.request_ctx == *context)
                        {
                            *index = Some(read.index);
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
                context, submitted, ..
            } = &mut request.wait
            else {
                return true;
            };
            if node.raft.raft.state != StateRole::Leader {
                let leader = Member::from_id(node.raft.raft.leader_id);
                let _ = request.response.send(Err(Response::NotLeader { leader }));
                return false;
            }
            if !*submitted && node.raft.raft.commit_to_current_term() {
                // raft-rs drops ReadIndex requests before the leader's first
                // current-term commit. Keep the request pending until then.
                node.raft.read_index(context.to_vec());
                *submitted = true;
                submitted_reads = true;
            }
            true
        });
        if submitted_reads {
            continue;
        }
        if let Ok(snapshot) = snapshots.try_recv() {
            let _ = node.raft.step(*snapshot);
            continue;
        }
        match inbox.recv_timeout(next_tick.saturating_duration_since(Instant::now())) {
            Ok(Event::Raft(message)) => {
                let _ = node.raft.step(*message);
            }
            Ok(Event::SnapshotDelivery {
                to,
                term,
                index,
                delivered,
            }) => {
                node.report_snapshot(to, term, index, delivered);
            }
            Ok(Event::Client(operation, response, enqueued)) => {
                Timer::RaftQueue.record(enqueued);
                if let Some(wait) = start(&mut node, &mut read_id, operation, &response)? {
                    debug_assert!(pending.len() < workers);
                    pending.push(Pending {
                        deadline: Instant::now() + OP_TIMEOUT,
                        response,
                        wait,
                    });
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => (),
            Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
        }
    }
    Ok(())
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
                    submitted: false,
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

mod client;
mod gc;

use std::fs;
use std::io;
use std::os::unix::fs::FileTypeExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread;
use std::time::{Duration, Instant};

use protobuf::Message as _;
use raft::StateRole;
use raft::prelude::{Message, MessageType};

use super::{CLIENT_TIMEOUT, Response, receive, send, set_timeouts, socket};
use crate::blobstorage::raft_node::{Node, encode, other, validate_snapshot_header};
use crate::blobstorage::{Blob, BlobKey, Command, Member, Rejection, Reply, SstCheckpoint};
use crate::invalid_data;

const TICK: Duration = Duration::from_millis(50);
const IDLE: Duration = Duration::from_millis(5);
const RAFT_TIMEOUT: Duration = Duration::from_millis(250);
const OP_TIMEOUT: Duration = Duration::from_secs(2);
const PEER_QUEUE: usize = 32;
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
    Client(Operation, SyncSender<Result<Answer, Response>>),
}

enum Operation {
    Status,
    CheckpointRaft,
    PreparePut { key: BlobKey, snapshot: bool },
    AllocateId,
    Propose(Box<Command>),
    Read(Query),
}

struct Outbound {
    bytes: Vec<u8>,
    snapshot: Option<(u64, u64)>, // term of the sender and index of the snapshot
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

pub(super) fn serve(
    root: PathBuf,
    member: Member,
    automatic_gc: bool,
    workers: usize,
) -> io::Result<()> {
    let member_path = root.join(format!("member-{}", member.raft_id()));
    // Take the VDisk lock before replacing stale sockets after a crash.
    let (node, disk) = Node::open_local(&member_path, member)?;
    let disks = Mutex::new(disk);
    let write_locks: WriteLocks = std::array::from_fn(|_| Mutex::new(()));
    let raft_listener = bind(&socket(&root, 'r', member))?;
    let peer_listener = bind(&socket(&root, 'p', member))?;
    let client_listener = bind(&socket(&root, 'c', member))?;
    let shutdown = AtomicBool::new(false);
    let (events, inbox) = mpsc::sync_channel(PEER_QUEUE);

    thread::scope(|scope| {
        let shutdown = &shutdown;
        let disk = &disks;
        let root = &root;
        let raft_events = events.clone();
        let mut outbound = Vec::new();
        for peer in Member::ALL.into_iter().filter(|&peer| peer != member) {
            let path = socket(root, 'r', peer);
            let (tx, rx) = mpsc::sync_channel::<Outbound>(PEER_QUEUE);
            outbound.push((peer, tx));
            let events = events.clone();
            scope.spawn(move || {
                while !shutdown.load(Ordering::Relaxed) {
                    let Ok(message) = rx.recv() else { break };
                    let delivered = super::exchange::<_, bool>(&path, &message.bytes, RAFT_TIMEOUT)
                        .is_ok_and(|accepted| accepted);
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
        }
        scope.spawn(move || {
            listen(&raft_listener, shutdown, RAFT_TIMEOUT, |stream| {
                let bytes: Vec<u8> = receive(stream)?;
                let message = Message::parse_from_bytes(&bytes).map_err(other)?;
                if message.to != member.raft_id()
                    || message.from == message.to
                    || Member::from_id(message.from).is_none()
                {
                    return Err(invalid_data("invalid Raft route"));
                }
                if message.get_msg_type() == MessageType::MsgSnapshot {
                    validate_snapshot_header(message.get_snapshot())?;
                }
                raft_events
                    .try_send(Event::Raft(Box::new(message)))
                    .map_err(other)?;
                // Transport acknowledgment only; the Raft response is sent
                // separately after the journal has been persisted.
                send(stream, &true)
            });
        });
        scope.spawn(move || {
            listen(&peer_listener, shutdown, client::PEER_TIMEOUT, |stream| {
                client::serve_peer(disk, stream)
            });
        });
        for _ in 0..workers {
            let listener = &client_listener;
            let write_locks = &write_locks;
            let events = events.clone();
            scope.spawn(move || {
                let client = client::Client {
                    root,
                    member,
                    disk,
                    events,
                    write_locks,
                };
                listen(listener, shutdown, CLIENT_TIMEOUT, |stream| {
                    let request = receive(stream)?;
                    send(stream, &client.handle(request))
                });
            });
        }

        let mut collection = automatic_gc.then(|| {
            let (jobs, pages) = mpsc::sync_channel(1);
            let (results, completed) = mpsc::channel();
            scope.spawn(move || gc::worker(disk, pages, results));
            gc::Scheduler::new(jobs, completed)
        });
        let result = run_raft(node, inbox, &outbound, collection.as_mut(), workers);
        drop(collection);
        shutdown.store(true, Ordering::Relaxed);
        drop(outbound);
        result
    })
}

pub(crate) fn bind(path: &Path) -> io::Result<UnixListener> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_socket() => fs::remove_file(path)?,
        Ok(_) => return Err(invalid_data("refusing to replace a non-socket entry")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(error),
    }
    let listener = UnixListener::bind(path)?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

fn listen(
    listener: &UnixListener,
    shutdown: &AtomicBool,
    timeout: Duration,
    mut handle: impl FnMut(&mut UnixStream) -> io::Result<()>,
) {
    while !shutdown.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((mut stream, _)) => {
                let _ = set_timeouts(&stream, timeout).and_then(|()| handle(&mut stream));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(_) => thread::sleep(IDLE),
        }
    }
}

fn run_raft(
    mut node: Node<()>,
    inbox: Receiver<Event>,
    outbound: &[(Member, SyncSender<Outbound>)],
    mut collection: Option<&mut gc::Scheduler>,
    workers: usize,
) -> io::Result<()> {
    let mut next_tick = Instant::now() + TICK;
    let mut read_id = 0_u64;
    let mut pending: Vec<Pending> = Vec::with_capacity(workers);
    loop {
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
                if let Some((_, tx)) = outbound.iter().find(|(m, _)| m.raft_id() == message.to) {
                    let snapshot = (message.get_msg_type() == MessageType::MsgSnapshot)
                        .then(|| (message.term, message.get_snapshot().get_metadata().index));
                    let bytes = message.write_to_bytes().map_err(other)?;
                    if tx.try_send(Outbound { bytes, snapshot }).is_err()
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
            Ok(Event::Client(operation, response)) => {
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
            Operation::Propose(command) => {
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

use std::io;
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use super::super::metrics::{Failure, Metrics, Timer};
use super::super::network::Addresses;
use super::super::network::{self, Lane};
use super::super::{Request, Response};
use super::{Answer, Event, Operation, Query, WRITE_LOCKS, WriteLocks};
use crate::blobstorage::{
    Blob, BlobKey, Command, Content, JournalAppend, MAX_ATOMIC_APPENDS, MAX_SST_BLOCKS, Member,
    Rejection, Reply, SST_BIT, StageReceipt, StagedPut,
};
use crate::{DEFAULT_SEGMENT_BYTES, HEADER_SIZE, VDisk};

pub(super) const REPAIR_PAGE: usize = 4;
pub(super) const GC_PAGE: usize = 64;

#[derive(Serialize, Deserialize)]
enum PeerRequest {
    Store { blob: Blob, bytes: Vec<u8> },
    Fetch(Blob),
    Has(Blob),
    CollectGarbage(Vec<u64>),
}

#[derive(Serialize, Deserialize)]
enum PeerResponse {
    Present,
    Missing,
    Data(Vec<u8>),
    Unavailable,
}

#[derive(Clone)]
pub(in crate::blobstorage::local) struct Client {
    pub(super) addresses: Arc<Addresses>,
    pub member: Member,
    pub(super) disk: Arc<Mutex<VDisk>>,
    pub(super) events: SyncSender<Event>,
    pub(super) write_locks: Arc<WriteLocks>,
    pub(super) slots: Arc<tokio::sync::Semaphore>,
}

pub(super) fn peer_handler(disk: Arc<Mutex<VDisk>>) -> impl Fn(Vec<u8>) -> io::Result<Vec<u8>> {
    network::handler(move |request| handle_peer(&disk, request))
}

fn handle_peer(disk: &Mutex<VDisk>, request: PeerRequest) -> PeerResponse {
    match request {
        PeerRequest::Store { blob, bytes } => store(disk, blob, &bytes),
        PeerRequest::Fetch(blob) => fetch(disk, blob),
        PeerRequest::Has(blob) => match fetch(disk, blob) {
            PeerResponse::Data(_) => PeerResponse::Present,
            reply => reply,
        },
        PeerRequest::CollectGarbage(ids) => collect(disk, &ids),
    }
}

fn collect(disk: &Mutex<VDisk>, ids: &[u64]) -> PeerResponse {
    if ids.len() <= GC_PAGE && disk.lock().unwrap().collect(ids).is_ok() {
        PeerResponse::Present
    } else {
        PeerResponse::Unavailable
    }
}

fn store(disk: &Mutex<VDisk>, blob: Blob, bytes: &[u8]) -> PeerResponse {
    if Content::of(bytes) != blob.content {
        Failure::ReplicaWrite.increment();
        return PeerResponse::Unavailable;
    }
    let started = Instant::now();
    let mut disk = disk.lock().unwrap();
    Timer::ReplicaLock.record(started);
    let started = Instant::now();
    let result = disk.put_measured(blob.physical_id, bytes, |at| Timer::ReplicaSync.record(at));
    Timer::ReplicaPut.record(started);
    if result.is_ok() {
        PeerResponse::Present
    } else {
        Failure::ReplicaWrite.increment();
        PeerResponse::Unavailable
    }
}

fn fetch(disk: &Mutex<VDisk>, blob: Blob) -> PeerResponse {
    let result = disk.lock().unwrap().get(blob.physical_id);
    match result {
        Ok(Some(bytes)) if Content::of(&bytes) == blob.content => PeerResponse::Data(bytes),
        Ok(None) => PeerResponse::Missing,
        _ => PeerResponse::Unavailable,
    }
}

impl Client {
    pub(in crate::blobstorage::local) fn admit(&self, request: &Request) -> io::Result<Response> {
        let _slot = self.slots.try_acquire().map_err(|error| {
            Failure::ClientBusy.increment();
            io::Error::other(error)
        })?;
        Ok(self.handle(request.clone()))
    }

    pub fn handle(&self, request: Request) -> Response {
        match self.dispatch(request) {
            Ok(response) | Err(response) => response,
        }
    }

    fn dispatch(&self, request: Request) -> Result<Response, Response> {
        match request {
            Request::Metrics => Ok(Response::Metrics(Metrics::snapshot())),
            Request::Status => match self.ask(Operation::Status)? {
                Answer::Status { leader, term } => Ok(Response::Status { leader, term }),
                _ => unreachable!(),
            },
            Request::CheckpointRaft => match self.ask(Operation::CheckpointRaft)? {
                Answer::RaftCheckpoint(index) => Ok(Response::RaftCheckpoint { index }),
                _ => unreachable!(),
            },
            Request::Fence {
                tablet,
                expected_epoch,
                request_id,
            } => self.propose(Command::Fence {
                tablet,
                expected_epoch,
                request_id,
            }),
            Request::Put { key, epoch, bytes } => self.put(key, epoch, bytes, false),
            Request::PutSnapshot { key, epoch, bytes } => self.put(key, epoch, bytes, true),
            Request::PublishAppends(appends) => self.publish_appends(appends),
            Request::StageSst {
                tablet,
                epoch,
                base,
                bytes,
            } => {
                let key = BlobKey { tablet, key: 0 };
                if tablet <= SST_BIT
                    || bytes.len() as u64 > DEFAULT_SEGMENT_BYTES - HEADER_SIZE as u64
                {
                    return Err(Response::InvalidInput);
                }
                // The reservation has one slot per tablet. Keep local stages
                // for the same tablet from replacing each other's slot.
                let _stage = self
                    .write_lock(BlobKey {
                        tablet,
                        key: SST_BIT,
                    })
                    .lock()
                    .unwrap();
                let Answer::Id(id) = self.ask(Operation::AllocateId)? else {
                    unreachable!()
                };
                let blob = Blob {
                    physical_id: id,
                    content: Content::of(&bytes),
                };
                let write = StagedPut { key, epoch, blob };
                match self.ask(Operation::Propose(Box::new(Command::ReserveSst {
                    base,
                    write,
                })))? {
                    Answer::Applied(Reply::Reserved(reserved)) if reserved == blob => (),
                    Answer::Applied(Reply::Rejected(rejection)) => {
                        return Err(Response::Rejected(rejection));
                    }
                    _ => return Err(Response::OutcomeUnknown),
                }
                let (write, receipts) = self.replicate(key, epoch, &bytes, blob)?;
                self.propose(Command::StageReservedSst {
                    base,
                    write,
                    receipts,
                })
            }
            Request::PublishSst {
                tablet,
                epoch,
                base,
                checkpoint,
                blocks,
            } => {
                if blocks.len() >= MAX_SST_BLOCKS {
                    return Err(Response::InvalidInput);
                }
                self.propose(Command::PublishSst {
                    tablet,
                    epoch,
                    base,
                    checkpoint,
                    blocks,
                })
            }
            Request::Get { key } => match self.lookup(key)? {
                Some(blob) => Ok(Response::Data(Some(self.fetch_any(blob)?))),
                None => Ok(Response::Data(None)),
            },
            Request::Repair { target, after } => self.repair(target, after),
            Request::CompactTablet {
                tablet,
                epoch,
                snapshot_key,
            } => self.propose(Command::CompactTablet {
                tablet,
                epoch,
                snapshot_key,
            }),
            Request::CollectGarbage { target, after } => self.collect_garbage(target, after),
            Request::RetireTablet { tablet } => self.propose(Command::RetireTablet { tablet }),
            Request::RetireUnpublished { ids } if ids.len() <= GC_PAGE => {
                match self.ask(Operation::RetireUnpublished(ids))? {
                    Answer::Applied(Reply::UnpublishedRetired) => Ok(Response::UnpublishedRetired),
                    _ => unreachable!(),
                }
            }
            Request::RetireUnpublished { .. } => Err(Response::InvalidInput),
            Request::TabletHead { tablet }
            | Request::TabletRecovery { tablet }
            | Request::RecoverSst { tablet } => {
                let (epoch, last_key, snapshot_key, checkpoint, staged_blocks) =
                    match self.ask(Operation::Read(Query::TabletHead(tablet)))? {
                        Answer::TabletHead {
                            epoch,
                            last_key,
                            snapshot_key,
                            checkpoint,
                            staged_blocks,
                        } => (epoch, last_key, snapshot_key, checkpoint, staged_blocks),
                        Answer::Applied(Reply::Rejected(rejection)) => {
                            return Err(Response::Rejected(rejection));
                        }
                        _ => unreachable!(),
                    };
                Ok(match request {
                    Request::RecoverSst { .. } => Response::SstRecovery {
                        epoch,
                        last_key,
                        snapshot_key,
                        checkpoint,
                        staged_blocks,
                    },
                    Request::TabletRecovery { .. } => Response::TabletRecovery {
                        epoch,
                        last_key,
                        snapshot_key,
                    },
                    _ => Response::TabletHead { epoch, last_key },
                })
            }
        }
    }

    fn ask(&self, operation: Operation) -> Result<Answer, Response> {
        let (reply, receive) = mpsc::sync_channel(1);
        let proposal = matches!(
            operation,
            Operation::Propose(_) | Operation::RetireUnpublished(_)
        );
        let lost = if proposal {
            Response::OutcomeUnknown
        } else {
            Response::Unavailable
        };
        let started = Instant::now();
        self.events
            .try_send(Event::Client(operation, reply, started))
            .map_err(|error| {
                if matches!(error, mpsc::TrySendError::Full(_)) {
                    Failure::RaftQueueFull.increment();
                }
                Response::Unavailable
            })?;
        let result = receive.recv().unwrap_or(Err(lost));
        if proposal {
            Timer::Publish.record(started);
            if matches!(result, Err(Response::OutcomeUnknown)) {
                Failure::PublishUnknown.increment();
            }
        }
        result
    }

    fn lookup(&self, key: BlobKey) -> Result<Option<Blob>, Response> {
        match self.ask(Operation::Read(Query::Key(key)))? {
            Answer::Lookup(blob) => Ok(blob),
            _ => unreachable!(),
        }
    }

    fn propose(&self, command: Command) -> Result<Response, Response> {
        match self.ask(Operation::Propose(Box::new(command)))? {
            Answer::Applied(Reply::Fenced(epoch)) => Ok(Response::Fenced(epoch)),
            Answer::Applied(Reply::Stored(blob)) => Ok(Response::Stored(blob)),
            Answer::Applied(Reply::Compacted { before }) => Ok(Response::Compacted { before }),
            Answer::Applied(Reply::SstStaged(key)) => Ok(Response::SstStaged(key)),
            Answer::Applied(Reply::SstPublished(checkpoint)) => {
                Ok(Response::SstPublished(checkpoint))
            }
            Answer::Applied(Reply::TabletRetired) => Ok(Response::TabletRetired),
            Answer::Applied(Reply::AppendsPublished) => Ok(Response::AppendsPublished),
            Answer::Applied(Reply::Rejected(rejection)) => Err(Response::Rejected(rejection)),
            _ => unreachable!(),
        }
    }

    fn put(
        &self,
        key: BlobKey,
        epoch: u64,
        bytes: Vec<u8>,
        snapshot: bool,
    ) -> Result<Response, Response> {
        if bytes.len() as u64 > DEFAULT_SEGMENT_BYTES - HEADER_SIZE as u64
            || key.tablet > SST_BIT && key.key >= SST_BIT
        {
            return Err(Response::InvalidInput);
        }
        // Avoid allocating two physical IDs for concurrent retries of one key.
        let _write = self.write_lock(key).lock().unwrap();
        let content = Content::of(&bytes);
        let prepare = Operation::PreparePut { key, snapshot };
        let started = Instant::now();
        let prepared = self.ask(prepare);
        Timer::Prepare.record(started);
        let physical_id = match prepared? {
            Answer::Id(id) => id,
            Answer::Lookup(Some(blob)) if blob.content == content => {
                return Ok(Response::Stored(blob));
            }
            Answer::Lookup(Some(_)) => return Err(Response::Rejected(Rejection::Conflict)),
            Answer::Applied(Reply::Rejected(rejection)) => {
                return Err(Response::Rejected(rejection));
            }
            _ => unreachable!(),
        };
        let (write, receipts) = self.replicate(
            key,
            epoch,
            &bytes,
            Blob {
                physical_id,
                content,
            },
        )?;
        let command = if snapshot {
            Command::PublishSnapshot { write, receipts }
        } else {
            Command::PublishStaged { write, receipts }
        };
        self.propose(command)
    }

    fn write_lock(&self, key: BlobKey) -> &Mutex<()> {
        let hash = key.tablet ^ key.key ^ (key.key >> 32);
        &self.write_locks[hash as usize % WRITE_LOCKS]
    }

    fn publish_appends(&self, appends: Vec<JournalAppend>) -> Result<Response, Response> {
        if !(2..=MAX_ATOMIC_APPENDS).contains(&appends.len())
            || appends.iter().any(|append| {
                append.key.tablet < SST_BIT
                    || append.key.key == 0
                    || append.key.key >= SST_BIT
                    || append.bytes.len() as u64 > DEFAULT_SEGMENT_BYTES - HEADER_SIZE as u64
            })
        {
            return Err(Response::InvalidInput);
        }
        let mut writes = Vec::with_capacity(appends.len());
        for JournalAppend { key, epoch, bytes } in appends {
            let Answer::Id(physical_id) = self.ask(Operation::AllocateId)? else {
                unreachable!();
            };
            let blob = Blob {
                physical_id,
                content: Content::of(&bytes),
            };
            writes.push(self.replicate(key, epoch, &bytes, blob)?);
        }
        self.propose(Command::PublishAppends { writes })
    }

    fn replicate(
        &self,
        key: BlobKey,
        epoch: u64,
        bytes: &[u8],
        blob: Blob,
    ) -> Result<(StagedPut, [StageReceipt; 2]), Response> {
        let mut peers = Member::ALL.into_iter().filter(|&peer| peer != self.member);
        let first = peers.next().unwrap();
        let second = peers.next().unwrap();
        let (local, remote) = thread::scope(|scope| {
            let remote = scope.spawn(|| self.store_on(first, blob, bytes));
            let local = self.store_on(self.member, blob, bytes);
            (local, remote.join().unwrap())
        });
        let members = match (local, remote) {
            (true, true) => [self.member, first],
            (true, false) if self.store_on(second, blob, bytes) => [self.member, second],
            (false, true) if self.store_on(second, blob, bytes) => [first, second],
            _ => {
                Failure::ReplicaQuorum.increment();
                return Err(Response::Unavailable);
            }
        };
        let write = StagedPut { key, epoch, blob };
        let receipts = members.map(|member| StageReceipt { member, write });
        Ok((write, receipts))
    }

    fn repair(&self, target: Member, after: Option<BlobKey>) -> Result<Response, Response> {
        let Answer::Page(mut page) = self.ask(Operation::Read(Query::Repair(after)))? else {
            unreachable!()
        };
        let next = if page.len() > REPAIR_PAGE {
            page.pop();
            page.last().map(|&(key, _)| key)
        } else {
            None
        };
        let mut copied = 0;
        for (_, blob) in page {
            let existing = if target == self.member {
                fetch(&self.disk, blob)
            } else {
                self.peer(target, &PeerRequest::Has(blob))
            };
            match existing {
                PeerResponse::Present | PeerResponse::Data(_) => continue,
                PeerResponse::Missing => (),
                PeerResponse::Unavailable => return Err(Response::Unavailable),
            }
            let bytes = self.fetch_any(blob)?;
            if !self.store_on(target, blob, &bytes) {
                return Err(Response::Unavailable);
            }
            copied += 1;
        }
        Ok(Response::Repaired { copied, next })
    }

    fn collect_garbage(&self, target: Member, after: Option<u64>) -> Result<Response, Response> {
        let Answer::Garbage(mut ids) = self.ask(Operation::Read(Query::Garbage(after)))? else {
            unreachable!()
        };
        let next = if ids.len() > GC_PAGE {
            ids.pop();
            ids.last().copied()
        } else {
            None
        };
        let processed = ids.len();
        let reply = if processed == 0 {
            PeerResponse::Present
        } else if target == self.member {
            collect(&self.disk, &ids)
        } else {
            self.peer(target, &PeerRequest::CollectGarbage(ids))
        };
        match reply {
            PeerResponse::Present => Ok(Response::GarbageCollected { processed, next }),
            _ => Err(Response::Unavailable),
        }
    }

    fn fetch_any(&self, blob: Blob) -> Result<Vec<u8>, Response> {
        if let PeerResponse::Data(bytes) = fetch(&self.disk, blob) {
            return Ok(bytes);
        }
        for peer in Member::ALL.into_iter().filter(|&peer| peer != self.member) {
            if let PeerResponse::Data(bytes) = self.peer(peer, &PeerRequest::Fetch(blob))
                && Content::of(&bytes) == blob.content
            {
                return Ok(bytes);
            }
        }
        Err(Response::Unavailable)
    }

    fn store_on(&self, member: Member, blob: Blob, bytes: &[u8]) -> bool {
        let reply = if member == self.member {
            store(&self.disk, blob, bytes)
        } else {
            let started = Instant::now();
            let result = network::exchange(
                &self.addresses,
                member,
                Lane::Peer,
                &PeerRequest::Store {
                    blob,
                    bytes: bytes.to_vec(),
                },
                network::BULK_TIMEOUT,
            );
            Timer::PeerStore.record(started);
            result.unwrap_or_else(|error| {
                let status = error
                    .get_ref()
                    .and_then(|error| error.downcast_ref::<tonic::Status>());
                match status.map(tonic::Status::code) {
                    Some(tonic::Code::ResourceExhausted) => (), // Counted at the receiver.
                    Some(tonic::Code::DeadlineExceeded | tonic::Code::Cancelled) => {
                        Failure::PeerDeadline.increment()
                    }
                    _ if error.kind() == io::ErrorKind::TimedOut => {
                        Failure::PeerDeadline.increment()
                    }
                    _ => Failure::PeerTransport.increment(),
                }
                PeerResponse::Unavailable
            })
        };
        matches!(reply, PeerResponse::Present)
    }

    fn peer(&self, member: Member, request: &PeerRequest) -> PeerResponse {
        network::exchange(
            &self.addresses,
            member,
            Lane::Peer,
            request,
            network::BULK_TIMEOUT,
        )
        .unwrap_or(PeerResponse::Unavailable)
    }
}

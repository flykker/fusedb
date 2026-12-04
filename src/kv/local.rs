//! Run a KV tablet as a process in a trusted local BlobStorage directory.

mod router;
mod sst;

use std::cell::Cell;
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::blobstorage::local::{self as storage, Request as BlobRequest, Response};
use crate::blobstorage::{BlobKey, Member, Rejection};

use super::{Error, Journal, Mutation, Reply, Request, State, Txn};

pub use router::{Split, serve_router};
pub(crate) use sst::{BlockCache, SstOptions, SstTablet};

const TIMEOUT: Duration = Duration::from_secs(30);
const MAINTENANCE_INTERVAL: Duration = Duration::from_millis(250);
const RETRY_INTERVAL: Duration = Duration::from_secs(1);
const OVERSIZED_RETRY_INTERVAL: Duration = Duration::from_secs(10);
pub const DEFAULT_SNAPSHOT_ENTRIES: u64 = 256;
pub type ResponseBody = Result<Reply, Error>;

/// Fence the previous owner, replay the log, and listen on the instance socket.
/// The tablet ID must be reserved exclusively for this KV log.
pub fn serve(root: impl AsRef<Path>, instance: &str, tablet: u64) -> io::Result<()> {
    serve_with_snapshot_interval(root, instance, tablet, DEFAULT_SNAPSHOT_ENTRIES)
}

/// Zero disables automatic snapshots and compaction for this owner.
pub fn serve_with_snapshot_interval(
    root: impl AsRef<Path>,
    instance: &str,
    tablet: u64,
    snapshot_entries: u64,
) -> io::Result<()> {
    let root = storage::private_root(root.as_ref())?;
    serve_tablet(&root, &socket(&root, instance)?, tablet, snapshot_entries)
}

/// Serve a tablet on the stable socket used by the KV router.
pub fn serve_shard(root: impl AsRef<Path>, tablet: u64, snapshot_entries: u64) -> io::Result<()> {
    let root = storage::private_root(root.as_ref())?;
    serve_tablet(
        &root,
        &shard_socket(&root, tablet),
        tablet,
        snapshot_entries,
    )
}

fn serve_tablet(root: &Path, path: &Path, tablet: u64, snapshot_entries: u64) -> io::Result<()> {
    // Check the socket path before claiming ownership. Clients may queue while
    // we replay, but no requests are processed until recovery has completed.
    let (_lock, listener) = bind_locked(path)?;
    let mut owner = Tablet::open(root, tablet)
        .map_err(|err| io::Error::other(format!("opening KV tablet {tablet}: {err:?}")))?;
    let mut next_maintenance = Instant::now();
    let mut automatic = snapshot_entries != 0;
    loop {
        match listener.accept() {
            Ok((mut stream, _)) => {
                let _ = (|| {
                    storage::set_timeouts(&stream, TIMEOUT)?;
                    let response = owner.handle(storage::receive(&mut stream)?);
                    storage::send(&mut stream, &response)
                })();
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => (),
            Err(err) => return Err(err),
        }
        // Give queued client work a turn even when maintenance is due. A busy
        // tablet still runs at most one maintenance step between client calls.
        if automatic && owner.maintenance_due(snapshot_entries) {
            if Instant::now() >= next_maintenance {
                let delay = match owner.maintain(snapshot_entries) {
                    Ok(()) => MAINTENANCE_INTERVAL,
                    Err(Error::StaleEpoch { .. }) => {
                        automatic = false;
                        continue;
                    }
                    Err(Error::SnapshotTooLarge) => OVERSIZED_RETRY_INTERVAL,
                    Err(_) => RETRY_INTERVAL,
                };
                next_maintenance = Instant::now() + delay;
                continue;
            }
            wait_for_client(&listener, Some(next_maintenance))?;
        } else {
            wait_for_client(&listener, None)?;
        }
    }
}

pub(crate) fn bind_locked(path: &Path) -> io::Result<(File, UnixListener)> {
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path.with_extension("lock"))?;
    lock.try_lock().map_err(io::Error::from)?;
    Ok((lock, storage::bind(path)?))
}

fn shard_socket(root: &Path, tablet: u64) -> PathBuf {
    root.join(format!("ks-{tablet}.sock"))
}

pub(crate) fn wait_for_client(
    listener: &UnixListener,
    deadline: Option<Instant>,
) -> io::Result<()> {
    let timeout = deadline.map_or(-1, |deadline| {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let millis = remaining.as_nanos().div_ceil(1_000_000);
        millis.min(i32::MAX as u128) as i32
    });
    let mut fd = libc::pollfd {
        fd: listener.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: fd is a live listener descriptor and poll writes to one pollfd.
    if unsafe { libc::poll(&mut fd, 1, timeout) } < 0 {
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
    Ok(())
}

/// A transport error on a mutation may mean the reply was lost. Retry with the
/// same request ID and transaction. The instance can be a tablet or a router.
pub fn call(root: impl AsRef<Path>, instance: &str, request: &Request) -> io::Result<ResponseBody> {
    storage::exchange(&socket(root.as_ref(), instance)?, request, TIMEOUT)
}

fn socket(root: &Path, instance: &str) -> io::Result<PathBuf> {
    if instance.is_empty()
        || !instance
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid KV instance name",
        ));
    }
    Ok(root.join(format!("kv-{instance}.sock")))
}

pub(crate) struct Storage<'a> {
    root: &'a Path,
    leader: Cell<Option<Member>>,
}

struct Recovery {
    epoch: u64,
    head: u64,
    snapshot: Option<u64>,
}

impl Storage<'_> {
    pub(crate) fn new(root: &Path) -> Storage<'_> {
        Storage {
            root,
            leader: Cell::new(None),
        }
    }

    fn claim(&self, tablet: u64, expected_epoch: u64) -> Result<u64, Error> {
        let mut id = [0; 8];
        File::open("/dev/urandom")
            .and_then(|mut file| file.read_exact(&mut id))
            .map_err(|_| Error::Unavailable)?;
        match self.request(&BlobRequest::Fence {
            tablet,
            expected_epoch,
            request_id: u64::from_le_bytes(id),
        })? {
            Response::Fenced(epoch) => Ok(epoch),
            _ => Err(Error::CorruptJournal),
        }
    }

    fn request(&self, request: &BlobRequest) -> Result<Response, Error> {
        let mut remaining = Member::ALL.to_vec();
        let mut preferred = self.leader.get();
        let lost = if matches!(
            request,
            BlobRequest::Fence { .. }
                | BlobRequest::Put { .. }
                | BlobRequest::PutSnapshot { .. }
                | BlobRequest::StageSst { .. }
                | BlobRequest::PublishSst { .. }
                | BlobRequest::CompactTablet { .. }
                | BlobRequest::RetireTablet { .. }
        ) {
            Error::OutcomeUnknown
        } else {
            Error::Unavailable
        };
        while !remaining.is_empty() {
            let index = remaining
                .iter()
                .position(|&member| Some(member) == preferred)
                .unwrap_or(0);
            let member = remaining.remove(index);
            match storage::call(self.root, member, request) {
                Ok(Response::NotLeader { leader }) => preferred = leader,
                Err(_) => preferred = None,
                Ok(response) => {
                    self.leader.set(Some(member));
                    return match response {
                        Response::Unavailable => Err(lost),
                        Response::OutcomeUnknown => Err(Error::OutcomeUnknown),
                        Response::Rejected(Rejection::StaleEpoch { current }) => {
                            Err(Error::StaleEpoch { current })
                        }
                        Response::Rejected(Rejection::EpochExhausted) => Err(Error::Exhausted),
                        Response::Rejected(
                            Rejection::InvalidSnapshot
                            | Rejection::Compacted
                            | Rejection::UnknownReservation,
                        ) => Err(Error::OutcomeUnknown),
                        // A prior attempt at this journal position may have
                        // committed after our barrier. Reconcile on the next call.
                        Response::Rejected(Rejection::Conflict)
                            if matches!(
                                request,
                                BlobRequest::Put { .. } | BlobRequest::PutSnapshot { .. }
                            ) =>
                        {
                            Err(lost)
                        }
                        Response::Rejected(_) | Response::InvalidInput => {
                            Err(Error::CorruptJournal)
                        }
                        response => Ok(response),
                    };
                }
            }
        }
        self.leader.set(None);
        Err(lost)
    }

    fn recovery(&self, tablet: u64) -> Result<Recovery, Error> {
        let Response::TabletRecovery {
            epoch,
            last_key,
            snapshot_key,
        } = self.request(&BlobRequest::TabletRecovery { tablet })?
        else {
            return Err(Error::CorruptJournal);
        };
        let head = last_key.unwrap_or(0);
        if last_key == Some(0) || snapshot_key.is_some_and(|key| key == 0 || key > head) {
            return Err(Error::CorruptJournal);
        }
        Ok(Recovery {
            epoch,
            head,
            snapshot: snapshot_key,
        })
    }

    pub(crate) fn retire_tablet(&self, tablet: u64) -> Result<(), Error> {
        match self.request(&BlobRequest::RetireTablet { tablet })? {
            Response::TabletRetired => Ok(()),
            _ => Err(Error::CorruptJournal),
        }
    }
}

pub(crate) struct Tablet<'a> {
    tablet: u64,
    epoch: u64,
    storage: Storage<'a>,
    state: State,
    snapshot_key: Option<u64>,
    compacted_before: u64,
    reconcile: bool,
}

impl<'a> Tablet<'a> {
    pub(crate) fn open(root: &'a Path, tablet: u64) -> Result<Self, Error> {
        let storage = Storage::new(root);
        let expected_epoch = storage.recovery(tablet)?.epoch;
        let epoch = storage.claim(tablet, expected_epoch)?;
        let mut owner = Self {
            tablet,
            epoch,
            storage,
            state: State::default(),
            snapshot_key: None,
            compacted_before: 0,
            reconcile: false,
        };
        let recovery = owner.recovery()?;
        owner.sync(&recovery)?;
        Ok(owner)
    }

    fn recovery(&self) -> Result<Recovery, Error> {
        let recovery = self.storage.recovery(self.tablet)?;
        if recovery.epoch != self.epoch {
            return Err(Error::StaleEpoch {
                current: recovery.epoch,
            });
        }
        if self.state.last_key > recovery.head {
            return Err(Error::CorruptJournal);
        }
        Ok(recovery)
    }

    fn fetch(&self, key: u64) -> Result<Vec<u8>, Error> {
        let reply = self.storage.request(&BlobRequest::Get {
            key: BlobKey {
                tablet: self.tablet,
                key,
            },
        });
        if let Ok(Response::Data(Some(bytes))) = reply {
            return Ok(bytes);
        }
        // A replacement owner can compact our observed prefix after fencing us.
        self.recovery()?;
        match reply {
            Err(error) => Err(error),
            _ => Err(Error::CorruptJournal),
        }
    }

    fn sync(&mut self, recovery: &Recovery) -> Result<(), Error> {
        if let Some(snapshot) = recovery.snapshot.filter(|&key| key > self.state.last_key) {
            let bytes = self.fetch(snapshot)?;
            self.state = State::restore(self.tablet, snapshot, &bytes)?;
        }
        while self.state.last_key < recovery.head {
            let sequence = self.state.last_key + 1;
            let bytes = self.fetch(sequence)?;
            self.state.replay(sequence, &bytes)?;
        }
        self.snapshot_key = recovery.snapshot;
        self.reconcile = false;
        Ok(())
    }

    fn uncompacted_snapshot(&self) -> Option<u64> {
        self.snapshot_key.filter(|&key| key > self.compacted_before)
    }

    fn snapshot_due(&self, entries: u64) -> bool {
        self.state.last_key - self.snapshot_key.unwrap_or(0) >= entries
    }

    pub(crate) fn maintenance_due(&self, entries: u64) -> bool {
        self.reconcile || self.uncompacted_snapshot().is_some() || self.snapshot_due(entries)
    }

    pub(crate) fn maintain(&mut self, entries: u64) -> Result<(), Error> {
        let recovery = self.recovery()?;
        self.sync(&recovery)?;
        if let Some(key) = self.uncompacted_snapshot() {
            self.compact(key)?;
        } else if self.snapshot_due(entries) {
            self.snapshot()?;
        }
        Ok(())
    }

    pub(crate) fn handle(&mut self, request: Request) -> ResponseBody {
        let recovery = self.refresh()?;
        match request {
            Request::Get { key } => self.state.get(&key),
            Request::Range {
                prefix,
                after,
                limit,
            } => self.state.range(&prefix, after.as_deref(), limit),
            Request::Put {
                request_id,
                key,
                value,
            } => self.commit(
                request_id,
                Txn {
                    success: vec![Mutation::Put { key, value }],
                    ..Txn::default()
                },
            ),
            Request::Delete { request_id, key } => self.commit(
                request_id,
                Txn {
                    success: vec![Mutation::Delete { key }],
                    ..Txn::default()
                },
            ),
            Request::Txn { request_id, txn } => self.commit(request_id, txn),
            Request::Snapshot => self.snapshot(),
            Request::Compact => self.compact(recovery.snapshot.ok_or(Error::SnapshotRequired)?),
            Request::Scan {
                start,
                exclusive,
                end,
                limit,
            } => self.state.scan(&start, exclusive, end.as_deref(), limit),
            Request::SnapshotShard { .. } | Request::CompactShard { .. } => {
                Err(Error::InvalidInput)
            }
        }
    }

    fn refresh(&mut self) -> Result<Recovery, Error> {
        let recovery = self.recovery()?;
        self.sync(&recovery)?;
        Ok(recovery)
    }

    pub(crate) fn read_barrier(&mut self) -> Result<(), Error> {
        self.refresh().map(|_| ())
    }

    pub(crate) fn timed_read_barrier(&mut self) -> Result<std::time::Duration, Error> {
        let started = std::time::Instant::now();
        let recovery = self.recovery()?;
        let read_index = started.elapsed();
        self.sync(&recovery)?;
        Ok(read_index)
    }

    /// Read from the state observed by the last successful barrier or commit.
    pub(crate) fn get_current(&self, key: &[u8]) -> Result<Option<super::Entry>, Error> {
        match self.state.get(key)? {
            Reply::Get { entry, .. } => Ok(entry),
            _ => unreachable!("state get returned a different reply"),
        }
    }

    pub(crate) fn first_current(&self, prefix: &[u8]) -> Result<Option<super::Entry>, Error> {
        match self.state.range(prefix, None, 1)? {
            Reply::Range { entries, .. } => Ok(entries.into_iter().next()),
            _ => unreachable!("state range returned a different reply"),
        }
    }

    /// The caller keeps its own durable operation ID in the transaction's keys.
    pub(crate) fn internal_txn(&mut self, txn: Txn) -> ResponseBody {
        self.refresh()?;
        let mut id = u64::MAX - self.state.last_key;
        while self.state.requests.contains_key(&id) {
            id = id.checked_sub(1).ok_or(Error::Exhausted)?;
        }
        self.commit(id, txn)
    }

    fn compact(&mut self, snapshot_key: u64) -> ResponseBody {
        match self.storage.request(&BlobRequest::CompactTablet {
            tablet: self.tablet,
            epoch: self.epoch,
            snapshot_key,
        })? {
            Response::Compacted { before } => {
                self.compacted_before = before;
                Ok(Reply::Compacted { before })
            }
            _ => Err(Error::OutcomeUnknown),
        }
    }

    fn snapshot(&mut self) -> ResponseBody {
        let sequence = self.state.last_key.checked_add(1).ok_or(Error::Exhausted)?;
        let key = BlobKey {
            tablet: self.tablet,
            key: sequence,
        };
        let bytes = self.state.checkpoint(self.tablet)?;
        self.reconcile = true;
        match self.storage.request(&BlobRequest::PutSnapshot {
            key,
            epoch: self.epoch,
            bytes,
        })? {
            Response::Stored(_) => {
                self.state.last_key = sequence;
                self.snapshot_key = Some(sequence);
                self.reconcile = false;
                Ok(Reply::Snapshot {
                    key: sequence,
                    revision: self.state.revision,
                })
            }
            _ => Err(Error::OutcomeUnknown),
        }
    }

    fn commit(&mut self, request_id: u64, txn: Txn) -> ResponseBody {
        txn.validate()?;
        let fingerprint = txn.fingerprint()?;
        if let Some(&(original, result)) = self.state.requests.get(&request_id) {
            return if original == fingerprint {
                Ok(Reply::Txn(result))
            } else {
                Err(Error::RequestConflict)
            };
        }

        let sequence = self.state.last_key.checked_add(1).ok_or(Error::Exhausted)?;
        let key = BlobKey {
            tablet: self.tablet,
            key: sequence,
        };
        let result = self.state.evaluate(&txn)?;
        let journal = Journal::V1 {
            request_id,
            txn,
            result,
        };
        let bytes = postcard::to_allocvec(&journal).map_err(|_| Error::InvalidInput)?;
        self.reconcile = true;
        match self.storage.request(&BlobRequest::Put {
            key,
            epoch: self.epoch,
            bytes,
        })? {
            Response::Stored(_) => {
                let Journal::V1 { txn, .. } = journal;
                self.state
                    .apply(sequence, request_id, fingerprint, txn, result);
                self.reconcile = false;
                Ok(Reply::Txn(result))
            }
            _ => Err(Error::OutcomeUnknown),
        }
    }
}

//! Local KV owners and their optional diagnostic endpoints.

mod disk;
mod router;
mod sst;

use std::cell::Cell;
use std::fs::File;
use std::io::{self, Read};
use std::net::TcpListener;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::blobstorage::local::{self as storage, Request as BlobRequest, Response};
use crate::blobstorage::{BlobKey, JournalAppend, Member, Rejection, SST_BIT, SstCheckpoint};
use crate::local_rpc;

use super::{Error, Journal, LeaseCommand, Mutation, Reply, Request, State, Txn};

pub(crate) use disk::{CheckpointJob, PreparedCheckpoint};
pub(crate) use router::Routes;
pub use router::{Split, serve_router};
pub(crate) use sst::{BlockCache, SstOptions, SstTablet};

pub(crate) const MAINTENANCE_INTERVAL: Duration = Duration::from_millis(250);
pub(crate) const LEASE_POLL_INTERVAL: Duration = Duration::from_millis(50);
pub(crate) const RETRY_INTERVAL: Duration = Duration::from_secs(1);
pub(crate) const OVERSIZED_RETRY_INTERVAL: Duration = Duration::from_secs(10);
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
    serve_tablet(&root, &endpoint(&root, instance)?, tablet, snapshot_entries)
}

/// Serve a tablet on the stable socket used by the KV router.
pub fn serve_shard(root: impl AsRef<Path>, tablet: u64, snapshot_entries: u64) -> io::Result<()> {
    let root = storage::private_root(root.as_ref())?;
    serve_tablet(
        &root,
        &shard_endpoint(&root, tablet),
        tablet,
        snapshot_entries,
    )
}

fn serve_tablet(root: &Path, path: &Path, tablet: u64, snapshot_entries: u64) -> io::Result<()> {
    // Check the socket path before claiming ownership. Clients may queue while
    // we replay, but no requests are processed until recovery has completed.
    let listener = local_rpc::Listener::bind(path)?;
    // The diagnostic owner also opens legacy DataShard logs for SST migration.
    // Keep those reserved IDs on the legacy snapshot format.
    let mut owner = Tablet::open_mode(
        storage::Client::connect(root)?,
        tablet,
        tablet < crate::datashard::CATALOG,
    )
    .map_err(|err| io::Error::other(format!("opening KV tablet {tablet}: {err:?}")))?;
    let mut next_maintenance = Instant::now();
    let mut automatic = snapshot_entries != 0;
    let mut next_expiration = Instant::now();
    let mut expire = true;
    loop {
        match listener.socket.accept() {
            Ok((mut stream, _)) => {
                let _ = (|| {
                    local_rpc::configure(&stream)?;
                    let response = owner.handle(local_rpc::receive(&mut stream)?);
                    local_rpc::send(&mut stream, &response)
                })();
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => (),
            Err(err) => return Err(err),
        }
        if expire && owner.leases_need_attention() && Instant::now() >= next_expiration {
            next_expiration = Instant::now()
                + match owner.maintain_leases() {
                    Ok(()) => LEASE_POLL_INTERVAL,
                    Err(Error::StaleEpoch { .. }) => {
                        expire = false;
                        automatic = false;
                        continue;
                    }
                    Err(_) => RETRY_INTERVAL,
                };
        }
        let lease_wake = (expire && owner.leases_need_attention()).then_some(next_expiration);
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
            wait_for_client(
                &listener.socket,
                Some(lease_wake.map_or(next_maintenance, |lease| lease.min(next_maintenance))),
            )?;
        } else {
            wait_for_client(&listener.socket, lease_wake)?;
        }
    }
}

fn shard_endpoint(root: &Path, tablet: u64) -> PathBuf {
    root.join(format!("ks-{tablet}.addr"))
}

pub(crate) fn wait_for_client(listener: &TcpListener, deadline: Option<Instant>) -> io::Result<()> {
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
    local_rpc::exchange(&endpoint(root.as_ref(), instance)?, request)
}

fn endpoint(root: &Path, instance: &str) -> io::Result<PathBuf> {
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
    Ok(root.join(format!("kv-{instance}.addr")))
}

#[derive(Clone)]
pub(crate) struct Storage {
    pub(crate) client: storage::Client,
    leader: Cell<Option<Member>>,
}

struct Recovery {
    epoch: u64,
    head: u64,
    snapshot: Option<u64>,
    checkpoint: Option<SstCheckpoint>,
}

impl Storage {
    pub(crate) fn new(client: storage::Client) -> Storage {
        Storage {
            leader: Cell::new(client.local_member()),
            client,
        }
    }

    fn claim(&self, tablet: u64, expected_epoch: u64) -> Result<u64, Error> {
        let mut id = [0; 8];
        File::open("/dev/urandom")
            .and_then(|mut file| file.read_exact(&mut id))
            .map_err(|_| Error::Unavailable)?;
        self.fence(tablet, expected_epoch, u64::from_le_bytes(id))
    }

    fn fence(&self, tablet: u64, expected_epoch: u64, request_id: u64) -> Result<u64, Error> {
        match self.request(&BlobRequest::Fence {
            tablet,
            expected_epoch,
            request_id,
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
                | BlobRequest::PublishAppends(_)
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
            match self.client.request(member, request) {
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
                            | Rejection::UnknownReservation
                            | Rejection::PhysicalIdRetired,
                        ) => Err(Error::OutcomeUnknown),
                        // A prior attempt at this journal position may have
                        // committed after our barrier. Reconcile on the next call.
                        Response::Rejected(Rejection::Conflict)
                            if matches!(
                                request,
                                BlobRequest::Put { .. }
                                    | BlobRequest::PutSnapshot { .. }
                                    | BlobRequest::PublishAppends(_)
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
        let Response::SstRecovery {
            epoch,
            last_key,
            snapshot_key,
            checkpoint,
            ..
        } = self.request(&BlobRequest::RecoverSst { tablet })?
        else {
            return Err(Error::CorruptJournal);
        };
        let head = last_key.unwrap_or(0);
        if last_key == Some(0)
            || snapshot_key.is_some_and(|key| key == 0 || key > head)
            || checkpoint.is_some_and(|c| {
                c.manifest < SST_BIT || c.through == 0 || c.through > head || snapshot_key.is_some()
            })
        {
            return Err(Error::CorruptJournal);
        }
        Ok(Recovery {
            epoch,
            head,
            snapshot: snapshot_key,
            checkpoint,
        })
    }

    fn check_owner(&self, tablet: u64, epoch: u64) -> Result<Recovery, Error> {
        let recovery = self.recovery(tablet)?;
        if recovery.epoch != epoch {
            return Err(Error::StaleEpoch {
                current: recovery.epoch,
            });
        }
        Ok(recovery)
    }

    pub(crate) fn retire_tablet(&self, tablet: u64) -> Result<(), Error> {
        match self.request(&BlobRequest::RetireTablet { tablet })? {
            Response::TabletRetired => Ok(()),
            _ => Err(Error::CorruptJournal),
        }
    }

    fn publish_appends(&self, appends: Vec<JournalAppend>) -> Result<(), Error> {
        match self.request(&BlobRequest::PublishAppends(appends))? {
            Response::AppendsPublished => Ok(()),
            _ => Err(Error::CorruptJournal),
        }
    }
}

pub(crate) struct Tablet {
    tablet: u64,
    epoch: u64,
    storage: Storage,
    state: State,
    snapshot_key: Option<u64>,
    compacted_before: u64,
    reconcile: bool,
    kv: bool,
    disk: Option<disk::Disk>,
}

impl Tablet {
    pub(crate) fn open(client: storage::Client, tablet: u64) -> Result<Self, Error> {
        Self::open_mode(client, tablet, false)
    }

    pub(crate) fn open_kv(client: storage::Client, tablet: u64) -> Result<Self, Error> {
        Self::open_storage(client, tablet, true, true)
    }

    fn open_mode(client: storage::Client, tablet: u64, kv: bool) -> Result<Self, Error> {
        Self::open_storage(client, tablet, kv, false)
    }

    fn open_storage(
        client: storage::Client,
        tablet: u64,
        kv: bool,
        disk: bool,
    ) -> Result<Self, Error> {
        let storage = Storage::new(client);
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
            kv,
            disk: disk.then(disk::Disk::default),
        };
        if kv {
            owner.state.enable_history();
            owner.state.journal_values = disk;
        }
        let recovery = owner.recovery()?;
        owner.sync(&recovery)?;
        Ok(owner)
    }

    fn recovery(&self) -> Result<Recovery, Error> {
        let recovery = self.storage.check_owner(self.tablet, self.epoch)?;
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
        if let Some(checkpoint) = recovery.checkpoint {
            if !self.kv {
                return Err(Error::CorruptJournal);
            }
            if self.disk.as_ref().and_then(|disk| disk.checkpoint) != Some(checkpoint) {
                let (state, disk) = disk::restore(self, checkpoint)?;
                self.state = state;
                self.disk = Some(disk);
            }
        }
        if let Some(snapshot) = recovery.snapshot.filter(|&key| key > self.state.last_key) {
            let bytes = self.fetch(snapshot)?;
            self.state = State::restore(self.tablet, snapshot, &bytes)?;
            if self.kv {
                self.state.enable_history();
                self.state.journal_values = self.disk.is_some();
            }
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
        let covered = self
            .disk
            .as_ref()
            .and_then(|disk| disk.checkpoint)
            .map(|c| c.through)
            .or(self.snapshot_key)
            .unwrap_or(0);
        self.state.last_key - covered >= entries
            || self
                .disk
                .as_ref()
                .is_some_and(|disk| disk.checkpoint.is_none() && self.snapshot_key.is_some())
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

    pub(crate) fn checkpoint_job(&mut self, entries: u64) -> Result<Option<CheckpointJob>, Error> {
        self.refresh()?;
        if let Some(key) = self.uncompacted_snapshot() {
            self.compact(key)?;
        } else if self.snapshot_due(entries) && self.state.last_key != 0 {
            return Ok(Some(CheckpointJob::capture(self)));
        }
        Ok(None)
    }

    pub(crate) fn publish_checkpoint(&mut self, checkpoint: PreparedCheckpoint) -> ResponseBody {
        disk::publish(self, checkpoint)
    }

    pub(crate) fn handle(&mut self, request: Request) -> ResponseBody {
        let recovery = self.refresh()?;
        let mut reader = disk::Reader::new(self);
        let read = |payload: &super::Payload| reader.read(payload);
        match request {
            Request::Get { key } => self.state.get(&key, read),
            Request::Range {
                prefix,
                after,
                limit,
            } => self.state.range(&prefix, after.as_deref(), limit, read),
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
            Request::GetAt { key, revision } => self.state.get_at(&key, revision, read),
            Request::RangeAt {
                prefix,
                after,
                limit,
                revision,
            } => self
                .state
                .range_at(&prefix, after.as_deref(), limit, revision, read),
            Request::WatchPage {
                prefix,
                after_revision,
            } => self.state.watch_page(&prefix, after_revision, read),
            Request::Lease {
                route_key,
                request_id,
                command,
            } => {
                if !super::valid_key(&route_key)
                    || matches!(&command, LeaseCommand::Put { key, .. } if *key != route_key)
                {
                    return Err(Error::InvalidInput);
                }
                self.commit_lease(Some(request_id), command, unix_ms()?)
            }
            Request::Snapshot => self.snapshot(),
            Request::Compact => match recovery.checkpoint {
                Some(c) => Ok(Reply::Compacted {
                    before: c.through + 1,
                }),
                None => self.compact(recovery.snapshot.ok_or(Error::SnapshotRequired)?),
            },
            Request::Scan {
                start,
                exclusive,
                end,
                limit,
            } => self
                .state
                .scan(&start, exclusive, end.as_deref(), limit, read),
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

    pub(crate) fn fence_uncertain_append(
        &mut self,
        epoch: u64,
        request_id: u64,
    ) -> Result<(), Error> {
        self.epoch = self.storage.fence(self.tablet, epoch, request_id)?;
        self.read_barrier()
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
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
        match self.state.get(key, super::Payload::inline)? {
            Reply::Get { entry, .. } => Ok(entry),
            _ => unreachable!("state get returned a different reply"),
        }
    }

    pub(crate) fn first_current(&self, prefix: &[u8]) -> Result<Option<super::Entry>, Error> {
        match self.state.range(prefix, None, 1, super::Payload::inline)? {
            Reply::Range { entries, .. } => Ok(entries.into_iter().next()),
            _ => unreachable!("state range returned a different reply"),
        }
    }

    /// The caller keeps its own durable operation ID in the transaction's keys.
    pub(crate) fn internal_txn(&mut self, txn: Txn) -> ResponseBody {
        self.refresh()?;
        self.commit(self.internal_id()?, txn)
    }

    fn internal_id(&self) -> Result<u64, Error> {
        let mut id = u64::MAX - self.state.last_key;
        while self.state.requests.contains_key(&id) || self.state.leases.requests.contains_key(&id)
        {
            id = id.checked_sub(1).ok_or(Error::Exhausted)?;
        }
        Ok(id)
    }

    pub(crate) fn commit_appends(
        &mut self,
        txn: Txn,
        mut appends: Vec<JournalAppend>,
    ) -> Result<(), Error> {
        // The caller already holds the catalog lock and performed a read
        // barrier. PublishAppends checks that every encoded position is next.
        let id = self.internal_id()?;
        txn.validate()?;
        let fingerprint = txn.fingerprint()?;
        let result = self.state.evaluate(&txn)?;
        let sequence = self.state.last_key.checked_add(1).ok_or(Error::Exhausted)?;
        let journal = Journal::V1 {
            request_id: id,
            txn,
            result,
        };
        appends.push(JournalAppend {
            key: BlobKey {
                tablet: self.tablet,
                key: sequence,
            },
            epoch: self.epoch,
            bytes: postcard::to_allocvec(&journal).map_err(|_| Error::InvalidInput)?,
        });
        self.reconcile = true;
        self.storage.publish_appends(appends)?;
        let Journal::V1 { txn, .. } = journal else {
            unreachable!("catalog writes use the transaction journal format");
        };
        self.state.apply(sequence, id, fingerprint, txn, result);
        self.reconcile = false;
        Ok(())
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
        if let Some(disk) = &self.disk {
            if self.state.last_key == 0 {
                return Err(Error::SnapshotRequired);
            }
            if let Some(checkpoint) = disk.checkpoint.filter(|c| c.through == self.state.last_key) {
                return Ok(Reply::Snapshot {
                    key: checkpoint.manifest,
                    revision: self.state.revision,
                });
            }
            let prepared = CheckpointJob::capture(self).prepare(&AtomicBool::new(false))?;
            return self.publish_checkpoint(prepared);
        }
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
        if self.state.leases.requests.contains_key(&request_id) {
            return Err(Error::RequestConflict);
        }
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
                let Journal::V1 { txn, .. } = journal else {
                    unreachable!("ordinary writes use the transaction journal format");
                };
                self.state
                    .apply(sequence, request_id, fingerprint, txn, result);
                self.reconcile = false;
                Ok(Reply::Txn(result))
            }
            _ => Err(Error::OutcomeUnknown),
        }
    }

    pub(crate) fn leases_need_attention(&self) -> bool {
        self.kv && (self.reconcile || self.state.leases.next().is_some())
    }

    pub(crate) fn maintain_leases(&mut self) -> Result<(), Error> {
        let now = unix_ms()?;
        if self.reconcile
            || self
                .state
                .leases
                .next()
                .is_some_and(|(deadline, _)| deadline <= now)
        {
            self.refresh()?;
            if let Some((deadline, lease_id)) = self.state.leases.next()
                && deadline <= now
            {
                self.commit_lease(None, LeaseCommand::Expire { lease_id }, now)?;
            }
        }
        Ok(())
    }

    fn commit_lease(
        &mut self,
        id: Option<u64>,
        command: LeaseCommand,
        now_ms: u64,
    ) -> ResponseBody {
        let request = if let Some(id) = id {
            if self.state.requests.contains_key(&id) {
                return Err(Error::RequestConflict);
            }
            let fingerprint = command.fingerprint()?;
            if let Some(&(original, result)) = self.state.leases.requests.get(&id) {
                return if original == fingerprint {
                    Ok(Reply::Lease(result))
                } else {
                    Err(Error::RequestConflict)
                };
            }
            Some((id, fingerprint))
        } else {
            None
        };
        let result = self.state.evaluate_lease(id, now_ms, &command)?;
        let sequence = self.state.last_key.checked_add(1).ok_or(Error::Exhausted)?;
        let journal = Journal::Lease {
            request_id: id,
            now_ms,
            command,
        };
        let bytes = postcard::to_allocvec(&journal).map_err(|_| Error::InvalidInput)?;
        self.reconcile = true;
        match self.storage.request(&BlobRequest::Put {
            key: BlobKey {
                tablet: self.tablet,
                key: sequence,
            },
            epoch: self.epoch,
            bytes,
        })? {
            Response::Stored(_) => {
                let Journal::Lease { command, .. } = journal else {
                    unreachable!("lease writes use the lease journal format");
                };
                self.state.apply_lease(sequence, request, command, result);
                self.reconcile = false;
                Ok(Reply::Lease(result))
            }
            _ => Err(Error::OutcomeUnknown),
        }
    }
}

fn unix_ms() -> Result<u64, Error> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Unavailable)?;
    elapsed.as_millis().try_into().map_err(|_| Error::Exhausted)
}

use std::io;
use std::path::Path;
use std::time::Instant;

use protobuf::Message as _;
use raft::prelude::{ConfState, Entry, EntryType, HardState, Message, Snapshot};
use raft::storage::MemStorage;
use raft::{
    Config, GetEntriesContext, ProgressState, RaftState, RawNode, ReadState, SnapshotStatus,
    StateRole, Storage, StorageError,
};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

use super::{Command, Member, Metadata, Reply, SEQUENCE_BITS, SEQUENCE_MAX, local::metrics::Timer};
use crate::{VDisk, invalid_data};

const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_log_v1");
const STATE: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_state_v1");
const HARD_STATE: u64 = 0;
const MEMBER_ID: u64 = 1;
const ALLOCATED_THROUGH: u64 = 2;
const SNAPSHOT: u64 = 3;
const ID_BATCH_SIZE: u64 = 1024;
const SNAPSHOT_INTERVAL: u64 = 1024;
const SNAPSHOT_VERSION: u8 = 5;
// Leave room for the protobuf and local RPC envelopes in one frame.
const MAX_SNAPSHOT_DATA: usize = crate::DEFAULT_SEGMENT_BYTES as usize;

pub(super) struct RaftStorage {
    log: MemStorage,
    checkpoint: Snapshot,
}

impl RaftStorage {
    fn new() -> Self {
        Self {
            log: MemStorage::new_with_conf_state(fixed_conf()),
            checkpoint: Snapshot::default(),
        }
    }

    fn install(&mut self, snapshot: Snapshot) -> raft::Result<()> {
        // MemStorage keeps the boundary index and term but discards snapshot data.
        let mut boundary = Snapshot::default();
        boundary.set_metadata(snapshot.get_metadata().clone());
        self.log.wl().apply_snapshot(boundary)?;
        self.checkpoint = snapshot;
        Ok(())
    }
}

impl Storage for RaftStorage {
    fn initial_state(&self) -> raft::Result<RaftState> {
        self.log.initial_state()
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        self.log.entries(low, high, max_size, context)
    }

    fn term(&self, index: u64) -> raft::Result<u64> {
        self.log.term(index)
    }

    fn first_index(&self) -> raft::Result<u64> {
        self.log.first_index()
    }

    fn last_index(&self) -> raft::Result<u64> {
        self.log.last_index()
    }

    fn snapshot(&self, request_index: u64, _to: u64) -> raft::Result<Snapshot> {
        if self.checkpoint.is_empty() || self.checkpoint.get_metadata().index < request_index {
            return Err(raft::Error::Store(
                StorageError::SnapshotTemporarilyUnavailable,
            ));
        }
        Ok(self.checkpoint.clone())
    }
}

fn fixed_conf() -> ConfState {
    (Member::ALL.map(Member::raft_id).to_vec(), vec![]).into()
}

pub(super) struct Node<D = VDisk> {
    pub raft: RawNode<RaftStorage>,
    pub metadata: Metadata,
    pub disk: D,
    applied: u64,
    last_checkpoint_attempt: u64,
    incoming_snapshot: Option<(Snapshot, Metadata)>,
    journal: Database,
    next_sequence: u64,
    allocated_through: u64,
}

#[derive(Default)]
pub(super) struct Output {
    pub messages: Vec<Message>,
    pub applied: Vec<(u64, u64, Reply)>,
    pub reads: Vec<ReadState>,
}

impl Node<VDisk> {
    pub fn open(path: &Path, member: Member, create: bool) -> io::Result<Self> {
        Self::open_inner(path, member, create, false, VDisk::open(path)?)
    }
}

impl Node<()> {
    pub fn open_local(path: &Path, member: Member) -> io::Result<(Self, VDisk)> {
        let disk = VDisk::open(path)?;
        Ok((Self::open_inner(path, member, false, true, ())?, disk))
    }
}

impl<D> Node<D> {
    fn open_inner(
        path: &Path,
        member: Member,
        create: bool,
        automatic: bool,
        disk: D,
    ) -> io::Result<Self> {
        let journal_path = path.join("raft.redb");
        let journal = if create {
            let journal = Database::create(&journal_path).map_err(other)?;
            let tx = journal.begin_write().map_err(other)?;
            tx.open_table(LOG).map_err(other)?;
            {
                let mut state = tx.open_table(STATE).map_err(other)?;
                state
                    .insert(MEMBER_ID, &member.raft_id().to_le_bytes()[..])
                    .map_err(other)?;
            }
            tx.commit().map_err(other)?;
            std::fs::File::open(path)?.sync_all()?;
            journal
        } else {
            Database::open(&journal_path).map_err(other)?
        };
        let mut store = RaftStorage::new();
        let mut metadata = Metadata::default();
        let (applied, allocated_through);
        {
            let tx = journal.begin_read().map_err(other)?;
            let state = tx.open_table(STATE).map_err(other)?;
            if !state
                .get(MEMBER_ID)
                .map_err(other)?
                .is_some_and(|id| id.value() == member.raft_id().to_le_bytes())
            {
                return Err(invalid_data("Raft journal belongs to a different member"));
            }
            let hard_state = match state.get(HARD_STATE).map_err(other)? {
                Some(value) => HardState::parse_from_bytes(value.value()).map_err(other)?,
                None => HardState::default(),
            };
            allocated_through = match state.get(ALLOCATED_THROUGH).map_err(other)? {
                Some(value) => {
                    let bytes = value
                        .value()
                        .try_into()
                        .map_err(|_| invalid_data("invalid blob ID watermark"))?;
                    let limit = u64::from_le_bytes(bytes);
                    if limit > SEQUENCE_MAX {
                        return Err(invalid_data("blob ID watermark exceeds sequence space"));
                    }
                    limit
                }
                None => 0,
            };
            applied = hard_state.commit;
            let mut last_index = 0_u64;
            if let Some(value) = state.get(SNAPSHOT).map_err(other)? {
                let snapshot = Snapshot::parse_from_bytes(value.value()).map_err(other)?;
                last_index = snapshot.get_metadata().index;
                if last_index > applied || snapshot.get_metadata().term > hard_state.term {
                    return Err(invalid_data("Raft snapshot is ahead of hard state"));
                }
                metadata = decode_snapshot(&snapshot)?;
                store.install(snapshot).map_err(other)?;
            }
            let mut memory = store.log.wl();
            let log = tx.open_table(LOG).map_err(other)?;
            for row in log.iter().map_err(other)? {
                let (index, bytes) = row.map_err(other)?;
                let entry = Entry::parse_from_bytes(bytes.value()).map_err(other)?;
                if index.value() != entry.index || last_index.checked_add(1) != Some(entry.index) {
                    return Err(invalid_data("Raft log is not contiguous"));
                }
                if entry.index <= applied {
                    apply_entry(&mut metadata, &entry)?;
                }
                last_index = entry.index;
                memory.append(&[entry]).map_err(other)?;
            }
            if applied > last_index {
                return Err(invalid_data("Raft commit index is past the end of the log"));
            }
            memory.set_hardstate(hard_state);
        }
        let config = Config {
            id: member.raft_id(),
            applied,
            // Let followers persist multiple metadata entries in one Ready.
            max_size_per_msg: 256 * 1024,
            check_quorum: automatic,
            pre_vote: automatic,
            // Reads require a quorum via Raft's default Safe read-index mode.
            ..Config::default()
        };
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let last_checkpoint_attempt = store.checkpoint.get_metadata().index;
        let raft = RawNode::new(&config, store, &logger).map_err(other)?;
        Ok(Self {
            raft,
            metadata,
            disk,
            applied,
            last_checkpoint_attempt,
            incoming_snapshot: None,
            journal,
            // A crash can leave unpublished data at any ID in the last batch.
            next_sequence: allocated_through + 1,
            allocated_through,
        })
    }

    pub fn allocate_blob_id(&mut self) -> io::Result<u64> {
        if self.next_sequence > self.allocated_through {
            if self.allocated_through == SEQUENCE_MAX {
                return Err(io::Error::other("blob ID sequence exhausted"));
            }
            let limit = (self.allocated_through + ID_BATCH_SIZE).min(SEQUENCE_MAX);
            let tx = self.journal.begin_write().map_err(other)?;
            tx.open_table(STATE)
                .map_err(other)?
                .insert(ALLOCATED_THROUGH, &limit.to_le_bytes()[..])
                .map_err(other)?;
            tx.commit().map_err(other)?;
            self.allocated_through = limit;
        }
        let id = (self.raft.raft.id << SEQUENCE_BITS) | self.next_sequence;
        self.next_sequence += 1;
        Ok(id)
    }

    pub fn step_snapshot(&mut self, message: Message, metadata: Metadata) {
        let snapshot = message.get_snapshot().clone();
        if self.raft.step(message).is_ok()
            && self.raft.raft.raft_log.unstable_snapshot().as_ref() == Some(&snapshot)
        {
            self.incoming_snapshot = Some((snapshot, metadata));
        }
    }

    pub fn ready(&mut self) -> io::Result<Output> {
        let mut ready = self.raft.ready();
        let snapshot = (!ready.snapshot().is_empty()).then(|| ready.snapshot().clone());
        let installed = match (snapshot.as_ref(), self.incoming_snapshot.take()) {
            (Some(snapshot), Some((validated, metadata))) if snapshot == &validated => {
                Some(metadata)
            }
            (snapshot, _) => snapshot.map(decode_snapshot).transpose()?,
        };
        self.persist(snapshot, ready.entries(), ready.hs())?;
        if let Some(metadata) = installed {
            self.applied = self.checkpoint_index();
            self.last_checkpoint_attempt = self.applied;
            self.metadata = metadata;
        }

        let mut out = Output::default();
        self.apply(ready.take_committed_entries(), &mut out)?;
        out.messages = ready.take_messages();
        out.messages.extend(ready.take_persisted_messages());
        out.reads = ready.take_read_states();

        let mut light = self.raft.advance(ready);
        if let Some(commit) = light.commit_index() {
            let mut state = self.raft.store().initial_state().map_err(other)?.hard_state;
            state.commit = commit;
            self.persist(None, &[], Some(&state))?;
        }
        self.apply(light.take_committed_entries(), &mut out)?;
        out.messages.extend(light.take_messages());
        self.raft.advance_apply();
        Ok(out)
    }

    pub fn applied(&self) -> u64 {
        self.applied
    }

    pub fn checkpoint_index(&self) -> u64 {
        self.raft.store().checkpoint.get_metadata().index
    }

    pub fn report_snapshot(&mut self, to: u64, term: u64, index: u64, delivered: bool) {
        let raft = &self.raft.raft;
        if raft.state == StateRole::Leader
            && raft.term == term
            && raft.prs().get(to).is_some_and(|progress| {
                progress.state == ProgressState::Snapshot && progress.pending_snapshot == index
            })
        {
            // Delivery only resumes probing. Replication progress still needs
            // the follower's append response after durable installation.
            let status = if delivered {
                SnapshotStatus::Finish
            } else {
                SnapshotStatus::Failure
            };
            self.raft.report_snapshot(to, status);
        }
    }

    pub fn maybe_checkpoint(&mut self) -> io::Result<()> {
        if self.applied - self.last_checkpoint_attempt >= SNAPSHOT_INTERVAL {
            self.checkpoint()?;
        }
        Ok(())
    }

    /// Returns None if the metadata exceeds the supported snapshot size.
    pub fn checkpoint(&mut self) -> io::Result<Option<u64>> {
        let index = self.applied;
        if index == self.checkpoint_index() {
            return Ok(Some(index));
        }
        let started = Instant::now();
        self.last_checkpoint_attempt = index;
        let mut data = vec![SNAPSHOT_VERSION];
        data.extend(postcard::to_allocvec(&self.metadata).map_err(other)?);
        Timer::RaftCheckpointEncode.record(started);
        if data.len() > MAX_SNAPSHOT_DATA {
            Timer::RaftCheckpoint.record(started);
            return Ok(None);
        }
        let store = self.raft.store();
        let mut snapshot = Snapshot::default();
        snapshot.set_data(data.into());
        let boundary = snapshot.mut_metadata();
        boundary.index = index;
        boundary.term = store.term(index).map_err(other)?;
        boundary.set_conf_state(fixed_conf());

        let hard_state = store.initial_state().map_err(other)?.hard_state;
        let last = store.last_index().map_err(other)?;
        let suffix = if last > index {
            store
                .entries(index + 1, last + 1, None, GetEntriesContext::empty(false))
                .map_err(other)?
        } else {
            Vec::new()
        };
        let persist = Instant::now();
        let tx = self.journal.begin_write().map_err(other)?;
        write_snapshot(&tx, &snapshot)?;
        tx.open_table(LOG)
            .map_err(other)?
            .retain_in(..=index, |_, _| false)
            .map_err(other)?;
        tx.commit().map_err(other)?;
        Timer::RaftCheckpointPersist.record(persist);

        let install = Instant::now();
        let store = self.raft.mut_store();
        store.install(snapshot).map_err(other)?;
        let mut memory = store.log.wl();
        memory.append(&suffix).map_err(other)?;
        memory.set_hardstate(hard_state);
        Timer::RaftCheckpointInstall.record(install);
        Timer::RaftCheckpoint.record(started);
        Ok(Some(index))
    }

    fn persist(
        &mut self,
        snapshot: Option<Snapshot>,
        entries: &[Entry],
        hard_state: Option<&HardState>,
    ) -> io::Result<()> {
        if snapshot.is_none() && entries.is_empty() && hard_state.is_none() {
            return Ok(());
        }
        let tx = self.journal.begin_write().map_err(other)?;
        if let Some(snapshot) = &snapshot {
            if !hard_state.is_some_and(|hs| {
                hs.commit >= snapshot.get_metadata().index
                    && hs.term >= snapshot.get_metadata().term
            }) {
                return Err(invalid_data("missing hard state for Raft snapshot"));
            }
            write_snapshot(&tx, snapshot)?;
        }
        if snapshot.is_some() || !entries.is_empty() {
            let mut log = tx.open_table(LOG).map_err(other)?;
            // Snapshot installation replaces the entire prior log. Otherwise
            // new entries can replace an uncommitted suffix.
            let from = if snapshot.is_some() {
                0
            } else {
                entries[0].index
            };
            log.retain_in(from.., |_, _| false).map_err(other)?;
            for entry in entries {
                let bytes = entry.write_to_bytes().map_err(other)?;
                log.insert(entry.index, bytes.as_slice()).map_err(other)?;
            }
        }
        if let Some(hs) = hard_state {
            let mut state = tx.open_table(STATE).map_err(other)?;
            let bytes = hs.write_to_bytes().map_err(other)?;
            state.insert(HARD_STATE, bytes.as_slice()).map_err(other)?;
        }
        tx.commit().map_err(other)?;

        let store = self.raft.mut_store();
        if let Some(snapshot) = snapshot {
            store.install(snapshot).map_err(other)?;
        }
        let mut memory = store.log.wl();
        memory.append(entries).map_err(other)?;
        if let Some(hs) = hard_state {
            memory.set_hardstate(hs.clone());
        }
        Ok(())
    }

    fn apply(&mut self, entries: Vec<Entry>, out: &mut Output) -> io::Result<()> {
        for entry in entries {
            if self.applied.checked_add(1) != Some(entry.index) {
                return Err(invalid_data("Raft applied entries out of order"));
            }
            if let Some(reply) = apply_entry(&mut self.metadata, &entry)? {
                out.applied.push((entry.term, entry.index, reply));
            }
            self.applied = entry.index;
        }
        Ok(())
    }
}

fn validate_snapshot_header(snapshot: &Snapshot) -> io::Result<()> {
    let boundary = snapshot.get_metadata();
    if boundary.index == 0
        || boundary.index == u64::MAX
        || boundary.term == 0
        || boundary.get_conf_state() != &fixed_conf()
        || snapshot.data.len() > MAX_SNAPSHOT_DATA
    {
        return Err(invalid_data("invalid Raft snapshot header"));
    }
    Ok(())
}

pub(super) fn decode_snapshot(snapshot: &Snapshot) -> io::Result<Metadata> {
    validate_snapshot_header(snapshot)?;
    let Some((&version, data)) = snapshot.data.split_first() else {
        return Err(invalid_data("unknown Raft snapshot version"));
    };
    let (mut metadata, trailing): (Metadata, _) = match version {
        1 => {
            let (old, trailing): (super::MetadataV1, _) =
                postcard::take_from_bytes(data).map_err(other)?;
            (old.into(), trailing)
        }
        2 => {
            let (old, trailing): (super::MetadataV2, _) =
                postcard::take_from_bytes(data).map_err(other)?;
            (old.into(), trailing)
        }
        3 => {
            let (old, trailing): (super::MetadataV3, _) =
                postcard::take_from_bytes(data).map_err(other)?;
            (old.into(), trailing)
        }
        4 => {
            let (old, trailing): (super::MetadataV4, _) =
                postcard::take_from_bytes(data).map_err(other)?;
            (old.into(), trailing)
        }
        SNAPSHOT_VERSION => postcard::take_from_bytes(data).map_err(other)?,
        _ => return Err(invalid_data("unknown Raft snapshot version")),
    };
    if !trailing.is_empty() || metadata.last_applied > snapshot.get_metadata().index {
        return Err(invalid_data("invalid Raft snapshot metadata"));
    }
    metadata.validate_snapshot()?;
    Ok(metadata)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blobstorage::{
        Blob, BlobKey, Content, MetadataV1, MetadataV2, MetadataV3, MetadataV4, Receipt, SST_BIT,
        SstCheckpoint, StageReceipt, StagedPut,
    };

    fn snapshot(version: u8, metadata: &impl serde::Serialize, index: u64) -> Snapshot {
        let mut snapshot = Snapshot::default();
        let mut bytes = vec![version];
        bytes.extend(postcard::to_allocvec(metadata).unwrap());
        snapshot.set_data(bytes.into());
        let boundary = snapshot.mut_metadata();
        boundary.index = index;
        boundary.term = 1;
        boundary.set_conf_state(fixed_conf());
        snapshot
    }

    #[test]
    fn validates_migrated_snapshots_and_allows_a_raft_noop_after_metadata() {
        let mut metadata = Metadata::default();
        let key = BlobKey {
            tablet: SST_BIT + 1,
            key: 1,
        };
        let content = Content::of(b"journal");
        let members = [Member::One, Member::Two];
        let legacy_receipts = members.map(|member| Receipt {
            member,
            physical_id: 2,
        });
        assert_eq!(
            metadata.apply(
                1,
                Command::Fence {
                    tablet: key.tablet,
                    expected_epoch: 0,
                    request_id: 1
                }
            ),
            Ok(Reply::Fenced(1))
        );
        assert!(matches!(
            metadata.apply(
                2,
                Command::Reserve {
                    key,
                    epoch: 1,
                    content
                }
            ),
            Ok(Reply::Reserved(_))
        ));
        let legacy_blob = Blob {
            physical_id: 2,
            content,
        };
        assert_eq!(
            metadata.apply(
                3,
                Command::Publish {
                    key,
                    epoch: 1,
                    physical_id: 2,
                    receipts: legacy_receipts
                }
            ),
            Ok(Reply::Stored(legacy_blob))
        );
        let v1 = MetadataV1 {
            last_applied: metadata.last_applied,
            tablets: std::mem::take(&mut metadata.tablets),
            pending: std::mem::take(&mut metadata.pending),
            published: std::mem::take(&mut metadata.published),
            retired: metadata.retired_after(None).collect(),
        };
        let mut metadata = decode_snapshot(&snapshot(1, &v1, 4)).unwrap();
        assert_eq!(metadata.get(key), Some(legacy_blob));
        assert!(metadata.live_ids.contains(&2));
        let write = StagedPut {
            key: BlobKey {
                tablet: key.tablet,
                key: 0,
            },
            epoch: 1,
            blob: Blob {
                physical_id: (1 << SEQUENCE_BITS) | 1,
                content: Content::of(b"manifest"),
            },
        };
        let receipts = members.map(|member| StageReceipt { member, write });
        assert_eq!(
            metadata.apply(
                5,
                Command::StageSst {
                    base: None,
                    write,
                    receipts
                }
            ),
            Ok(Reply::SstStaged(SST_BIT | 5))
        );
        let checkpoint = SstCheckpoint {
            manifest: SST_BIT | 5,
            through: 1,
        };
        assert_eq!(
            metadata.apply(
                6,
                Command::PublishSst {
                    tablet: key.tablet,
                    epoch: 1,
                    base: None,
                    checkpoint,
                    blocks: vec![]
                }
            ),
            Ok(Reply::SstPublished(checkpoint))
        );
        let v2 = MetadataV2 {
            common: MetadataV1 {
                last_applied: metadata.last_applied,
                tablets: std::mem::take(&mut metadata.tablets),
                pending: std::mem::take(&mut metadata.pending),
                published: std::mem::take(&mut metadata.published),
                retired: metadata.retired.after(None).collect(),
            },
            sst: std::mem::take(&mut metadata.sst),
        };
        let v3 = MetadataV3 {
            common: v2,
            sst_reservations: Default::default(),
        };
        let v4 = MetadataV4 {
            common: v3,
            retired_tablets: [SST_BIT + 2].into(),
        };
        for (version, bytes) in [
            (2, snapshot(2, &v4.common.common, 6)),
            (3, snapshot(3, &v4.common, 6)),
            (4, snapshot(4, &v4, 6)),
        ] {
            let mut restored = decode_snapshot(&bytes).unwrap();
            assert_eq!(
                restored.sst_checkpoint(key.tablet),
                Some(checkpoint),
                "V{version}"
            );
            assert!(restored.retired.contains(2));
            assert_eq!(restored.is_retired(SST_BIT + 2), version == 4);
            assert_eq!(
                decode_snapshot(&snapshot(SNAPSHOT_VERSION, &restored, 7))
                    .unwrap()
                    .sst_checkpoint(key.tablet),
                Some(checkpoint)
            );
            restored.retired.insert(write.blob.physical_id);
            assert!(decode_snapshot(&snapshot(SNAPSHOT_VERSION, &restored, 7)).is_err());
            let mut restored = decode_snapshot(&bytes).unwrap();
            restored.published.clear();
            assert!(decode_snapshot(&snapshot(SNAPSHOT_VERSION, &restored, 7)).is_err());
        }
    }
}

fn write_snapshot(tx: &redb::WriteTransaction, snapshot: &Snapshot) -> io::Result<()> {
    let bytes = snapshot.write_to_bytes().map_err(other)?;
    tx.open_table(STATE)
        .map_err(other)?
        .insert(SNAPSHOT, bytes.as_slice())
        .map_err(other)?;
    Ok(())
}

fn apply_entry(metadata: &mut Metadata, entry: &Entry) -> io::Result<Option<Reply>> {
    if entry.get_entry_type() != EntryType::EntryNormal {
        return Err(invalid_data("unexpected Raft membership change"));
    }
    let Some((&version, data)) = entry.data.split_first() else {
        return Ok(None); // Raft leader no-op.
    };
    if version != 1 {
        return Err(invalid_data("unknown metadata command version"));
    }
    let (command, trailing): (Command, _) = postcard::take_from_bytes(data).map_err(other)?;
    if !trailing.is_empty() {
        return Err(invalid_data("trailing metadata command bytes"));
    }
    metadata
        .apply(entry.index, command)
        .map(Some)
        .map_err(|_| invalid_data("metadata replay out of order"))
}

pub(super) fn encode(command: &Command) -> io::Result<Vec<u8>> {
    let mut bytes = vec![1];
    bytes.extend(postcard::to_allocvec(command).map_err(other)?);
    Ok(bytes)
}

pub(super) fn other(error: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::other(error)
}

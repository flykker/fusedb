//! Deterministic metadata for one fixed three-member BlobStorage group.
//! The caller supplies committed log entries and verifies replica receipts.

use std::collections::{BTreeMap, BTreeSet};
use std::io;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub mod group;
pub(crate) mod journal;
pub mod local;
mod raft_node;
mod retired;

use retired::Retired;

// Prefix zero is reserved for the old Raft-index IDs. Prefixes 1..=3
// identify the allocating group member, leaving 62 bits for its sequence.
const SEQUENCE_BITS: u32 = 62;
const SEQUENCE_MAX: u64 = (1 << SEQUENCE_BITS) - 1;
// Reserved for SST block keys within DataShard tablets. The catalog uses
// ordinary journal keys in the first tablet of the reserved tablet space.
pub(crate) const SST_BIT: u64 = 1 << 63;
pub(crate) const MAX_SST_BLOCKS: usize = 100_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct BlobKey {
    pub tablet: u64,
    pub key: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Content {
    pub len: u64,
    pub sha256: [u8; 32],
}

impl Content {
    pub fn of(bytes: &[u8]) -> Self {
        Self {
            len: bytes.len() as u64,
            sha256: Sha256::digest(bytes).into(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blob {
    pub physical_id: u64,
    pub content: Content,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Member {
    One,
    Two,
    Three,
    Four,
}

impl Member {
    /// The voters of the fixed BlobStorage Raft group.
    pub const ALL: [Self; 3] = [Self::One, Self::Two, Self::Three];

    fn raft_id(self) -> u64 {
        match self {
            Self::One => 1,
            Self::Two => 2,
            Self::Three => 3,
            Self::Four => 4,
        }
    }

    pub fn from_id(id: u64) -> Option<Self> {
        match id {
            1 => Some(Self::One),
            2 => Some(Self::Two),
            3 => Some(Self::Three),
            4 => Some(Self::Four),
            _ => None,
        }
    }
}

/// Acknowledgment from a member that synced bytes under the given reservation.
/// The transport must authenticate its origin before proposing a command.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub member: Member,
    pub physical_id: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedPut {
    pub key: BlobKey,
    pub epoch: u64,
    pub blob: Blob,
}

/// Acknowledgment from a known member for exactly this durable Put.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageReceipt {
    pub member: Member,
    pub write: StagedPut,
}

// Postcard encodes variant positions. Append new commands without reordering.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    Fence {
        tablet: u64,
        expected_epoch: u64,
        request_id: u64,
    },
    Reserve {
        key: BlobKey,
        epoch: u64,
        content: Content,
    },
    Publish {
        key: BlobKey,
        epoch: u64,
        physical_id: u64,
        receipts: [Receipt; 2],
    },
    PublishStaged {
        write: StagedPut,
        receipts: [StageReceipt; 2],
    },
    PublishSnapshot {
        write: StagedPut,
        receipts: [StageReceipt; 2],
    },
    CompactTablet {
        tablet: u64,
        epoch: u64,
        snapshot_key: u64,
    },
    StageSst {
        base: Option<u64>,
        write: StagedPut,
        receipts: [StageReceipt; 2],
    },
    PublishSst {
        tablet: u64,
        epoch: u64,
        base: Option<u64>,
        checkpoint: SstCheckpoint,
        blocks: Vec<u64>,
    },
    ReserveSst {
        base: Option<u64>,
        write: StagedPut,
    },
    StageReservedSst {
        base: Option<u64>,
        write: StagedPut,
        receipts: [StageReceipt; 2],
    },
    RetireTablet {
        tablet: u64,
    },
    RetireUnpublished {
        ids: Vec<u64>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SstCheckpoint {
    pub manifest: u64,
    pub through: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    Fenced(u64),
    Reserved(Blob),
    Stored(Blob),
    Rejected(Rejection),
    Compacted { before: u64 },
    SstStaged(u64),
    SstPublished(SstCheckpoint),
    TabletRetired,
    UnpublishedRetired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Rejection {
    StaleEpoch { current: u64 },
    EpochExhausted,
    Conflict,
    UnknownReservation,
    InvalidReceipts,
    InvalidPhysicalId,
    Compacted,
    InvalidSnapshot,
    TabletRetired,
    PhysicalIdRetired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutOfOrder {
    pub last_applied: u64,
    pub received: u64,
}

#[derive(Default, Serialize, Deserialize)]
struct Tablet {
    epoch: u64,
    fences: BTreeMap<u64, (u64, Reply)>,
    snapshot_key: Option<u64>,
    compacted_before: u64,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
struct Reservation {
    epoch: u64,
    blob: Blob,
}

// Field and variant order are part of the Raft snapshot format.
#[derive(Default, Serialize, Deserialize)]
pub struct Metadata {
    last_applied: u64,
    tablets: BTreeMap<u64, Tablet>,
    pending: BTreeMap<BlobKey, Reservation>,
    published: BTreeMap<BlobKey, Blob>,
    retired: Retired,
    sst: BTreeMap<u64, SstTablet>,
    sst_reservations: BTreeMap<u64, SstReservation>,
    retired_tablets: BTreeSet<u64>,
    // Rebuilt after installing a snapshot. Never changes the snapshot format.
    #[serde(skip)]
    live_ids: BTreeSet<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct SstReservation {
    base: Option<u64>,
    write: StagedPut,
}

#[derive(Default, Serialize, Deserialize)]
struct SstTablet {
    checkpoint: Option<SstCheckpoint>,
    active: BTreeSet<u64>,
    staged: BTreeSet<u64>,
}

// The original Raft snapshot did not have an SST field.
#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
pub(super) struct MetadataV1 {
    last_applied: u64,
    tablets: BTreeMap<u64, Tablet>,
    pending: BTreeMap<BlobKey, Reservation>,
    published: BTreeMap<BlobKey, Blob>,
    retired: BTreeSet<u64>,
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
pub(super) struct MetadataV2 {
    common: MetadataV1,
    sst: BTreeMap<u64, SstTablet>,
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
pub(super) struct MetadataV3 {
    common: MetadataV2,
    sst_reservations: BTreeMap<u64, SstReservation>,
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
pub(super) struct MetadataV4 {
    common: MetadataV3,
    retired_tablets: BTreeSet<u64>,
}

impl From<MetadataV4> for Metadata {
    fn from(old: MetadataV4) -> Self {
        Self {
            retired_tablets: old.retired_tablets,
            ..old.common.into()
        }
    }
}

impl From<MetadataV3> for Metadata {
    fn from(old: MetadataV3) -> Self {
        Self {
            sst_reservations: old.sst_reservations,
            ..old.common.into()
        }
    }
}

impl From<MetadataV2> for Metadata {
    fn from(old: MetadataV2) -> Self {
        Self {
            sst: old.sst,
            ..old.common.into()
        }
    }
}

impl From<MetadataV1> for Metadata {
    fn from(old: MetadataV1) -> Self {
        Self {
            last_applied: old.last_applied,
            tablets: old.tablets,
            pending: old.pending,
            published: old.published,
            retired: old.retired.into_iter().collect(),
            sst: BTreeMap::new(),
            sst_reservations: BTreeMap::new(),
            retired_tablets: BTreeSet::new(),
            live_ids: BTreeSet::new(),
        }
    }
}

impl Metadata {
    /// Apply a committed command at its Raft log index. The caller must apply
    /// all metadata commands in log order; gaps can contain Raft-only entries.
    /// A rejected command still consumes its log position.
    pub fn apply(&mut self, index: u64, command: Command) -> Result<Reply, OutOfOrder> {
        if index <= self.last_applied {
            return Err(OutOfOrder {
                last_applied: self.last_applied,
                received: index,
            });
        }
        self.last_applied = index;
        Ok(match command {
            Command::Fence {
                tablet,
                expected_epoch,
                request_id,
            } => self.fence(tablet, expected_epoch, request_id),
            Command::Reserve {
                key,
                epoch,
                content,
            } => self.reserve(index, key, epoch, content),
            Command::Publish {
                key,
                epoch,
                physical_id,
                receipts,
            } => self.publish(key, epoch, physical_id, receipts),
            Command::PublishStaged { write, receipts } => self.publish_staged(write, receipts),
            Command::PublishSnapshot { write, receipts } => self.publish_snapshot(write, receipts),
            Command::CompactTablet {
                tablet,
                epoch,
                snapshot_key,
            } => self.compact_tablet(tablet, epoch, snapshot_key),
            Command::StageSst {
                base,
                write,
                receipts,
            } => self.stage_sst(index, base, write, receipts),
            Command::PublishSst {
                tablet,
                epoch,
                base,
                checkpoint,
                blocks,
            } => self.publish_sst(tablet, epoch, base, checkpoint, blocks),
            Command::ReserveSst { base, write } => self.reserve_sst(base, write),
            Command::StageReservedSst {
                base,
                write,
                receipts,
            } => {
                if self.is_retired(write.key.tablet) {
                    Reply::Rejected(Rejection::TabletRetired)
                } else if self.sst_reservations.get(&write.key.tablet)
                    != Some(&SstReservation { base, write })
                {
                    Reply::Rejected(Rejection::UnknownReservation)
                } else {
                    let reply = self.stage_sst(index, base, write, receipts);
                    if matches!(reply, Reply::SstStaged(_)) {
                        self.sst_reservations.remove(&write.key.tablet);
                    }
                    reply
                }
            }
            Command::RetireTablet { tablet } => self.retire_tablet(tablet),
            Command::RetireUnpublished { ids } => {
                for id in ids {
                    if self.is_unpublished_candidate(id) {
                        self.retired.insert(id);
                    }
                }
                Reply::UnpublishedRetired
            }
        })
    }

    fn validate_snapshot(&mut self) -> io::Result<()> {
        use crate::invalid_data;

        self.live_ids.clear();
        for (&key, blob) in &self.published {
            if self.is_retired(key.tablet)
                || self.is_compacted(key)
                || !self.valid_snapshot_id(blob.physical_id)
                || !self
                    .tablets
                    .get(&key.tablet)
                    .is_some_and(|state| state.epoch != 0)
                || self.retired.contains(blob.physical_id)
                || !self.live_ids.insert(blob.physical_id)
            {
                return Err(invalid_data("invalid publication in Raft snapshot"));
            }
            if key.key >= SST_BIT
                && self.uses_sst_keys(key.tablet)
                && !self.sst.get(&key.tablet).is_some_and(|state| {
                    state.active.contains(&key.key) || state.staged.contains(&key.key)
                })
            {
                return Err(invalid_data("untracked SST publication in Raft snapshot"));
            }
        }
        for (&tablet, state) in &self.tablets {
            if self.is_retired(tablet)
                || state.snapshot_key.is_some_and(|key| {
                    key == 0
                        || key < state.compacted_before
                        || self.get(BlobKey { tablet, key }).is_none()
                })
                || state.fences.values().any(|&(expected, reply)| match reply {
                    Reply::Fenced(epoch) => {
                        expected.checked_add(1) != Some(epoch) || epoch > state.epoch
                    }
                    Reply::Rejected(Rejection::StaleEpoch { current }) => {
                        current == expected || current > state.epoch
                    }
                    Reply::Rejected(Rejection::EpochExhausted) => {
                        expected != u64::MAX || state.epoch != u64::MAX
                    }
                    _ => true,
                })
            {
                return Err(invalid_data("invalid tablet state in Raft snapshot"));
            }
        }
        let mut reserved_ids = BTreeSet::new();
        for (&key, entry) in &self.pending {
            if self.is_retired(key.tablet)
                || self.is_compacted(key)
                || (key.key >= SST_BIT && self.uses_sst_keys(key.tablet))
                || self.published.contains_key(&key)
                || entry.blob.physical_id == 0
                || entry.blob.physical_id > self.last_applied.min(SEQUENCE_MAX)
                || !self
                    .tablets
                    .get(&key.tablet)
                    .is_some_and(|state| (1..=state.epoch).contains(&entry.epoch))
                || self.retired.contains(entry.blob.physical_id)
                || self.live_ids.contains(&entry.blob.physical_id)
                || !reserved_ids.insert(entry.blob.physical_id)
            {
                return Err(invalid_data("invalid legacy reservation in Raft snapshot"));
            }
        }
        for (&tablet, state) in &self.sst {
            let Some(owner) = self.tablets.get(&tablet) else {
                return Err(invalid_data("missing SST tablet owner in Raft snapshot"));
            };
            if tablet == 0
                || tablet == SST_BIT
                || owner.epoch == 0
                || !state.active.is_disjoint(&state.staged)
                || state.active.len() > MAX_SST_BLOCKS
                || state.active.iter().chain(&state.staged).any(|&key| {
                    !(SST_BIT + 1..=SST_BIT | self.last_applied.min(SST_BIT - 1)).contains(&key)
                        || self.get(BlobKey { tablet, key }).is_none()
                })
            {
                return Err(invalid_data("invalid SST blocks in Raft snapshot"));
            }
            match state.checkpoint {
                Some(checkpoint)
                    if !state.active.contains(&checkpoint.manifest)
                        || !(1..SST_BIT).contains(&checkpoint.through)
                        || owner.compacted_before != checkpoint.through + 1
                        || owner.snapshot_key.is_some() =>
                {
                    return Err(invalid_data("invalid SST checkpoint in Raft snapshot"));
                }
                None if !state.active.is_empty() => {
                    return Err(invalid_data("active SST blocks without a checkpoint"));
                }
                _ => (),
            }
        }
        for (&tablet, reservation) in &self.sst_reservations {
            let id = reservation.write.blob.physical_id;
            if reservation.write.key.tablet != tablet
                || self
                    .check_sst_write(reservation.base, reservation.write)
                    .is_err()
                || self.live_ids.contains(&id)
                || !reserved_ids.insert(id)
            {
                return Err(invalid_data("invalid SST reservation in Raft snapshot"));
            }
        }
        if self.retired_tablets.iter().any(|&tablet| tablet <= SST_BIT)
            || !self.retired.valid(self.last_applied)
        {
            return Err(invalid_data("invalid retirement in Raft snapshot"));
        }
        Ok(())
    }

    fn valid_snapshot_id(&self, id: u64) -> bool {
        id & SEQUENCE_MAX != 0 && (id > SEQUENCE_MAX || id <= self.last_applied)
    }

    fn is_unpublished_candidate(&self, id: u64) -> bool {
        Self::check_staged_id(id).is_ok()
            && !self.live_ids.contains(&id)
            && !self.retired.contains(id)
            && !self
                .sst_reservations
                .values()
                .any(|r| r.write.blob.physical_id == id)
    }

    fn retire_publication(&mut self, key: BlobKey) {
        let id = self
            .published
            .remove(&key)
            .expect("tracked publication")
            .physical_id;
        self.live_ids.remove(&id);
        self.retired.insert(id);
    }

    /// Published metadata only. A group `Get` must first pass a linearizable
    /// Raft read barrier before relying on this result.
    pub fn get(&self, key: BlobKey) -> Option<Blob> {
        self.published.get(&key).copied()
    }

    fn tablet_head(&self, tablet: u64) -> (u64, Option<u64>) {
        let epoch = self.tablets.get(&tablet).map_or(0, |state| state.epoch);
        let last_key = self
            .published
            .range(
                BlobKey { tablet, key: 0 }..=BlobKey {
                    tablet,
                    key: if self.uses_sst_keys(tablet) {
                        SST_BIT - 1
                    } else {
                        u64::MAX
                    },
                },
            )
            .next_back()
            .map(|(key, _)| key.key);
        (
            epoch,
            last_key.max(
                self.sst_checkpoint(tablet)
                    .map(|checkpoint| checkpoint.through),
            ),
        )
    }

    fn sst_checkpoint(&self, tablet: u64) -> Option<SstCheckpoint> {
        self.sst.get(&tablet).and_then(|state| state.checkpoint)
    }

    fn uses_sst_keys(&self, tablet: u64) -> bool {
        tablet > SST_BIT
            || self.sst.contains_key(&tablet)
            || self.sst_reservations.contains_key(&tablet)
    }

    fn sst_staged_count(&self, tablet: u64) -> usize {
        self.sst.get(&tablet).map_or(0, |state| state.staged.len())
    }

    fn snapshot_key(&self, tablet: u64) -> Option<u64> {
        self.tablets
            .get(&tablet)
            .and_then(|state| state.snapshot_key)
    }

    fn is_compacted(&self, key: BlobKey) -> bool {
        self.tablets
            .get(&key.tablet)
            .is_some_and(|state| key.key < state.compacted_before)
    }

    fn retired_after(&self, after: Option<u64>) -> impl Iterator<Item = u64> + '_ {
        self.retired.after(after)
    }

    fn retired_count(&self) -> u64 {
        self.retired.len()
    }

    fn is_retired(&self, tablet: u64) -> bool {
        self.retired_tablets.contains(&tablet)
    }

    fn retire_tablet(&mut self, tablet: u64) -> Reply {
        if tablet <= SST_BIT {
            return Reply::Rejected(Rejection::InvalidSnapshot);
        }
        if self.retired_tablets.insert(tablet) {
            let range = BlobKey { tablet, key: 0 }..=BlobKey {
                tablet,
                key: u64::MAX,
            };
            let remaining: Vec<_> = self
                .published
                .range(range.clone())
                .map(|(&key, _)| key)
                .collect();
            for key in remaining {
                self.retire_publication(key);
            }
            let pending: Vec<_> = self.pending.range(range).map(|(&key, _)| key).collect();
            for key in pending {
                self.retired
                    .insert(self.pending.remove(&key).unwrap().blob.physical_id);
            }
            self.retire_sst_reservation(tablet);
            self.sst.remove(&tablet);
            self.tablets.remove(&tablet);
        }
        Reply::TabletRetired
    }

    fn compact_tablet(&mut self, tablet: u64, epoch: u64, snapshot_key: u64) -> Reply {
        if let Err(rejection) = self.check_epoch(tablet, epoch) {
            return Reply::Rejected(rejection);
        }
        let state = self.tablets.get_mut(&tablet).unwrap();
        if snapshot_key != 0 && snapshot_key <= state.compacted_before {
            return Reply::Compacted {
                before: state.compacted_before,
            };
        }
        if state.snapshot_key != Some(snapshot_key) {
            return Reply::Rejected(Rejection::InvalidSnapshot);
        }
        self.retire_prefix(tablet, snapshot_key);
        Reply::Compacted {
            before: snapshot_key,
        }
    }

    fn retire_prefix(&mut self, tablet: u64, before: u64) {
        let range = BlobKey {
            tablet,
            key: self.tablets[&tablet].compacted_before,
        }..BlobKey {
            tablet,
            key: before,
        };
        let keys: Vec<_> = self
            .published
            .range(range.clone())
            .map(|(&key, _)| key)
            .collect();
        for key in keys {
            self.retire_publication(key);
        }
        let pending: Vec<_> = self.pending.range(range).map(|(&key, _)| key).collect();
        for key in pending {
            self.retired
                .insert(self.pending.remove(&key).unwrap().blob.physical_id);
        }
        self.tablets.get_mut(&tablet).unwrap().compacted_before = before;
    }

    /// Iterate over published data for replica repair after applying the log.
    pub fn publications(&self) -> impl Iterator<Item = (BlobKey, Blob)> + '_ {
        self.published.iter().map(|(&key, &blob)| (key, blob))
    }

    fn publications_after(
        &self,
        after: Option<BlobKey>,
    ) -> impl Iterator<Item = (BlobKey, Blob)> + '_ {
        use std::ops::Bound::{Excluded, Unbounded};
        self.published
            .range((after.map_or(Unbounded, Excluded), Unbounded))
            .map(|(&key, &blob)| (key, blob))
    }

    fn fence(&mut self, tablet: u64, expected_epoch: u64, request_id: u64) -> Reply {
        if self.is_retired(tablet) {
            return Reply::Rejected(Rejection::TabletRetired);
        }
        let state = self.tablets.entry(tablet).or_default();
        if let Some(&(original_epoch, reply)) = state.fences.get(&request_id) {
            return if expected_epoch == original_epoch {
                reply
            } else {
                Reply::Rejected(Rejection::Conflict)
            };
        }
        let reply = if state.epoch != expected_epoch {
            Reply::Rejected(Rejection::StaleEpoch {
                current: state.epoch,
            })
        } else if let Some(next) = state.epoch.checked_add(1) {
            state.epoch = next;
            Reply::Fenced(next)
        } else {
            Reply::Rejected(Rejection::EpochExhausted)
        };
        state.fences.insert(request_id, (expected_epoch, reply));
        if matches!(reply, Reply::Fenced(_)) {
            self.retire_sst_reservation(tablet);
            if let Some(sst) = self.sst.get_mut(&tablet) {
                let abandoned = std::mem::take(&mut sst.staged);
                self.retire_sst_blocks(tablet, abandoned);
            }
        }
        reply
    }

    fn retire_sst_reservation(&mut self, tablet: u64) {
        if let Some(reservation) = self.sst_reservations.remove(&tablet) {
            self.retired.insert(reservation.write.blob.physical_id);
        }
    }

    fn reserve_sst(&mut self, base: Option<u64>, write: StagedPut) -> Reply {
        let tablet = write.key.tablet;
        if let Err(rejection) = self.check_sst_write(base, write) {
            return Reply::Rejected(rejection);
        }
        let reservation = SstReservation { base, write };
        if self.sst_reservations.get(&tablet) == Some(&reservation) {
            return Reply::Reserved(write.blob);
        }
        self.retire_sst_reservation(tablet);
        self.sst_reservations.insert(tablet, reservation);
        Reply::Reserved(write.blob)
    }

    fn check_sst_write(&self, base: Option<u64>, write: StagedPut) -> Result<(), Rejection> {
        let tablet = write.key.tablet;
        self.check_epoch(tablet, write.epoch)?;
        if tablet == 0
            || tablet == SST_BIT
            || write.key.key != 0
            || self
                .sst_checkpoint(tablet)
                .map(|checkpoint| checkpoint.manifest)
                != base
        {
            return Err(Rejection::InvalidSnapshot);
        }
        // KV tablets can adopt SST keys only if their legacy key space did
        // not use the high half. Reservations also fence concurrent raw Puts.
        if !self.uses_sst_keys(tablet) {
            let range = BlobKey {
                tablet,
                key: SST_BIT,
            }..=BlobKey {
                tablet,
                key: u64::MAX,
            };
            if self.published.range(range.clone()).next().is_some()
                || self.pending.range(range).next().is_some()
                || self.tablets[&tablet].compacted_before >= SST_BIT
            {
                return Err(Rejection::InvalidSnapshot);
            }
        }
        self.check_live_id(write.blob.physical_id)
    }

    fn retire_sst_blocks(&mut self, tablet: u64, blocks: impl IntoIterator<Item = u64>) {
        for key in blocks {
            self.retire_publication(BlobKey { tablet, key });
        }
    }

    fn stage_sst(
        &mut self,
        index: u64,
        base: Option<u64>,
        write: StagedPut,
        receipts: [StageReceipt; 2],
    ) -> Reply {
        let tablet = write.key.tablet;
        if let Err(rejection) = self.check_sst_write(base, write) {
            return Reply::Rejected(rejection);
        }
        if index >= SST_BIT {
            return Reply::Rejected(Rejection::InvalidSnapshot);
        }
        if let Err(rejection) = Self::check_staged(write, receipts) {
            return Reply::Rejected(rejection);
        }
        let key = SST_BIT | index;
        self.sst.entry(tablet).or_default().staged.insert(key);
        self.store_publication(BlobKey { tablet, key }, write.blob);
        Reply::SstStaged(key)
    }

    fn publish_sst(
        &mut self,
        tablet: u64,
        epoch: u64,
        base: Option<u64>,
        checkpoint: SstCheckpoint,
        blocks: Vec<u64>,
    ) -> Reply {
        if let Err(rejection) = self.check_epoch(tablet, epoch) {
            return Reply::Rejected(rejection);
        }
        let Some(state) = self.sst.get(&tablet) else {
            return Reply::Rejected(Rejection::InvalidSnapshot);
        };
        if state.checkpoint == Some(checkpoint) {
            return Reply::SstPublished(checkpoint);
        }
        let floor = state
            .checkpoint
            .map_or(self.snapshot_key(tablet).unwrap_or(0), |old| old.through);
        if state.checkpoint.map(|old| old.manifest) != base
            || !(floor.max(1)..=self.tablet_head(tablet).1.unwrap_or(0))
                .contains(&checkpoint.through)
            || !state.staged.contains(&checkpoint.manifest)
            || blocks.len() >= MAX_SST_BLOCKS
        {
            return Reply::Rejected(Rejection::InvalidSnapshot);
        }
        let mut next = BTreeSet::from([checkpoint.manifest]);
        if blocks.into_iter().any(|key| {
            !(state.active.contains(&key) || state.staged.contains(&key))
                || !next.insert(key)
                || base == Some(key)
        }) {
            return Reply::Rejected(Rejection::InvalidSnapshot);
        }
        let state = self.sst.get_mut(&tablet).unwrap();
        let old = std::mem::replace(&mut state.active, next);
        let staged = std::mem::take(&mut state.staged);
        state.checkpoint = Some(checkpoint);
        let retired: Vec<_> = old
            .into_iter()
            .chain(staged)
            .filter(|key| !state.active.contains(key))
            .collect();
        self.retire_sst_blocks(tablet, retired);
        self.retire_sst_reservation(tablet);
        self.retire_prefix(tablet, checkpoint.through + 1);
        self.tablets.get_mut(&tablet).unwrap().snapshot_key = None;
        Reply::SstPublished(checkpoint)
    }

    fn reserve(&mut self, index: u64, key: BlobKey, epoch: u64, content: Content) -> Reply {
        if self.uses_sst_keys(key.tablet) && key.key >= SST_BIT {
            return Reply::Rejected(Rejection::InvalidSnapshot);
        }
        if self.is_compacted(key) {
            return Reply::Rejected(Rejection::Compacted);
        }
        if let Some(blob) = self.get(key) {
            return if blob.content == content {
                Reply::Stored(blob)
            } else {
                Reply::Rejected(Rejection::Conflict)
            };
        }
        if let Err(rejection) = self.check_epoch(key.tablet, epoch) {
            return Reply::Rejected(rejection);
        }
        if let Some(pending) = self.pending.get(&key).filter(|entry| entry.epoch == epoch) {
            return if pending.blob.content == content {
                Reply::Reserved(pending.blob)
            } else {
                Reply::Rejected(Rejection::Conflict)
            };
        }
        if index > SEQUENCE_MAX {
            return Reply::Rejected(Rejection::InvalidPhysicalId);
        }
        let blob = Blob {
            physical_id: index,
            content,
        };
        self.pending.insert(key, Reservation { epoch, blob });
        Reply::Reserved(blob)
    }

    fn publish(
        &mut self,
        key: BlobKey,
        epoch: u64,
        physical_id: u64,
        receipts: [Receipt; 2],
    ) -> Reply {
        if self.is_compacted(key) {
            return Reply::Rejected(Rejection::Compacted);
        }
        if let Some(blob) = self.get(key).filter(|blob| blob.physical_id == physical_id) {
            return Reply::Stored(blob);
        }
        if self.uses_sst_keys(key.tablet) && key.key >= SST_BIT {
            return Reply::Rejected(Rejection::InvalidSnapshot);
        }
        if let Err(rejection) = self.check_epoch(key.tablet, epoch) {
            return Reply::Rejected(rejection);
        }
        let Some(pending) = self
            .pending
            .get(&key)
            .filter(|entry| entry.epoch == epoch && entry.blob.physical_id == physical_id)
        else {
            return Reply::Rejected(Rejection::UnknownReservation);
        };
        if receipts[0].member == receipts[1].member
            || receipts.iter().any(|receipt| {
                receipt.physical_id != physical_id || !Member::ALL.contains(&receipt.member)
            })
        {
            return Reply::Rejected(Rejection::InvalidReceipts);
        }
        let blob = pending.blob;
        self.store_publication(key, blob)
    }

    fn publish_staged(&mut self, write: StagedPut, receipts: [StageReceipt; 2]) -> Reply {
        let StagedPut { key, epoch, blob } = write;
        if self.is_retired(key.tablet) {
            return self.retire_late_put(write, receipts);
        }
        if self.uses_sst_keys(key.tablet) && key.key >= SST_BIT {
            return Reply::Rejected(Rejection::InvalidSnapshot);
        }
        if self.is_compacted(key) {
            return Reply::Rejected(Rejection::Compacted);
        }
        if let Some(current) = self.get(key) {
            return if current.content == blob.content {
                Reply::Stored(current)
            } else {
                Reply::Rejected(Rejection::Conflict)
            };
        }
        if let Err(rejection) = self.check_epoch(key.tablet, epoch) {
            return Reply::Rejected(rejection);
        }
        if let Err(rejection) = Self::check_staged(write, receipts) {
            return Reply::Rejected(rejection);
        }
        if let Err(rejection) = self.check_live_id(blob.physical_id) {
            return Reply::Rejected(rejection);
        }
        self.store_publication(key, blob)
    }

    fn publish_snapshot(&mut self, write: StagedPut, receipts: [StageReceipt; 2]) -> Reply {
        let StagedPut { key, epoch, blob } = write;
        if self.is_retired(key.tablet) {
            return self.retire_late_put(write, receipts);
        }
        if self.uses_sst_keys(key.tablet) && key.key >= SST_BIT
            || self.sst_checkpoint(key.tablet).is_some()
        {
            return Reply::Rejected(Rejection::InvalidSnapshot);
        }
        // Even a retry must check ownership before returning snapshot success.
        if let Err(rejection) = self.check_epoch(key.tablet, epoch) {
            return Reply::Rejected(rejection);
        }
        if self.is_compacted(key) {
            return Reply::Rejected(Rejection::Compacted);
        }
        if let Some(current) = self.get(key) {
            return if self.snapshot_key(key.tablet) == Some(key.key)
                && current.content == blob.content
            {
                Reply::Stored(current)
            } else {
                Reply::Rejected(Rejection::Conflict)
            };
        }
        let (_, last_key) = self.tablet_head(key.tablet);
        if last_key.unwrap_or(0).checked_add(1) != Some(key.key) {
            return Reply::Rejected(Rejection::Conflict);
        }
        if let Err(rejection) = Self::check_staged(write, receipts) {
            return Reply::Rejected(rejection);
        }
        if let Err(rejection) = self.check_live_id(blob.physical_id) {
            return Reply::Rejected(rejection);
        }
        self.tablets.get_mut(&key.tablet).unwrap().snapshot_key = Some(key.key);
        self.store_publication(key, blob)
    }

    fn retire_late_put(&mut self, write: StagedPut, receipts: [StageReceipt; 2]) -> Reply {
        // A concurrent Put may have staged bytes just before retirement.
        // Its committed proposal still gives GC the physical ID.
        if Self::check_staged(write, receipts).is_ok()
            && !self.live_ids.contains(&write.blob.physical_id)
        {
            self.retired.insert(write.blob.physical_id);
        }
        Reply::Rejected(Rejection::TabletRetired)
    }

    fn check_staged(write: StagedPut, receipts: [StageReceipt; 2]) -> Result<(), Rejection> {
        Self::check_staged_id(write.blob.physical_id)?;
        if receipts[0].member == receipts[1].member
            || receipts
                .iter()
                .any(|receipt| receipt.write != write || !Member::ALL.contains(&receipt.member))
        {
            return Err(Rejection::InvalidReceipts);
        }
        Ok(())
    }

    fn check_staged_id(id: u64) -> Result<(), Rejection> {
        if id >> SEQUENCE_BITS == 0 || id & SEQUENCE_MAX == 0 {
            return Err(Rejection::InvalidPhysicalId);
        }
        Ok(())
    }

    fn check_live_id(&self, id: u64) -> Result<(), Rejection> {
        Self::check_staged_id(id)?;
        if self.retired.contains(id) {
            return Err(Rejection::PhysicalIdRetired);
        }
        Ok(())
    }

    fn store_publication(&mut self, key: BlobKey, blob: Blob) -> Reply {
        self.published.insert(key, blob);
        self.live_ids.insert(blob.physical_id);
        self.pending.remove(&key);
        Reply::Stored(blob)
    }

    fn check_epoch(&self, tablet: u64, epoch: u64) -> Result<(), Rejection> {
        if self.is_retired(tablet) {
            return Err(Rejection::TabletRetired);
        }
        let current = self.tablets.get(&tablet).map_or(0, |state| state.epoch);
        if epoch == 0 || epoch != current {
            return Err(Rejection::StaleEpoch { current });
        }
        Ok(())
    }
}

#[cfg(test)]
mod retirement_tests {
    use super::*;

    #[test]
    fn unpublished_retirement_and_publication_take_effect_in_log_order() {
        for snapshot in [false, true] {
            for publish_first in [false, true] {
                let mut metadata = Metadata::default();
                let write = StagedPut {
                    key: BlobKey { tablet: 42, key: 1 },
                    epoch: 1,
                    blob: Blob {
                        physical_id: (1 << SEQUENCE_BITS) | 1,
                        content: Content::of(b"durable copy"),
                    },
                };
                assert_eq!(
                    metadata.apply(
                        1,
                        Command::Fence {
                            tablet: 42,
                            expected_epoch: 0,
                            request_id: 1,
                        }
                    ),
                    Ok(Reply::Fenced(1))
                );
                let receipts =
                    [Member::One, Member::Two].map(|member| StageReceipt { member, write });
                let publish = if snapshot {
                    Command::PublishSnapshot { write, receipts }
                } else {
                    Command::PublishStaged { write, receipts }
                };
                let retire = Command::RetireUnpublished {
                    ids: vec![write.blob.physical_id],
                };

                if publish_first {
                    assert_eq!(metadata.apply(2, publish), Ok(Reply::Stored(write.blob)));
                    // Snapshot catch-up rebuilds the reverse index before the sweep.
                    let mut restored: Metadata =
                        postcard::from_bytes(&postcard::to_allocvec(&metadata).unwrap()).unwrap();
                    restored.validate_snapshot().unwrap();
                    metadata = restored;
                    assert_eq!(metadata.apply(3, retire), Ok(Reply::UnpublishedRetired));
                    assert_eq!(metadata.get(write.key), Some(write.blob));
                    assert_eq!(metadata.retired_count(), 0);
                } else {
                    assert_eq!(metadata.apply(2, retire), Ok(Reply::UnpublishedRetired));
                    assert_eq!(
                        metadata.apply(3, publish),
                        Ok(Reply::Rejected(Rejection::PhysicalIdRetired))
                    );
                    assert_eq!(metadata.get(write.key), None);
                    assert_eq!(metadata.snapshot_key(42), None);
                }
            }
        }
    }

    #[test]
    fn retirement_collects_source_manifest_staged_blocks_and_reservations() {
        let mut metadata = Metadata::default();
        let source = SST_BIT + 1;
        let child = SST_BIT + 2;
        let staged = |tablet, key, id: u64| StagedPut {
            key: BlobKey { tablet, key },
            epoch: 1,
            blob: Blob {
                physical_id: (1 << SEQUENCE_BITS) + id,
                content: Content::of(b"data"),
            },
        };
        let receipts =
            |write| [Member::One, Member::Two].map(|member| StageReceipt { member, write });
        let mut index = 0;
        let mut apply = |command| {
            index += 1;
            metadata.apply(index, command).unwrap()
        };
        for tablet in [source, child] {
            assert_eq!(
                apply(Command::Fence {
                    tablet,
                    expected_epoch: 0,
                    request_id: 1
                }),
                Reply::Fenced(1)
            );
        }
        let child_journal = staged(child, 1, 1);
        let source_journal = staged(source, 1, 2);
        let snapshot = staged(source, 2, 3);
        for write in [child_journal, source_journal] {
            assert_eq!(
                apply(Command::PublishStaged {
                    write,
                    receipts: receipts(write)
                }),
                Reply::Stored(write.blob)
            );
        }
        assert_eq!(
            apply(Command::PublishSnapshot {
                write: snapshot,
                receipts: receipts(snapshot)
            }),
            Reply::Stored(snapshot.blob)
        );
        let manifest = staged(source, 0, 4);
        let Reply::SstStaged(manifest_key) = apply(Command::StageSst {
            base: None,
            write: manifest,
            receipts: receipts(manifest),
        }) else {
            panic!("manifest did not stage")
        };
        let checkpoint = SstCheckpoint {
            manifest: manifest_key,
            through: 2,
        };
        assert_eq!(
            apply(Command::PublishSst {
                tablet: source,
                epoch: 1,
                base: None,
                checkpoint,
                blocks: vec![]
            }),
            Reply::SstPublished(checkpoint)
        );
        let source_tail = staged(source, 3, 5);
        assert_eq!(
            apply(Command::PublishStaged {
                write: source_tail,
                receipts: receipts(source_tail)
            }),
            Reply::Stored(source_tail.blob)
        );
        let base = Some(manifest_key);
        let block = staged(source, 0, 6);
        assert!(matches!(
            apply(Command::StageSst {
                base,
                write: block,
                receipts: receipts(block)
            }),
            Reply::SstStaged(_)
        ));
        let reserved = staged(source, 0, 7);
        assert_eq!(
            apply(Command::ReserveSst {
                base,
                write: reserved
            }),
            Reply::Reserved(reserved.blob)
        );
        assert_eq!(
            apply(Command::RetireTablet { tablet: source }),
            Reply::TabletRetired
        );
        let rejected = Reply::Rejected(Rejection::TabletRetired);
        assert_eq!(
            apply(Command::StageReservedSst {
                base,
                write: reserved,
                receipts: receipts(reserved)
            }),
            rejected
        );
        let late = staged(source, 4, 8);
        assert_eq!(
            apply(Command::PublishStaged {
                write: late,
                receipts: receipts(late)
            }),
            rejected
        );
        assert_eq!(
            metadata.publications().collect::<Vec<_>>(),
            [(child_journal.key, child_journal.blob)]
        );
        assert_eq!(
            metadata.retired_after(None).collect::<Vec<_>>(),
            [
                source_journal,
                snapshot,
                manifest,
                source_tail,
                block,
                reserved,
                late
            ]
            .map(|write| write.blob.physical_id)
        );
    }
}

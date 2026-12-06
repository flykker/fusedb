//! KV value blocks published with the existing BlobStorage SST protocol.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::{BlobRequest, Response, Storage, Tablet};
use crate::blobstorage::local::metrics::Timer;
use crate::blobstorage::{BlobKey, MAX_SST_BLOCKS, SST_BIT, SstCheckpoint};
use crate::kv::{
    BaseState, Error, Journal, LeaseCommand, Mutation, Payload, Reply, State, ValueStorage,
    history, lease,
};
use crate::{DEFAULT_SEGMENT_BYTES, HEADER_SIZE};

const BLOCK_BYTES: usize = 1024 * 1024;

#[derive(Default)]
pub(super) struct Disk {
    pub(super) checkpoint: Option<SstCheckpoint>,
}

pub(super) struct BlockCache {
    limit: usize,
    scope: Option<(u64, SstCheckpoint)>,
    blocks: VecDeque<(u64, Arc<Vec<u8>>)>,
}

impl BlockCache {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            scope: None,
            blocks: VecDeque::new(),
        }
    }

    pub(super) fn set_scope(&mut self, scope: Option<(u64, SstCheckpoint)>) {
        if self.scope != scope {
            self.blocks.clear();
            self.scope = scope;
        }
    }

    fn get(&mut self, id: u64) -> Option<Arc<Vec<u8>>> {
        let position = self.blocks.iter().position(|(key, _)| *key == id)?;
        let entry = self.blocks.remove(position).unwrap();
        let bytes = Arc::clone(&entry.1);
        self.blocks.push_front(entry);
        Some(bytes)
    }

    fn insert(&mut self, id: u64, bytes: &Arc<Vec<u8>>) {
        debug_assert!(self.limit > 0);
        if self.blocks.len() == self.limit {
            self.blocks.pop_back();
        }
        self.blocks.push_front((id, Arc::clone(bytes)));
    }
}

#[derive(Serialize, Deserialize)]
enum Manifest {
    V1 {
        tablet: u64,
        base: BaseState<Payload>,
        history: history::History<Payload>,
        leases: lease::Leases,
    },
}

pub(super) struct Reader<'a> {
    storage: &'a Storage,
    tablet: u64,
    epoch: u64,
    journal: Option<(u64, Journal)>,
    block: Option<(u64, Arc<Vec<u8>>)>,
    cache: Option<&'a mut BlockCache>,
}

impl<'a> Reader<'a> {
    pub(super) fn after_refresh(
        owner: &'a mut Tablet,
        checkpoint: Option<SstCheckpoint>,
    ) -> (Self, &'a State) {
        let mut reader = Self::for_shard(&owner.storage, owner.tablet, owner.epoch);
        if let Some(cache) = &mut owner.block_cache {
            // The cache belongs to this tablet. Only a successful recovery
            // barrier and state refresh can select a published manifest.
            cache.set_scope(checkpoint.map(|c| (owner.epoch, c)));
            if checkpoint.is_some() {
                reader.cache = Some(cache);
            }
        }
        (reader, &owner.state)
    }

    fn for_shard(storage: &'a Storage, tablet: u64, epoch: u64) -> Self {
        Self {
            storage,
            tablet,
            epoch,
            journal: None,
            block: None,
            cache: None,
        }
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
        self.storage.check_owner(self.tablet, self.epoch)?;
        reply.and(Err(Error::CorruptJournal))
    }

    pub(super) fn read(&mut self, payload: &Payload) -> Result<Vec<u8>, Error> {
        match *payload {
            Payload::Inline(ref bytes) => Ok(bytes.clone()),
            Payload::DirectJournal { .. } => Err(Error::CorruptJournal),
            Payload::Journal {
                sequence,
                slot,
                len,
            } => {
                if self.journal.as_ref().is_none_or(|(id, _)| *id != sequence) {
                    let started = Instant::now();
                    let result = self.fetch(sequence);
                    Timer::KvJournalFetch.record(started);
                    let bytes = result?;
                    let (journal, []) = postcard::take_from_bytes::<Journal>(&bytes)
                        .map_err(|_| Error::CorruptJournal)?
                    else {
                        return Err(Error::CorruptJournal);
                    };
                    self.journal = Some((sequence, journal));
                }
                let value = match &self.journal.as_ref().unwrap().1 {
                    Journal::V1 { txn, result, .. } => {
                        match txn.branch(result.succeeded).get(slot as usize) {
                            Some(Mutation::Put { value, .. }) => value,
                            _ => return Err(Error::CorruptJournal),
                        }
                    }
                    Journal::Lease {
                        command: LeaseCommand::Put { value, .. },
                        ..
                    } if slot == 0 => value,
                    _ => return Err(Error::CorruptJournal),
                };
                if value.len() != len as usize {
                    return Err(Error::CorruptJournal);
                }
                Ok(value.clone())
            }
            Payload::Block { id, offset, len } => {
                if self.block.as_ref().is_none_or(|(key, _)| *key != id) {
                    let bytes = match self.cache.as_mut().and_then(|cache| cache.get(id)) {
                        Some(bytes) => bytes,
                        None => {
                            let started = Instant::now();
                            let result = self.fetch(id);
                            Timer::KvBlockFetch.record(started);
                            let bytes = result?;
                            if bytes.len() > BLOCK_BYTES {
                                return Err(Error::CorruptJournal);
                            }
                            Timer::KvBlockFetchBytes.record_value(bytes.len() as u64);
                            let bytes = Arc::new(bytes);
                            if let Some(cache) = &mut self.cache {
                                cache.insert(id, &bytes);
                            }
                            bytes
                        }
                    };
                    self.block = Some((id, bytes));
                }
                let start = offset as usize;
                self.block
                    .as_ref()
                    .unwrap()
                    .1
                    .get(start..start + len as usize)
                    .map(<[u8]>::to_vec)
                    .ok_or(Error::CorruptJournal)
            }
        }
    }
}

pub(super) fn restore(owner: &Tablet, checkpoint: SstCheckpoint) -> Result<(State, Disk), Error> {
    let bytes = owner.fetch(checkpoint.manifest)?;
    let (
        Manifest::V1 {
            tablet,
            base,
            history,
            leases,
        },
        [],
    ) = postcard::take_from_bytes(&bytes).map_err(|_| Error::CorruptJournal)?
    else {
        return Err(Error::CorruptJournal);
    };
    if tablet != owner.tablet || base.last_key != checkpoint.through {
        return Err(Error::CorruptJournal);
    }
    let mut state = State {
        base,
        history: Some(history),
        leases,
        values: ValueStorage::RaftJournal,
    };
    state.validate_checkpoint()?;
    let mut blocks = BTreeSet::new();
    for value in values(&state) {
        match &value.bytes {
            Payload::Inline(bytes) if bytes.is_empty() => (),
            Payload::Block { id, offset, len }
                if (SST_BIT..checkpoint.manifest).contains(id)
                    && *len != 0
                    && u64::from(*offset) + u64::from(*len) <= BLOCK_BYTES as u64 =>
            {
                blocks.insert(*id);
            }
            _ => return Err(Error::CorruptJournal),
        }
    }
    if blocks.len() >= MAX_SST_BLOCKS {
        return Err(Error::CorruptJournal);
    }
    Ok((
        state,
        Disk {
            checkpoint: Some(checkpoint),
        },
    ))
}

fn values(state: &State) -> impl Iterator<Item = &crate::kv::Value<Payload>> {
    state
        .keys
        .values()
        .chain(state.history.iter().flat_map(|history| history.values()))
}

pub(crate) struct CheckpointJob {
    storage: Storage,
    tablet: u64,
    epoch: u64,
    base: Option<u64>,
    state: State,
}

pub(crate) struct PreparedCheckpoint {
    base: Option<u64>,
    epoch: u64,
    checkpoint: SstCheckpoint,
    revision: u64,
    blocks: Vec<u64>,
    locations: BTreeMap<Payload, Payload>,
}

impl CheckpointJob {
    pub(super) fn capture(owner: &Tablet) -> Self {
        let start = Instant::now();
        let job = Self {
            storage: owner.storage.clone(),
            tablet: owner.tablet,
            epoch: owner.epoch,
            base: owner.disk.as_ref().unwrap().checkpoint.map(|c| c.manifest),
            state: owner.state.clone(),
        };
        Timer::KvCheckpointCapture.record(start);
        job
    }

    pub(crate) fn prepare(mut self, stopping: &AtomicBool) -> Result<PreparedCheckpoint, Error> {
        let start = Instant::now();
        let mut staging = Duration::ZERO;
        let mut locations = BTreeMap::new();
        let mut blocks = BTreeSet::new();
        let mut pending = Vec::new();
        let mut bytes = Vec::with_capacity(BLOCK_BYTES);
        let mut reader = Reader::for_shard(&self.storage, self.tablet, self.epoch);
        {
            let mut flush = |bytes: &mut Vec<u8>, pending: &mut Vec<(&Payload, u32)>| {
                if !bytes.is_empty() {
                    let id = self.stage(
                        std::mem::replace(bytes, Vec::with_capacity(BLOCK_BYTES)),
                        &mut staging,
                        stopping,
                    )?;
                    blocks.insert(id);
                    for (payload, offset) in pending.drain(..) {
                        locations.insert(
                            payload.clone(),
                            Payload::Block {
                                id,
                                offset,
                                len: payload.len() as u32,
                            },
                        );
                    }
                }
                Ok(())
            };
            // Fetch each journal record once, even if both the index and history refer to it.
            let payloads: BTreeSet<_> = values(&self.state).map(|value| &value.bytes).collect();
            for payload in payloads
                .iter()
                .copied()
                .filter(|p| !matches!(p, Payload::Block { .. }) && p.len() != 0)
            {
                if bytes.len() + payload.len() > BLOCK_BYTES {
                    flush(&mut bytes, &mut pending)?;
                }
                pending.push((payload, bytes.len() as u32));
                bytes.extend(reader.read(payload)?);
            }
            flush(&mut bytes, &mut pending)?;
            blocks.extend(payloads.into_iter().filter_map(|payload| match payload {
                Payload::Block { id, .. } => Some(*id),
                _ => None,
            }));
        }
        if blocks.len() >= MAX_SST_BLOCKS {
            return Err(Error::SnapshotTooLarge);
        }
        replace_locations(&mut self.state, &locations);
        let through = self.state.last_key;
        let revision = self.state.revision;
        let manifest = Manifest::V1 {
            tablet: self.tablet,
            base: std::mem::take(&mut self.state.base),
            history: self.state.history.take().unwrap(),
            leases: std::mem::take(&mut self.state.leases),
        };
        let size = postcard::experimental::serialized_size(&manifest)
            .map_err(|_| Error::SnapshotTooLarge)?;
        if size as u64 > DEFAULT_SEGMENT_BYTES - HEADER_SIZE as u64 {
            return Err(Error::SnapshotTooLarge);
        }
        let bytes = postcard::to_allocvec(&manifest).map_err(|_| Error::SnapshotTooLarge)?;
        let packing = start.elapsed().saturating_sub(staging);
        let manifest = self.stage(bytes, &mut staging, stopping)?;
        Timer::KvCheckpointPack.record_duration(packing);
        Timer::KvCheckpointStage.record_duration(staging);
        Ok(PreparedCheckpoint {
            base: self.base,
            epoch: self.epoch,
            checkpoint: SstCheckpoint { through, manifest },
            revision,
            blocks: blocks.into_iter().collect(),
            locations,
        })
    }

    fn stage(
        &self,
        bytes: Vec<u8>,
        staging: &mut Duration,
        stopping: &AtomicBool,
    ) -> Result<u64, Error> {
        if stopping.load(Ordering::Relaxed) {
            return Err(Error::Unavailable);
        }
        let start = Instant::now();
        let reply = self.storage.request(&BlobRequest::StageSst {
            tablet: self.tablet,
            epoch: self.epoch,
            base: self.base,
            bytes,
        });
        *staging += start.elapsed();
        match reply? {
            Response::SstStaged(key) if key >= SST_BIT => Ok(key),
            _ => Err(Error::OutcomeUnknown),
        }
    }
}

fn replace_locations(state: &mut State, locations: &BTreeMap<Payload, Payload>) {
    for value in state
        .base
        .keys
        .values_mut()
        .chain(state.history.iter_mut().flat_map(|h| h.values_mut()))
    {
        if let Some(location) = locations.get(&value.bytes) {
            value.bytes = location.clone();
        }
    }
}

pub(super) fn publish(owner: &mut Tablet, prepared: PreparedCheckpoint) -> Result<Reply, Error> {
    let PreparedCheckpoint {
        base,
        epoch,
        checkpoint,
        revision,
        blocks,
        locations,
    } = prepared;
    if owner.epoch != epoch || owner.disk.as_ref().unwrap().checkpoint.map(|c| c.manifest) != base {
        return Err(Error::OutcomeUnknown);
    }
    owner.reconcile = true;
    let publish = Instant::now();
    let response = owner.storage.request(&BlobRequest::PublishSst {
        tablet: owner.tablet,
        epoch: owner.epoch,
        base,
        checkpoint,
        blocks,
    });
    Timer::KvCheckpointPublish.record(publish);
    match response? {
        Response::SstPublished(published) if published == checkpoint => {
            // A write during staging can move an old value into history. Replace
            // every matching location, leaving newer journal entries and revisions intact.
            replace_locations(&mut owner.state, &locations);
            owner.disk.as_mut().unwrap().checkpoint = Some(checkpoint);
            if let Some(cache) = &mut owner.block_cache {
                cache.set_scope(None);
            }
            owner.snapshot_key = None;
            owner.reconcile = false;
            Ok(Reply::Snapshot {
                key: checkpoint.manifest,
                revision,
            })
        }
        _ => Err(Error::OutcomeUnknown),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sst_block_cache_evicts_lru_and_clears_on_scope_changes() {
        let mut cache = BlockCache::new(2);
        let first = SstCheckpoint {
            through: 3,
            manifest: SST_BIT + 4,
        };
        let next = SstCheckpoint {
            through: 5,
            manifest: SST_BIT + 6,
        };
        let bytes = Arc::new(vec![7]);
        cache.set_scope(Some((1, first)));
        cache.insert(1, &bytes);
        cache.insert(2, &bytes);
        assert!(Arc::ptr_eq(&cache.get(1).unwrap(), &bytes));
        cache.insert(3, &bytes);
        assert!(cache.get(2).is_none());
        cache.set_scope(Some((1, first)));
        assert!(cache.get(3).is_some());
        cache.set_scope(Some((1, next)));
        assert!(cache.get(3).is_none());
        cache.insert(3, &bytes);
        cache.set_scope(Some((2, next)));
        assert!(cache.get(3).is_none());
    }
}

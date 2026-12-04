//! KV value blocks published with the existing BlobStorage SST protocol.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::{BlobRequest, Response, ResponseBody, Tablet};
use crate::blobstorage::{MAX_SST_BLOCKS, SST_BIT, SstCheckpoint};
use crate::kv::{
    BaseState, Error, Journal, LeaseCommand, Mutation, Payload, Reply, State, history, lease,
};
use crate::{DEFAULT_SEGMENT_BYTES, HEADER_SIZE};

const BLOCK_BYTES: usize = 1024 * 1024;

#[derive(Default)]
pub(super) struct Disk {
    pub(super) checkpoint: Option<SstCheckpoint>,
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
    owner: &'a Tablet,
    journal: Option<(u64, Journal)>,
    block: Option<(u64, Vec<u8>)>,
}

impl<'a> Reader<'a> {
    pub(super) fn new(owner: &'a Tablet) -> Self {
        Self {
            owner,
            journal: None,
            block: None,
        }
    }

    pub(super) fn read(&mut self, payload: &Payload) -> Result<Vec<u8>, Error> {
        match *payload {
            Payload::Inline(ref bytes) => Ok(bytes.clone()),
            Payload::Journal {
                sequence,
                slot,
                len,
            } => {
                if self.journal.as_ref().is_none_or(|(id, _)| *id != sequence) {
                    let bytes = self.owner.fetch(sequence)?;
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
                    let bytes = self.owner.fetch(id)?;
                    if bytes.len() > BLOCK_BYTES {
                        return Err(Error::CorruptJournal);
                    }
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
        journal_values: true,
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

pub(super) fn snapshot(owner: &mut Tablet) -> ResponseBody {
    let previous = owner.disk.as_ref().unwrap().checkpoint;
    let through = owner.state.last_key;
    if through == 0 {
        return Err(Error::SnapshotRequired);
    }
    if let Some(checkpoint) = previous.filter(|checkpoint| checkpoint.through == through) {
        return Ok(Reply::Snapshot {
            key: checkpoint.manifest,
            revision: owner.state.revision,
        });
    }
    let base = previous.map(|checkpoint| checkpoint.manifest);
    let mut packed = BTreeMap::new();
    let mut blocks = BTreeSet::new();
    let mut pending = Vec::new();
    let mut bytes = Vec::with_capacity(BLOCK_BYTES);
    let mut reader = Reader::new(owner);
    // Order journal references by sequence so multiple values from one commit
    // share a fetch. Reuse locations shared by the live index and history.
    let payloads: BTreeSet<_> = values(&owner.state).map(|value| &value.bytes).collect();
    for payload in payloads {
        match payload {
            Payload::Block { id, .. } => {
                blocks.insert(*id);
            }
            _ if payload.len() != 0 => {
                if bytes.len() + payload.len() > BLOCK_BYTES {
                    flush(
                        owner,
                        base,
                        &mut bytes,
                        &mut pending,
                        &mut packed,
                        &mut blocks,
                    )?;
                }
                pending.push((payload, bytes.len() as u32));
                bytes.extend(reader.read(payload)?);
            }
            _ => (),
        }
    }
    flush(
        owner,
        base,
        &mut bytes,
        &mut pending,
        &mut packed,
        &mut blocks,
    )?;
    if blocks.len() >= MAX_SST_BLOCKS {
        return Err(Error::SnapshotTooLarge);
    }
    let mut next = owner.state.clone();
    for value in next
        .base
        .keys
        .values_mut()
        .chain(next.history.iter_mut().flat_map(|h| h.values_mut()))
    {
        if let Some(location) = packed.get(&value.bytes) {
            value.bytes = location.clone();
        }
    }
    let manifest = Manifest::V1 {
        tablet: owner.tablet,
        base: next.base,
        history: next.history.unwrap(),
        leases: next.leases,
    };
    let size =
        postcard::experimental::serialized_size(&manifest).map_err(|_| Error::SnapshotTooLarge)?;
    if size as u64 > DEFAULT_SEGMENT_BYTES - HEADER_SIZE as u64 {
        return Err(Error::SnapshotTooLarge);
    }
    let bytes = postcard::to_allocvec(&manifest).map_err(|_| Error::SnapshotTooLarge)?;
    let checkpoint = SstCheckpoint {
        through,
        manifest: stage(owner, base, bytes)?,
    };
    owner.reconcile = true;
    match owner.storage.request(&BlobRequest::PublishSst {
        tablet: owner.tablet,
        epoch: owner.epoch,
        base,
        checkpoint,
        blocks: blocks.into_iter().collect(),
    })? {
        Response::SstPublished(published) if published == checkpoint => {
            let Manifest::V1 {
                base,
                history,
                leases,
                ..
            } = manifest;
            owner.state = State {
                base,
                history: Some(history),
                leases,
                journal_values: true,
            };
            owner.disk.as_mut().unwrap().checkpoint = Some(checkpoint);
            owner.snapshot_key = None;
            owner.reconcile = false;
            Ok(Reply::Snapshot {
                key: checkpoint.manifest,
                revision: owner.state.revision,
            })
        }
        _ => Err(Error::OutcomeUnknown),
    }
}

fn flush<'a>(
    owner: &Tablet,
    base: Option<u64>,
    bytes: &mut Vec<u8>,
    pending: &mut Vec<(&'a Payload, u32)>,
    packed: &mut BTreeMap<&'a Payload, Payload>,
    blocks: &mut BTreeSet<u64>,
) -> Result<(), Error> {
    if !bytes.is_empty() {
        let id = stage(
            owner,
            base,
            std::mem::replace(bytes, Vec::with_capacity(BLOCK_BYTES)),
        )?;
        blocks.insert(id);
        for (payload, offset) in pending.drain(..) {
            packed.insert(
                payload,
                Payload::Block {
                    id,
                    offset,
                    len: payload.len() as u32,
                },
            );
        }
    }
    Ok(())
}

fn stage(owner: &Tablet, base: Option<u64>, bytes: Vec<u8>) -> Result<u64, Error> {
    match owner.storage.request(&BlobRequest::StageSst {
        tablet: owner.tablet,
        epoch: owner.epoch,
        base,
        bytes,
    })? {
        Response::SstStaged(key) if key >= SST_BIT => Ok(key),
        _ => Err(Error::OutcomeUnknown),
    }
}

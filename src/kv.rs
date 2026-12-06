//! KV tablets with etcd-style revisions and a local range router.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};

use serde::{Deserialize, Serialize};

use crate::blobstorage::Content;
use crate::{DEFAULT_SEGMENT_BYTES, HEADER_SIZE};

pub mod grpc;
mod history;
pub(crate) mod journal;
mod lease;
pub mod local;

pub use history::{Event, WatchBatch};
pub use lease::{LeaseCommand, LeaseResult};

const MAX_KEY: usize = 4 * 1024;
const MAX_VALUE: usize = 64 * 1024;
const MAX_OPS: usize = 32;
pub const MAX_RANGE: usize = 64;

#[derive(Debug, Serialize, Deserialize)]
pub enum Request {
    Get {
        key: Vec<u8>,
    },
    Range {
        prefix: Vec<u8>,
        after: Option<Vec<u8>>,
        limit: usize,
    },
    Put {
        request_id: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        request_id: u64,
        key: Vec<u8>,
    },
    Txn {
        request_id: u64,
        txn: Txn,
    },
    Snapshot,
    Compact,
    /// Bounded scan sent by the router to one shard owner.
    #[doc(hidden)]
    Scan {
        start: Vec<u8>,
        exclusive: bool,
        end: Option<Vec<u8>>,
        limit: usize,
    },
    /// Snapshot the shard containing this key.
    SnapshotShard {
        key: Vec<u8>,
    },
    /// Compact the shard containing this key.
    CompactShard {
        key: Vec<u8>,
    },
    GetAt {
        key: Vec<u8>,
        revision: u64,
    },
    RangeAt {
        prefix: Vec<u8>,
        after: Option<Vec<u8>>,
        limit: usize,
        revision: u64,
    },
    WatchPage {
        prefix: Vec<u8>,
        after_revision: Option<u64>,
    },
    Lease {
        route_key: Vec<u8>,
        request_id: u64,
        command: LeaseCommand,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    Get {
        revision: u64,
        entry: Option<Entry>,
    },
    Range {
        revision: u64,
        entries: Vec<Entry>,
        next: Option<Vec<u8>>,
    },
    Txn(TxnResult),
    Snapshot {
        key: u64,
        revision: u64,
    },
    Compacted {
        before: u64,
    },
    /// Ordered range page assembled from shard-local reads.
    ShardedRange {
        entries: Vec<Entry>,
        next: Option<Vec<u8>>,
    },
    Watch(WatchBatch),
    Lease(LeaseResult),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Error {
    InvalidInput,
    RequestConflict,
    StaleEpoch { current: u64 },
    Unavailable,
    OutcomeUnknown,
    CorruptJournal,
    Exhausted,
    SnapshotTooLarge,
    SnapshotRequired,
    CrossShardTransaction,
    Overloaded,
    RevisionCompacted { oldest: u64 },
    FutureRevision { current: u64 },
    CrossShardRange,
    LeaseNotFound,
    LeaseExpired,
    LeaseLimit,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub mod_revision: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Compare {
    pub key: Vec<u8>,
    /// Zero matches an absent key.
    pub mod_revision: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Mutation {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Txn {
    pub compares: Vec<Compare>,
    pub success: Vec<Mutation>,
    pub failure: Vec<Mutation>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TxnResult {
    /// True if every comparison matched, selecting the success branch.
    pub succeeded: bool,
    pub revision: u64,
    pub changed: usize,
}

// Append versions without changing the encoding of existing variants.
#[derive(Serialize, Deserialize)]
enum Journal {
    V1 {
        request_id: u64,
        txn: Txn,
        result: TxnResult,
    },
    Lease {
        request_id: Option<u64>,
        now_ms: u64,
        command: LeaseCommand,
    },
    PrepareSstTxn {
        attempt: u64,
        request_id: u64,
        txn: Txn,
        result: TxnResult,
    },
    FinishSstTxn {
        attempt: u64,
        commit: bool,
    },
    AdvanceSstCheckpoint,
}

#[derive(Serialize, Deserialize)]
enum Snapshot<T, H, L> {
    V1 {
        tablet: u64,
        state: T,
    },
    V2 {
        tablet: u64,
        state: T,
        history: H,
        leases: L,
    },
}

#[derive(Clone, Default)]
struct State {
    base: BaseState<Payload>,
    history: Option<history::History<Payload>>,
    leases: lease::Leases,
    values: ValueStorage,
}

#[derive(Clone, Copy, Default)]
enum ValueStorage {
    #[default]
    Inline,
    RaftJournal,
    QuorumJournal,
}

// Field order is part of Snapshot::V1's encoding.
#[derive(Clone, Serialize, Deserialize)]
struct BaseState<P> {
    revision: u64,
    last_key: u64,
    keys: BTreeMap<Vec<u8>, Value<P>>,
    requests: BTreeMap<u64, (Content, TxnResult)>,
}

impl<P> Default for BaseState<P> {
    fn default() -> Self {
        Self {
            revision: 0,
            last_key: 0,
            keys: BTreeMap::new(),
            requests: BTreeMap::new(),
        }
    }
}

impl<P> BaseState<P> {
    fn map<T>(self, mut convert: impl FnMut(P) -> T) -> BaseState<T> {
        BaseState {
            revision: self.revision,
            last_key: self.last_key,
            keys: self
                .keys
                .into_iter()
                .map(|(key, value)| (key, value.map(&mut convert)))
                .collect(),
            requests: self.requests,
        }
    }
}

impl std::ops::Deref for State {
    type Target = BaseState<Payload>;

    fn deref(&self) -> &Self::Target {
        &self.base
    }
}

impl std::ops::DerefMut for State {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.base
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Value<P = Vec<u8>> {
    bytes: P,
    mod_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum Payload {
    Inline(Vec<u8>),
    Journal {
        sequence: u64,
        slot: u8,
        len: u32,
    },
    Block {
        id: u64,
        offset: u32,
        len: u32,
    },
    DirectJournal {
        sequence: u64,
        slot: u8,
        len: u32,
        sha256: [u8; 32],
    },
}

impl Payload {
    fn len(&self) -> usize {
        match self {
            Self::Inline(bytes) => bytes.len(),
            Self::Journal { len, .. }
            | Self::Block { len, .. }
            | Self::DirectJournal { len, .. } => *len as usize,
        }
    }

    fn into_inline(self) -> Vec<u8> {
        match self {
            Self::Inline(bytes) => bytes,
            _ => unreachable!("legacy checkpoints contain only inline values"),
        }
    }

    fn inline(&self) -> Result<Vec<u8>, Error> {
        match self {
            Self::Inline(bytes) => Ok(bytes.clone()),
            _ => Err(Error::CorruptJournal),
        }
    }
}

impl<P> Value<P> {
    fn map<T>(self, convert: impl FnOnce(P) -> T) -> Value<T> {
        Value {
            bytes: convert(self.bytes),
            mod_revision: self.mod_revision,
        }
    }
}

impl Value<Payload> {
    fn resolve(
        &self,
        key: &[u8],
        read: &mut impl FnMut(&Payload) -> Result<Vec<u8>, Error>,
    ) -> Result<Entry, Error> {
        Ok(Entry {
            key: key.to_vec(),
            value: read(&self.bytes)?,
            mod_revision: self.mod_revision,
        })
    }
}

impl Value {
    fn entry(&self, key: &[u8]) -> Entry {
        Entry {
            key: key.to_vec(),
            value: self.bytes.clone(),
            mod_revision: self.mod_revision,
        }
    }
}

impl Mutation {
    fn key(&self) -> &[u8] {
        match self {
            Self::Put { key, .. } | Self::Delete { key } => key,
        }
    }
}

impl Txn {
    fn branch(&self, succeeded: bool) -> &[Mutation] {
        if succeeded {
            &self.success
        } else {
            &self.failure
        }
    }

    fn validate(&self) -> Result<(), Error> {
        if self.compares.len() > MAX_OPS || self.compares.iter().any(|c| !valid_key(&c.key)) {
            return Err(Error::InvalidInput);
        }
        for branch in [&self.success, &self.failure] {
            let mut unique = BTreeSet::new();
            if branch.len() > MAX_OPS
                || branch.iter().any(|op| {
                    !valid_key(op.key())
                        || !unique.insert(op.key())
                        || matches!(op, Mutation::Put { value, .. } if value.len() > MAX_VALUE)
                })
            {
                return Err(Error::InvalidInput);
            }
        }
        Ok(())
    }

    fn fingerprint(&self) -> Result<Content, Error> {
        let bytes = postcard::to_allocvec(self).map_err(|_| Error::InvalidInput)?;
        Ok(Content::of(&bytes))
    }
}

fn valid_key(key: &[u8]) -> bool {
    !key.is_empty() && key.len() <= MAX_KEY
}

fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let last = prefix.iter().rposition(|&byte| byte != u8::MAX)?;
    let mut end = prefix[..=last].to_vec();
    end[last] += 1;
    Some(end)
}

fn validate_range(prefix: &[u8], after: Option<&[u8]>, limit: usize) -> Result<(), Error> {
    if prefix.len() > MAX_KEY
        || !(1..=MAX_RANGE).contains(&limit)
        || after.is_some_and(|key| !valid_key(key) || !key.starts_with(prefix))
    {
        return Err(Error::InvalidInput);
    }
    Ok(())
}

impl State {
    fn enable_history(&mut self) {
        if self.history.is_none() {
            self.history = Some(history::History::new(self.revision));
        }
    }

    fn checkpoint(&self, tablet: u64) -> Result<Vec<u8>, Error> {
        debug_assert!(matches!(self.values, ValueStorage::Inline));
        let base = self.base.clone().map(Payload::into_inline);
        let history = self.history.clone().map(|h| h.map(Payload::into_inline));
        let snapshot = match &history {
            None => Snapshot::V1 {
                tablet,
                state: &base,
            },
            Some(history) => Snapshot::V2 {
                tablet,
                state: &base,
                history,
                leases: &self.leases,
            },
        };
        let size = postcard::experimental::serialized_size(&snapshot)
            .map_err(|_| Error::SnapshotTooLarge)?;
        if size as u64 > DEFAULT_SEGMENT_BYTES - HEADER_SIZE as u64 {
            return Err(Error::SnapshotTooLarge);
        }
        postcard::to_allocvec(&snapshot).map_err(|_| Error::SnapshotTooLarge)
    }

    fn restore(tablet: u64, key: u64, bytes: &[u8]) -> Result<Self, Error> {
        type Checkpoint = Snapshot<BaseState<Vec<u8>>, history::History<Vec<u8>>, lease::Leases>;
        let (snapshot, rest): (Checkpoint, _) =
            postcard::take_from_bytes(bytes).map_err(|_| Error::CorruptJournal)?;
        let (owner, base, history, leases) = match snapshot {
            Snapshot::V1 { tablet, state } => (tablet, state, None, lease::Leases::default()),
            Snapshot::V2 {
                tablet,
                state,
                history,
                leases,
            } => (tablet, state, Some(history), leases),
        };
        if !rest.is_empty() || owner != tablet || base.last_key.checked_add(1) != Some(key) {
            return Err(Error::CorruptJournal);
        }
        let mut state = Self {
            base: base.map(Payload::Inline),
            history: history.map(|history| history.map(Payload::Inline)),
            leases,
            values: ValueStorage::Inline,
        };
        state.validate_checkpoint()?;
        state.last_key = key;
        Ok(state)
    }

    fn validate_checkpoint(&mut self) -> Result<(), Error> {
        let base = &self.base;
        if base.requests.len() as u64 > base.last_key
            || base.revision > base.last_key
            || (self.history.is_none() && base.revision > base.requests.len() as u64)
            || base.keys.iter().any(|(key, value)| {
                !valid_key(key)
                    || value.bytes.len() > MAX_VALUE
                    || !(1..=base.revision).contains(&value.mod_revision)
            })
            || base.requests.values().any(|(_, result)| {
                result.revision > base.revision
                    || result.changed > MAX_OPS
                    || (result.changed != 0 && result.revision == 0)
            })
        {
            return Err(Error::CorruptJournal);
        }
        if let Some(history) = &mut self.history {
            history.restore(base)?;
            self.leases.restore(base)?;
        }
        Ok(())
    }

    fn get(
        &self,
        key: &[u8],
        mut read: impl FnMut(&Payload) -> Result<Vec<u8>, Error>,
    ) -> Result<Reply, Error> {
        if !valid_key(key) {
            return Err(Error::InvalidInput);
        }
        Ok(Reply::Get {
            revision: self.revision,
            entry: self
                .keys
                .get(key)
                .map(|value| value.resolve(key, &mut read))
                .transpose()?,
        })
    }

    fn range(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
        read: impl FnMut(&Payload) -> Result<Vec<u8>, Error>,
    ) -> Result<Reply, Error> {
        validate_range(prefix, after, limit)?;
        self.scan(
            after.unwrap_or(prefix),
            after.is_some(),
            prefix_end(prefix).as_deref(),
            limit,
            read,
        )
    }

    fn scan(
        &self,
        start: &[u8],
        exclusive: bool,
        end: Option<&[u8]>,
        limit: usize,
        mut read: impl FnMut(&Payload) -> Result<Vec<u8>, Error>,
    ) -> Result<Reply, Error> {
        if start.len() > MAX_KEY
            || !(1..=MAX_RANGE).contains(&limit)
            || end.is_some_and(|end| end.len() > MAX_KEY || end <= start)
        {
            return Err(Error::InvalidInput);
        }
        let start = if exclusive {
            Excluded(start)
        } else {
            Included(start)
        };
        let mut matching = self
            .keys
            .range::<[u8], _>((start, end.map_or(Unbounded, Excluded)));
        let entries: Vec<_> = matching
            .by_ref()
            .take(limit)
            .map(|(key, value)| value.resolve(key, &mut read))
            .collect::<Result<_, _>>()?;
        let next = if matching.next().is_some() {
            entries.last().map(|entry| entry.key.clone())
        } else {
            None
        };
        Ok(Reply::Range {
            revision: self.revision,
            entries,
            next,
        })
    }

    fn evaluate(&self, txn: &Txn) -> Result<TxnResult, Error> {
        evaluate(self.revision, txn, |key| {
            Ok(self.keys.get(key).map_or(0, |value| value.mod_revision))
        })
    }

    fn apply(
        &mut self,
        key: u64,
        request_id: u64,
        fingerprint: Content,
        txn: Txn,
        result: TxnResult,
    ) {
        let mutations = if result.succeeded {
            txn.success
        } else {
            txn.failure
        };
        self.apply_mutations(mutations, result.revision, key);
        self.last_key = key;
        self.requests.insert(request_id, (fingerprint, result));
    }

    fn apply_mutations(&mut self, mutations: Vec<Mutation>, revision: u64, sequence: u64) {
        let mut changes = Vec::new();
        for (slot, op) in mutations.into_iter().enumerate() {
            let (key, after) = match op {
                Mutation::Put { key, value } => (
                    key,
                    Some(Value {
                        bytes: match self.values {
                            ValueStorage::QuorumJournal if value.len() > journal::INLINE_BYTES => {
                                Payload::DirectJournal {
                                    sequence,
                                    slot: slot as u8,
                                    len: value.len() as u32,
                                    sha256: Content::of(&value).sha256,
                                }
                            }
                            ValueStorage::RaftJournal if !value.is_empty() => Payload::Journal {
                                sequence,
                                slot: slot as u8,
                                len: value.len() as u32,
                            },
                            _ => Payload::Inline(value),
                        },
                        mod_revision: revision,
                    }),
                ),
                Mutation::Delete { key } => (key, None),
            };
            if self.history.is_none() {
                match after {
                    Some(value) => {
                        self.base.keys.insert(key, value);
                    }
                    None => {
                        self.base.keys.remove(&key);
                    }
                }
                continue;
            }
            self.leases.detach(&key);
            let before = match &after {
                Some(value) => self.base.keys.insert(key.clone(), value.clone()),
                None => self.base.keys.remove(&key),
            };
            if before.is_some() || after.is_some() {
                changes.push(history::Change { key, before, after });
            }
        }
        if let Some(history) = &mut self.history
            && !changes.is_empty()
        {
            history.push(revision, changes);
        }
        self.revision = revision;
    }

    fn replay(&mut self, key: u64, bytes: &[u8]) -> Result<(), Error> {
        let (journal, rest) =
            postcard::take_from_bytes(bytes).map_err(|_| Error::CorruptJournal)?;
        if !rest.is_empty() {
            return Err(Error::CorruptJournal);
        }
        let (request_id, txn, result) = match journal {
            Journal::V1 {
                request_id,
                txn,
                result,
            } => (request_id, txn, result),
            Journal::Lease {
                request_id,
                now_ms,
                command,
            } => {
                return self.replay_lease(key, request_id, now_ms, command);
            }
            Journal::PrepareSstTxn { .. }
            | Journal::FinishSstTxn { .. }
            | Journal::AdvanceSstCheckpoint => {
                return Err(Error::CorruptJournal);
            }
        };
        if self.requests.contains_key(&request_id) || self.leases.requests.contains_key(&request_id)
        {
            return Err(Error::CorruptJournal);
        }
        txn.validate().map_err(|_| Error::CorruptJournal)?;
        if self.evaluate(&txn) != Ok(result) {
            return Err(Error::CorruptJournal);
        }
        let fingerprint = txn.fingerprint().map_err(|_| Error::CorruptJournal)?;
        self.apply(key, request_id, fingerprint, txn, result);
        Ok(())
    }
}

fn evaluate(
    revision: u64,
    txn: &Txn,
    mut mod_revision: impl FnMut(&[u8]) -> Result<u64, Error>,
) -> Result<TxnResult, Error> {
    let mut succeeded = true;
    for compare in &txn.compares {
        if mod_revision(&compare.key)? != compare.mod_revision {
            succeeded = false;
            break;
        }
    }
    let mut changed = 0;
    for op in txn.branch(succeeded) {
        if match op {
            Mutation::Put { .. } => true,
            Mutation::Delete { key } => mod_revision(key)? != 0,
        } {
            changed += 1;
        }
    }
    Ok(TxnResult {
        succeeded,
        revision: revision
            .checked_add(u64::from(changed != 0))
            .ok_or(Error::Exhausted)?,
        changed,
    })
}

//! KV tablets with etcd-style revisions and a local range router.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};

use serde::{Deserialize, Serialize};

use crate::blobstorage::Content;
use crate::{DEFAULT_SEGMENT_BYTES, HEADER_SIZE};

pub mod grpc;
mod history;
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

#[derive(Default)]
struct State {
    base: BaseState,
    history: Option<history::History>,
    leases: lease::Leases,
}

// Field order is part of Snapshot::V1's encoding.
#[derive(Default, Serialize, Deserialize)]
struct BaseState {
    revision: u64,
    last_key: u64,
    keys: BTreeMap<Vec<u8>, Value>,
    requests: BTreeMap<u64, (Content, TxnResult)>,
}

impl std::ops::Deref for State {
    type Target = BaseState;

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
struct Value {
    bytes: Vec<u8>,
    mod_revision: u64,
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
        let snapshot = match &self.history {
            None => Snapshot::V1 {
                tablet,
                state: &self.base,
            },
            Some(history) => Snapshot::V2 {
                tablet,
                state: &self.base,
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
        type Checkpoint = Snapshot<BaseState, history::History, lease::Leases>;
        let (snapshot, rest): (Checkpoint, _) =
            postcard::take_from_bytes(bytes).map_err(|_| Error::CorruptJournal)?;
        let (owner, mut base, mut history, mut leases) = match snapshot {
            Snapshot::V1 { tablet, state } => (tablet, state, None, lease::Leases::default()),
            Snapshot::V2 {
                tablet,
                state,
                history,
                leases,
            } => (tablet, state, Some(history), leases),
        };
        if !rest.is_empty()
            || owner != tablet
            || base.last_key.checked_add(1) != Some(key)
            || base.requests.len() as u64 > base.last_key
            || base.revision > base.last_key
            || (history.is_none() && base.revision > base.requests.len() as u64)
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
        if let Some(history) = &mut history {
            history.restore(&base)?;
            leases.restore(&base)?;
        }
        base.last_key = key;
        Ok(Self {
            base,
            history,
            leases,
        })
    }

    fn get(&self, key: &[u8]) -> Result<Reply, Error> {
        if !valid_key(key) {
            return Err(Error::InvalidInput);
        }
        Ok(Reply::Get {
            revision: self.revision,
            entry: self.keys.get(key).map(|value| value.entry(key)),
        })
    }

    fn range(&self, prefix: &[u8], after: Option<&[u8]>, limit: usize) -> Result<Reply, Error> {
        validate_range(prefix, after, limit)?;
        self.scan(
            after.unwrap_or(prefix),
            after.is_some(),
            prefix_end(prefix).as_deref(),
            limit,
        )
    }

    fn scan(
        &self,
        start: &[u8],
        exclusive: bool,
        end: Option<&[u8]>,
        limit: usize,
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
            .map(|(key, value)| value.entry(key))
            .collect();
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
        self.apply_mutations(mutations, result.revision);
        self.last_key = key;
        self.requests.insert(request_id, (fingerprint, result));
    }

    fn apply_mutations(&mut self, mutations: Vec<Mutation>, revision: u64) {
        let mut changes = Vec::new();
        for op in mutations {
            let (key, after) = match op {
                Mutation::Put { key, value } => (
                    key,
                    Some(Value {
                        bytes: value,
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

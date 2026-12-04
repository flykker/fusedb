use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound::{Excluded, Included, Unbounded};

use serde::{Deserialize, Serialize};

use super::{BaseState, Entry, Error, MAX_KEY, MAX_OPS, MAX_VALUE, Payload, Reply, State, Value};
use super::{prefix_end, valid_key, validate_range};

const MAX_REVISIONS: usize = 256;
const MAX_HISTORY_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Event {
    Put(Entry),
    Delete { key: Vec<u8> },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchBatch {
    /// All matching changes through this revision are covered by this cursor.
    pub revision: u64,
    pub events: Vec<Event>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Change<P> {
    pub key: Vec<u8>,
    pub before: Option<Value<P>>,
    pub after: Option<Value<P>>,
}

impl Change<Payload> {
    fn size(&self) -> usize {
        // Allow for metadata and count both values on overwrites.
        64 + self.key.len()
            + self.before.as_ref().map_or(0, |value| value.bytes.len())
            + self.after.as_ref().map_or(0, |value| value.bytes.len())
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct History<P> {
    oldest: u64,
    // The first batch is oldest + 1. Its before images cover oldest itself.
    batches: VecDeque<Vec<Change<P>>>,
    #[serde(skip)]
    bytes: usize,
}

impl<P> History<P> {
    pub(super) fn map<T>(self, mut convert: impl FnMut(P) -> T) -> History<T> {
        History {
            oldest: self.oldest,
            batches: self
                .batches
                .into_iter()
                .map(|batch| {
                    batch
                        .into_iter()
                        .map(|c| Change {
                            key: c.key,
                            before: c.before.map(|v| v.map(&mut convert)),
                            after: c.after.map(|v| v.map(&mut convert)),
                        })
                        .collect()
                })
                .collect(),
            bytes: self.bytes,
        }
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &Value<P>> {
        self.batches
            .iter()
            .flatten()
            .flat_map(|change| change.before.iter().chain(&change.after))
    }

    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut Value<P>> {
        self.batches
            .iter_mut()
            .flatten()
            .flat_map(|change| change.before.iter_mut().chain(&mut change.after))
    }
}

impl History<Payload> {
    pub fn new(oldest: u64) -> Self {
        Self {
            oldest,
            batches: VecDeque::new(),
            bytes: 0,
        }
    }

    pub fn push(&mut self, revision: u64, changes: Vec<Change<Payload>>) {
        debug_assert_eq!(self.oldest + self.batches.len() as u64 + 1, revision);
        self.bytes += changes.iter().map(Change::size).sum::<usize>();
        self.batches.push_back(changes);
        while self.batches.len() > MAX_REVISIONS || self.bytes > MAX_HISTORY_BYTES {
            let evicted = self.batches.pop_front().unwrap();
            self.bytes -= evicted.iter().map(Change::size).sum::<usize>();
            self.oldest += 1;
        }
    }

    pub fn restore(&mut self, base: &BaseState<Payload>) -> Result<(), Error> {
        if self.batches.len() > MAX_REVISIONS
            || self.oldest.checked_add(self.batches.len() as u64) != Some(base.revision)
        {
            return Err(Error::CorruptJournal);
        }
        let mut previous = BTreeMap::new();
        self.bytes = 0;
        for (index, batch) in self.batches.iter().enumerate().rev() {
            let revision = self.oldest + index as u64 + 1;
            if batch.is_empty() || batch.len() > MAX_OPS {
                return Err(Error::CorruptJournal);
            }
            let mut seen = BTreeSet::new();
            for change in batch {
                let key = change.key.as_slice();
                let current = previous
                    .get(key)
                    .copied()
                    .unwrap_or_else(|| base.keys.get(key));
                if !valid_key(key)
                    || !seen.insert(key)
                    || current != change.after.as_ref()
                    || (change.before.is_none() && change.after.is_none())
                    || change.before.as_ref().is_some_and(|value| {
                        value.bytes.len() > MAX_VALUE
                            || !(1..revision).contains(&value.mod_revision)
                    })
                    || change
                        .after
                        .as_ref()
                        .is_some_and(|value| value.mod_revision != revision)
                {
                    return Err(Error::CorruptJournal);
                }
                previous.insert(key, change.before.as_ref());
                self.bytes += change.size();
            }
        }
        if self.bytes > MAX_HISTORY_BYTES {
            return Err(Error::CorruptJournal);
        }
        Ok(())
    }

    fn offset(&self, revision: u64, current: u64) -> Result<usize, Error> {
        if revision < self.oldest {
            return Err(Error::RevisionCompacted {
                oldest: self.oldest,
            });
        }
        if revision > current {
            return Err(Error::FutureRevision { current });
        }
        Ok((revision - self.oldest) as usize)
    }
}

impl State {
    pub(super) fn get_at(
        &self,
        key: &[u8],
        revision: u64,
        mut read: impl FnMut(&Payload) -> Result<Vec<u8>, Error>,
    ) -> Result<Reply, Error> {
        if !valid_key(key) {
            return Err(Error::InvalidInput);
        }
        let history = self.history.as_ref().ok_or(Error::InvalidInput)?;
        let offset = history.offset(revision, self.revision)?;
        let value = history
            .batches
            .iter()
            .skip(offset)
            .flatten()
            .find(|change| change.key == key)
            .map_or_else(|| self.keys.get(key), |change| change.before.as_ref());
        Ok(Reply::Get {
            revision,
            entry: value
                .map(|value| value.resolve(key, &mut read))
                .transpose()?,
        })
    }

    pub(super) fn range_at(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
        revision: u64,
        mut read: impl FnMut(&Payload) -> Result<Vec<u8>, Error>,
    ) -> Result<Reply, Error> {
        validate_range(prefix, after, limit)?;
        let history = self.history.as_ref().ok_or(Error::InvalidInput)?;
        let offset = history.offset(revision, self.revision)?;
        if revision == self.revision {
            return self.range(prefix, after, limit, read);
        }

        // Merge current keys with before images from the first change to each key.
        let mut overrides = BTreeMap::new();
        for change in history.batches.iter().skip(offset).flatten() {
            let key = change.key.as_slice();
            if key.starts_with(prefix) && after.is_none_or(|after| key > after) {
                overrides.entry(key).or_insert(change.before.as_ref());
            }
        }
        let start = after.map_or(Included(prefix), Excluded);
        let end = prefix_end(prefix);
        let mut current = self
            .keys
            .range::<[u8], _>((start, end.as_deref().map_or(Unbounded, Excluded)))
            .map(|(key, value)| (key.as_slice(), value))
            .filter(|(key, _)| !overrides.contains_key(key))
            .peekable();
        let mut previous = overrides
            .iter()
            .filter_map(|(&key, &value)| value.map(|value| (key, value)))
            .peekable();
        let mut entries = Vec::new();
        let mut more = false;
        loop {
            let next = match (current.peek(), previous.peek()) {
                (Some((a, _)), Some((b, _))) if a < b => current.next(),
                (_, Some(_)) => previous.next(),
                _ => current.next(),
            };
            let Some((key, value)) = next else { break };
            if entries.len() == limit {
                more = true;
                break;
            }
            entries.push(value.resolve(key, &mut read)?);
        }
        let next = more.then(|| entries[limit - 1].key.clone());
        Ok(Reply::Range {
            revision,
            entries,
            next,
        })
    }

    pub(super) fn watch_page(
        &self,
        prefix: &[u8],
        after: Option<u64>,
        mut read: impl FnMut(&Payload) -> Result<Vec<u8>, Error>,
    ) -> Result<Reply, Error> {
        if prefix.len() > MAX_KEY {
            return Err(Error::InvalidInput);
        }
        let history = self.history.as_ref().ok_or(Error::InvalidInput)?;
        let mut page = WatchBatch {
            revision: self.revision,
            events: Vec::new(),
        };
        if let Some(after) = after {
            let offset = history.offset(after, self.revision)?;
            for (index, batch) in history.batches.iter().enumerate().skip(offset) {
                for change in batch.iter().filter(|change| change.key.starts_with(prefix)) {
                    page.events.push(match &change.after {
                        Some(value) => Event::Put(value.resolve(&change.key, &mut read)?),
                        None => Event::Delete {
                            key: change.key.clone(),
                        },
                    });
                }
                if !page.events.is_empty() {
                    page.revision = history.oldest + index as u64 + 1;
                    break;
                }
            }
        }
        Ok(Reply::Watch(page))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::{Mutation, Txn};

    fn put(state: &mut State, id: u64, key: &[u8], size: usize) {
        let txn = Txn {
            success: vec![Mutation::Put {
                key: key.to_vec(),
                value: vec![id as u8; size],
            }],
            ..Txn::default()
        };
        let result = state.evaluate(&txn).unwrap();
        state.apply(
            state.last_key + 1,
            id,
            txn.fingerprint().unwrap(),
            txn,
            result,
        );
    }

    #[test]
    fn history_eviction_keeps_an_exact_oldest_revision_after_restore() {
        for (count, size) in [(270, 1), (100, MAX_VALUE)] {
            let mut state = State::default();
            state.enable_history();
            for id in 1..=count {
                put(&mut state, id, b"key", size);
            }
            let Err(Error::RevisionCompacted { oldest }) = state.get_at(b"key", 0, Payload::inline)
            else {
                panic!("history did not advance its watermark");
            };
            if size == 1 {
                assert_eq!(oldest, count - MAX_REVISIONS as u64);
            } else {
                assert!(state.history.as_ref().unwrap().bytes <= MAX_HISTORY_BYTES);
            }
            let checkpoint = state.checkpoint(100).unwrap();
            let state = State::restore(100, count + 1, &checkpoint).unwrap();
            assert_eq!(
                state.watch_page(b"k", Some(oldest - 1), Payload::inline),
                Err(Error::RevisionCompacted { oldest })
            );
            assert!(
                matches!(state.get_at(b"key", oldest, Payload::inline), Ok(Reply::Get { revision, entry: Some(entry) })
                if revision == oldest && entry.value[0] == oldest as u8)
            );
            assert!(
                matches!(state.watch_page(b"absent", Some(oldest), Payload::inline), Ok(Reply::Watch(batch))
                if batch.revision == count && batch.events.is_empty())
            );
        }
    }

    #[test]
    fn legacy_checkpoint_sets_the_earliest_recoverable_revision() {
        let mut legacy = State::default();
        put(&mut legacy, 1, b"key", 1);
        let bytes = legacy.checkpoint(100).unwrap();
        assert_eq!(bytes[0], 0);
        let mut state = State::restore(100, 2, &bytes).unwrap();
        state.enable_history();
        put(&mut state, 2, b"key", 1);
        assert_eq!(
            state.get_at(b"key", 0, Payload::inline),
            Err(Error::RevisionCompacted { oldest: 1 })
        );
        assert!(
            matches!(state.get_at(b"key", 1, Payload::inline), Ok(Reply::Get { entry: Some(entry), .. }) if entry.value == [1])
        );
    }

    #[test]
    fn historical_range_merges_removed_and_new_keys_in_byte_order() {
        let mut state = State::default();
        state.enable_history();
        put(&mut state, 1, b"\xffa", 1);
        put(&mut state, 2, b"\xffc", 1);
        let txn = Txn {
            success: vec![
                Mutation::Delete {
                    key: b"\xffa".to_vec(),
                },
                Mutation::Delete {
                    key: b"missing".to_vec(),
                },
            ],
            ..Txn::default()
        };
        let result = state.evaluate(&txn).unwrap();
        state.apply(3, 3, txn.fingerprint().unwrap(), txn, result);
        put(&mut state, 4, b"\xffb", 1);
        assert!(
            matches!(state.range_at(b"\xff", None, 1, 2, Payload::inline), Ok(Reply::Range { entries, next: Some(next), .. })
            if entries[0].key == b"\xffa" && next == b"\xffa")
        );
        assert!(
            matches!(state.range_at(b"\xff", Some(b"\xffa"), 1, 2, Payload::inline), Ok(Reply::Range { entries, next: None, .. })
            if entries[0].key == b"\xffc")
        );
        assert!(
            matches!(state.watch_page(b"", Some(2), Payload::inline), Ok(Reply::Watch(batch)) if batch.revision == 3
            && batch.events == [Event::Delete { key: b"\xffa".to_vec() }])
        );
    }
}

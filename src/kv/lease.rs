use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::{BaseState, Content, Error, MAX_OPS, MAX_VALUE, Mutation, Payload, State, valid_key};

const MAX_TTL_MS: u64 = 24 * 60 * 60 * 1000;
const MAX_LEASES: usize = 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum LeaseCommand {
    /// The grant's request ID becomes the lease ID.
    Grant {
        ttl_ms: u64,
    },
    KeepAlive {
        lease_id: u64,
    },
    Revoke {
        lease_id: u64,
    },
    Put {
        lease_id: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    #[doc(hidden)]
    Expire {
        lease_id: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseResult {
    pub lease_id: u64,
    pub deadline_ms: Option<u64>,
    pub revision: u64,
    pub changed: usize,
}

#[derive(Clone, Serialize, Deserialize)]
struct Lease {
    ttl_ms: u64,
    deadline_ms: u64,
    keys: BTreeSet<Vec<u8>>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Leases {
    active: BTreeMap<u64, Lease>,
    pub requests: BTreeMap<u64, (Content, LeaseResult)>,
    #[serde(skip)]
    attached: BTreeMap<Vec<u8>, u64>,
    #[serde(skip)]
    deadlines: BTreeSet<(u64, u64)>,
}

impl LeaseCommand {
    pub(super) fn validate(&self, internal: bool) -> Result<(), Error> {
        match self {
            Self::Grant { ttl_ms } if !(1..=MAX_TTL_MS).contains(ttl_ms) => {
                Err(Error::InvalidInput)
            }
            Self::Put { key, value, .. } if !valid_key(key) || value.len() > MAX_VALUE => {
                Err(Error::InvalidInput)
            }
            Self::Expire { .. } if !internal => Err(Error::InvalidInput),
            _ => Ok(()),
        }
    }

    pub(super) fn fingerprint(&self) -> Result<Content, Error> {
        let bytes = postcard::to_allocvec(self).map_err(|_| Error::InvalidInput)?;
        Ok(Content::of(&bytes))
    }
}

impl Leases {
    pub(super) fn restore(&mut self, base: &BaseState<Payload>) -> Result<(), Error> {
        if self.active.len() > MAX_LEASES
            || self.requests.len() as u64 > base.last_key - base.requests.len() as u64
            || self.requests.iter().any(|(id, (_, result))| {
                base.requests.contains_key(id)
                    || result.revision > base.revision
                    || result.changed > MAX_OPS
            })
        {
            return Err(Error::CorruptJournal);
        }
        for (&id, lease) in &self.active {
            if !(1..=MAX_TTL_MS).contains(&lease.ttl_ms)
                || lease.deadline_ms < lease.ttl_ms
                || lease.keys.len() > MAX_OPS
                || !self.requests.get(&id).is_some_and(|(_, result)| {
                    result.lease_id == id
                        && result
                            .deadline_ms
                            .is_some_and(|original| original <= lease.deadline_ms)
                })
            {
                return Err(Error::CorruptJournal);
            }
            self.deadlines.insert((lease.deadline_ms, id));
            for key in &lease.keys {
                if !base.keys.contains_key(key) || self.attached.insert(key.clone(), id).is_some() {
                    return Err(Error::CorruptJournal);
                }
            }
        }
        Ok(())
    }

    pub(super) fn detach(&mut self, key: &[u8]) {
        if let Some(id) = self.attached.remove(key) {
            self.active.get_mut(&id).unwrap().keys.remove(key);
        }
    }

    pub(super) fn next(&self) -> Option<(u64, u64)> {
        self.deadlines.first().copied()
    }
}

impl State {
    pub(super) fn evaluate_lease(
        &self,
        request_id: Option<u64>,
        now_ms: u64,
        command: &LeaseCommand,
    ) -> Result<LeaseResult, Error> {
        if self.history.is_none()
            || request_id.is_none() != matches!(command, LeaseCommand::Expire { .. })
        {
            return Err(Error::InvalidInput);
        }
        command.validate(request_id.is_none())?;
        let (lease_id, deadline_ms, changed) = match command {
            LeaseCommand::Grant { ttl_ms } => {
                if self.leases.active.len() == MAX_LEASES {
                    return Err(Error::LeaseLimit);
                }
                (
                    request_id.unwrap(),
                    Some(now_ms.checked_add(*ttl_ms).ok_or(Error::Exhausted)?),
                    0,
                )
            }
            LeaseCommand::KeepAlive { lease_id } => {
                let lease = self.live_lease(*lease_id, now_ms)?;
                let deadline = now_ms.checked_add(lease.ttl_ms).ok_or(Error::Exhausted)?;
                (*lease_id, Some(deadline.max(lease.deadline_ms)), 0)
            }
            LeaseCommand::Revoke { lease_id } | LeaseCommand::Expire { lease_id } => {
                let lease = self
                    .leases
                    .active
                    .get(lease_id)
                    .ok_or(Error::LeaseNotFound)?;
                if request_id.is_none() && lease.deadline_ms > now_ms {
                    return Err(Error::InvalidInput);
                }
                (*lease_id, None, lease.keys.len())
            }
            LeaseCommand::Put { lease_id, key, .. } => {
                let lease = self.live_lease(*lease_id, now_ms)?;
                if lease.keys.len() == MAX_OPS && !lease.keys.contains(key) {
                    return Err(Error::LeaseLimit);
                }
                (*lease_id, Some(lease.deadline_ms), 1)
            }
        };
        Ok(LeaseResult {
            lease_id,
            deadline_ms,
            revision: self
                .revision
                .checked_add(u64::from(changed != 0))
                .ok_or(Error::Exhausted)?,
            changed,
        })
    }

    fn live_lease(&self, id: u64, now_ms: u64) -> Result<&Lease, Error> {
        let lease = self.leases.active.get(&id).ok_or(Error::LeaseNotFound)?;
        if lease.deadline_ms <= now_ms {
            return Err(Error::LeaseExpired);
        }
        Ok(lease)
    }

    pub(super) fn apply_lease(
        &mut self,
        sequence: u64,
        request: Option<(u64, Content)>,
        command: LeaseCommand,
        result: LeaseResult,
    ) {
        let id = result.lease_id;
        match command {
            LeaseCommand::Grant { ttl_ms } => {
                let deadline_ms = result.deadline_ms.unwrap();
                self.leases.active.insert(
                    id,
                    Lease {
                        ttl_ms,
                        deadline_ms,
                        keys: BTreeSet::new(),
                    },
                );
                self.leases.deadlines.insert((deadline_ms, id));
            }
            LeaseCommand::KeepAlive { .. } => {
                let lease = self.leases.active.get_mut(&id).unwrap();
                self.leases.deadlines.remove(&(lease.deadline_ms, id));
                lease.deadline_ms = result.deadline_ms.unwrap();
                self.leases.deadlines.insert((lease.deadline_ms, id));
            }
            LeaseCommand::Revoke { .. } | LeaseCommand::Expire { .. } => {
                let lease = self.leases.active.remove(&id).unwrap();
                self.leases.deadlines.remove(&(lease.deadline_ms, id));
                let mutations = lease
                    .keys
                    .into_iter()
                    .map(|key| {
                        self.leases.attached.remove(&key);
                        Mutation::Delete { key }
                    })
                    .collect();
                self.apply_mutations(mutations, result.revision, sequence);
            }
            LeaseCommand::Put { key, value, .. } => {
                self.apply_mutations(
                    vec![Mutation::Put {
                        key: key.clone(),
                        value,
                    }],
                    result.revision,
                    sequence,
                );
                self.leases
                    .active
                    .get_mut(&id)
                    .unwrap()
                    .keys
                    .insert(key.clone());
                self.leases.attached.insert(key, id);
            }
        }
        if let Some((id, fingerprint)) = request {
            self.leases.requests.insert(id, (fingerprint, result));
        }
        self.last_key = sequence;
    }

    pub(super) fn replay_lease(
        &mut self,
        sequence: u64,
        request_id: Option<u64>,
        now_ms: u64,
        command: LeaseCommand,
    ) -> Result<(), Error> {
        if request_id.is_some_and(|id| {
            self.requests.contains_key(&id) || self.leases.requests.contains_key(&id)
        }) {
            return Err(Error::CorruptJournal);
        }
        let result = self
            .evaluate_lease(request_id, now_ms, &command)
            .map_err(|_| Error::CorruptJournal)?;
        let request = match request_id {
            Some(id) => Some((
                id,
                command.fingerprint().map_err(|_| Error::CorruptJournal)?,
            )),
            None => None,
        };
        self.apply_lease(sequence, request, command, result);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::{Event, Journal, Reply};

    fn append(state: &mut State, request_id: Option<u64>, now_ms: u64, command: LeaseCommand) {
        let journal = Journal::Lease {
            request_id,
            now_ms,
            command,
        };
        let bytes = postcard::to_allocvec(&journal).unwrap();
        state.replay(state.last_key + 1, &bytes).unwrap();
    }

    #[test]
    fn replay_expires_all_attached_keys_together_at_the_durable_deadline() {
        let mut state = State::default();
        state.enable_history();
        append(&mut state, Some(1), 100, LeaseCommand::Grant { ttl_ms: 50 });
        for (id, key) in [(2, b"a"), (3, b"b")] {
            append(
                &mut state,
                Some(id),
                101,
                LeaseCommand::Put {
                    lease_id: 1,
                    key: key.to_vec(),
                    value: vec![7],
                },
            );
        }
        let bytes = state.checkpoint(100).unwrap();
        let mut owner = State::restore(100, 4, &bytes).unwrap();
        let renew = LeaseCommand::KeepAlive { lease_id: 1 };
        append(&mut owner, Some(4), 140, renew.clone());
        assert_eq!(owner.leases.next(), Some((190, 1)));
        assert_eq!(
            owner.evaluate_lease(Some(5), 190, &renew),
            Err(Error::LeaseExpired)
        );
        let expire = LeaseCommand::Expire { lease_id: 1 };
        assert_eq!(
            owner.evaluate_lease(None, 189, &expire),
            Err(Error::InvalidInput)
        );
        append(&mut owner, None, 190, expire);
        assert_eq!(owner.leases.next(), None);
        assert!(
            matches!(owner.watch_page(b"", Some(2), Payload::inline), Ok(Reply::Watch(batch)) if batch.revision == 3
            && batch.events == [Event::Delete { key: b"a".to_vec() }, Event::Delete { key: b"b".to_vec() }])
        );
        assert!(
            matches!(owner.get_at(b"b", 2, Payload::inline), Ok(Reply::Get { entry: Some(entry), .. }) if entry.value == [7])
        );
    }
}

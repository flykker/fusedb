//! Direct quorum publication of SQL shard records and immutable SST blocks.

use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use serde::{Deserialize, Serialize};

use super::super::journal::{Disks, check_reply, select_entry};
use super::Error;
use crate::blobstorage::journal::{Entry, Generation, MAX_RECORD, RETIRED_SST, Request, Response};
use crate::blobstorage::local::Client;
use crate::blobstorage::{Content, Member, SST_BIT, SstCheckpoint};

#[derive(Serialize, Deserialize)]
enum Snapshot {
    Manifest { tablet: u64, manifest: u64 },
    Retired { tablet: u64 },
}

#[derive(Clone)]
pub(super) struct Reader {
    client: Client,
    tablet: u64,
    generation: Generation,
    members: [Member; 3],
    pins: BTreeMap<u64, Content>,
}

impl Reader {
    pub(super) fn pin(&self, id: u64) -> Option<Content> {
        self.pins.get(&id).copied()
    }

    pub(super) fn fetch(&self, id: u64) -> Result<Vec<u8>, Error> {
        let content = *self.pins.get(&id).ok_or(Error::CorruptJournal)?;
        self.fetch_content(id, content)
    }

    fn fetch_content(&self, id: u64, content: Content) -> Result<Vec<u8>, Error> {
        for member in self.members {
            let reply = self.client.journal_request(
                member,
                Request::ReadEntry {
                    tablet: self.tablet,
                    generation: self.generation,
                    step: id,
                },
            );
            check_reply(&reply, &|r| matches!(r, Response::Record(_)))?;
            if let Response::Record(Some(entry)) = reply
                && Content::of(&entry.bytes) == content
            {
                return Ok(entry.bytes);
            }
        }
        Err(Error::Unavailable)
    }
}

pub(super) struct Writer {
    disks: Disks,
    tablet: u64,
    generation: Generation,
    next: Arc<AtomicU64>,
}

impl Writer {
    pub(super) fn stage(&mut self, bytes: &[u8]) -> Result<(u64, Content), Error> {
        if bytes.is_empty() || bytes.len() > MAX_RECORD {
            return Err(Error::SnapshotTooLarge);
        }
        // `try_update` is unavailable on the crate's minimum Rust version.
        #[allow(deprecated)]
        let previous = self
            .next
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| {
                id.checked_add(1).filter(|id| id & ((1 << 32) - 1) != 0)
            })
            .map_err(|_| Error::Exhausted)?;
        let (tablet, generation, id) = (self.tablet, self.generation, previous + 1);
        self.disks.quorum(
            || Request::StageSst {
                tablet,
                generation,
                id,
                bytes: bytes.to_vec(),
            },
            |r| *r == Response::Accepted,
        )?;
        Ok((id, Content::of(bytes)))
    }
}

pub(super) struct Journal {
    disks: Disks,
    reader: Reader,
    pending: Option<(u64, Vec<u8>)>,
    next: Arc<AtomicU64>,
    checkpoint: Option<Checkpoint>,
    collect: [Option<u64>; 3],
}

struct Checkpoint {
    through: u64,
    state: Vec<u8>,
    pins: Vec<(u64, Content)>,
}

impl Journal {
    pub(super) fn open(client: Client, tablet: u64) -> Result<(Self, [Member; 2], u64), Error> {
        let mut disks = Disks::new(client, tablet)?;
        let mut observed = 0;
        let (generation, blocked) = loop {
            let generation = disks
                .client
                .start_journal_generation(tablet, observed)
                .map_err(|_| Error::Unavailable)?;
            match disks.quorum(
                || Request::Block { tablet, generation },
                |r| matches!(r, Response::Blocked { .. }),
            ) {
                Ok(blocked) => break (generation, blocked),
                Err(Error::StaleEpoch { current }) if current > observed => observed = current,
                Err(error) => return Err(error),
            }
        };
        let members = blocked.each_ref().map(|(member, _)| *member);
        let mut head = 0;
        let mut selected = None;
        for (member, reply) in blocked {
            let Response::Blocked {
                head: local,
                checkpoint,
            } = reply
            else {
                unreachable!()
            };
            if checkpoint > local || local > RETIRED_SST {
                return Err(Error::CorruptJournal);
            }
            head = head.max(local);
            if checkpoint > 0 && selected.is_none_or(|(through, _)| through < checkpoint) {
                selected = Some((checkpoint, member));
            }
        }
        let mut ordered = disks.members;
        let local = ordered
            .iter()
            .position(|member| Some(*member) == disks.client.local_member())
            .unwrap();
        ordered.swap(0, local);
        let mut reader = Reader {
            client: disks.client.clone(),
            tablet,
            generation,
            members: ordered,
            pins: BTreeMap::new(),
        };
        let mut checkpoint = None;
        if let Some((through, member)) = selected {
            let reply = disks.client.journal_request(
                member,
                Request::ReadCheckpoint {
                    tablet,
                    generation,
                    through,
                },
            );
            check_reply(&reply, &|r| matches!(r, Response::Checkpoint { .. }))?;
            let Response::Checkpoint { state, pins } = reply else {
                return Err(Error::Unavailable);
            };
            reader.pins.extend(pins.iter().copied());
            checkpoint = Some(Checkpoint {
                through,
                state,
                pins,
            });
        }
        let next = generation
            .round
            .checked_mul(1 << 34)
            .and_then(|round| round.checked_add((generation.issuer - 1) << 32))
            .filter(|id| *id < SST_BIT)
            .ok_or(Error::Exhausted)?
            | SST_BIT;
        Ok((
            Self {
                disks,
                reader,
                pending: None,
                next: Arc::new(AtomicU64::new(next)),
                checkpoint,
                collect: [None; 3],
            },
            members,
            head,
        ))
    }

    pub(super) fn reader(&self) -> &Reader {
        &self.reader
    }

    pub(super) fn writer(&self) -> Result<Writer, Error> {
        let Reader {
            tablet,
            generation,
            ref client,
            ..
        } = self.reader;
        Ok(Writer {
            disks: Disks::new(client.clone(), tablet)?,
            tablet,
            generation,
            next: Arc::clone(&self.next),
        })
    }

    pub(super) fn checkpoint(&self) -> Result<Option<SstCheckpoint>, Error> {
        let Some(checkpoint) = &self.checkpoint else {
            return Ok(None);
        };
        let (snapshot, []): (Snapshot, _) =
            postcard::take_from_bytes(&checkpoint.state).map_err(|_| Error::CorruptJournal)?
        else {
            return Err(Error::CorruptJournal);
        };
        match snapshot {
            Snapshot::Manifest { tablet, manifest }
                if tablet == self.reader.tablet
                    && self.reader.pins.last_key_value().map(|(&id, _)| id) == Some(manifest)
                    && checkpoint.through < RETIRED_SST =>
            {
                Ok(Some(SstCheckpoint {
                    manifest,
                    through: checkpoint.through,
                }))
            }
            Snapshot::Retired { tablet }
                if tablet == self.reader.tablet
                    && checkpoint.through == RETIRED_SST
                    && checkpoint.pins.is_empty() =>
            {
                Err(Error::Unavailable)
            }
            _ => Err(Error::CorruptJournal),
        }
    }

    pub(super) fn validate_pins(&self, ids: impl Iterator<Item = u64>, manifest: u64) -> bool {
        let ids: Vec<_> = ids.collect();
        self.reader.pins.len() == ids.len() + 1
            && ids.iter().all(|id| self.reader.pins.contains_key(id))
            && self.reader.pins.contains_key(&manifest)
    }

    pub(super) fn page(
        &self,
        members: [Member; 2],
        first: u64,
        last: u64,
    ) -> Result<Vec<Entry>, Error> {
        let Reader {
            tablet,
            generation,
            ref client,
            ..
        } = self.reader;
        let request = || Request::ReadPage {
            tablet,
            generation,
            first,
            last,
        };
        let wait = client.start_remote_journal(members[1], request());
        let left = client.journal_request(members[0], request());
        let right = wait();
        let read = |reply| match reply {
            Response::Page { through, entries } if (first..=last).contains(&through) => {
                Ok((through, entries))
            }
            reply => {
                check_reply(&reply, &|_| false)?;
                Err(Error::Unavailable)
            }
        };
        let (left_end, left) = read(left)?;
        let (right_end, right) = read(right)?;
        let mut left = left.into_iter().peekable();
        let mut right = right.into_iter().peekable();
        (first..=left_end.min(right_end))
            .map(|step| {
                select_entry(
                    left.next_if(|(id, _)| *id == step).map(|(_, e)| e),
                    right.next_if(|(id, _)| *id == step).map(|(_, e)| e),
                )
            })
            .collect()
    }

    pub(super) fn barrier(&mut self) -> Result<(), Error> {
        let (tablet, generation) = (self.reader.tablet, self.reader.generation);
        self.disks.quorum(
            || Request::Inspect { tablet, generation },
            |r| *r == Response::Current,
        )?;
        Ok(())
    }

    pub(super) fn append(&mut self, step: u64, bytes: Vec<u8>) -> Result<(), Error> {
        if bytes.len() > MAX_RECORD {
            return Err(Error::InvalidInput);
        }
        assert!(self.pending.is_none());
        self.pending = Some((step, bytes));
        self.confirm()
    }

    fn confirm(&mut self) -> Result<(), Error> {
        let Some((step, bytes)) = &self.pending else {
            return Ok(());
        };
        let (tablet, generation) = (self.reader.tablet, self.reader.generation);
        self.disks
            .quorum(
                || Request::Accept {
                    tablet,
                    generation,
                    step: *step,
                    bytes: bytes.clone(),
                },
                |r| *r == Response::Accepted,
            )
            .map_err(|error| match error {
                Error::Unavailable => Error::OutcomeUnknown,
                error => error,
            })?;
        Ok(())
    }

    pub(super) fn finish_pending(&mut self) -> Result<Option<(u64, &[u8])>, Error> {
        self.confirm()?;
        Ok(self
            .pending
            .as_ref()
            .map(|(step, bytes)| (*step, bytes.as_slice())))
    }

    pub(super) fn appended(&mut self) {
        self.pending = None;
    }

    pub(super) fn confirm_checkpoint(&mut self) -> Result<(), Error> {
        if let Some(checkpoint) = self.checkpoint.take() {
            let result = self.install_quorum(&checkpoint);
            self.checkpoint = Some(checkpoint);
            result?;
        }
        Ok(())
    }

    pub(super) fn publish(
        &mut self,
        checkpoint: SstCheckpoint,
        pins: &BTreeMap<u64, Content>,
    ) -> Result<(), Error> {
        let state = Snapshot::Manifest {
            tablet: self.reader.tablet,
            manifest: checkpoint.manifest,
        };
        let checkpoint = Checkpoint {
            through: checkpoint.through,
            state: postcard::to_allocvec(&state).map_err(|_| Error::SnapshotTooLarge)?,
            pins: pins.iter().map(|(&id, &content)| (id, content)).collect(),
        };
        self.install_quorum(&checkpoint)?;
        self.reader.pins.clone_from(pins);
        self.checkpoint = Some(checkpoint);
        Ok(())
    }

    fn install_quorum(&mut self, checkpoint: &Checkpoint) -> Result<(), Error> {
        let (tablet, generation) = (self.reader.tablet, self.reader.generation);
        let request = || Request::InstallCheckpoint {
            tablet,
            generation,
            through: checkpoint.through,
            state: checkpoint.state.clone(),
            pins: checkpoint.pins.clone(),
        };
        loop {
            let replies = self.disks.quorum(request, |r| {
                matches!(r, Response::Installed | Response::MissingPins(_))
            })?;
            if replies
                .iter()
                .all(|(_, reply)| *reply == Response::Installed)
            {
                self.collect = self
                    .disks
                    .members
                    .map(|member| replies.iter().any(|(node, _)| *node == member).then_some(0));
                return Ok(());
            }
            for (member, reply) in replies {
                if let Response::MissingPins(ids) = reply {
                    if ids.is_empty() {
                        return Err(Error::CorruptJournal);
                    }
                    for id in ids {
                        let index = checkpoint
                            .pins
                            .binary_search_by_key(&id, |pin| pin.0)
                            .map_err(|_| Error::CorruptJournal)?;
                        let content = checkpoint.pins[index].1;
                        let bytes = self.reader.fetch_content(id, content)?;
                        let reply = self.disks.client.journal_request(
                            member,
                            Request::Repair {
                                tablet,
                                generation,
                                step: id,
                                content,
                                bytes,
                            },
                        );
                        check_reply(&reply, &|r| *r == Response::Accepted)?;
                        if reply != Response::Accepted {
                            return Err(Error::Unavailable);
                        }
                    }
                }
            }
        }
    }

    pub(super) fn gc_pending(&self) -> bool {
        self.collect.iter().any(Option::is_some)
    }

    pub(super) fn collect(&mut self) -> Result<(), Error> {
        let Some(checkpoint) = &self.checkpoint else {
            return Ok(());
        };
        let mut unavailable = false;
        let (tablet, generation, through) = (
            self.reader.tablet,
            self.reader.generation,
            checkpoint.through,
        );
        for (member, cursor) in self.disks.members.into_iter().zip(&mut self.collect) {
            let Some(after) = *cursor else {
                continue;
            };
            let reply = self.disks.client.journal_request(
                member,
                Request::Collect {
                    tablet,
                    generation,
                    through,
                    after,
                },
            );
            check_reply(&reply, &|r| matches!(r, Response::Collected { .. }))?;
            match reply {
                Response::Collected { next } => {
                    if next.is_some_and(|next| next <= after) {
                        return Err(Error::CorruptJournal);
                    }
                    *cursor = next;
                }
                // A peer loss must not stall memtable flushes. The next
                // checkpoint or owner recovery will schedule collection again.
                Response::Unavailable => {
                    unavailable = true;
                    *cursor = None;
                }
                _ => (),
            }
        }
        if through == RETIRED_SST && unavailable {
            return Err(Error::Unavailable);
        }
        Ok(())
    }

    pub(super) fn retire(client: Client, tablet: u64) -> Result<(), Error> {
        let (mut journal, _, _) = Self::open(client, tablet)?;
        let state = postcard::to_allocvec(&Snapshot::Retired { tablet })
            .map_err(|_| Error::CorruptJournal)?;
        let checkpoint = Checkpoint {
            through: RETIRED_SST,
            state,
            pins: Vec::new(),
        };
        journal.install_quorum(&checkpoint)?;
        // Two receipts authorize collection. Keep the catalog work item
        // until the non-quorum replica has fenced and collected its copy too.
        let mut missing = false;
        for (member, cursor) in journal.disks.members.into_iter().zip(&mut journal.collect) {
            if cursor.is_some() {
                continue;
            }
            let reply = journal.disks.client.journal_request(
                member,
                Request::InstallCheckpoint {
                    tablet,
                    generation: journal.reader.generation,
                    through: RETIRED_SST,
                    state: checkpoint.state.clone(),
                    pins: Vec::new(),
                },
            );
            check_reply(&reply, &|r| *r == Response::Installed)?;
            if reply == Response::Installed {
                *cursor = Some(0);
            } else {
                missing = true;
            }
        }
        journal.checkpoint = Some(checkpoint);
        while journal.gc_pending() {
            journal.collect()?;
        }
        if missing {
            Err(Error::Unavailable)
        } else {
            Ok(())
        }
    }
}

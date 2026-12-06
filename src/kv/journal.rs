//! Direct quorum journal for a single KV tablet.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::{
    Error, LeaseCommand, Mutation, Payload, Reply, Request, State, Txn, ValueStorage, local,
};
use crate::blobstorage::journal::{
    CHECKPOINT_REPAIR_PAGE, Entry, Generation, MAX_CHECKPOINT, Request as DiskRequest,
    Response as DiskReply, checkpoint_digest,
};
use crate::blobstorage::local::Client;
use crate::blobstorage::local::metrics::Timer;
use crate::blobstorage::{Content, Member};

// Each entry fully describes one state change, including the request identity.
// The same bytes can be adopted into a later generation during recovery.
#[derive(Serialize, Deserialize)]
enum Record {
    Txn {
        request_id: u64,
        txn: Txn,
    },
    Lease {
        request_id: Option<u64>,
        now_ms: u64,
        command: LeaseCommand,
    },
}

pub(crate) struct Owner {
    tablet: u64,
    generation: Generation,
    disks: Disks,
    state: State,
    pending: Option<Vec<u8>>,
    fenced: Option<u64>,
    checkpoint: Option<Checkpoint>,
    // A partly installed checkpoint must be retried byte-for-byte. Never
    // collect from it until two distinct replicas have acknowledged it.
    checkpoint_ready: bool,
    collect: [Option<u64>; 3],
    records: BTreeMap<u64, Content>,
}

pub(super) struct Disks {
    pub(super) client: Client,
    here: Member,
    pub(super) members: [Member; 3],
    peers: [Member; 2],
    failed: [Option<Instant>; 2],
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    tablet: u64,
    base: super::BaseState<Payload>,
    // Keep the KV encoding unchanged. The catalog uses its own encoding.
    history: super::history::History<Payload>,
    leases: super::lease::Leases,
}

struct Checkpoint {
    through: u64,
    state: Vec<u8>,
    pins: Vec<(u64, Content)>,
    digest: Content,
}

impl Checkpoint {
    fn new(through: u64, state: Vec<u8>, pins: Vec<(u64, Content)>) -> Self {
        let digest = checkpoint_digest(&state, &pins);
        Self {
            through,
            state,
            pins,
            digest,
        }
    }

    fn request(&self, tablet: u64, generation: Generation) -> DiskRequest {
        DiskRequest::InstallCheckpoint {
            tablet,
            generation,
            through: self.through,
            state: self.state.clone(),
            pins: self.pins.clone(),
        }
    }

    fn restore(&self, tablet: u64) -> Result<State, Error> {
        if tablet == crate::datashard::CATALOG {
            let ((owner, base), []): ((u64, super::BaseState<Payload>), _) =
                postcard::take_from_bytes(&self.state).map_err(|_| Error::CorruptJournal)?
            else {
                return Err(Error::CorruptJournal);
            };
            if owner != tablet
                || base.last_key != self.through
                || !self.pins.is_empty()
                || base
                    .keys
                    .values()
                    .any(|v| !matches!(v.bytes, Payload::Inline(_)))
            {
                return Err(Error::CorruptJournal);
            }
            let mut state = State {
                base,
                ..State::default()
            };
            state.validate_checkpoint()?;
            return Ok(state);
        }
        let (snapshot, []): (Snapshot, _) =
            postcard::take_from_bytes(&self.state).map_err(|_| Error::CorruptJournal)?
        else {
            return Err(Error::CorruptJournal);
        };
        if snapshot.tablet != tablet || snapshot.base.last_key != self.through {
            return Err(Error::CorruptJournal);
        }
        let mut state = State {
            base: snapshot.base,
            history: Some(snapshot.history),
            leases: snapshot.leases,
            values: ValueStorage::QuorumJournal,
        };
        state.validate_checkpoint()?;
        if !referenced_steps(&state)?
            .into_iter()
            .eq(self.pins.iter().map(|(step, _)| *step))
        {
            return Err(Error::CorruptJournal);
        }
        Ok(state)
    }
}

fn referenced_steps(state: &State) -> Result<BTreeSet<u64>, Error> {
    let mut steps = BTreeSet::new();
    let history = state.history.as_ref().ok_or(Error::CorruptJournal)?;
    for value in state.keys.values().chain(history.values()) {
        match &value.bytes {
            Payload::Inline(bytes) if bytes.len() <= INLINE_BYTES => (),
            &Payload::DirectJournal { sequence, len, .. }
                if (1..=state.last_key).contains(&sequence) && len as usize > INLINE_BYTES =>
            {
                steps.insert(sequence);
            }
            _ => return Err(Error::CorruptJournal),
        }
    }
    Ok(steps)
}

const PEER_BACKOFF: Duration = Duration::from_secs(15);
pub(super) const INLINE_BYTES: usize = 1024;

impl Disks {
    pub(super) fn new(client: Client, tablet: u64) -> Result<Self, Error> {
        let (here, members, explicit) =
            client.journal_members(tablet).ok_or(Error::InvalidInput)?;
        let mut others = if explicit {
            let index = members.iter().position(|&member| member == here).unwrap();
            [
                members[index],
                members[(index + 1) % 3],
                members[(index + 2) % 3],
            ]
        } else {
            members
        }
        .into_iter()
        .filter(|member| *member != here);
        Ok(Self {
            client,
            here,
            members,
            peers: [others.next().unwrap(), others.next().unwrap()],
            failed: [None, None],
        })
    }

    fn index(&self, member: Member) -> usize {
        self.members
            .iter()
            .position(|&node| node == member)
            .unwrap()
    }

    fn first_peer(&self) -> usize {
        let now = Instant::now();
        let failure = |i: usize| self.failed[i].filter(|at| now.duration_since(*at) < PEER_BACKOFF);
        usize::from(failure(0) > failure(1))
    }

    pub(super) fn quorum(
        &mut self,
        request: impl Fn() -> DiskRequest,
        is_success: impl Fn(&DiskReply) -> bool,
    ) -> Result<[(Member, DiskReply); 2], Error> {
        let first = self.first_peer();
        let client = &self.client;
        let here = self.here;
        let peer = self.peers[first];
        let wait = client.start_remote_journal(peer, request());
        let local = client.journal_request(here, request());
        let remote = wait();
        self.failed[first] = matches!(remote, DiskReply::Unavailable | DiskReply::NewerCheckpoint)
            .then(Instant::now);
        check_reply(&local, &is_success)?;
        check_reply(&remote, &is_success)?;
        let local_ok = is_success(&local);
        let remote_ok = is_success(&remote);
        if local_ok && remote_ok {
            return Ok([(here, local), (peer, remote)]);
        }
        if !local_ok && !remote_ok {
            return Err(Error::Unavailable);
        }
        let second = self.peers[1 - first];
        let other = self.client.journal_request(second, request());
        self.failed[1 - first] =
            matches!(other, DiskReply::Unavailable | DiskReply::NewerCheckpoint).then(Instant::now);
        check_reply(&other, &is_success)?;
        if !is_success(&other) {
            return Err(Error::Unavailable);
        }
        Ok([
            if local_ok {
                (here, local)
            } else {
                (peer, remote)
            },
            (second, other),
        ])
    }
}

pub(super) fn check_reply(
    reply: &DiskReply,
    is_success: &impl Fn(&DiskReply) -> bool,
) -> Result<(), Error> {
    match reply {
        DiskReply::Fenced(generation) => Err(Error::StaleEpoch {
            current: generation.round,
        }),
        DiskReply::Unavailable | DiskReply::NewerCheckpoint => Ok(()),
        _ if is_success(reply) => Ok(()),
        _ => Err(Error::CorruptJournal),
    }
}

impl Owner {
    pub(crate) fn open(client: Client, tablet: u64, observed: u64) -> Result<Self, Error> {
        let disks = Disks::new(client, tablet)?;
        let generation = disks
            .client
            .start_journal_generation(tablet, observed)
            .map_err(|_| Error::Unavailable)?;
        let mut state = State::default();
        if tablet != crate::datashard::CATALOG {
            state.values = ValueStorage::QuorumJournal;
            state.enable_history();
        }
        let mut owner = Self {
            tablet,
            generation,
            disks,
            state,
            pending: None,
            fenced: None,
            checkpoint: None,
            checkpoint_ready: false,
            collect: [None; 3],
            records: BTreeMap::new(),
        };
        let started = Instant::now();
        let result = owner.recover();
        Timer::KvJournalRecover.record(started);
        result?;
        Ok(owner)
    }

    fn recover(&mut self) -> Result<(), Error> {
        let Self {
            tablet, generation, ..
        } = *self;
        let started = Instant::now();
        let replies = self.disks.quorum(
            || DiskRequest::Block { tablet, generation },
            |reply| matches!(reply, DiskReply::Blocked { .. }),
        );
        Timer::KvJournalBlock.record(started);
        let replies = replies?;
        let members = replies.each_ref().map(|(member, _)| *member);
        let mut head = 0;
        let mut selected = None;
        for (member, reply) in replies {
            let DiskReply::Blocked {
                head: replica_head,
                checkpoint,
            } = reply
            else {
                unreachable!()
            };
            if checkpoint > replica_head {
                return Err(Error::CorruptJournal);
            }
            head = head.max(replica_head);
            if checkpoint > 0 && selected.is_none_or(|(through, _)| checkpoint > through) {
                selected = Some((checkpoint, member));
            }
        }
        if let Some((through, member)) = selected {
            let reply = self.disks.client.journal_request(
                member,
                DiskRequest::ReadCheckpoint {
                    tablet,
                    generation,
                    through,
                },
            );
            check_reply(&reply, &|r| matches!(r, DiskReply::Checkpoint { .. }))?;
            let DiskReply::Checkpoint { state, pins } = reply else {
                return Err(Error::Unavailable);
            };
            let checkpoint = Checkpoint::new(through, state, pins);
            self.state = checkpoint.restore(tablet)?;
            self.records.extend(checkpoint.pins.iter().copied());
            self.checkpoint = Some(checkpoint);
        }
        while self.state.last_key < head {
            let first = self.state.last_key + 1;
            let request = || DiskRequest::ReadPage {
                tablet,
                generation,
                first,
                last: head,
            };
            let read = |reply| match reply {
                DiskReply::Page { through, entries } if (first..=head).contains(&through) => {
                    Ok((through, entries))
                }
                reply => {
                    check_reply(&reply, &|_| false)?;
                    Err(Error::Unavailable)
                }
            };
            // The local replica, when present, is the first quorum member.
            let [a, b] = members;
            let wait = self.disks.client.start_remote_journal(b, request());
            let left = read(self.disks.client.journal_request(a, request()));
            let right = read(wait());
            let (left_end, left) = left?;
            let (right_end, right) = right?;
            let mut left = left.into_iter().peekable();
            let mut right = right.into_iter().peekable();
            for step in first..=left_end.min(right_end) {
                // The blocked quorum intersects every write quorum. Each
                // successor proves that its predecessor had durable receipts.
                let left = left
                    .next_if(|(key, _)| *key == step)
                    .map(|(_, entry)| entry);
                let right = right
                    .next_if(|(key, _)| *key == step)
                    .map(|(_, entry)| entry);
                let selected = select_entry(left, right)?;
                if step == head {
                    self.accept(step, &selected.bytes)?;
                }
                apply(&mut self.state, step, &selected.bytes)?;
                self.records.insert(step, Content::of(&selected.bytes));
            }
        }
        self.barrier()
    }

    fn barrier(&mut self) -> Result<(), Error> {
        let Self {
            tablet, generation, ..
        } = *self;
        let started = Instant::now();
        let result = self.disks.quorum(
            || DiskRequest::Inspect { tablet, generation },
            |reply| matches!(reply, DiskReply::Current),
        );
        Timer::KvJournalReadBarrier.record(started);
        result.map(|_| ())
    }

    fn accept(&mut self, step: u64, bytes: &[u8]) -> Result<(), Error> {
        let Self {
            tablet, generation, ..
        } = *self;
        let started = Instant::now();
        let result = self.disks.quorum(
            || DiskRequest::Accept {
                tablet,
                generation,
                step,
                bytes: bytes.to_vec(),
            },
            |reply| matches!(reply, DiskReply::Accepted),
        );
        Timer::KvJournalAccept.record(started);
        result.map(|_| ())
    }

    pub(crate) fn handle(&mut self, request: Request) -> Result<Reply, Error> {
        if let Some(current) = self.fenced {
            return Err(Error::StaleEpoch { current });
        }
        let result = self.handle_current(request);
        if let Err(Error::StaleEpoch { current }) = result {
            self.fenced = Some(current);
        }
        result
    }

    fn handle_current(&mut self, request: Request) -> Result<Reply, Error> {
        self.finish_pending()?;
        match request {
            Request::Put {
                request_id,
                key,
                value,
            } => self.txn(
                request_id,
                Txn {
                    success: vec![Mutation::Put { key, value }],
                    ..Txn::default()
                },
            ),
            Request::Delete { request_id, key } => self.txn(
                request_id,
                Txn {
                    success: vec![Mutation::Delete { key }],
                    ..Txn::default()
                },
            ),
            Request::Txn { request_id, txn } => self.txn(request_id, txn),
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
                self.lease(Some(request_id), command)
            }
            request => {
                self.barrier()?;
                let mut reader = Reader::new(&mut self.disks, self.tablet, self.generation);
                let read = |payload: &Payload| reader.read(payload);
                // Reads are linearized by the barrier. If a subsequent fetch
                // reports a higher promise, fail rather than returning bytes
                // from a slot whose contents we no longer control.
                match request {
                    Request::Get { key } => self.state.get(&key, read),
                    Request::Range {
                        prefix,
                        after,
                        limit,
                    } => self.state.range(&prefix, after.as_deref(), limit, read),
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
                    Request::Scan {
                        start,
                        exclusive,
                        end,
                        limit,
                    } => self
                        .state
                        .scan(&start, exclusive, end.as_deref(), limit, read),
                    _ => Err(Error::InvalidInput),
                }
            }
        }
    }

    fn txn(&mut self, request_id: u64, txn: Txn) -> Result<Reply, Error> {
        txn.validate()?;
        if self.state.leases.requests.contains_key(&request_id) {
            self.barrier()?;
            return Err(Error::RequestConflict);
        }
        let fingerprint = txn.fingerprint()?;
        if let Some(&(original, result)) = self.state.requests.get(&request_id) {
            self.barrier()?;
            return if fingerprint == original {
                Ok(Reply::Txn(result))
            } else {
                Err(Error::RequestConflict)
            };
        }
        if let Err(error) = self.state.evaluate(&txn) {
            self.barrier()?;
            return Err(error);
        }
        self.commit(Record::Txn { request_id, txn })
    }

    fn lease(&mut self, request_id: Option<u64>, command: LeaseCommand) -> Result<Reply, Error> {
        if let Some(id) = request_id {
            if self.state.requests.contains_key(&id) {
                self.barrier()?;
                return Err(Error::RequestConflict);
            }
            if let Some(&(original, result)) = self.state.leases.requests.get(&id) {
                self.barrier()?;
                return if original == command.fingerprint()? {
                    Ok(Reply::Lease(result))
                } else {
                    Err(Error::RequestConflict)
                };
            }
        }
        let now_ms = local::unix_ms()?;
        if let Err(error) = self.state.evaluate_lease(request_id, now_ms, &command) {
            self.barrier()?;
            return Err(error);
        }
        self.commit(Record::Lease {
            request_id,
            now_ms,
            command,
        })
    }

    pub(crate) fn tick(&mut self) {
        if self.fenced.is_some() {
            return;
        }
        let result = (|| {
            self.finish_pending()?;
            if let Some((deadline, lease_id)) = self.state.leases.next()
                && deadline <= local::unix_ms()?
            {
                self.lease(None, LeaseCommand::Expire { lease_id })?;
            }
            Ok(())
        })();
        if let Err(Error::StaleEpoch { current }) = result {
            self.fenced = Some(current);
        }
    }

    pub(crate) fn maintain(&mut self, interval: u64) -> Result<(), Error> {
        if let Some(current) = self.fenced {
            return Err(Error::StaleEpoch { current });
        }
        let result = self.maintain_current(interval);
        if let Err(Error::StaleEpoch { current }) = result {
            self.fenced = Some(current);
        }
        result
    }

    fn maintain_current(&mut self, interval: u64) -> Result<(), Error> {
        self.finish_pending()?;
        let through = self.state.last_key;
        let previous = self.checkpoint.as_ref().map_or(0, |c| c.through);
        if (self.checkpoint.is_none() || self.checkpoint_ready) && through - previous >= interval {
            self.prepare_checkpoint()?;
        }
        let Some(checkpoint) = self.checkpoint.as_ref() else {
            return Ok(());
        };
        let tablet = self.tablet;
        let generation = self.generation;
        if !self.checkpoint_ready {
            let installed = self.disks.quorum(
                || checkpoint.request(tablet, generation),
                |r| matches!(r, DiskReply::Installed | DiskReply::MissingPins(_)),
            )?;
            if !installed
                .iter()
                .all(|(_, reply)| *reply == DiskReply::Installed)
            {
                for (member, reply) in installed {
                    if let DiskReply::MissingPins(steps) = reply {
                        self.repair_pins(member, checkpoint, steps)?;
                    }
                }
                return Ok(());
            }
            for (member, _) in installed {
                self.collect[self.disks.index(member)] = Some(0);
            }
            self.checkpoint_ready = true;
            self.records.retain(|step, _| {
                *step > checkpoint.through
                    || checkpoint.pins.binary_search_by_key(step, |p| p.0).is_ok()
            });
        }
        // Bound each pass per disk. A fresh checkpoint or owner restart may
        // rescan retained records; deleting already-collected rows is harmless.
        for (index, member) in self.disks.members.into_iter().enumerate() {
            let cursor = &mut self.collect[index];
            let Some(after) = *cursor else { continue };
            let reply = self.disks.client.journal_request(
                member,
                DiskRequest::Collect {
                    tablet,
                    generation,
                    through: checkpoint.through,
                    after,
                },
            );
            check_reply(&reply, &|r| matches!(r, DiskReply::Collected { .. }))?;
            if let DiskReply::Collected { next } = reply {
                if next.is_some_and(|next| next <= after || next >= checkpoint.through) {
                    return Err(Error::CorruptJournal);
                }
                *cursor = next;
            }
        }
        Ok(())
    }

    fn prepare_checkpoint(&mut self) -> Result<(), Error> {
        let through = self.state.last_key;
        if self.tablet == crate::datashard::CATALOG {
            let snapshot = (self.tablet, &self.state.base);
            if postcard::experimental::serialized_size(&snapshot)
                .map_err(|_| Error::SnapshotTooLarge)?
                > MAX_CHECKPOINT
            {
                return Err(Error::SnapshotTooLarge);
            }
            let state = postcard::to_allocvec(&snapshot).map_err(|_| Error::SnapshotTooLarge)?;
            self.checkpoint = Some(Checkpoint::new(through, state, Vec::new()));
            self.checkpoint_ready = false;
            self.collect = [None; 3];
            return Ok(());
        }
        let pins = referenced_steps(&self.state)?
            .into_iter()
            .map(|step| {
                self.records
                    .get(&step)
                    .copied()
                    .map(|content| (step, content))
                    .ok_or(Error::CorruptJournal)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let snapshot = Snapshot {
            tablet: self.tablet,
            base: self.state.base.clone(),
            history: self.state.history.clone().ok_or(Error::CorruptJournal)?,
            leases: self.state.leases.clone(),
        };
        let size = postcard::experimental::serialized_size(&snapshot)
            .map_err(|_| Error::SnapshotTooLarge)?;
        if size.saturating_add(pins.len().saturating_mul(52)) > MAX_CHECKPOINT {
            return Err(Error::SnapshotTooLarge);
        }
        let state = postcard::to_allocvec(&snapshot).map_err(|_| Error::SnapshotTooLarge)?;
        self.checkpoint = Some(Checkpoint::new(through, state, pins));
        self.checkpoint_ready = false;
        self.collect = [None; 3];
        Ok(())
    }

    pub(crate) fn repair_page(
        &mut self,
        target: Member,
        after: Option<u64>,
        audit: bool,
    ) -> Result<super::grpc::JournalRepair, Error> {
        if !self.disks.members.contains(&target) {
            return Err(Error::InvalidInput);
        }
        if let Some(current) = self.fenced {
            return Err(Error::StaleEpoch { current });
        }
        let result = self.repair_page_current(target, after, audit);
        if let Err(Error::StaleEpoch { current }) = result {
            self.fenced = Some(current);
        }
        result
    }

    fn repair_page_current(
        &mut self,
        target: Member,
        after: Option<u64>,
        audit: bool,
    ) -> Result<super::grpc::JournalRepair, Error> {
        use std::ops::Bound::{Excluded, Unbounded};
        const PAGE: usize = 16;
        if audit {
            if self.pending.is_some() {
                return Err(Error::OutcomeUnknown);
            }
        } else {
            self.finish_pending()?;
        }
        self.barrier()?;
        if self.checkpoint.is_some() && !self.checkpoint_ready {
            return Err(Error::Unavailable);
        }
        let tablet = self.tablet;
        let generation = self.generation;
        let head = self.state.last_key;
        let mut missing = 0;
        let mut copied = 0;
        let mut steps = self
            .records
            .range((Excluded(after.unwrap_or(0)), Unbounded));
        let mut last = None;
        for (&step, &content) in steps.by_ref().take(PAGE) {
            last = Some(step);
            if present(self.disks.client.journal_request(
                target,
                DiskRequest::Probe {
                    tablet,
                    generation,
                    step,
                    content,
                },
            ))? {
                continue;
            }
            missing += 1;
            if !audit {
                copied += u32::from(self.copy_record(target, step, content)?);
            }
        }
        let next = if steps.next().is_some() { last } else { None };
        // Audit on the first page; install only after the scan has copied
        // the keep set to this disk.
        if let Some(checkpoint) = &self.checkpoint
            && (if audit {
                after.is_none()
            } else {
                next.is_none()
            })
            && !present(self.disks.client.journal_request(
                target,
                DiskRequest::ProbeCheckpoint {
                    tablet,
                    generation,
                    through: checkpoint.through,
                    digest: checkpoint.digest,
                },
            ))?
        {
            missing += 1;
            if !audit {
                let reply = self
                    .disks
                    .client
                    .journal_request(target, checkpoint.request(tablet, generation));
                check_reply(&reply, &|r| {
                    matches!(r, DiskReply::Installed | DiskReply::MissingPins(_))
                })?;
                if reply != DiskReply::Installed {
                    return Err(Error::Unavailable);
                }
                copied += 1;
                self.collect[self.disks.index(target)] = Some(0);
            }
        }
        Ok(super::grpc::JournalRepair {
            head,
            checkpoint: self.checkpoint.as_ref().map_or(0, |c| c.through),
            missing,
            copied,
            next,
        })
    }

    fn repair_pins(
        &self,
        target: Member,
        checkpoint: &Checkpoint,
        steps: Vec<u64>,
    ) -> Result<(), Error> {
        if steps.is_empty()
            || steps.len() > CHECKPOINT_REPAIR_PAGE
            || !steps.windows(2).all(|p| p[0] < p[1])
        {
            return Err(Error::CorruptJournal);
        }
        for step in steps {
            let index = checkpoint
                .pins
                .binary_search_by_key(&step, |p| p.0)
                .map_err(|_| Error::CorruptJournal)?;
            self.copy_record(target, step, checkpoint.pins[index].1)?;
        }
        Ok(())
    }

    fn copy_record(&self, target: Member, step: u64, content: Content) -> Result<bool, Error> {
        let bytes = self.fetch_record(target, step, content)?;
        let already_present = present(self.disks.client.journal_request(
            target,
            DiskRequest::Repair {
                tablet: self.tablet,
                generation: self.generation,
                step,
                content,
                bytes,
            },
        ))?;
        Ok(!already_present)
    }

    fn fetch_record(&self, target: Member, step: u64, content: Content) -> Result<Vec<u8>, Error> {
        let mut unavailable = false;
        for member in [self.disks.here, self.disks.peers[0], self.disks.peers[1]] {
            if member == target {
                continue;
            }
            let reply = self.disks.client.journal_request(
                member,
                DiskRequest::ReadEntry {
                    tablet: self.tablet,
                    generation: self.generation,
                    step,
                },
            );
            check_reply(&reply, &|r| matches!(r, DiskReply::Record(_)))?;
            match reply {
                DiskReply::Record(Some(entry)) if Content::of(&entry.bytes) == content => {
                    return Ok(entry.bytes);
                }
                DiskReply::Unavailable => unavailable = true,
                _ => (),
            }
        }
        Err(if unavailable {
            Error::Unavailable
        } else {
            Error::CorruptJournal
        })
    }

    fn commit(&mut self, record: Record) -> Result<Reply, Error> {
        let bytes = postcard::to_allocvec(&record).map_err(|_| Error::InvalidInput)?;
        if bytes.len() > crate::blobstorage::journal::MAX_RECORD {
            return Err(Error::InvalidInput);
        }
        self.pending = Some(bytes);
        self.finish_pending()?.ok_or(Error::CorruptJournal)
    }

    fn finish_pending(&mut self) -> Result<Option<Reply>, Error> {
        let Some(bytes) = self.pending.take() else {
            return Ok(None);
        };
        let step = self.state.last_key.checked_add(1).ok_or(Error::Exhausted)?;
        if let Err(error) = self.accept(step, &bytes) {
            self.pending = Some(bytes);
            return Err(match error {
                Error::Unavailable => Error::OutcomeUnknown,
                Error::StaleEpoch { current } => {
                    self.fenced = Some(current);
                    Error::OutcomeUnknown
                }
                error => error,
            });
        }
        match apply(&mut self.state, step, &bytes) {
            Ok(reply) => {
                self.records.insert(step, Content::of(&bytes));
                Ok(Some(reply))
            }
            Err(error) => {
                // Never propose another value at a step with two receipts.
                self.pending = Some(bytes);
                Err(error)
            }
        }
    }

    pub(crate) fn catalog_barrier(&mut self) -> Result<(), Error> {
        self.finish_pending()?;
        self.barrier()
    }

    pub(crate) fn catalog_get(&self, key: &[u8]) -> Result<Option<super::Entry>, Error> {
        let Reply::Get { entry, .. } = self.state.get(key, Payload::inline)? else {
            unreachable!()
        };
        Ok(entry)
    }

    pub(crate) fn catalog_first(&self, prefix: &[u8]) -> Result<Option<super::Entry>, Error> {
        let Reply::Range { entries, .. } = self.state.range(prefix, None, 1, Payload::inline)?
        else {
            unreachable!()
        };
        Ok(entries.into_iter().next())
    }

    pub(crate) fn catalog_txn(&mut self, txn: Txn) -> Result<Reply, Error> {
        self.finish_pending()?;
        let id = u64::MAX - self.state.last_key;
        self.txn(id, txn)
    }

    pub(crate) fn catalog_due(&self, entries: u64) -> bool {
        let covered = self
            .checkpoint
            .as_ref()
            .map_or(0, |checkpoint| checkpoint.through);
        self.state.last_key - covered >= entries
            || (self.checkpoint.is_some() && !self.checkpoint_ready)
            || self.collect.iter().any(Option::is_some)
    }
}

fn present(reply: DiskReply) -> Result<bool, Error> {
    check_reply(&reply, &|r| matches!(r, DiskReply::Present(_)))?;
    match reply {
        DiskReply::Present(present) => Ok(present),
        _ => Err(Error::Unavailable),
    }
}

struct Reader<'a> {
    disks: &'a mut Disks,
    tablet: u64,
    generation: Generation,
    cached: Option<(u64, Record)>,
}

impl<'a> Reader<'a> {
    fn new(disks: &'a mut Disks, tablet: u64, generation: Generation) -> Self {
        Self {
            disks,
            tablet,
            generation,
            cached: None,
        }
    }

    fn read(&mut self, payload: &Payload) -> Result<Vec<u8>, Error> {
        let Payload::DirectJournal {
            sequence,
            slot,
            len,
            sha256,
        } = *payload
        else {
            return payload.inline();
        };
        let content = Content {
            len: u64::from(len),
            sha256,
        };
        if let Some(value) = self
            .cached
            .as_ref()
            .filter(|(step, _)| *step == sequence)
            .and_then(|(_, record)| record.value(slot, content))
        {
            return Ok(value.to_vec());
        }
        let started = Instant::now();
        let result = (|| {
            let mut unavailable = false;
            let first = self.disks.first_peer();
            for (member, peer) in [
                (self.disks.here, None),
                (self.disks.peers[first], Some(first)),
                (self.disks.peers[1 - first], Some(1 - first)),
            ] {
                let reply = self.disks.client.journal_request(
                    member,
                    DiskRequest::ReadEntry {
                        tablet: self.tablet,
                        generation: self.generation,
                        step: sequence,
                    },
                );
                if let Some(peer) = peer {
                    self.disks.failed[peer] =
                        matches!(reply, DiskReply::Unavailable).then(Instant::now);
                }
                check_reply(&reply, &|r| matches!(r, DiskReply::Record(_)))?;
                match reply {
                    DiskReply::Record(Some(entry)) => {
                        let record = decode(&entry.bytes)?;
                        if let Some(value) = record.value(slot, content) {
                            let value = value.to_vec();
                            self.cached = Some((sequence, record));
                            return Ok(value);
                        }
                        // A lagging replica can still have the losing value
                        // from an earlier attempt to fill this step.
                    }
                    DiskReply::Record(None) => (),
                    _ => unavailable = true,
                }
            }
            Err(if unavailable {
                Error::Unavailable
            } else {
                Error::CorruptJournal
            })
        })();
        Timer::KvJournalFetch.record(started);
        result
    }
}

impl Record {
    fn value(&self, slot: u8, content: Content) -> Option<&[u8]> {
        fn put(mutation: Option<&Mutation>) -> Option<&[u8]> {
            match mutation? {
                Mutation::Put { value, .. } => Some(value),
                Mutation::Delete { .. } => None,
            }
        }
        let matches =
            |value: &&[u8]| value.len() as u64 == content.len && Content::of(value) == content;
        match self {
            Self::Txn { txn, .. } => put(txn.success.get(usize::from(slot)))
                .filter(matches)
                .or_else(|| put(txn.failure.get(usize::from(slot))).filter(matches)),
            Self::Lease {
                command: LeaseCommand::Put { value, .. },
                ..
            } if slot == 0 => Some(value.as_slice()).filter(matches),
            _ => None,
        }
    }
}

pub(super) fn select_entry(left: Option<Entry>, right: Option<Entry>) -> Result<Entry, Error> {
    match (left, right) {
        (None, None) => Err(Error::CorruptJournal),
        (Some(entry), None) | (None, Some(entry)) => Ok(entry),
        (Some(left), Some(right)) if left.generation < right.generation => Ok(right),
        (Some(left), Some(right))
            if left.generation > right.generation || left.bytes == right.bytes =>
        {
            Ok(left)
        }
        _ => Err(Error::CorruptJournal),
    }
}

fn decode(bytes: &[u8]) -> Result<Record, Error> {
    let (record, rest) = postcard::take_from_bytes(bytes).map_err(|_| Error::CorruptJournal)?;
    if !rest.is_empty() {
        return Err(Error::CorruptJournal);
    }
    Ok(record)
}

fn apply(state: &mut State, step: u64, bytes: &[u8]) -> Result<Reply, Error> {
    if state.last_key.checked_add(1) != Some(step) {
        return Err(Error::CorruptJournal);
    }
    match decode(bytes)? {
        Record::Txn { request_id, txn } => {
            if state.requests.contains_key(&request_id)
                || state.leases.requests.contains_key(&request_id)
            {
                return Err(Error::CorruptJournal);
            }
            txn.validate().map_err(|_| Error::CorruptJournal)?;
            let fingerprint = txn.fingerprint().map_err(|_| Error::CorruptJournal)?;
            let result = state.evaluate(&txn).map_err(|_| Error::CorruptJournal)?;
            state.apply(step, request_id, fingerprint, txn, result);
            Ok(Reply::Txn(result))
        }
        Record::Lease {
            request_id,
            now_ms,
            command,
        } => {
            let result = state
                .evaluate_lease(request_id, now_ms, &command)
                .map_err(|_| Error::CorruptJournal)?;
            state.replay_lease(step, request_id, now_ms, command)?;
            Ok(Reply::Lease(result))
        }
    }
}

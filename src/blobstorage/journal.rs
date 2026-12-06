//! Durable replica state for the per-tablet journal. The owner runs one
//! quorum protocol per tablet and replicates journal records directly here.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::path::Path;
use std::sync::RwLock;

use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
    WriteTransaction,
};
use serde::{Deserialize, Serialize};

use super::{Content, Member, SST_BIT};
use crate::VDisk;

const FILE: &str = "tablet-journal.redb";
const SEGMENTS: &str = "tablet-journal-segments";
pub(super) const MIGRATING: &str = "journal-migration.in-progress";
type Stored<'a> = (u64, [u8; 32], u64, &'a [u8]);
type StoredEntry<'a> = (u64, u64, Stored<'a>);
const TABLETS: TableDefinition<u64, (u64, u64, u64)> = TableDefinition::new("tablet");
const ENTRIES: TableDefinition<(u64, u64), StoredEntry<'static>> =
    TableDefinition::new("record-v3");
const CHECKPOINTS: TableDefinition<u64, (u64, Stored<'static>)> =
    TableDefinition::new("checkpoint-v2");
const PINS: TableDefinition<(u64, u64), (u64, [u8; 32])> = TableDefinition::new("pin");
const ALLOCATOR: TableDefinition<(), u64> = TableDefinition::new("physical-id");
const RETIRED: TableDefinition<u64, ()> = TableDefinition::new("retired-payloads");
const PLACEMENT: TableDefinition<(), &[u8]> = TableDefinition::new("static-placement");
pub(crate) const MAX_RECORD: usize = 5 * 1024 * 1024;
pub(crate) const MAX_CHECKPOINT: usize = 64 * 1024 * 1024;
pub(crate) const RETIRED_SST: u64 = SST_BIT - 1;
const COLLECT_PAGE: usize = 64;
const PUNCH_PAGE: usize = 8;
pub(crate) const CHECKPOINT_REPAIR_PAGE: usize = 4;
const INLINE_BYTES: usize = 8 * 1024;
const RECOVERY_PAGE_BYTES: usize = 512 * 1024;
const RECOVERY_PAGE_STEPS: u64 = 256;
const CACHE_BYTES: usize = 64 * 1024 * 1024;

/// A monotonically ordered generation. Only the named replica may allocate
/// this generation, by durably advancing its own promise before using it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Generation {
    pub(crate) round: u64,
    pub(crate) issuer: u64,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Request {
    Block {
        tablet: u64,
        generation: Generation,
    },
    Inspect {
        tablet: u64,
        generation: Generation,
    },
    ReadPage {
        tablet: u64,
        generation: Generation,
        first: u64,
        last: u64,
    },
    Accept {
        tablet: u64,
        generation: Generation,
        step: u64,
        bytes: Vec<u8>,
    },
    ReadEntry {
        tablet: u64,
        generation: Generation,
        step: u64,
    },
    ReadCheckpoint {
        tablet: u64,
        generation: Generation,
        through: u64,
    },
    InstallCheckpoint {
        tablet: u64,
        generation: Generation,
        through: u64,
        state: Vec<u8>,
        pins: Vec<(u64, Content)>,
    },
    Collect {
        tablet: u64,
        generation: Generation,
        through: u64,
        after: u64,
    },
    Probe {
        tablet: u64,
        generation: Generation,
        step: u64,
        content: Content,
    },
    Repair {
        tablet: u64,
        generation: Generation,
        step: u64,
        content: Content,
        bytes: Vec<u8>,
    },
    ProbeCheckpoint {
        tablet: u64,
        generation: Generation,
        through: u64,
        digest: Content,
    },
    StageSst {
        tablet: u64,
        generation: Generation,
        id: u64,
        bytes: Vec<u8>,
    },
}

impl Request {
    pub(crate) fn tablet_generation(&self) -> (u64, Generation) {
        match *self {
            Self::Block { tablet, generation }
            | Self::Inspect { tablet, generation }
            | Self::ReadPage {
                tablet, generation, ..
            }
            | Self::Accept {
                tablet, generation, ..
            }
            | Self::ReadEntry {
                tablet, generation, ..
            }
            | Self::ReadCheckpoint {
                tablet, generation, ..
            }
            | Self::InstallCheckpoint {
                tablet, generation, ..
            }
            | Self::Collect {
                tablet, generation, ..
            }
            | Self::Probe {
                tablet, generation, ..
            }
            | Self::Repair {
                tablet, generation, ..
            }
            | Self::ProbeCheckpoint {
                tablet, generation, ..
            }
            | Self::StageSst {
                tablet, generation, ..
            } => (tablet, generation),
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Placement(BTreeMap<u64, [Member; 3]>);

impl Placement {
    pub(crate) fn read(root: &Path) -> io::Result<Self> {
        let text = match fs::read_to_string(root.join("journal-placement.conf")) {
            Ok(text) => text,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(error) => return Err(error),
        };
        let invalid = || {
            crate::invalid_input(
                "journal-placement.conf requires unique rows: TABLET MEMBER MEMBER MEMBER",
            )
        };
        let mut placement = BTreeMap::new();
        let member = |id: &str| {
            id.parse()
                .ok()
                .and_then(Member::from_id)
                .ok_or_else(invalid)
        };
        for line in text.lines() {
            let fields: Vec<_> = line
                .split('#')
                .next()
                .unwrap_or_default()
                .split_whitespace()
                .collect();
            let (tablet, replicas) = match fields.as_slice() {
                [] => continue,
                [tablet, a, b, c] => (
                    tablet.parse::<u64>().map_err(|_| invalid())?,
                    [member(a)?, member(b)?, member(c)?],
                ),
                _ => return Err(invalid()),
            };
            let [a, b, c] = replicas;
            if !(1..crate::datashard::CATALOG).contains(&tablet)
                || a == b
                || a == c
                || b == c
                || placement.insert(tablet, replicas).is_some()
            {
                return Err(invalid());
            }
        }
        if placement.is_empty() {
            return Err(invalid());
        }
        Ok(Self(placement))
    }

    pub(crate) fn members(&self) -> impl Iterator<Item = Member> + '_ {
        self.0.values().flatten().copied()
    }

    fn tablet(&self, tablet: u64) -> Option<[Member; 3]> {
        if self.0.is_empty() || tablet >= crate::datashard::CATALOG {
            Some(Member::ALL)
        } else {
            self.0.get(&tablet).copied()
        }
    }

    fn bind(&self, write: &WriteTransaction) -> io::Result<bool> {
        let mut placement = write.open_table(PLACEMENT).map_err(storage_error)?;
        let encoded = postcard::to_allocvec(&self.0).map_err(storage_error)?;
        if let Some(bound) = placement.get(()).map_err(storage_error)? {
            if bound.value() != encoded {
                return Err(crate::invalid_input("journal placement differs from disk"));
            }
            return Ok(false);
        }
        if self.0.is_empty() {
            return Ok(false);
        }
        if !write
            .open_table(TABLETS)
            .map_err(storage_error)?
            .is_empty()
            .map_err(storage_error)?
        {
            return Err(crate::invalid_input(
                "explicit journal placement requires a fresh journal",
            ));
        }
        placement
            .insert((), encoded.as_slice())
            .map_err(storage_error)?;
        Ok(true)
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Response {
    Blocked {
        head: u64,
        checkpoint: u64,
    },
    Current,
    Page {
        through: u64,
        entries: Vec<(u64, Entry)>,
    },
    Accepted,
    Fenced(Generation),
    Invalid,
    Unavailable,
    Record(Option<Entry>),
    Checkpoint {
        state: Vec<u8>,
        pins: Vec<(u64, Content)>,
    },
    Installed,
    Collected {
        next: Option<u64>,
    },
    Present(bool),
    Retired,
    MissingPins(Vec<u64>),
    NewerCheckpoint,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Entry {
    pub generation: Generation,
    pub bytes: Vec<u8>,
}

pub(crate) struct Replica {
    db: Database,
    // Take this lock before opening a transaction that reads or appends
    // payloads. A redb snapshot cannot pin the corresponding VDisk blocks.
    payloads: RwLock<Payloads>,
    member: Member,
    placement: Placement,
}

struct Payloads {
    disk: VDisk,
    last_id: u64,
}

impl Replica {
    pub(crate) fn init(dir: &Path) -> io::Result<()> {
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(dir.join(FILE))?;
        let db = Database::builder()
            .create_file(file)
            .map_err(storage_error)?;
        let write = durable_write(&db)?;
        write.open_table(TABLETS).map_err(storage_error)?;
        write.open_table(ENTRIES).map_err(storage_error)?;
        write.open_table(CHECKPOINTS).map_err(storage_error)?;
        write.open_table(PINS).map_err(storage_error)?;
        write.open_table(RETIRED).map_err(storage_error)?;
        write
            .open_table(ALLOCATOR)
            .map_err(storage_error)?
            .insert((), 0)
            .map_err(storage_error)?;
        write.commit().map_err(storage_error)?;
        let segments = dir.join(SEGMENTS);
        fs::create_dir(&segments)?;
        drop(VDisk::open(segments)?);
        File::open(dir)?.sync_all()
    }

    #[cfg(test)]
    pub(crate) fn open(dir: &Path, member: Member) -> io::Result<Self> {
        Self::open_placed(dir, member, Placement::default())
    }

    pub(crate) fn open_placed(
        dir: &Path,
        member: Member,
        placement: Placement,
    ) -> io::Result<Self> {
        let db = Database::builder()
            .set_cache_size(CACHE_BYTES)
            .open(dir.join(FILE))
            .map_err(storage_error)?;
        let read = db.begin_read().map_err(storage_error)?;
        read.open_table(TABLETS).map_err(storage_error)?;
        read.open_table(ENTRIES).map_err(storage_error)?;
        read.open_table(CHECKPOINTS).map_err(storage_error)?;
        read.open_table(PINS).map_err(storage_error)?;
        read.open_table(RETIRED).map_err(storage_error)?;
        read.open_table(ALLOCATOR).map_err(storage_error)?;
        drop(read);

        let disk = VDisk::open(dir.join(SEGMENTS))?;
        let last_id = disk.last_id(1..=u64::MAX)?.unwrap_or(0);
        let write = durable_write(&db)?;
        let changed = placement.bind(&write)?;
        if recover_orphans(&write, last_id)? || changed {
            write.commit().map_err(storage_error)?;
        }
        Ok(Self {
            db,
            payloads: RwLock::new(Payloads { disk, last_id }),
            member,
            placement,
        })
    }

    pub(crate) fn member(&self) -> Member {
        self.member
    }

    pub(crate) fn members(&self, tablet: u64) -> Option<[Member; 3]> {
        self.placement
            .tablet(tablet)
            .filter(|group| group.contains(&self.member))
    }

    pub(crate) fn configured_group(&self, tablet: u64) -> Option<[Member; 3]> {
        self.placement.0.get(&tablet).copied()
    }

    pub(crate) fn start(&self, tablet: u64, observed: u64) -> io::Result<Generation> {
        if tablet == 0 || self.members(tablet).is_none() {
            return Err(crate::invalid_input("invalid journal tablet"));
        }
        let write = durable_write(&self.db)?;
        let result = {
            let mut tablets = write.open_table(TABLETS).map_err(storage_error)?;
            let (current, head) = head(tablets.get(tablet).map_err(storage_error)?);
            let generation = Generation {
                round: current
                    .round
                    .max(observed)
                    .checked_add(1)
                    .ok_or_else(|| io::Error::other("tablet generation exhausted"))?,
                issuer: self.member.raft_id(),
            };
            tablets
                .insert(tablet, (generation.round, generation.issuer, head))
                .map_err(storage_error)?;
            generation
        };
        write.commit().map_err(storage_error)?;
        Ok(result)
    }

    pub(crate) fn respond(&self, request: Request) -> Response {
        let (tablet, generation) = request.tablet_generation();
        if !self.members(tablet).is_some_and(|group| {
            Member::from_id(generation.issuer).is_some_and(|issuer| group.contains(&issuer))
        }) {
            return Response::Invalid;
        }
        let accept = matches!(request, Request::Accept { .. }).then(std::time::Instant::now);
        let reply = self.handle(request).unwrap_or_else(|error| {
            eprintln!("tablet journal storage on {:?}: {error}", self.member);
            Response::Unavailable
        });
        if let (Some(start), Response::Accepted) = (accept, &reply) {
            super::local::metrics::Timer::KvJournalReplicaAccept.record(start);
        }
        reply
    }

    pub(crate) fn respond_remote(&self, group: Option<[Member; 3]>, request: Request) -> Response {
        if group != self.configured_group(request.tablet_generation().0) {
            return Response::Invalid;
        }
        self.respond(request)
    }

    fn handle(&self, request: Request) -> io::Result<Response> {
        match request {
            Request::Block { tablet, generation } if valid(tablet, generation) => {
                self.block(tablet, generation)
            }
            Request::Inspect { tablet, generation } if valid(tablet, generation) => {
                self.read(tablet, generation, None)
            }
            Request::ReadPage {
                tablet,
                generation,
                first,
                last,
            } if valid(tablet, generation)
                && first > 0
                && first <= last
                && (tablet <= crate::datashard::CATALOG || last < RETIRED_SST) =>
            {
                self.read(tablet, generation, Some((first, last)))
            }
            Request::Accept {
                tablet,
                generation,
                step,
                bytes,
            } if valid(tablet, generation)
                && step > 0
                && (tablet <= crate::datashard::CATALOG || step < RETIRED_SST)
                && !bytes.is_empty()
                && bytes.len() <= MAX_RECORD =>
            {
                self.accept(tablet, generation, step, &bytes)
            }
            Request::ReadEntry {
                tablet,
                generation,
                step,
            } if valid(tablet, generation) && step > 0 => self.read_entry(tablet, generation, step),
            Request::ReadCheckpoint {
                tablet,
                generation,
                through,
            } if valid(tablet, generation) && through > 0 => {
                self.read_checkpoint(tablet, generation, through)
            }
            Request::InstallCheckpoint {
                tablet,
                generation,
                through,
                state,
                pins,
            } if valid(tablet, generation)
                && through > 0
                && !state.is_empty()
                && state.len().saturating_add(pins.len().saturating_mul(52)) <= MAX_CHECKPOINT
                && valid_checkpoint_keys(tablet, through, &pins)
                && pins.windows(2).all(|pair| pair[0].0 < pair[1].0) =>
            {
                self.install_checkpoint(tablet, generation, through, &state, &pins)
            }
            Request::Collect {
                tablet,
                generation,
                through,
                after,
            } if valid(tablet, generation)
                && through > 0
                && (through > after || tablet > crate::datashard::CATALOG) =>
            {
                self.collect(tablet, generation, through, after)
            }
            Request::Probe {
                tablet,
                generation,
                step,
                content,
            } if valid(tablet, generation) && step > 0 => {
                self.probe(tablet, generation, step, content)
            }
            Request::Repair {
                tablet,
                generation,
                step,
                content,
                bytes,
            } if valid(tablet, generation)
                && step > 0
                && !bytes.is_empty()
                && bytes.len() <= MAX_RECORD
                && Content::of(&bytes) == content =>
            {
                self.repair(tablet, generation, step, content, &bytes)
            }
            Request::ProbeCheckpoint {
                tablet,
                generation,
                through,
                digest,
            } if valid(tablet, generation) && through > 0 => {
                self.probe_checkpoint(tablet, generation, through, digest)
            }
            Request::StageSst {
                tablet,
                generation,
                id,
                bytes,
            } if valid(tablet, generation)
                && tablet > crate::datashard::CATALOG
                && id >= SST_BIT
                && !bytes.is_empty()
                && bytes.len() <= MAX_RECORD =>
            {
                self.store_sst(tablet, generation, id, Content::of(&bytes), &bytes)
            }
            _ => Ok(Response::Invalid),
        }
    }

    fn read_entry(&self, tablet: u64, generation: Generation, step: u64) -> io::Result<Response> {
        let payloads = self.payloads.read().unwrap();
        let read = self.db.begin_read().map_err(storage_error)?;
        let tablets = read.open_table(TABLETS).map_err(storage_error)?;
        let (current, _) = head(tablets.get(tablet).map_err(storage_error)?);
        // A lagging replica may supply a value. The owner verifies the bytes
        // against its recovered state after a separate quorum read barrier.
        if generation < current {
            return Ok(Response::Fenced(current));
        }
        let entries = read.open_table(ENTRIES).map_err(storage_error)?;
        let value = entries.get((tablet, step)).map_err(storage_error)?;
        Ok(Response::Record(
            value.map(|v| decode(v.value(), &payloads)).transpose()?,
        ))
    }

    fn block(&self, tablet: u64, generation: Generation) -> io::Result<Response> {
        let write = durable_write(&self.db)?;
        let reply = {
            let mut tablets = write.open_table(TABLETS).map_err(storage_error)?;
            let (current, head) = head(tablets.get(tablet).map_err(storage_error)?);
            if generation < current {
                return Ok(Response::Fenced(current));
            }
            let checkpoints = write.open_table(CHECKPOINTS).map_err(storage_error)?;
            let checkpoint = checkpoints
                .get(tablet)
                .map_err(storage_error)?
                .map_or(0, |row| row.value().0);
            let reply = Response::Blocked { head, checkpoint };
            if generation == current {
                return Ok(reply);
            }
            tablets
                .insert(tablet, (generation.round, generation.issuer, head))
                .map_err(storage_error)?;
            reply
        };
        write.commit().map_err(storage_error)?;
        Ok(reply)
    }

    fn read(
        &self,
        tablet: u64,
        generation: Generation,
        page: Option<(u64, u64)>,
    ) -> io::Result<Response> {
        let payloads = page.map(|_| self.payloads.read().unwrap());
        let read = self.db.begin_read().map_err(storage_error)?;
        let tablets = read.open_table(TABLETS).map_err(storage_error)?;
        let (current, _) = head(tablets.get(tablet).map_err(storage_error)?);
        // Inspect also accepts replicas behind the owner. The owner has
        // already blocked a quorum and is checking for a newer promise.
        // Recovery pages are only safe to read from the blocked quorum.
        if current > generation || (page.is_some() && current != generation) {
            return Ok(Response::Fenced(current));
        }
        let Some((first, last)) = page else {
            return Ok(Response::Current);
        };
        let payloads = payloads.unwrap();
        let checkpoints = read.open_table(CHECKPOINTS).map_err(storage_error)?;
        if checkpoints
            .get(tablet)
            .map_err(storage_error)?
            .is_some_and(|row| row.value().0 >= first)
        {
            return Ok(Response::Invalid);
        }
        let table = read.open_table(ENTRIES).map_err(storage_error)?;
        let mut through = last.min(first.saturating_add(RECOVERY_PAGE_STEPS - 1));
        let mut entries = Vec::new();
        let mut bytes = 0;
        for row in table
            .range((tablet, first)..=(tablet, through))
            .map_err(storage_error)?
        {
            let (key, value) = row.map_err(storage_error)?;
            let (_, step) = key.value();
            // One record may exceed the page budget. Always return that
            // record if it is first, so the cursor can advance.
            let len = (value.value().2).0 as usize;
            if !entries.is_empty() && bytes + len > RECOVERY_PAGE_BYTES {
                through = step - 1;
                break;
            }
            bytes += len;
            entries.push((step, decode(value.value(), &payloads)?));
        }
        Ok(Response::Page { through, entries })
    }

    fn accept(
        &self,
        tablet: u64,
        generation: Generation,
        step: u64,
        bytes: &[u8],
    ) -> io::Result<Response> {
        let mut payloads = self.payloads.write().unwrap();
        let write = durable_write(&self.db)?;
        {
            let mut tablets = write.open_table(TABLETS).map_err(storage_error)?;
            let (current, head) = head(tablets.get(tablet).map_err(storage_error)?);
            // The owner may switch peers after Block. Accept persists its
            // promise and the record in the same durable transaction.
            if current > generation {
                return Ok(Response::Fenced(current));
            }
            let checkpoints = write.open_table(CHECKPOINTS).map_err(storage_error)?;
            if checkpoints
                .get(tablet)
                .map_err(storage_error)?
                .is_some_and(|row| row.value().0 >= step)
            {
                return Ok(Response::Invalid);
            }
            let mut entries = write.open_table(ENTRIES).map_err(storage_error)?;
            let content = Content::of(bytes);
            let mut reuse = None;
            if let Some(entry) = entries.get((tablet, step)).map_err(storage_error)? {
                let (previous, stored) = entry_header(entry.value())?;
                let same = stored_content(stored) == content && payloads.load(stored)? == bytes;
                if generation == previous {
                    return Ok(if same {
                        Response::Accepted
                    } else {
                        Response::Invalid
                    });
                }
                if generation < previous {
                    return Err(crate::invalid_data(
                        "journal entry is newer than its promise",
                    ));
                }
                if same {
                    reuse = Some(stored.2);
                } else {
                    retire(&write, stored.2)?;
                }
            }
            let stored = match reuse {
                Some(id) => payload_ref(bytes, content, id),
                None => payloads.store(&write, bytes, content)?,
            };
            entries
                .insert(
                    (tablet, step),
                    (generation.round, generation.issuer, stored),
                )
                .map_err(storage_error)?;
            if step > head || current != generation {
                tablets
                    .insert(
                        tablet,
                        (generation.round, generation.issuer, step.max(head)),
                    )
                    .map_err(storage_error)?;
            }
        }
        write.commit().map_err(storage_error)?;
        Ok(Response::Accepted)
    }

    fn read_checkpoint(
        &self,
        tablet: u64,
        generation: Generation,
        through: u64,
    ) -> io::Result<Response> {
        let payloads = self.payloads.read().unwrap();
        let read = self.db.begin_read().map_err(storage_error)?;
        let tablets = read.open_table(TABLETS).map_err(storage_error)?;
        let (current, _) = head(tablets.get(tablet).map_err(storage_error)?);
        if current != generation {
            return Ok(Response::Fenced(current));
        }
        let checkpoints = read.open_table(CHECKPOINTS).map_err(storage_error)?;
        let Some(row) = checkpoints.get(tablet).map_err(storage_error)? else {
            return Ok(Response::Invalid);
        };
        let (stored, state) = row.value();
        if stored != through {
            return Ok(Response::Invalid);
        }
        let pins = read.open_table(PINS).map_err(storage_error)?;
        let pins = read_pins(&pins, tablet, through)?;
        Ok(Response::Checkpoint {
            state: payloads.load(state)?,
            pins,
        })
    }

    fn install_checkpoint(
        &self,
        tablet: u64,
        generation: Generation,
        through: u64,
        state: &[u8],
        pins: &[(u64, Content)],
    ) -> io::Result<Response> {
        let mut payloads = self.payloads.write().unwrap();
        let write = durable_write(&self.db)?;
        {
            let mut tablets = write.open_table(TABLETS).map_err(storage_error)?;
            let (current, head) = head(tablets.get(tablet).map_err(storage_error)?);
            if current > generation {
                return Ok(Response::Fenced(current));
            }
            let mut checkpoints = write.open_table(CHECKPOINTS).map_err(storage_error)?;
            let mut table = write.open_table(PINS).map_err(storage_error)?;
            let mut previous = 0;
            let mut old_payload = 0;
            let mut previous_cutoff = None;
            if let Some(row) = checkpoints.get(tablet).map_err(storage_error)? {
                let (old, stored) = row.value();
                if old > through {
                    return Ok(Response::NewerCheckpoint);
                }
                if old == through
                    && (payloads.load(stored)? != state || read_pins(&table, tablet, old)? != pins)
                {
                    return Ok(Response::Invalid);
                }
                if old == through && current == generation {
                    return Ok(Response::Installed);
                }
                previous = old;
                previous_cutoff = sst_cutoff(&table, tablet, old)?;
                old_payload = stored.2;
            }
            if previous_cutoff > checkpoint_cutoff(tablet, through, pins) {
                return Ok(Response::Invalid);
            }
            // The hash was computed from the payload before its durable write.
            // Check the whole keep set before
            // publishing anything; a receipt from this disk covers the bytes
            // as well as the checkpoint. Explicit audits rehash the payload.
            let entries = write.open_table(ENTRIES).map_err(storage_error)?;
            let mut missing = Vec::new();
            for &(step, content) in pins {
                if (step <= previous
                    || step >= SST_BIT && previous_cutoff.is_some_and(|cutoff| step <= cutoff))
                    && !table
                        .get((tablet, step))
                        .map_err(storage_error)?
                        .is_some_and(|pin| pin.value() == (content.len, content.sha256))
                {
                    return Ok(Response::Invalid);
                }
                let record = entries.get((tablet, step)).map_err(storage_error)?;
                let actual = record
                    .map(|r| entry_header(r.value()).map(|(_, stored)| stored_content(stored)))
                    .transpose()?;
                if actual != Some(content) {
                    missing.push(step);
                    if missing.len() == CHECKPOINT_REPAIR_PAGE {
                        break;
                    }
                }
            }
            if !missing.is_empty() {
                return Ok(Response::MissingPins(missing));
            }
            // A checkpoint is a snapshot of an already committed prefix, not a
            // proposal at a new step. Persist its fence before any deletion.
            table
                .retain_in((tablet, 1)..=(tablet, pin_end(tablet, through)), |_, _| {
                    false
                })
                .map_err(storage_error)?;
            for (step, content) in pins {
                table
                    .insert((tablet, *step), (content.len, content.sha256))
                    .map_err(storage_error)?;
            }
            if previous != through {
                let stored = payloads.store(&write, state, Content::of(state))?;
                retire(&write, old_payload)?;
                checkpoints
                    .insert(tablet, (through, stored))
                    .map_err(storage_error)?;
            }
            tablets
                .insert(
                    tablet,
                    (generation.round, generation.issuer, head.max(through)),
                )
                .map_err(storage_error)?;
        }
        write.commit().map_err(storage_error)?;
        Ok(Response::Installed)
    }

    fn collect(
        &self,
        tablet: u64,
        generation: Generation,
        through: u64,
        after: u64,
    ) -> io::Result<Response> {
        let write = durable_write(&self.db)?;
        let next;
        {
            let tablets = write.open_table(TABLETS).map_err(storage_error)?;
            let (current, _) = head(tablets.get(tablet).map_err(storage_error)?);
            if current != generation {
                return Ok(Response::Fenced(current));
            }
            let checkpoints = write.open_table(CHECKPOINTS).map_err(storage_error)?;
            if !checkpoints
                .get(tablet)
                .map_err(storage_error)?
                .is_some_and(|row| row.value().0 == through)
            {
                return Ok(Response::Invalid);
            }
            let pins = write.open_table(PINS).map_err(storage_error)?;
            let cutoff = sst_cutoff(&pins, tablet, through)?;
            let mut entries = write.open_table(ENTRIES).map_err(storage_error)?;
            let mut remove = Vec::new();
            // Iterate keys in bounded pages; never deserialize values for GC.
            // Skip the live journal tail between the checkpoint and SST IDs.
            let end = if after < through {
                through
            } else {
                cutoff.unwrap_or(through)
            };
            if after >= end {
                return Ok(Response::Invalid);
            }
            let start = if after >= through {
                (after + 1).max(SST_BIT)
            } else {
                after + 1
            };
            let mut scan = entries
                .range((tablet, start)..=(tablet, end))
                .map_err(storage_error)?;
            let mut cursor = after;
            for row in scan.by_ref().take(COLLECT_PAGE) {
                let (key, value) = row.map_err(storage_error)?;
                let key = key.value();
                cursor = key.1;
                if (cursor <= through || cursor >= SST_BIT)
                    && pins.get(key).map_err(storage_error)?.is_none()
                {
                    remove.push((key, entry_header(value.value())?.1.2));
                }
            }
            next = scan
                .next()
                .transpose()
                .map_err(storage_error)?
                .map(|_| cursor)
                .or_else(|| (after < through && cutoff.is_some()).then_some(through));
            drop(scan);
            if remove.is_empty() {
                return Ok(Response::Collected { next });
            }
            for (key, id) in remove {
                retire(&write, id)?;
                entries.remove(key).map_err(storage_error)?;
            }
        }
        write.commit().map_err(storage_error)?;
        Ok(Response::Collected { next })
    }

    fn probe(
        &self,
        tablet: u64,
        generation: Generation,
        step: u64,
        content: Content,
    ) -> io::Result<Response> {
        let payloads = self.payloads.read().unwrap();
        let read = self.db.begin_read().map_err(storage_error)?;
        let tablets = read.open_table(TABLETS).map_err(storage_error)?;
        let (current, _) = head(tablets.get(tablet).map_err(storage_error)?);
        if current > generation {
            return Ok(Response::Fenced(current));
        }
        let entries = read.open_table(ENTRIES).map_err(storage_error)?;
        let present = entries
            .get((tablet, step))
            .map_err(storage_error)?
            .map(|record| {
                decode(record.value(), &payloads).map(|entry| Content::of(&entry.bytes) == content)
            })
            .transpose()?
            .unwrap_or(false);
        Ok(Response::Present(present))
    }

    fn repair(
        &self,
        tablet: u64,
        generation: Generation,
        step: u64,
        content: Content,
        bytes: &[u8],
    ) -> io::Result<Response> {
        if tablet > crate::datashard::CATALOG && step >= SST_BIT {
            return self.store_sst(tablet, generation, step, content, bytes);
        }
        if tablet > crate::datashard::CATALOG && step == RETIRED_SST {
            return Ok(Response::Invalid);
        }
        let mut payloads = self.payloads.write().unwrap();
        let write = durable_write(&self.db)?;
        {
            let mut tablets = write.open_table(TABLETS).map_err(storage_error)?;
            let (current, head) = head(tablets.get(tablet).map_err(storage_error)?);
            if current > generation {
                return Ok(Response::Fenced(current));
            }
            let checkpoints = write.open_table(CHECKPOINTS).map_err(storage_error)?;
            if checkpoints
                .get(tablet)
                .map_err(storage_error)?
                .is_some_and(|row| row.value().0 >= step)
            {
                let pins = write.open_table(PINS).map_err(storage_error)?;
                let Some(pin) = pins.get((tablet, step)).map_err(storage_error)? else {
                    return Ok(Response::Retired);
                };
                if pin.value() != (content.len, content.sha256) {
                    return Ok(Response::Invalid);
                }
            }
            let mut entries = write.open_table(ENTRIES).map_err(storage_error)?;
            if let Some(record) = entries.get((tablet, step)).map_err(storage_error)? {
                let (previous, stored) = entry_header(record.value())?;
                if stored_content(stored) == content && payloads.load(stored)? == bytes {
                    return Ok(Response::Present(true));
                }
                if previous >= generation {
                    return Ok(Response::Invalid);
                }
                retire(&write, stored.2)?;
            }
            let stored = payloads.store(&write, bytes, content)?;
            entries
                .insert(
                    (tablet, step),
                    (generation.round, generation.issuer, stored),
                )
                .map_err(storage_error)?;
            if current != generation || head < step {
                tablets
                    .insert(
                        tablet,
                        (generation.round, generation.issuer, head.max(step)),
                    )
                    .map_err(storage_error)?;
            }
        }
        write.commit().map_err(storage_error)?;
        Ok(Response::Present(false))
    }

    fn store_sst(
        &self,
        tablet: u64,
        generation: Generation,
        id: u64,
        content: Content,
        bytes: &[u8],
    ) -> io::Result<Response> {
        let mut payloads = self.payloads.write().unwrap();
        let write = durable_write(&self.db)?;
        {
            let mut tablets = write.open_table(TABLETS).map_err(storage_error)?;
            let (current, head) = head(tablets.get(tablet).map_err(storage_error)?);
            if current > generation {
                return Ok(Response::Fenced(current));
            }
            let checkpoints = write.open_table(CHECKPOINTS).map_err(storage_error)?;
            if let Some(checkpoint) = checkpoints.get(tablet).map_err(storage_error)? {
                let through = checkpoint.value().0;
                let pins = write.open_table(PINS).map_err(storage_error)?;
                if sst_cutoff(&pins, tablet, through)?.is_some_and(|cutoff| id <= cutoff) {
                    match pins.get((tablet, id)).map_err(storage_error)? {
                        Some(pin) if pin.value() == (content.len, content.sha256) => (),
                        Some(_) => return Ok(Response::Invalid),
                        None => return Ok(Response::Retired),
                    }
                }
            }
            let mut entries = write.open_table(ENTRIES).map_err(storage_error)?;
            if let Some(entry) = entries.get((tablet, id)).map_err(storage_error)? {
                let (_, stored) = entry_header(entry.value())?;
                return Ok(
                    if stored_content(stored) == content && payloads.load(stored)? == bytes {
                        Response::Accepted
                    } else {
                        Response::Invalid
                    },
                );
            }
            let stored = payloads.store(&write, bytes, content)?;
            entries
                .insert((tablet, id), (generation.round, generation.issuer, stored))
                .map_err(storage_error)?;
            if current != generation {
                tablets
                    .insert(tablet, (generation.round, generation.issuer, head))
                    .map_err(storage_error)?;
            }
        }
        write.commit().map_err(storage_error)?;
        Ok(Response::Accepted)
    }

    fn probe_checkpoint(
        &self,
        tablet: u64,
        generation: Generation,
        through: u64,
        digest: Content,
    ) -> io::Result<Response> {
        let payloads = self.payloads.read().unwrap();
        let read = self.db.begin_read().map_err(storage_error)?;
        let tablets = read.open_table(TABLETS).map_err(storage_error)?;
        let (current, _) = head(tablets.get(tablet).map_err(storage_error)?);
        if current > generation {
            return Ok(Response::Fenced(current));
        }
        let checkpoints = read.open_table(CHECKPOINTS).map_err(storage_error)?;
        let Some(row) = checkpoints.get(tablet).map_err(storage_error)? else {
            return Ok(Response::Present(false));
        };
        let (stored, state) = row.value();
        if stored != through {
            return Ok(Response::Present(false));
        }
        let pins = read.open_table(PINS).map_err(storage_error)?;
        let pins = read_pins(&pins, tablet, through)?;
        Ok(Response::Present(
            checkpoint_digest(&payloads.load(state)?, &pins) == digest,
        ))
    }

    /// Process one durable page. A crash before queue removal repeats a
    /// synced and idempotent VDisk collection.
    pub(crate) fn punch_retired(&self) -> io::Result<bool> {
        let ids = {
            let read = self.db.begin_read().map_err(storage_error)?;
            let retired = read.open_table(RETIRED).map_err(storage_error)?;
            retired
                .iter()
                .map_err(storage_error)?
                .take(PUNCH_PAGE)
                .map(|row| row.map(|(id, _)| id.value()).map_err(storage_error))
                .collect::<io::Result<Vec<_>>>()?
        };
        if ids.is_empty() {
            return Ok(false);
        }
        // Let readers holding an older redb snapshot finish before punching.
        self.payloads.write().unwrap().disk.collect(&ids)?;
        let write = durable_write(&self.db)?;
        {
            let mut retired = write.open_table(RETIRED).map_err(storage_error)?;
            for id in ids {
                retired.remove(id).map_err(storage_error)?;
            }
        }
        write.commit().map_err(storage_error)?;
        Ok(true)
    }
}

/// Copy a quiesced, fully repaired KV journal to fresh replicas. All three
/// source databases stay locked throughout the copy. SQL and Raft state are
/// outside the scope of this migration.
pub(super) fn migrate_kv(sources: [&Path; 3], target: &Path) -> io::Result<()> {
    let placement = Placement::read(target)?;
    if !placement.members().any(|member| member == Member::Four) {
        return Err(crate::invalid_input(
            "target placement must include member 4",
        ));
    }
    let mut source_replicas = Vec::new();
    for (member, root) in Member::ALL.into_iter().zip(sources) {
        let root = super::local::private_root(root)?;
        if root.join(MIGRATING).try_exists()? || root == target {
            return Err(crate::invalid_input(
                "source must be a separate, complete journal",
            ));
        }
        let old = Placement::read(&root)?;
        if old
            .0
            .values()
            .any(|group| !Member::ALL.iter().all(|member| group.contains(member)))
            || source_replicas
                .first()
                .is_some_and(|replica: &Replica| replica.placement.0 != old.0)
        {
            return Err(crate::invalid_input(
                "source placement must agree on members 1–3",
            ));
        }
        source_replicas.push(Replica::open_placed(
            &super::local::member_path(&root, member),
            member,
            old,
        )?);
    }
    let mut tablets = BTreeMap::new();
    for source in &source_replicas {
        let read = source.db.begin_read().map_err(storage_error)?;
        let rows = read.open_table(TABLETS).map_err(storage_error)?;
        for row in rows.iter().map_err(storage_error)? {
            let (key, _) = row.map_err(storage_error)?;
            let tablet = key.value();
            if tablet >= crate::datashard::CATALOG {
                continue;
            }
            let group = placement.0.get(&tablet).ok_or_else(|| {
                crate::invalid_input(&format!("target placement omits source tablet {tablet}"))
            })?;
            tablets.insert(tablet, *group);
        }
    }

    let marker = target.join(MIGRATING);
    if marker.try_exists()? {
        return Err(crate::invalid_input(
            "migration target contains an incomplete copy",
        ));
    }
    let mut destination = BTreeMap::new();
    for member in [Member::One, Member::Two, Member::Three, Member::Four] {
        let path = super::local::member_path(target, member);
        if member == Member::Four && !path.try_exists()? {
            fs::create_dir(&path)?;
            Replica::init(&path)?;
            File::open(target)?.sync_all()?;
        }
        let replica = Replica::open_placed(&path, member, placement.clone())?;
        let read = replica.db.begin_read().map_err(storage_error)?;
        if !read
            .open_table(TABLETS)
            .map_err(storage_error)?
            .is_empty()
            .map_err(storage_error)?
        {
            return Err(crate::invalid_input(
                "migration target journal must be empty",
            ));
        }
        drop(read);
        destination.insert(member.raft_id(), replica);
    }
    // Keep every destination locked until the marker is removed. A crash
    // after this point leaves the target unable to start.
    File::open(target.join("journal-placement.conf"))?.sync_all()?;
    File::open(target.join("members.conf"))?.sync_all()?;
    File::options()
        .write(true)
        .create_new(true)
        .open(&marker)?
        .sync_all()?;
    File::open(target)?.sync_all()?;

    for (tablet, group) in tablets {
        let targets = group.map(|member| &destination[&member.raft_id()]);
        migrate_tablet(&source_replicas, targets, tablet)?;
    }
    fs::remove_file(marker)?;
    File::open(target)?.sync_all()
}

struct MigrationHead {
    generation: Generation,
    head: u64,
    through: u64,
    state: Vec<u8>,
    pins: Vec<(u64, Content)>,
}

fn migration_head(replica: &Replica, tablet: u64) -> io::Result<MigrationHead> {
    let payloads = replica.payloads.read().unwrap();
    let read = replica.db.begin_read().map_err(storage_error)?;
    let tablets = read.open_table(TABLETS).map_err(storage_error)?;
    let (generation, head) = head(tablets.get(tablet).map_err(storage_error)?);
    let table = read.open_table(CHECKPOINTS).map_err(storage_error)?;
    let (through, state, pins) = if let Some(row) = table.get(tablet).map_err(storage_error)? {
        let (through, stored) = row.value();
        let pins = read.open_table(PINS).map_err(storage_error)?;
        (
            through,
            checked_payload(&payloads, stored)?,
            read_pins(&pins, tablet, through)?,
        )
    } else {
        (0, Vec::new(), Vec::new())
    };
    if through > head
        || (head != 0 && !valid(tablet, generation))
        || !valid_checkpoint_keys(tablet, through, &pins)
    {
        return Err(crate::invalid_data("invalid source journal head"));
    }
    Ok(MigrationHead {
        generation,
        head,
        through,
        state,
        pins,
    })
}

fn checked_payload(payloads: &Payloads, stored: Stored<'_>) -> io::Result<Vec<u8>> {
    let bytes = payloads.load(stored)?;
    if Content::of(&bytes) != stored_content(stored) {
        return Err(crate::invalid_data(
            "source journal payload checksum mismatch",
        ));
    }
    Ok(bytes)
}

fn migrate_tablet(sources: &[Replica], targets: [&Replica; 3], tablet: u64) -> io::Result<()> {
    let view = migration_head(&sources[0], tablet)?;
    let mut observed = view.generation.round;
    let mismatch = || {
        crate::invalid_data(&format!(
            "source tablet {tablet} differs across replicas; repair and audit before migration"
        ))
    };
    for replica in &sources[1..] {
        let other = migration_head(replica, tablet)?;
        if (other.head, other.through, &other.state, &other.pins)
            != (view.head, view.through, &view.state, &view.pins)
        {
            return Err(mismatch());
        }
        observed = observed.max(other.generation.round);
    }
    let generation = targets[0].start(tablet, observed)?;
    let copy = |step: u64, expected: Option<Content>| -> io::Result<()> {
        let mut canonical = None;
        for replica in sources {
            let payloads = replica.payloads.read().unwrap();
            let read = replica.db.begin_read().map_err(storage_error)?;
            let entries = read.open_table(ENTRIES).map_err(storage_error)?;
            let row = entries
                .get((tablet, step))
                .map_err(storage_error)?
                .ok_or_else(mismatch)?;
            let (_, stored) = entry_header(row.value())?;
            if expected.is_some_and(|digest| digest != stored_content(stored)) {
                return Err(mismatch());
            }
            let bytes = checked_payload(&payloads, stored)?;
            match &canonical {
                None => canonical = Some(bytes),
                Some(first) if *first == bytes => (),
                Some(_) => return Err(mismatch()),
            }
        }
        let bytes = canonical.unwrap();
        for replica in targets {
            if replica.accept(tablet, generation, step, &bytes)? != Response::Accepted {
                return Err(crate::invalid_data("migration record rejected by target"));
            }
        }
        Ok(())
    };
    for &(step, content) in &view.pins {
        copy(step, Some(content))?;
    }
    if view.through > 0 {
        for replica in targets {
            if replica.install_checkpoint(
                tablet,
                generation,
                view.through,
                &view.state,
                &view.pins,
            )? != Response::Installed
            {
                return Err(crate::invalid_data(
                    "migration checkpoint rejected by target",
                ));
            }
        }
    } else if view.head == 0 {
        for replica in targets {
            replica.block(tablet, generation)?;
        }
    }
    if view.through < view.head {
        for step in view.through + 1..=view.head {
            copy(step, None)?;
        }
    }
    Ok(())
}

pub(crate) fn checkpoint_digest(state: &[u8], pins: &[(u64, Content)]) -> Content {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    hash.update((state.len() as u64).to_le_bytes());
    hash.update(state);
    for (step, content) in pins {
        hash.update(step.to_le_bytes());
        hash.update(content.len.to_le_bytes());
        hash.update(content.sha256);
    }
    Content {
        len: state.len() as u64 + 48 * pins.len() as u64,
        sha256: hash.finalize().into(),
    }
}

impl Payloads {
    fn store<'a>(
        &mut self,
        write: &WriteTransaction,
        bytes: &'a [u8],
        content: Content,
    ) -> io::Result<Stored<'a>> {
        if bytes.len() <= INLINE_BYTES {
            return Ok(payload_ref(bytes, content, 0));
        }
        recover_orphans(write, self.last_id)?;
        let id = self
            .last_id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("tablet journal physical IDs exhausted"))?;
        // The VDisk never overwrites an ID. Sync before publishing the redb
        // reference and advance the durable frontier with that reference.
        self.disk.put(id, bytes)?;
        self.last_id = id;
        write
            .open_table(ALLOCATOR)
            .map_err(storage_error)?
            .insert((), id)
            .map_err(storage_error)?;
        Ok(payload_ref(bytes, content, id))
    }

    fn load(&self, stored: Stored<'_>) -> io::Result<Vec<u8>> {
        let (len, _, id, inline) = stored;
        if !(1..=MAX_CHECKPOINT as u64).contains(&len) {
            return Err(crate::invalid_data("invalid tablet journal payload length"));
        }
        if id == 0 && len <= INLINE_BYTES as u64 && inline.len() as u64 == len {
            return Ok(inline.to_vec());
        }
        if id != 0 && len > INLINE_BYTES as u64 && inline.is_empty() {
            let bytes = self
                .disk
                .get(id)?
                .ok_or_else(|| crate::invalid_data("missing tablet journal payload"))?;
            if bytes.len() as u64 == len {
                return Ok(bytes);
            }
        }
        Err(crate::invalid_data(
            "invalid tablet journal payload reference",
        ))
    }
}

// Sequential IDs above the allocator frontier were appended by a transaction
// that never committed a reference. Recover under the same write lock used by
// appenders, or on open before serving any requests.
fn recover_orphans(write: &WriteTransaction, last_id: u64) -> io::Result<bool> {
    let mut allocator = write.open_table(ALLOCATOR).map_err(storage_error)?;
    let frontier = allocator
        .get(())
        .map_err(storage_error)?
        .ok_or_else(|| crate::invalid_data("missing tablet journal allocator"))?
        .value();
    if frontier > last_id {
        return Err(crate::invalid_data(
            "tablet journal segment payloads are missing",
        ));
    }
    if frontier == last_id {
        return Ok(false);
    }
    let mut retired = write.open_table(RETIRED).map_err(storage_error)?;
    for id in frontier + 1..=last_id {
        retired.insert(id, ()).map_err(storage_error)?;
    }
    allocator.insert((), last_id).map_err(storage_error)?;
    Ok(true)
}

fn retire(write: &WriteTransaction, id: u64) -> io::Result<()> {
    if id != 0 {
        write
            .open_table(RETIRED)
            .map_err(storage_error)?
            .insert(id, ())
            .map_err(storage_error)?;
    }
    Ok(())
}

fn payload_ref(bytes: &[u8], content: Content, id: u64) -> Stored<'_> {
    let inline = if id == 0 { bytes } else { &[] };
    (content.len, content.sha256, id, inline)
}

fn stored_content(stored: Stored<'_>) -> Content {
    Content {
        len: stored.0,
        sha256: stored.1,
    }
}

fn read_pins(
    table: &impl ReadableTable<(u64, u64), (u64, [u8; 32])>,
    tablet: u64,
    through: u64,
) -> io::Result<Vec<(u64, Content)>> {
    table
        .range((tablet, 1)..=(tablet, pin_end(tablet, through)))
        .map_err(storage_error)?
        .map(|row| {
            let (key, value) = row.map_err(storage_error)?;
            let (len, sha256) = value.value();
            Ok((key.value().1, Content { len, sha256 }))
        })
        .collect()
}

fn pin_end(tablet: u64, through: u64) -> u64 {
    if tablet > crate::datashard::CATALOG {
        u64::MAX
    } else {
        through
    }
}

fn valid_checkpoint_keys(tablet: u64, through: u64, pins: &[(u64, Content)]) -> bool {
    if tablet > crate::datashard::CATALOG {
        return if through == RETIRED_SST {
            pins.is_empty()
        } else {
            through < RETIRED_SST
                && !pins.is_empty()
                && pins.iter().all(|(id, content)| {
                    *id >= SST_BIT && (1..=MAX_RECORD as u64).contains(&content.len)
                })
        };
    }
    pins.iter().all(|(step, content)| {
        (1..=through).contains(step) && (1..=MAX_RECORD as u64).contains(&content.len)
    })
}

fn checkpoint_cutoff(tablet: u64, through: u64, pins: &[(u64, Content)]) -> Option<u64> {
    (tablet > crate::datashard::CATALOG).then(|| {
        if through == RETIRED_SST {
            u64::MAX
        } else {
            pins.last().unwrap().0
        }
    })
}

fn sst_cutoff(
    pins: &impl ReadableTable<(u64, u64), (u64, [u8; 32])>,
    tablet: u64,
    through: u64,
) -> io::Result<Option<u64>> {
    if tablet <= crate::datashard::CATALOG {
        return Ok(None);
    }
    if through == RETIRED_SST {
        return Ok(Some(u64::MAX));
    }
    let last = pins
        .range((tablet, SST_BIT)..=(tablet, u64::MAX))
        .map_err(storage_error)?
        .next_back()
        .transpose()
        .map_err(storage_error)?;
    last.map(|(key, _)| Some(key.value().1))
        .ok_or_else(|| crate::invalid_data("SST checkpoint has no manifest pin"))
}

fn valid(tablet: u64, generation: Generation) -> bool {
    tablet > 0 && generation.round > 0 && Member::from_id(generation.issuer).is_some()
}

fn head(value: Option<redb::AccessGuard<'_, (u64, u64, u64)>>) -> (Generation, u64) {
    let (round, issuer, head) = value.map(|value| value.value()).unwrap_or_default();
    (Generation { round, issuer }, head)
}

fn entry_header((round, issuer, stored): StoredEntry<'_>) -> io::Result<(Generation, Stored<'_>)> {
    let generation = Generation { round, issuer };
    if !valid(1, generation) || !(1..=MAX_RECORD as u64).contains(&stored.0) {
        return Err(crate::invalid_data("invalid tablet journal entry"));
    }
    Ok((generation, stored))
}

fn decode(record: StoredEntry<'_>, payloads: &Payloads) -> io::Result<Entry> {
    let (generation, stored) = entry_header(record)?;
    let bytes = payloads.load(stored)?;
    Ok(Entry { generation, bytes })
}

fn durable_write(db: &Database) -> io::Result<WriteTransaction> {
    let mut write = db.begin_write().map_err(storage_error)?;
    write
        .set_durability(Durability::Immediate)
        .map_err(storage_error)?;
    Ok(write)
}

fn storage_error(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("tablet journal: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use redb::ReadableTableMetadata;
    use std::os::unix::fs::MetadataExt;

    #[test]
    fn incomplete_kv_migration_keeps_target_closed() {
        use crate::blobstorage::local;

        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let target = dir.path().join("target");
        local::init(&source).unwrap();
        local::init(&target).unwrap();
        fs::write(
            target.join("journal-placement.conf"),
            "42 1 2 4\n43 1 3 4\n",
        )
        .unwrap();
        for member in Member::ALL {
            let path = local::member_path(&source, member);
            let replica = Replica::open(&path, member).unwrap();
            let generation = replica.start(42, 0).unwrap();
            replica.accept(42, generation, 1, b"identical").unwrap();
            if member != Member::Three {
                replica
                    .accept(43, generation, 1, b"missing on three")
                    .unwrap();
            }
        }
        let error = migrate_kv([&source; 3], &target).unwrap_err();
        assert!(error.to_string().contains("source tablet 43 differs"));
        assert!(target.join(MIGRATING).exists());
        let error = local::serve(&target, Member::One).unwrap_err();
        assert!(error.to_string().contains("migration did not finish"));
        assert!(migrate_kv([&source; 3], &target).is_err());
    }

    #[test]
    fn populated_default_journal_requires_migration_before_adding_member_four() {
        let dir = tempfile::tempdir().unwrap();
        let tablet = 42;
        Replica::init(dir.path()).unwrap();
        let replica = Replica::open(dir.path(), Member::One).unwrap();
        let generation = replica.start(tablet, 0).unwrap();
        let bytes = vec![42; 64 * 1024];
        assert_eq!(
            replica.respond(Request::Accept {
                tablet,
                generation,
                step: 1,
                bytes: bytes.clone(),
            }),
            Response::Accepted
        );
        drop(replica);

        let placement = Placement(BTreeMap::from([(
            tablet,
            [Member::One, Member::Two, Member::Four],
        )]));
        let error = Replica::open_placed(dir.path(), Member::One, placement)
            .err()
            .expect("changing placement must fail");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("requires a fresh journal"));

        let replica = Replica::open(dir.path(), Member::One).unwrap();
        assert_eq!(
            replica.read_entry(tablet, generation, 1).unwrap(),
            Response::Record(Some(Entry { generation, bytes }))
        );
    }

    #[test]
    fn placed_journal_checks_group_before_advancing_promise() {
        let dir = tempfile::tempdir().unwrap();
        let tablet = 42;
        let expected = [Member::One, Member::Two, Member::Four];
        let different = [Member::One, Member::Three, Member::Four];
        let placement = || Placement(BTreeMap::from([(tablet, expected)]));
        Replica::init(dir.path()).unwrap();
        let replica = Replica::open_placed(dir.path(), Member::Four, placement()).unwrap();
        let local = replica.start(tablet, 0).unwrap();
        let new = Generation {
            round: local.round + 1,
            issuer: Member::One.raft_id(),
        };
        let block = || Request::Block {
            tablet,
            generation: new,
        };
        for group in [None, Some(different)] {
            assert_eq!(replica.respond_remote(group, block()), Response::Invalid);
        }
        assert_eq!(
            replica.respond(Request::Inspect {
                tablet,
                generation: local
            }),
            Response::Current
        );
        assert_eq!(
            replica.respond_remote(Some(expected), block()),
            Response::Blocked {
                head: 0,
                checkpoint: 0
            }
        );
        let other_dir = tempfile::tempdir().unwrap();
        Replica::init(other_dir.path()).unwrap();
        let outside = Replica::open_placed(other_dir.path(), Member::Three, placement()).unwrap();
        assert_eq!(
            outside.respond_remote(Some(expected), block()),
            Response::Invalid
        );
        drop(replica);
        let replica = Replica::open_placed(dir.path(), Member::Four, placement()).unwrap();
        assert_eq!(
            replica.respond(Request::Inspect {
                tablet,
                generation: local
            }),
            Response::Fenced(new)
        );
    }

    #[test]
    fn quorum_journal_resumes_punch_after_interruption() {
        let dir = tempfile::tempdir().unwrap();
        Replica::init(dir.path()).unwrap();
        let replica = Replica::open(dir.path(), Member::One).unwrap();
        let tablet = 42;
        let generation = replica.start(tablet, 0).unwrap();
        let live = vec![11; 64 * 1024];
        let expired = vec![22; 512 * 1024];
        let checkpoint = vec![33; 64 * 1024];
        let pins = vec![(1, Content::of(&live))];
        let retired_ids = |replica: &Replica| {
            let read = replica.db.begin_read().unwrap();
            read.open_table(RETIRED)
                .unwrap()
                .iter()
                .unwrap()
                .map(|row| row.unwrap().0.value())
                .collect::<Vec<_>>()
        };
        for (step, bytes) in [(1, &live), (2, &expired)] {
            assert_eq!(
                replica.accept(tablet, generation, step, bytes).unwrap(),
                Response::Accepted
            );
        }
        assert_eq!(
            replica
                .install_checkpoint(tablet, generation, 2, &checkpoint, &pins)
                .unwrap(),
            Response::Installed
        );
        assert!(retired_ids(&replica).is_empty());
        // Leave a synced append without a committed redb reference.
        let orphan = {
            let mut payloads = replica.payloads.write().unwrap();
            let uncommitted = durable_write(&replica.db).unwrap();
            payloads
                .store(&uncommitted, &expired, Content::of(&expired))
                .unwrap()
                .2
        };
        drop(replica);

        let replica = Replica::open(dir.path(), Member::One).unwrap();
        assert_eq!(retired_ids(&replica), [orphan]);
        assert_eq!(
            replica.collect(tablet, generation, 2, 0).unwrap(),
            Response::Collected { next: None }
        );
        assert_eq!(retired_ids(&replica), [2, orphan]);
        assert!(
            replica
                .payloads
                .read()
                .unwrap()
                .disk
                .get(2)
                .unwrap()
                .is_some()
        );
        let segment = dir
            .path()
            .join(SEGMENTS)
            .join("segment-00000000000000000000.dat");
        let before = fs::metadata(&segment).unwrap();
        drop(replica); // The logical removal is durable, with no punch yet.

        let replica = Replica::open(dir.path(), Member::One).unwrap();
        assert_eq!(
            replica.read_entry(tablet, generation, 2).unwrap(),
            Response::Record(None)
        );
        assert_eq!(
            replica
                .repair(tablet, generation, 2, Content::of(&expired), &expired)
                .unwrap(),
            Response::Retired
        );
        // Simulate shutdown after VDisk syncs a punch, before the queue is acked.
        replica
            .payloads
            .write()
            .unwrap()
            .disk
            .collect(&[2])
            .unwrap();
        assert_eq!(retired_ids(&replica), [2, orphan]);
        drop(replica);

        let replica = Replica::open(dir.path(), Member::One).unwrap();
        assert!(replica.punch_retired().unwrap());
        assert!(!replica.punch_retired().unwrap());
        let after = fs::metadata(&segment).unwrap();
        assert_eq!(after.len(), before.len());
        assert!(before.blocks() - after.blocks() >= 1000);
        assert_eq!(
            replica.payloads.read().unwrap().disk.get(orphan).unwrap(),
            None
        );
        drop(replica);

        let replica = Replica::open(dir.path(), Member::One).unwrap();
        let next = replica.start(tablet, generation.round).unwrap();
        assert_eq!(
            replica.read_entry(tablet, next, 1).unwrap(),
            Response::Record(Some(Entry {
                generation,
                bytes: live
            }))
        );
        assert_eq!(
            replica.read_checkpoint(tablet, next, 2).unwrap(),
            Response::Checkpoint {
                state: checkpoint,
                pins
            }
        );
        assert_eq!(
            replica
                .repair(tablet, next, 2, Content::of(&expired), &expired)
                .unwrap(),
            Response::Retired
        );
        assert_eq!(
            replica.accept(tablet, next, 3, &expired).unwrap(),
            Response::Accepted
        );
        assert_eq!(replica.payloads.read().unwrap().last_id, orphan + 1);
    }

    #[test]
    fn retired_sst_rejects_repair_after_restart_before_punch() {
        let dir = tempfile::tempdir().unwrap();
        Replica::init(dir.path()).unwrap();
        let replica = Replica::open(dir.path(), Member::One).unwrap();
        let tablet = crate::datashard::CATALOG + 1;
        let id = SST_BIT + 1;
        let generation = replica.start(tablet, 0).unwrap();
        let bytes = vec![42; 64 * 1024];
        let content = Content::of(&bytes);
        assert_eq!(
            replica
                .store_sst(tablet, generation, id, content, &bytes)
                .unwrap(),
            Response::Accepted
        );
        let retired = postcard::to_allocvec(&(1_u8, tablet)).unwrap();
        assert_eq!(
            replica
                .install_checkpoint(tablet, generation, RETIRED_SST, &retired, &[])
                .unwrap(),
            Response::Installed
        );
        assert_eq!(
            replica.collect(tablet, generation, RETIRED_SST, 0).unwrap(),
            Response::Collected {
                next: Some(RETIRED_SST)
            }
        );
        assert_eq!(
            replica
                .collect(tablet, generation, RETIRED_SST, RETIRED_SST)
                .unwrap(),
            Response::Collected { next: None }
        );
        assert_eq!(
            replica.payloads.read().unwrap().disk.get(1).unwrap(),
            Some(bytes.clone())
        );
        drop(replica);

        let replica = Replica::open(dir.path(), Member::One).unwrap();
        let next = replica.start(tablet, generation.round).unwrap();
        assert_eq!(
            replica.read_checkpoint(tablet, next, RETIRED_SST).unwrap(),
            Response::Checkpoint {
                state: retired,
                pins: vec![]
            }
        );
        assert_eq!(
            replica.read_entry(tablet, next, id).unwrap(),
            Response::Record(None)
        );
        for (generation, expected) in [
            (generation, Response::Fenced(next)),
            (next, Response::Retired),
        ] {
            assert_eq!(
                replica.respond(Request::Repair {
                    tablet,
                    generation,
                    step: id,
                    content,
                    bytes: bytes.clone()
                }),
                expected
            );
        }
        assert_eq!(
            replica.payloads.read().unwrap().disk.get(1).unwrap(),
            Some(bytes)
        );
        assert!(replica.punch_retired().unwrap());
        assert!(!replica.punch_retired().unwrap());
        assert_eq!(replica.payloads.read().unwrap().disk.get(1).unwrap(), None);
    }

    #[test]
    fn quorum_journal_checkpoint_receipt_requires_durable_payloads() {
        let dir = tempfile::tempdir().unwrap();
        Replica::init(dir.path()).unwrap();
        let replica = Replica::open(dir.path(), Member::One).unwrap();
        let tablet = 42;
        let generation = replica.start(tablet, 0).unwrap();
        let bytes = vec![7; (1 << 20) + 123];
        let content = Content::of(&bytes);
        let install = || Request::InstallCheckpoint {
            tablet,
            generation,
            through: 2,
            state: vec![42],
            pins: vec![(1, content)],
        };
        assert_eq!(
            replica.handle(install()).unwrap(),
            Response::MissingPins(vec![1])
        );
        assert_eq!(
            replica
                .handle(Request::Block { tablet, generation })
                .unwrap(),
            Response::Blocked {
                head: 0,
                checkpoint: 0
            }
        );
        assert_eq!(
            replica
                .handle(Request::Repair {
                    tablet,
                    generation,
                    step: 1,
                    content,
                    bytes: bytes.clone()
                })
                .unwrap(),
            Response::Present(false)
        );
        assert_eq!(replica.handle(install()).unwrap(), Response::Installed);
        drop(replica);

        let replica = Replica::open(dir.path(), Member::One).unwrap();
        assert_eq!(replica.handle(install()).unwrap(), Response::Installed);
        assert_eq!(
            replica
                .handle(Request::ReadEntry {
                    tablet,
                    generation,
                    step: 1
                })
                .unwrap(),
            Response::Record(Some(Entry { generation, bytes }))
        );
        let next = Request::InstallCheckpoint {
            tablet,
            generation,
            through: 3,
            state: vec![43],
            pins: vec![],
        };
        assert_eq!(replica.handle(next).unwrap(), Response::Installed);
        assert_eq!(
            replica.handle(install()).unwrap(),
            Response::NewerCheckpoint
        );
        assert_eq!(
            replica
                .handle(Request::Collect {
                    tablet,
                    generation,
                    through: 3,
                    after: 0
                })
                .unwrap(),
            Response::Collected { next: None }
        );
        let read = replica.db.begin_read().unwrap();
        assert!(read.open_table(ENTRIES).unwrap().is_empty().unwrap());
    }

    #[test]
    fn quorum_journal_checkpoint_fences_late_repair_before_and_after_collection() {
        let dir = tempfile::tempdir().unwrap();
        Replica::init(dir.path()).unwrap();
        let replica = Replica::open(dir.path(), Member::One).unwrap();
        let tablet = 42;
        let generation = replica.start(tablet, 0).unwrap();
        let live = b"pinned record".to_vec();
        let expired = b"retired record".to_vec();
        for (step, bytes) in [(1, live.clone()), (2, expired.clone()), (3, vec![3])] {
            assert_eq!(
                replica
                    .handle(Request::Accept {
                        tablet,
                        generation,
                        step,
                        bytes
                    })
                    .unwrap(),
                Response::Accepted
            );
        }
        let pins = vec![(1, Content::of(&live))];
        let snapshot = vec![0, 1];
        let install = || Request::InstallCheckpoint {
            tablet,
            generation,
            through: 2,
            state: snapshot.clone(),
            pins: pins.clone(),
        };
        assert_eq!(replica.handle(install()).unwrap(), Response::Installed);
        // Even before the obsolete bytes are collected, a subsequent
        // checkpoint cannot put them back into its keep set.
        assert_eq!(
            replica
                .handle(Request::InstallCheckpoint {
                    tablet,
                    generation,
                    through: 3,
                    state: vec![2],
                    pins: vec![(2, Content::of(&expired))],
                })
                .unwrap(),
            Response::Invalid
        );
        drop(replica); // Interrupt after the tombstone commits, before deletion.

        let replica = Replica::open(dir.path(), Member::One).unwrap();
        let read = |generation, step| Request::ReadEntry {
            tablet,
            generation,
            step,
        };
        let repair = |generation, step, bytes: &Vec<u8>| Request::Repair {
            tablet,
            generation,
            step,
            content: Content::of(bytes),
            bytes: bytes.clone(),
        };
        assert_eq!(replica.handle(install()).unwrap(), Response::Installed);
        assert_eq!(
            replica.handle(repair(generation, 2, &expired)).unwrap(),
            Response::Retired
        );
        assert!(matches!(
            replica.handle(read(generation, 2)).unwrap(),
            Response::Record(Some(_))
        ));
        assert_eq!(
            replica
                .handle(Request::Collect {
                    tablet,
                    generation,
                    through: 2,
                    after: 0
                })
                .unwrap(),
            Response::Collected { next: None }
        );
        drop(replica);

        let replica = Replica::open(dir.path(), Member::One).unwrap();
        let higher = replica.start(tablet, generation.round).unwrap();
        assert_eq!(
            replica.handle(read(higher, 2)).unwrap(),
            Response::Record(None)
        );
        assert_eq!(
            replica.handle(repair(generation, 1, &live)).unwrap(),
            Response::Fenced(higher)
        );
        assert_eq!(
            replica.handle(repair(higher, 2, &expired)).unwrap(),
            Response::Retired
        );
        assert_eq!(
            replica.handle(repair(higher, 1, &expired)).unwrap(),
            Response::Invalid
        );
        assert_eq!(
            replica.handle(repair(higher, 1, &live)).unwrap(),
            Response::Present(true)
        );
        assert_eq!(
            replica
                .handle(Request::Accept {
                    tablet,
                    generation: higher,
                    step: 2,
                    bytes: expired
                })
                .unwrap(),
            Response::Invalid
        );
        assert_eq!(
            replica
                .handle(Request::Block {
                    tablet,
                    generation: higher
                })
                .unwrap(),
            Response::Blocked {
                head: 3,
                checkpoint: 2
            }
        );
        assert_eq!(
            replica
                .handle(Request::ReadCheckpoint {
                    tablet,
                    generation: higher,
                    through: 2
                })
                .unwrap(),
            Response::Checkpoint {
                state: snapshot,
                pins
            }
        );
    }

    #[test]
    fn journal_pages_preserve_gaps_and_durable_fences() {
        let dir = tempfile::tempdir().unwrap();
        Replica::init(dir.path()).unwrap();
        let replica = Replica::open(dir.path(), Member::One).unwrap();
        let tablet = 42;
        let generation = replica.start(tablet, 0).unwrap();
        let bytes = vec![7; RECOVERY_PAGE_BYTES + 1];
        let accept = |step, bytes| Request::Accept {
            tablet,
            generation,
            step,
            bytes,
        };
        assert_eq!(
            replica.handle(accept(2, bytes.clone())).unwrap(),
            Response::Accepted
        );
        assert_eq!(
            replica.handle(accept(4, vec![4])).unwrap(),
            Response::Accepted
        );
        let next = replica.start(tablet, generation.round).unwrap();
        drop(replica);

        let replica = Replica::open(dir.path(), Member::One).unwrap();
        let entry = |generation, step| Request::ReadEntry {
            tablet,
            generation,
            step,
        };
        assert_eq!(
            replica.handle(entry(generation, 2)).unwrap(),
            Response::Fenced(next)
        );
        assert_eq!(
            replica.handle(entry(next, 3)).unwrap(),
            Response::Record(None)
        );
        assert_eq!(
            replica.handle(entry(next, 2)).unwrap(),
            Response::Record(Some(Entry {
                generation,
                bytes: bytes.clone()
            }))
        );
        assert_eq!(
            replica.handle(accept(4, vec![9])).unwrap(),
            Response::Fenced(next)
        );
        assert_eq!(
            replica
                .handle(Request::Block {
                    tablet,
                    generation: next
                })
                .unwrap(),
            Response::Blocked {
                head: 4,
                checkpoint: 0
            }
        );
        let page = |first| Request::ReadPage {
            tablet,
            generation: next,
            first,
            last: 4,
        };
        assert_eq!(
            replica.handle(page(1)).unwrap(),
            Response::Page {
                through: 3,
                entries: vec![(2, Entry { generation, bytes })],
            }
        );
        assert_eq!(
            replica.handle(page(4)).unwrap(),
            Response::Page {
                through: 4,
                entries: vec![(
                    4,
                    Entry {
                        generation,
                        bytes: vec![4]
                    }
                )],
            }
        );
    }
}

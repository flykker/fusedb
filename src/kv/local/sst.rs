use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{Error, Journal, Reply, Request, ResponseBody, Txn, sst_journal};
use crate::blobstorage::{Content, MAX_SST_BLOCKS, SST_BIT, SstCheckpoint};
use crate::datashard::{Maintenance, ReadPath};
use crate::kv::{
    Entry, MAX_KEY, MAX_OPS, MAX_RANGE, MAX_VALUE, Mutation, TxnResult, Value, evaluate, valid_key,
};
use sst_journal::Reader;

const BLOCK_BYTES: usize = 512 * 1024;
const ROWS_PER_BLOCK: usize = 512;
const REQUESTS_PER_BLOCK: usize = 4096;
const FLUSH_BYTES: usize = 16 * 1024 * 1024;
const MERGE_RUNS: usize = 4;
const WRITE_WATERMARK: usize = 64 * 1024 * 1024;

type Rows = BTreeMap<Vec<u8>, Option<Value>>;
type RequestRecord = (Content, TxnResult);
type Requests = BTreeMap<u64, RequestRecord>;
type RowRecord = (Vec<u8>, Option<Value>);

#[derive(Clone, Copy)]
pub(crate) struct SstOptions {
    pub automatic: bool,
    pub io_bytes_per_sec: u64,
}

pub(crate) struct BlockCache {
    limit: usize,
    bytes: usize,
    clock: u64,
    entries: BTreeMap<(u64, u64), CachedBlock>,
    lru: BTreeMap<u64, (u64, u64)>,
}

struct CachedBlock {
    rows: Arc<Vec<RowRecord>>,
    bytes: usize,
    last_use: u64,
}

impl BlockCache {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            bytes: 0,
            clock: 0,
            entries: BTreeMap::new(),
            lru: BTreeMap::new(),
        }
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    fn get(&mut self, id: (u64, u64)) -> Option<Arc<Vec<RowRecord>>> {
        let entry = self.entries.get_mut(&id)?;
        self.lru.remove(&entry.last_use);
        self.clock += 1;
        entry.last_use = self.clock;
        self.lru.insert(self.clock, id);
        Some(Arc::clone(&entry.rows))
    }

    fn insert(&mut self, id: (u64, u64), rows: &Arc<Vec<RowRecord>>) {
        let bytes = 256
            + rows.capacity() * std::mem::size_of::<RowRecord>()
            + rows
                .iter()
                .map(|(key, value)| {
                    key.capacity() + value.as_ref().map_or(0, |v| v.bytes.capacity())
                })
                .sum::<usize>();
        if bytes > self.limit || self.entries.contains_key(&id) {
            return;
        }
        while self.bytes + bytes > self.limit {
            let (_, id) = self.lru.pop_first().expect("cache has bytes to evict");
            self.bytes -= self.entries.remove(&id).expect("indexed block").bytes;
        }
        self.clock += 1;
        self.lru.insert(self.clock, id);
        self.entries.insert(
            id,
            CachedBlock {
                rows: Arc::clone(rows),
                bytes,
                last_use: self.clock,
            },
        );
        self.bytes += bytes;
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Block {
    id: u64,
    first: Vec<u8>,
    last: Vec<u8>,
}

#[derive(Default, Clone, Serialize, Deserialize)]
struct Index {
    /// Oldest to newest. Blocks within a run are sorted and disjoint.
    runs: Vec<Vec<Block>>,
    requests: Vec<u64>,
}

#[derive(Serialize, Deserialize)]
enum Manifest {
    V1 {
        tablet: u64,
        through: u64,
        revision: u64,
        index: Index,
    },
    Split {
        tablet: u64,
        through: u64,
        revision: u64,
        index: Index,
        inherited: Inherited,
    },
}

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
struct Inherited {
    revisions: u64,
    requests: u64,
}

#[derive(Serialize, Deserialize)]
enum RowBlock {
    V1(Vec<RowRecord>),
}

#[derive(Serialize, Deserialize)]
enum RequestBlock {
    V1(Vec<(u64, RequestRecord)>),
}

#[derive(Default)]
struct Mem {
    rows: Rows,
    requests: Requests,
    bytes: usize,
}

impl Mem {
    fn set(&mut self, key: Vec<u8>, value: Option<Value>) {
        self.bytes += row_bytes(&key, &value);
        let key_len = key.len();
        if let Some(old) = self.rows.insert(key, value) {
            self.bytes -= key_len + old.as_ref().map_or(0, |old| old.bytes.len()) + 32;
        }
    }
}

struct Flush {
    frozen: Arc<Mem>,
    work: Work,
    merge: bool,
}

enum Work {
    Running(mpsc::Receiver<Result<Prepared, Error>>),
    Ready(Prepared),
}

struct Prepared {
    checkpoint: SstCheckpoint,
    index: Index,
    pins: BTreeMap<u64, Content>,
}

pub(crate) struct SstTablet {
    journal: sst_journal::Journal,
    tablet: u64,
    last_key: u64,
    revision: u64,
    checkpoint: Option<SstCheckpoint>,
    index: Index,
    active: Mem,
    flush: Option<Flush>,
    requests: Requests,
    cache: Arc<Mutex<BlockCache>>,
    options: SstOptions,
    inherited: Option<Inherited>,
    prepared: Option<PreparedTxn>,
}

struct PreparedTxn {
    attempt: u64,
    request_id: u64,
    fingerprint: Content,
    txn: Txn,
    result: TxnResult,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(crate) struct PreparedResult {
    pub(crate) fingerprint: Content,
    pub(crate) result: TxnResult,
}

impl SstTablet {
    pub(crate) fn open(
        client: crate::blobstorage::local::Client,
        tablet: u64,
        cache: Arc<Mutex<BlockCache>>,
        options: SstOptions,
    ) -> Result<Self, Error> {
        let (journal, members, head) = sst_journal::Journal::open(client, tablet)?;
        let mut owner = Self {
            journal,
            tablet,
            last_key: 0,
            revision: 0,
            checkpoint: None,
            index: Index::default(),
            active: Mem::default(),
            flush: None,
            requests: Requests::new(),
            cache,
            options,
            inherited: None,
            prepared: None,
        };
        owner.recover(members, head)?;
        Ok(owner)
    }

    pub(crate) fn retire(
        client: crate::blobstorage::local::Client,
        tablet: u64,
    ) -> Result<(), Error> {
        sst_journal::Journal::retire(client, tablet)
    }

    fn recover(
        &mut self,
        members: [crate::blobstorage::Member; 2],
        head: u64,
    ) -> Result<(), Error> {
        if let Some(checkpoint) = self.journal.checkpoint()? {
            self.restore(checkpoint)?;
            if !self
                .journal
                .validate_pins(self.index.blocks(), checkpoint.manifest)
            {
                return Err(Error::CorruptJournal);
            }
            self.journal.confirm_checkpoint()?;
        }
        while self.last_key < head {
            let first = self.last_key + 1;
            let page = self.journal.page(members, first, head)?;
            for (step, entry) in (first..).zip(page) {
                let record = decode(&entry.bytes)?;
                if step == head {
                    self.journal.append(step, entry.bytes)?;
                    self.journal.appended();
                }
                self.replay(step, record)?;
            }
        }
        self.journal.barrier()
    }

    fn sync(&mut self) -> Result<(), Error> {
        if let Some((step, bytes)) = self.journal.finish_pending()? {
            let record = decode(bytes)?;
            self.replay(step, record)?;
            self.journal.appended();
        }
        self.journal.barrier()
    }

    fn replay(&mut self, sequence: u64, journal: Journal) -> Result<(), Error> {
        if self.last_key.checked_add(1) != Some(sequence) {
            return Err(Error::CorruptJournal);
        }
        match journal {
            Journal::AdvanceSstCheckpoint if self.prepared.is_none() => {
                self.last_key = sequence;
            }
            Journal::V1 {
                request_id,
                txn,
                result,
            } if self.prepared.is_none() => {
                let fingerprint = self.verify(request_id, &txn, result)?;
                self.apply(sequence, request_id, fingerprint, txn, result);
            }
            Journal::PrepareSstTxn {
                attempt,
                request_id,
                txn,
                result,
            } if self.prepared.is_none() && attempt != 0 && request_id != 0 => {
                let fingerprint = self.verify(request_id, &txn, result)?;
                self.prepared = Some(PreparedTxn {
                    attempt,
                    request_id,
                    fingerprint,
                    txn,
                    result,
                });
                self.last_key = sequence;
            }
            Journal::FinishSstTxn { attempt, commit } => {
                let prepared = self.prepared.as_ref().ok_or(Error::CorruptJournal)?;
                if prepared.attempt != attempt || commit && !prepared.result.succeeded {
                    return Err(Error::CorruptJournal);
                }
                let prepared = self.prepared.take().unwrap();
                if commit {
                    self.apply(
                        sequence,
                        prepared.request_id,
                        prepared.fingerprint,
                        prepared.txn,
                        prepared.result,
                    );
                } else {
                    self.last_key = sequence;
                }
            }
            _ => return Err(Error::CorruptJournal),
        }
        Ok(())
    }

    fn verify(&self, request_id: u64, txn: &Txn, result: TxnResult) -> Result<Content, Error> {
        if self.requests.contains_key(&request_id)
            || txn.validate().is_err()
            || self.evaluate(txn)? != result
        {
            return Err(Error::CorruptJournal);
        }
        txn.fingerprint()
    }

    fn restore(&mut self, checkpoint: SstCheckpoint) -> Result<(), Error> {
        let (tablet, through, revision, index, inherited) =
            match decode(&self.journal.reader().fetch(checkpoint.manifest)?)? {
                Manifest::V1 {
                    tablet,
                    through,
                    revision,
                    index,
                } => (tablet, through, revision, index, None),
                Manifest::Split {
                    tablet,
                    through,
                    revision,
                    index,
                    inherited,
                } => (tablet, through, revision, index, Some(inherited)),
            };
        let base = inherited.unwrap_or_default();
        if tablet != self.tablet
            || through != checkpoint.through
            || base.revisions > base.requests
            || !(base.revisions..=through.saturating_add(base.revisions)).contains(&revision)
        {
            return Err(Error::CorruptJournal);
        }
        index.validate(checkpoint.manifest)?;
        let mut requests = Requests::new();
        for &id in &index.requests {
            let RequestBlock::V1(records) = decode(&self.journal.reader().fetch(id)?)?;
            if records.is_empty() || records.len() > REQUESTS_PER_BLOCK {
                return Err(Error::CorruptJournal);
            }
            for (id, record) in records {
                let result = record.1;
                if result.revision > revision
                    || result.changed > MAX_OPS
                    || (result.changed != 0 && result.revision == 0)
                    || requests.insert(id, record).is_some()
                {
                    return Err(Error::CorruptJournal);
                }
            }
        }
        if !(revision..=through.saturating_add(base.requests)).contains(&(requests.len() as u64)) {
            return Err(Error::CorruptJournal);
        }
        self.revision = revision;
        self.last_key = through;
        self.requests = requests;
        self.index = index;
        self.checkpoint = Some(checkpoint);
        self.inherited = inherited;
        Ok(())
    }

    pub(crate) fn open_schema(&mut self, key: &[u8]) -> Result<(u64, Option<Entry>), Error> {
        self.sync()?;
        Ok((
            self.revision,
            self.lookup(key, |value| value.map(|v| v.entry(key)))?.0,
        ))
    }

    fn sync_serving(&mut self) -> Result<(), Error> {
        self.sync()?;
        if self.prepared.is_some() {
            return Err(Error::Unavailable);
        }
        Ok(())
    }

    pub(crate) fn handle(&mut self, request: Request) -> ResponseBody {
        self.sync_serving()?;
        match request {
            Request::Get { key } if valid_key(&key) => Ok(Reply::Get {
                revision: self.revision,
                entry: self.lookup(&key, |value| value.map(|v| v.entry(&key)))?.0,
            }),
            Request::Scan {
                start,
                exclusive,
                end,
                limit,
            } => self.scan(&start, exclusive, end.as_deref(), limit),
            Request::Txn { request_id, txn } => self.commit(request_id, txn),
            Request::Snapshot => {
                self.flush_now(false)?;
                Ok(Reply::Snapshot {
                    key: self.covered() + 1,
                    revision: self.revision,
                })
            }
            Request::Compact => {
                self.flush_now(true)?;
                Ok(Reply::Compacted {
                    before: self.covered() + 1,
                })
            }
            _ => Err(Error::InvalidInput),
        }
    }

    pub(crate) fn profiled_get(&mut self, key: &[u8]) -> Result<(Option<Entry>, ReadPath), Error> {
        self.sync_serving()?;
        self.lookup(key, |value| value.map(|v| v.entry(key)))
    }

    pub(crate) fn retry(&mut self, id: u64, txn: &Txn) -> Result<Option<TxnResult>, Error> {
        self.sync_serving()?;
        let fingerprint = txn.fingerprint()?;
        Ok(self
            .requests
            .get(&id)
            .and_then(|&(previous, result)| (previous == fingerprint).then_some(result)))
    }

    pub(crate) fn prepare_txn(
        &mut self,
        attempt: u64,
        request_id: u64,
        txn: Txn,
    ) -> Result<PreparedResult, Error> {
        self.sync_serving()?;
        txn.validate()?;
        if self.requests.contains_key(&request_id) {
            return Err(Error::RequestConflict);
        }
        let result = self.evaluate(&txn)?;
        self.check_write_watermark(&txn, result)?;
        // Reserve enough sequence space to also record the decision.
        if self.next_sequence()? >= crate::blobstorage::journal::RETIRED_SST - 1 {
            return Err(Error::Exhausted);
        }
        let fingerprint = txn.fingerprint()?;
        self.append_coordination(Journal::PrepareSstTxn {
            attempt,
            request_id,
            txn,
            result,
        })?;
        Ok(PreparedResult {
            fingerprint,
            result,
        })
    }

    pub(crate) fn finish_txn(
        &mut self,
        attempt: u64,
        request_id: u64,
        decision: Option<PreparedResult>,
    ) -> Result<(), Error> {
        self.sync()?;
        if let Some(expected) = decision {
            if self.prepared.is_none()
                && self.requests.get(&request_id) == Some(&(expected.fingerprint, expected.result))
            {
                return Ok(());
            }
            let prepared = self.prepared.as_ref().ok_or(Error::CorruptJournal)?;
            if (prepared.fingerprint, prepared.result) != (expected.fingerprint, expected.result) {
                return Err(Error::CorruptJournal);
            }
        } else if self.prepared.is_none() {
            // The owner queue orders Finish after Prepare. Sync resolves
            // the only proposal that could still have an unknown outcome.
            return Ok(());
        }
        if !self
            .prepared
            .as_ref()
            .is_some_and(|p| p.attempt == attempt && p.request_id == request_id)
        {
            return Err(Error::CorruptJournal);
        }
        self.append_coordination(Journal::FinishSstTxn {
            attempt,
            commit: decision.is_some(),
        })
    }

    fn append_coordination(&mut self, journal: Journal) -> Result<(), Error> {
        let sequence = self.next_sequence()?;
        self.append(sequence, &journal)?;
        self.replay(sequence, journal)
    }

    pub(crate) fn finish_flush(&mut self) -> Result<(), Error> {
        self.finish(true)
    }

    pub(crate) fn maintenance_kind(&self) -> Maintenance {
        match &self.flush {
            None => Maintenance::Idle,
            Some(flush) if flush.merge => Maintenance::Merge,
            Some(_) => Maintenance::Flush,
        }
    }

    fn lookup<T>(
        &self,
        key: &[u8],
        result: impl FnOnce(Option<&Value>) -> T,
    ) -> Result<(T, ReadPath), Error> {
        if let Some(value) = self
            .active
            .rows
            .get(key)
            .or_else(|| self.flush.as_ref()?.frozen.rows.get(key))
        {
            return Ok((result(value.as_ref()), ReadPath::Memtable));
        }
        let mut path = ReadPath::Index;
        for run in self.index.runs.iter().rev() {
            let block = run.partition_point(|block| block.last.as_slice() < key);
            if let Some(block) = run.get(block).filter(|block| block.first.as_slice() <= key) {
                let id = (self.tablet, block.id);
                let cached = self.cache.lock().expect("block cache lock").get(id);
                let records = if let Some(rows) = cached {
                    if path == ReadPath::Index {
                        path = ReadPath::Cache;
                    }
                    rows
                } else {
                    path = ReadPath::Storage;
                    let rows = Arc::new(read_block(
                        self.journal.reader(),
                        block,
                        self.revision,
                        None,
                    )?);
                    self.cache
                        .lock()
                        .expect("block cache lock")
                        .insert(id, &rows);
                    rows
                };
                if let Ok(i) =
                    records.binary_search_by(|(candidate, _)| candidate.as_slice().cmp(key))
                {
                    return Ok((result(records[i].1.as_ref()), path));
                }
            }
        }
        Ok((result(None), path))
    }

    fn scan(
        &self,
        start: &[u8],
        exclusive: bool,
        end: Option<&[u8]>,
        limit: usize,
    ) -> ResponseBody {
        if start.len() > MAX_KEY
            || !(1..=MAX_RANGE).contains(&limit)
            || end.is_some_and(|end| end.len() > MAX_KEY || end <= start)
        {
            return Err(Error::InvalidInput);
        }
        let mut entries = Vec::new();
        let spec = Scan {
            start,
            exclusive,
            end,
        };
        let mut sources = self.sources(spec, None);
        while let Some((key, value)) = next_row(&mut sources)? {
            if let Some(value) = value {
                if entries.len() == limit {
                    return Ok(Reply::Range {
                        revision: self.revision,
                        next: entries.last().map(|entry: &Entry| entry.key.clone()),
                        entries,
                    });
                }
                entries.push(Entry {
                    key,
                    value: value.bytes,
                    mod_revision: value.mod_revision,
                });
            }
        }
        Ok(Reply::Range {
            revision: self.revision,
            entries,
            next: None,
        })
    }

    fn sources<'b>(&'b self, scan: Scan<'b>, budget: Option<&'b IoBudget>) -> Vec<Source<'b>> {
        let mut sources = self
            .index
            .sources(self.journal.reader(), self.revision, scan, budget);
        if let Some(flush) = &self.flush {
            sources.push(Source::mem(&flush.frozen, scan));
        }
        sources.push(Source::mem(&self.active, scan));
        sources
    }

    /// Read the live prefix until the threshold is reached. Use live values
    /// so deletes and older SST versions do not inflate the estimate.
    pub(crate) fn find_split_key(
        &mut self,
        start: &[u8],
        end: &[u8],
        threshold: u64,
    ) -> Result<Option<Vec<u8>>, Error> {
        self.sync_serving()?;
        let scan = Scan {
            start,
            exclusive: false,
            end: Some(end),
        };
        let mut sources = self.sources(scan, None);
        let mut bytes = 0_u64;
        let mut crossed_half = false;
        let mut boundary = None;
        while let Some((key, value)) = next_row(&mut sources)? {
            if let Some(value) = value {
                if crossed_half && boundary.is_none() {
                    boundary = Some(key.clone());
                }
                bytes = bytes.saturating_add((key.len() + value.bytes.len()) as u64);
                crossed_half = bytes >= threshold / 2;
                if bytes >= threshold && boundary.is_some() {
                    return Ok(boundary);
                }
            }
        }
        Ok(None)
    }

    /// Copy a frozen key range into a freshly bootstrapped child. Its sole
    /// journal entry installs the child's own schema. A committed import is
    /// the durable completion marker when the coordinator retries.
    pub(crate) fn copy_range_to(
        &mut self,
        child: &mut SstTablet,
        start: &[u8],
        end: &[u8],
    ) -> Result<(), Error> {
        self.sync_serving()?;
        if child.inherited.is_some() && child.last_key == 1 {
            return Ok(());
        }
        if child.checkpoint.is_some()
            || child.last_key != 1
            || child.revision != 1
            || self.revision == 0
        {
            return Err(Error::CorruptJournal);
        }
        let schema_request = *child.requests.get(&0).ok_or(Error::CorruptJournal)?;
        let writer = child.writer(child.options.io_bytes_per_sec)?;
        // Stream the live row range, then add the child's schema key, which
        // sorts after the row keys. No older runs are reachable by the child.
        let schema = child
            .active
            .rows
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let mut sources = self.sources(
            Scan {
                start,
                exclusive: false,
                end: Some(end),
            },
            writer.budget.as_ref(),
        );
        let mut run = writer.write_run(&mut sources, true)?;
        run.push(writer.write_block(schema)?);
        let mut index = Index {
            runs: vec![run],
            requests: Vec::new(),
        };
        writer.write_requests(
            &mut index,
            std::iter::once((0, schema_request))
                .chain(self.requests.range(1..).map(|(&id, &record)| (id, record))),
        )?;
        let inherited = Inherited {
            revisions: self.revision - 1,
            requests: self.requests.len() as u64 - 1,
        };
        let prepared = writer.prepare_manifest(index, 1, self.revision, Some(inherited))?;
        if let Some(budget) = &writer.budget {
            budget.wait();
        }
        child.journal.publish(prepared.checkpoint, &prepared.pins)
    }

    fn evaluate(&self, txn: &Txn) -> Result<TxnResult, Error> {
        evaluate(self.revision, txn, |key| {
            Ok(self
                .lookup(key, |value| value.map_or(0, |v| v.mod_revision))?
                .0)
        })
    }

    fn commit(&mut self, request_id: u64, txn: Txn) -> ResponseBody {
        txn.validate()?;
        let fingerprint = txn.fingerprint()?;
        if let Some(&(previous, result)) = self.requests.get(&request_id) {
            return if previous == fingerprint {
                Ok(Reply::Txn(result))
            } else {
                Err(Error::RequestConflict)
            };
        }
        let sequence = self.next_sequence()?;
        let result = self.evaluate(&txn)?;
        self.check_write_watermark(&txn, result)?;
        let journal = Journal::V1 {
            request_id,
            txn,
            result,
        };
        self.append(sequence, &journal)?;
        let Journal::V1 { txn, .. } = journal else {
            unreachable!("SST writes use the transaction journal format");
        };
        self.apply(sequence, request_id, fingerprint, txn, result);
        Ok(Reply::Txn(result))
    }

    fn append(&mut self, sequence: u64, journal: &Journal) -> Result<(), Error> {
        let bytes = postcard::to_allocvec(journal).map_err(|_| Error::InvalidInput)?;
        self.journal.append(sequence, bytes)?;
        self.journal.appended();
        Ok(())
    }

    fn next_sequence(&self) -> Result<u64, Error> {
        self.last_key
            .checked_add(1)
            .filter(|key| *key < crate::blobstorage::journal::RETIRED_SST)
            .ok_or(Error::Exhausted)
    }

    fn check_write_watermark(&self, txn: &Txn, result: TxnResult) -> Result<(), Error> {
        if self.options.automatic
            && self.memtable_bytes() >= WRITE_WATERMARK
            && !txn.branch(result.succeeded).is_empty()
        {
            // No journal RPC has been sent; the same request ID can retry.
            return Err(Error::Overloaded);
        }
        Ok(())
    }

    fn apply(
        &mut self,
        sequence: u64,
        request_id: u64,
        fingerprint: Content,
        txn: Txn,
        result: TxnResult,
    ) {
        for mutation in if result.succeeded {
            txn.success
        } else {
            txn.failure
        } {
            match mutation {
                Mutation::Put { key, value } => self.active.set(
                    key,
                    Some(Value {
                        bytes: value,
                        mod_revision: result.revision,
                    }),
                ),
                Mutation::Delete { key } => self.active.set(key, None),
            }
        }
        self.last_key = sequence;
        self.revision = result.revision;
        self.requests.insert(request_id, (fingerprint, result));
        self.active
            .requests
            .insert(request_id, (fingerprint, result));
    }

    fn covered(&self) -> u64 {
        self.checkpoint.map_or(0, |checkpoint| checkpoint.through)
    }

    pub(crate) fn busy(&self) -> bool {
        self.flush.is_some()
    }

    pub(crate) fn due(&self, entries: u64) -> bool {
        self.journal.gc_pending()
            || self.prepared.is_none()
                && entries != 0
                && (self.last_key.saturating_sub(self.covered()) >= entries
                    || self.active.bytes >= FLUSH_BYTES)
    }

    pub(crate) fn maintenance(&mut self) -> Result<(), Error> {
        if self.busy() {
            self.finish(false)
        } else if self.journal.gc_pending() {
            self.journal.collect()
        } else {
            self.sync_serving()?;
            self.start(
                self.index.runs.len() >= MERGE_RUNS - 1,
                self.options.io_bytes_per_sec,
            )
        }
    }

    pub(crate) fn stats(&self) -> (u64, usize, usize, usize, bool) {
        (
            self.covered(),
            self.index.runs.len(),
            self.index.runs.iter().map(Vec::len).sum(),
            self.memtable_bytes(),
            self.busy(),
        )
    }

    fn memtable_bytes(&self) -> usize {
        self.active.bytes + self.flush.as_ref().map_or(0, |flush| flush.frozen.bytes)
    }

    fn flush_now(&mut self, merge: bool) -> Result<(), Error> {
        self.finish(true)?;
        if self.last_key > self.covered() || merge && self.index.runs.len() > 1 {
            if self.last_key == self.covered() {
                // Each checkpoint position has one immutable keep set.
                self.append_coordination(Journal::AdvanceSstCheckpoint)?;
            }
            self.start(merge || self.index.runs.len() >= MERGE_RUNS - 1, 0)?;
            self.finish(true)?;
        }
        Ok(())
    }

    fn writer(&self, io_bytes_per_sec: u64) -> Result<Writer, Error> {
        Ok(Writer {
            reader: self.journal.reader().clone(),
            blocks: RefCell::new(self.journal.writer()?),
            tablet: self.tablet,
            budget: (io_bytes_per_sec != 0).then(|| IoBudget::new(io_bytes_per_sec)),
            pins: RefCell::new(BTreeMap::new()),
        })
    }

    fn start(&mut self, merge: bool, io_bytes_per_sec: u64) -> Result<(), Error> {
        debug_assert!(self.flush.is_none());
        let writer = self.writer(io_bytes_per_sec)?;
        let (through, revision) = (self.last_key, self.revision);
        if through == 0 {
            return Err(Error::SnapshotRequired);
        }
        let index = self.index.clone();
        let inherited = self.inherited;
        let frozen = Arc::new(std::mem::take(&mut self.active));
        let input = Arc::clone(&frozen);
        let (send, receive) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("sst-compaction".into())
            .spawn(move || {
                let result = writer.prepare(index, through, revision, &input, merge, inherited);
                drop(input);
                let _ = send.send(result);
            });
        if worker.is_err() {
            self.active = Arc::into_inner(frozen).expect("worker was not started");
            return Err(Error::Unavailable);
        }
        self.flush = Some(Flush {
            frozen,
            work: Work::Running(receive),
            merge,
        });
        Ok(())
    }

    fn finish(&mut self, wait: bool) -> Result<(), Error> {
        let Some(flush) = &mut self.flush else {
            return Ok(());
        };
        if let Work::Running(worker) = &flush.work {
            let result = if wait {
                worker.recv().map_err(|_| mpsc::TryRecvError::Disconnected)
            } else {
                worker.try_recv()
            };
            match result {
                Ok(Ok(prepared)) => flush.work = Work::Ready(prepared),
                Err(mpsc::TryRecvError::Empty) => return Ok(()),
                failed => {
                    let error = failed
                        .ok()
                        .and_then(Result::err)
                        .unwrap_or(Error::Unavailable);
                    self.thaw();
                    return Err(error);
                }
            }
        }
        // Synchronize before retrying an ambiguous publish. The worker only
        // stages bytes, so active SSTs remain readable until this owner switches.
        self.sync()?;
        let Some(Flush {
            work: Work::Ready(prepared),
            ..
        }) = &self.flush
        else {
            return Ok(());
        };
        self.journal.publish(prepared.checkpoint, &prepared.pins)?;
        self.install()
    }

    fn install(&mut self) -> Result<(), Error> {
        let Some(Flush {
            work: Work::Ready(prepared),
            ..
        }) = self.flush.take()
        else {
            return Err(Error::CorruptJournal);
        };
        self.checkpoint = Some(prepared.checkpoint);
        self.index = prepared.index;
        Ok(())
    }

    fn thaw(&mut self) {
        let frozen = self.flush.take().expect("in-flight flush").frozen;
        let frozen = Arc::into_inner(frozen).expect("worker dropped frozen memtable");
        for (key, value) in frozen.rows {
            if !self.active.rows.contains_key(&key) {
                self.active.set(key, value);
            }
        }
        self.active.requests.extend(frozen.requests);
    }
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    match postcard::take_from_bytes(bytes) {
        Ok((value, [])) => Ok(value),
        _ => Err(Error::CorruptJournal),
    }
}

fn row_bytes(key: &[u8], value: &Option<Value>) -> usize {
    key.len() + value.as_ref().map_or(0, |value| value.bytes.len()) + 32
}

impl Index {
    fn blocks(&self) -> impl Iterator<Item = u64> + '_ {
        self.runs
            .iter()
            .flatten()
            .map(|block| block.id)
            .chain(self.requests.iter().copied())
    }

    fn validate(&self, manifest: u64) -> Result<(), Error> {
        let mut ids = BTreeSet::new();
        if self.runs.len() >= MERGE_RUNS
            || self.runs.iter().any(|run| {
                run.is_empty()
                    || run
                        .iter()
                        .any(|b| !valid_key(&b.first) || !valid_key(&b.last) || b.first > b.last)
                    || run.windows(2).any(|pair| pair[0].last >= pair[1].first)
            })
            || self
                .blocks()
                .any(|id| !(SST_BIT..manifest).contains(&id) || !ids.insert(id))
            || ids.len() >= MAX_SST_BLOCKS
        {
            return Err(Error::CorruptJournal);
        }
        Ok(())
    }

    fn sources<'a>(
        &'a self,
        reader: &'a Reader,
        revision: u64,
        scan: Scan<'a>,
        budget: Option<&'a IoBudget>,
    ) -> Vec<Source<'a>> {
        self.runs
            .iter()
            .map(|blocks| {
                let start = blocks.partition_point(|block| scan.before(&block.last));
                Source::Disk {
                    blocks: blocks[start..].iter(),
                    rows: Vec::new().into_iter().peekable(),
                    reader,
                    revision,
                    scan,
                    budget,
                }
            })
            .collect()
    }
}

fn read_block(
    reader: &Reader,
    block: &Block,
    revision: u64,
    budget: Option<&IoBudget>,
) -> Result<Vec<RowRecord>, Error> {
    if let Some(budget) = budget {
        budget.wait();
    }
    let bytes = reader.fetch(block.id)?;
    if let Some(budget) = budget {
        budget.consume(bytes.len());
    }
    let RowBlock::V1(rows) = decode(&bytes)?;
    if rows.len() > ROWS_PER_BLOCK
        || rows.first().map(|(key, _)| key) != Some(&block.first)
        || rows.last().map(|(key, _)| key) != Some(&block.last)
        || rows.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        || rows.iter().any(|(key, value)| {
            !valid_key(key)
                || value.as_ref().is_some_and(|value| {
                    value.bytes.len() > MAX_VALUE || !(1..=revision).contains(&value.mod_revision)
                })
        })
    {
        return Err(Error::CorruptJournal);
    }
    Ok(rows)
}

#[derive(Clone, Copy)]
struct Scan<'a> {
    start: &'a [u8],
    exclusive: bool,
    end: Option<&'a [u8]>,
}

impl Scan<'_> {
    fn before(self, key: &[u8]) -> bool {
        key < self.start || self.exclusive && key == self.start
    }
}

enum Source<'a> {
    Memory(std::iter::Peekable<btree_map::Range<'a, Vec<u8>, Option<Value>>>),
    Disk {
        blocks: std::slice::Iter<'a, Block>,
        rows: std::iter::Peekable<std::vec::IntoIter<RowRecord>>,
        reader: &'a Reader,
        revision: u64,
        scan: Scan<'a>,
        budget: Option<&'a IoBudget>,
    },
}

impl<'a> Source<'a> {
    fn mem(mem: &'a Mem, scan: Scan<'a>) -> Self {
        let start = if scan.exclusive {
            Excluded(scan.start)
        } else {
            Included(scan.start)
        };
        Self::Memory(
            mem.rows
                .range::<[u8], _>((start, scan.end.map_or(Unbounded, Excluded)))
                .peekable(),
        )
    }

    fn key(&mut self) -> Result<Option<&[u8]>, Error> {
        match self {
            Self::Memory(rows) => Ok(rows.peek().map(|(key, _)| key.as_slice())),
            Self::Disk {
                blocks,
                rows,
                reader,
                revision,
                scan,
                budget,
            } => {
                while rows.peek().is_none() {
                    let Some(block) = blocks
                        .next()
                        .filter(|b| scan.end.is_none_or(|end| b.first.as_slice() < end))
                    else {
                        return Ok(None);
                    };
                    *rows = read_block(reader, block, *revision, *budget)?
                        .into_iter()
                        .peekable();
                    while rows.peek().is_some_and(|(key, _)| scan.before(key)) {
                        rows.next();
                    }
                }
                Ok(rows
                    .peek()
                    .map(|(key, _)| key.as_slice())
                    .filter(|key| scan.end.is_none_or(|end| *key < end)))
            }
        }
    }

    fn pop(&mut self) -> Option<RowRecord> {
        match self {
            Self::Memory(rows) => rows.next().map(|(key, value)| (key.clone(), value.clone())),
            Self::Disk { rows, .. } => rows.next(),
        }
    }
}

fn next_row(sources: &mut [Source<'_>]) -> Result<Option<RowRecord>, Error> {
    let mut best: Option<&[u8]> = None;
    let mut matching = [0; MERGE_RUNS + 2];
    let mut count = 0;
    for (i, source) in sources.iter_mut().enumerate() {
        let Some(key) = source.key()? else { continue };
        match best.map(|best| key.cmp(best)) {
            Some(std::cmp::Ordering::Greater) => continue,
            Some(std::cmp::Ordering::Equal) => (),
            _ => {
                best = Some(key);
                count = 0;
            }
        }
        matching[count] = i;
        count += 1;
    }
    let mut row = None;
    for &i in &matching[..count] {
        row = sources[i].pop();
    }
    Ok(row)
}

struct Writer {
    reader: Reader,
    blocks: RefCell<sst_journal::Writer>,
    pins: RefCell<BTreeMap<u64, Content>>,
    tablet: u64,
    budget: Option<IoBudget>,
}

struct IoBudget {
    bytes_per_sec: u64,
    next: std::cell::Cell<Instant>,
}

impl IoBudget {
    fn new(bytes_per_sec: u64) -> Self {
        Self {
            bytes_per_sec,
            next: std::cell::Cell::new(Instant::now()),
        }
    }

    fn consume(&self, bytes: usize) {
        let now = Instant::now();
        let start = self.next.get().max(now);
        let interval =
            Duration::from_nanos(((bytes as u64) * 1_000_000_000).div_ceil(self.bytes_per_sec));
        self.next.set(start + interval);
        thread::sleep(start - now);
    }

    fn wait(&self) {
        let delay = self.next.get().saturating_duration_since(Instant::now());
        if !delay.is_zero() {
            thread::sleep(delay);
        }
    }
}

impl Writer {
    fn stage(&self, block: &impl Serialize) -> Result<u64, Error> {
        let bytes = postcard::to_allocvec(block).map_err(|_| Error::SnapshotTooLarge)?;
        if bytes.len() as u64 > crate::DEFAULT_SEGMENT_BYTES - crate::HEADER_SIZE as u64 {
            return Err(Error::SnapshotTooLarge);
        }
        if let Some(budget) = &self.budget {
            budget.consume(bytes.len());
        }
        let (id, content) = self.blocks.borrow_mut().stage(&bytes)?;
        self.pins.borrow_mut().insert(id, content);
        Ok(id)
    }

    fn prepare(
        &self,
        mut index: Index,
        through: u64,
        revision: u64,
        mem: &Mem,
        merge: bool,
        inherited: Option<Inherited>,
    ) -> Result<Prepared, Error> {
        let scan = Scan {
            start: &[],
            exclusive: false,
            end: None,
        };
        let mut sources = if merge {
            index.sources(&self.reader, revision, scan, self.budget.as_ref())
        } else {
            Vec::new()
        };
        sources.push(Source::mem(mem, scan));
        let run = self.write_run(&mut sources, merge)?;
        drop(sources);
        if merge {
            index.runs.clear();
        }
        if !run.is_empty() {
            index.runs.push(run);
        }
        self.write_requests(
            &mut index,
            mem.requests.iter().map(|(&id, &record)| (id, record)),
        )?;
        self.prepare_manifest(index, through, revision, inherited)
    }

    fn write_requests(
        &self,
        index: &mut Index,
        requests: impl Iterator<Item = (u64, RequestRecord)>,
    ) -> Result<(), Error> {
        let mut batch = Vec::new();
        for (id, record) in requests {
            batch.push((id, record));
            if batch.len() == REQUESTS_PER_BLOCK {
                index
                    .requests
                    .push(self.stage(&RequestBlock::V1(std::mem::take(&mut batch)))?);
            }
        }
        if !batch.is_empty() {
            index.requests.push(self.stage(&RequestBlock::V1(batch))?);
        }
        Ok(())
    }

    fn prepare_manifest(
        &self,
        index: Index,
        through: u64,
        revision: u64,
        inherited: Option<Inherited>,
    ) -> Result<Prepared, Error> {
        let blocks: Vec<_> = index.blocks().collect();
        if blocks.len() >= MAX_SST_BLOCKS {
            return Err(Error::SnapshotTooLarge);
        }
        let manifest = self.stage(&match inherited {
            Some(inherited) => Manifest::Split {
                tablet: self.tablet,
                through,
                revision,
                index: index.clone(),
                inherited,
            },
            None => Manifest::V1 {
                tablet: self.tablet,
                through,
                revision,
                index: index.clone(),
            },
        })?;
        index.validate(manifest)?;
        let mut pins = BTreeMap::new();
        let staged = self.pins.borrow();
        for id in blocks.into_iter().chain(std::iter::once(manifest)) {
            let content = staged
                .get(&id)
                .copied()
                .or_else(|| self.reader.pin(id))
                .ok_or(Error::CorruptJournal)?;
            pins.insert(id, content);
        }
        Ok(Prepared {
            checkpoint: SstCheckpoint { manifest, through },
            index,
            pins,
        })
    }

    fn write_run(&self, sources: &mut [Source<'_>], merge: bool) -> Result<Vec<Block>, Error> {
        let mut blocks = Vec::new();
        let mut batch = Vec::new();
        let mut bytes = 0;
        while let Some((key, value)) = next_row(sources)? {
            if merge && value.is_none() {
                continue;
            }
            let size = row_bytes(&key, &value);
            if bytes + size > BLOCK_BYTES || batch.len() >= ROWS_PER_BLOCK {
                blocks.push(self.write_block(std::mem::take(&mut batch))?);
                bytes = 0;
            }
            bytes += size;
            batch.push((key, value));
        }
        if !batch.is_empty() {
            blocks.push(self.write_block(batch)?);
        }
        Ok(blocks)
    }

    fn write_block(&self, batch: Vec<RowRecord>) -> Result<Block, Error> {
        let first = batch.first().expect("nonempty SST block").0.clone();
        let last = batch.last().expect("nonempty SST block").0.clone();
        let id = self.stage(&RowBlock::V1(batch))?;
        Ok(Block { id, first, last })
    }
}

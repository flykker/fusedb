mod distributed;
mod split;
mod worker;

use std::collections::BTreeSet;
use std::io;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{
    Error, MAX_MUTATIONS, MAX_PAGE, MAX_ROW, Mutation, Reply, Request, RoutingTiming, Row, Table,
    TableDef, identifier,
};
use crate::blobstorage::local as rpc;
use crate::kv::{
    self,
    local::{BlockCache, SstOptions, SstTablet, Tablet},
};
use crate::local_rpc;

pub(crate) const CATALOG: u64 = 1 << 63;
const NEXT: &[u8] = b"next";
const SHARD_SCHEMA: &[u8] = b"schema";
const ROW_PREFIX: u8 = b'r';
const ROW_END: &[u8] = b"s";
const MAINTENANCE_INTERVAL: Duration = Duration::from_millis(250);
const FLUSH_POLL: Duration = Duration::from_millis(20);
const RPC_WORKERS: usize = 16;
const RPC_QUEUE: usize = 32;
const UNAVAILABLE: Error = Error::Storage(kv::Error::Unavailable);
const OVERLOADED: Error = Error::Storage(kv::Error::Overloaded);

#[derive(Serialize, Deserialize)]
enum CatalogEntry {
    V1(Table),
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
enum ShardSchema {
    V1 {
        table: Table,
        partition: usize,
    },
    V2 {
        table: u64,
        schema_version: u64,
        start: u64,
        end: Option<u64>,
    },
}

#[derive(Serialize, Deserialize)]
enum StoredRow {
    V1 { schema_version: u64, values: Row },
}

pub fn call(root: impl AsRef<Path>, request: &Request) -> io::Result<Result<Reply, Error>> {
    local_rpc::exchange(&endpoint(root.as_ref()), request)
}

#[derive(Clone, Copy)]
pub struct ServeOptions {
    pub snapshot_entries: u64,
    pub cache_bytes: usize,
    pub compaction_bytes_per_sec: u64,
    pub batch_read_index: bool,
    pub auto_split_bytes: u64,
    pub cross_shard_writes: bool,
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            snapshot_entries: kv::local::DEFAULT_SNAPSHOT_ENTRIES,
            cache_bytes: 4 * 1024 * 1024,
            compaction_bytes_per_sec: 16 * 1024 * 1024,
            batch_read_index: true,
            auto_split_bytes: 0,
            cross_shard_writes: false,
        }
    }
}

pub(crate) fn serve_on(
    root: &Path,
    storage: rpc::Client,
    options: ServeOptions,
    pg: Option<TcpListener>,
    diagnostics: bool,
    shutdown: &AtomicBool,
) -> io::Result<()> {
    let _lock = local_rpc::lock(&root.join("catalog.lock"))?;
    let startup_deadline = Instant::now() + Duration::from_secs(30);
    let tablet = loop {
        if shutdown.load(Ordering::Relaxed) {
            return Ok(());
        }
        match Tablet::open(storage.clone(), CATALOG) {
            Ok(tablet) => break tablet,
            Err(
                kv::Error::Unavailable | kv::Error::OutcomeUnknown | kv::Error::StaleEpoch { .. },
            ) if Instant::now() < startup_deadline => thread::sleep(MAINTENANCE_INTERVAL),
            Err(error) => {
                return Err(io::Error::other(format!(
                    "opening row-table catalog: {error:?}"
                )));
            }
        }
    };
    let catalog = Mutex::new(Catalog {
        catalog: tablet,
        next_maintenance: Instant::now(),
        snapshot_entries: options.snapshot_entries,
        batch: ReadBatch::default(),
        uncertain_append: None,
    });
    let shards = worker::Shards::new(storage.clone(), options);
    let (split_wake, split_work) = mpsc::sync_channel(1);
    let service = Arc::new(Service {
        catalog,
        shards,
        split_wake,
        read_tickets: AtomicU64::new(0),
        batch_read_index: options.batch_read_index,
        cross_shard_writes: options.cross_shard_writes,
    });
    let listener = diagnostics
        .then(|| local_rpc::Listener::bind(&endpoint(root)))
        .transpose()?;
    let (send, receive) = mpsc::sync_channel::<TcpStream>(RPC_QUEUE);
    let receive = Mutex::new(receive);
    thread::scope(|scope| {
        let send = send;
        let (stop, running) = mpsc::channel();
        if listener.is_some() {
            for _ in 0..RPC_WORKERS {
                let service = &service;
                let receive = &receive;
                thread::Builder::new()
                    .name("datashard-rpc".into())
                    .spawn_scoped(scope, move || {
                        loop {
                            let client = receive.lock().expect("DataShard RPC queue").recv();
                            let Ok(mut stream) = client else { break };
                            let _ = local_rpc::configure(&stream).and_then(|()| {
                                let request = local_rpc::receive(&mut stream)?;
                                local_rpc::send(&mut stream, &service.handle(request))
                            });
                        }
                    })?;
            }
        }
        let coordinator = &service;
        thread::Builder::new()
            .name("datashard-catalog".into())
            .spawn_scoped(scope, move || {
                coordinator.coordinate(
                    kv::local::Storage::new(storage),
                    split_work,
                    running,
                    options.auto_split_bytes,
                );
            })?;
        let mut sessions = super::pg::Sessions::default();
        let result = (|| {
            while !shutdown.load(Ordering::Relaxed) {
                let mut accepted = false;
                if let Some(pg) = &pg
                    && let Some(stream) = accept(pg)?
                {
                    sessions.start(service.clone(), stream)?;
                    accepted = true;
                }
                if let Some(listener) = &listener
                    && let Some(stream) = accept(&listener.socket)?
                {
                    let _ = send.try_send(stream);
                    accepted = true;
                }
                if !accepted {
                    thread::sleep(Duration::from_millis(5));
                }
            }
            Ok(())
        })();
        drop(sessions);
        drop(send);
        drop(stop);
        let _ = service.split_wake.try_send(());
        result
    })
}

fn accept(listener: &TcpListener) -> io::Result<Option<TcpStream>> {
    match listener.accept() {
        Ok((stream, _)) => Ok(Some(stream)),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn endpoint(root: &Path) -> PathBuf {
    root.join("ds.addr")
}

pub(super) struct Service {
    catalog: Mutex<Catalog>,
    shards: worker::Shards,
    split_wake: mpsc::SyncSender<()>,
    read_tickets: AtomicU64,
    batch_read_index: bool,
    cross_shard_writes: bool,
}

struct Catalog {
    catalog: Tablet,
    next_maintenance: Instant,
    snapshot_entries: u64,
    batch: ReadBatch,
    uncertain_append: Option<(u64, u64)>,
}

#[derive(Default)]
struct ReadBatch {
    through: u64,
}

impl ReadBatch {
    fn invalidate(&mut self) {
        self.through = 0;
    }

    fn read(
        &mut self,
        ticket: u64,
        issued: &AtomicU64,
        barrier: impl FnOnce() -> Result<Duration, kv::Error>,
    ) -> Result<Option<u64>, kv::Error> {
        if ticket <= self.through {
            return Ok(None);
        }
        // Only requests registered before this RPC may use its result.
        let through = issued.load(Ordering::SeqCst);
        self.invalidate();
        let elapsed = barrier()?;
        self.through = through;
        Ok(Some(micros(elapsed)))
    }
}

impl Service {
    fn lock_catalog(&self) -> Result<MutexGuard<'_, Catalog>, Error> {
        let mut lock = self.catalog.lock().map_err(|_| UNAVAILABLE)?;
        if let Some((epoch, id)) = lock.uncertain_append {
            lock.catalog.fence_uncertain_append(epoch, id)?;
            lock.uncertain_append = None;
        }
        Ok(lock)
    }

    fn lock_for_read(&self) -> Result<(MutexGuard<'_, Catalog>, RoutingTiming), Error> {
        let started = Instant::now();
        let ticket = self
            .batch_read_index
            .then(|| self.read_tickets.fetch_add(1, Ordering::SeqCst) + 1);
        let mut lock = self.lock_catalog()?;
        let catalog_lock_micros = micros(started.elapsed());
        let Catalog { catalog, batch, .. } = &mut *lock;
        let catalog_read_index_micros = match ticket {
            Some(ticket) => {
                batch.read(ticket, &self.read_tickets, || catalog.timed_read_barrier())?
            }
            None => Some(micros(catalog.timed_read_barrier()?)),
        };
        Ok((
            lock,
            RoutingTiming {
                catalog_lock_micros,
                catalog_read_index_micros,
                ..RoutingTiming::default()
            },
        ))
    }

    pub(super) fn handle(&self, request: Request) -> Result<Reply, Error> {
        let started = Instant::now();
        let (name, operation) = match request {
            Request::Create {
                request_id,
                table,
                definition,
            } => {
                let mut catalog = self.lock_catalog()?;
                return catalog
                    .create(request_id, &table, &definition)
                    .map(Reply::Table);
            }
            Request::Describe { table } => {
                let (catalog, _) = self.lock_for_read()?;
                return catalog.table(&table).map(Reply::Table);
            }
            Request::Split {
                request_id,
                table,
                key,
            } => {
                let mut catalog = self.lock_catalog()?;
                let reply = catalog.start_split(request_id, &table, key);
                let _ = self.split_wake.try_send(());
                return reply;
            }
            Request::Range {
                table,
                start,
                end,
                limit,
            } => {
                return self.range(&table, start, end, limit);
            }
            Request::Get { table, key } => (
                table,
                Operation::Get {
                    key,
                    profiled: false,
                },
            ),
            Request::ProfiledGet { table, key } => (
                table,
                Operation::Get {
                    key,
                    profiled: true,
                },
            ),
            Request::Transact {
                request_id,
                table,
                mutations,
            } => (
                table,
                Operation::Transact {
                    request_id,
                    mutations,
                    profiled: false,
                },
            ),
            Request::ProfiledTransact {
                request_id,
                table,
                mutations,
            } => (
                table,
                Operation::Transact {
                    request_id,
                    mutations,
                    profiled: true,
                },
            ),
            Request::Snapshot { table, key } => (
                table,
                Operation::Raw {
                    key,
                    request: kv::Request::Snapshot,
                },
            ),
            Request::Compact { table, key } => (
                table,
                Operation::Raw {
                    key,
                    request: kv::Request::Compact,
                },
            ),
            Request::StorageStats { table, key } => (table, Operation::Stats { key }),
        };
        let (mut catalog, mut timing) = self.lock_for_read()?;
        let table = catalog.table(&name)?;
        let pending = catalog.pending()?;
        let (key, operation) = match operation {
            Operation::Get { key, profiled } => (key, worker::Operation::Get { key, profiled }),
            Operation::Stats { key } => (key, worker::Operation::Stats),
            Operation::Raw { key, request } => (key, worker::Operation::Raw(request)),
            Operation::Transact {
                request_id,
                mutations,
                profiled,
            } => {
                let (key, txn, spans_shards) = transaction(request_id, &table, mutations)?;
                timing.catalog_micros = micros(started.elapsed());
                if let Some(result) = catalog.distributed_retry(table.id, request_id, &txn)? {
                    return distributed::reply(result, profiled, timing, super::Maintenance::Idle);
                }
                if spans_shards && self.cross_shard_writes {
                    if table.partition_version > 1 {
                        // A retry can span children after a previously local
                        // write. Children inherit that write's dedup record.
                        let target = Target::named(&name, &table, table.partition(key));
                        let request = worker::Operation::Transact {
                            request_id,
                            txn: txn.clone(),
                            profiled,
                            retry_only: true,
                        };
                        let response = self.route(&target, pending.as_ref(), request, timing)?;
                        match response.recv().map_err(|_| UNAVAILABLE)? {
                            Err(Error::CrossShardTransaction) => (),
                            result => return result,
                        }
                    }
                    return self.distributed_write(
                        &mut catalog,
                        &name,
                        &table,
                        txn,
                        distributed::Write {
                            request_id,
                            profiled,
                            timing,
                        },
                    );
                }
                if spans_shards && table.partition_version == 1 {
                    return Err(Error::CrossShardTransaction);
                }
                (
                    key,
                    worker::Operation::Transact {
                        request_id,
                        txn,
                        profiled,
                        retry_only: spans_shards,
                    },
                )
            }
        };
        // Catalog mutation and enqueue share the lock. Once an intent is
        // committed, the split job follows every previously admitted command.
        let target = Target::named(&name, &table, table.partition(key));
        timing.catalog_micros = micros(started.elapsed());
        let reply = self.route(&target, pending.as_ref(), operation, timing)?;
        drop(catalog);
        reply.recv().map_err(|_| UNAVAILABLE)?
    }

    fn route(
        &self,
        target: &Target,
        pending: Option<&split::Intent>,
        operation: worker::Operation,
        timing: RoutingTiming,
    ) -> Result<worker::Response, Error> {
        if pending.is_some_and(|intent| intent.source == target.id) {
            return Err(Error::SplitInProgress);
        }
        self.shards.submit(target, operation, timing)
    }
}

enum Operation {
    Get {
        key: u64,
        profiled: bool,
    },
    Transact {
        request_id: u64,
        mutations: Vec<Mutation>,
        profiled: bool,
    },
    Raw {
        key: u64,
        request: kv::Request,
    },
    Stats {
        key: u64,
    },
}

impl Catalog {
    fn table(&self, name: &str) -> Result<Table, Error> {
        let entry = self
            .catalog
            .get_current(&table_key(name)?)?
            .ok_or(Error::TableNotFound)?;
        let CatalogEntry::V1(table) = decode(&entry.value)?;
        Ok(table)
    }

    fn create(&mut self, id: u64, name: &str, definition: &TableDef) -> Result<Table, Error> {
        definition.validate()?;
        self.catalog.read_barrier()?;
        let key = table_key(name)?;
        let mut request_key = vec![b'i'];
        request_key.extend_from_slice(&id.to_be_bytes());
        let previous = self.catalog.get_current(&request_key)?;
        if let Some(previous) = previous {
            if previous.value == name.as_bytes() {
                let table = self.table(name)?;
                let initial = if table.partition_version == 1 {
                    table.clone()
                } else {
                    let entry = self
                        .catalog
                        .get_current(&split::initial_key(table.id))?
                        .ok_or(Error::CorruptMetadata)?;
                    decode(&entry.value)?
                };
                if initial == Table::from_definition(table.id, definition) {
                    return Ok(table);
                }
            }
            return Err(kv::Error::RequestConflict.into());
        }
        if self.catalog.get_current(&key)?.is_some() {
            return Err(Error::TableExists);
        }
        let next = self.catalog.get_current(NEXT)?;
        let start = next
            .as_ref()
            .map_or(Ok(CATALOG + 1), |entry| decode(&entry.value))?;
        let after = start
            .checked_add(definition.splits.len() as u64 + 1)
            .ok_or(kv::Error::Exhausted)?;
        let table = Table::from_definition(start, definition);
        let txn = kv::Txn {
            compares: vec![
                compare(key.clone(), 0),
                compare(request_key.clone(), 0),
                compare(NEXT.to_vec(), next.map_or(0, |entry| entry.mod_revision)),
            ],
            success: vec![
                store(key, encode(&CatalogEntry::V1(table.clone()))?),
                store(request_key, name.as_bytes().to_vec()),
                store(NEXT.to_vec(), encode(&after)?),
            ],
            failure: vec![],
        };
        self.batch.invalidate();
        if !write(self.catalog.internal_txn(txn))?.succeeded {
            return Err(Error::CorruptMetadata);
        }
        Ok(table)
    }
}

#[cfg(test)]
mod read_batch_tests {
    use super::*;

    #[test]
    fn shares_only_a_successful_barrier_started_after_admission() {
        let issued = AtomicU64::new(2);
        let mut batch = ReadBatch::default();
        let elapsed = Duration::from_micros(42);
        assert_eq!(
            batch.read(1, &issued, || {
                issued.fetch_add(1, Ordering::SeqCst);
                Ok(elapsed)
            }),
            Ok(Some(42))
        );
        assert_eq!(batch.read(2, &issued, || unreachable!()), Ok(None));
        assert_eq!(
            batch.read(3, &issued, || Err(kv::Error::Unavailable)),
            Err(kv::Error::Unavailable)
        );
        assert_eq!(batch.read(3, &issued, || Ok(elapsed)), Ok(Some(42)));
    }

    #[test]
    fn queued_routes_refresh_after_split_intent_and_publication() {
        let issued = AtomicU64::new(3);
        let mut batch = ReadBatch::default();
        let mut map_version = 1;
        let mut frozen = false;
        let mut observed = (0, false);
        for (ticket, expected) in [(1, (1, false)), (2, (1, true)), (3, (2, false))] {
            batch
                .read(ticket, &issued, || {
                    observed = (map_version, frozen);
                    Ok(Duration::ZERO)
                })
                .unwrap();
            assert_eq!(observed, expected);
            // The intent and the map publication each invalidate the batch.
            batch.invalidate();
            if ticket == 1 {
                frozen = true;
            } else {
                map_version = 2;
                frozen = false;
            }
        }
    }
}

fn transaction(
    id: u64,
    table: &Table,
    mutations: Vec<Mutation>,
) -> Result<(u64, kv::Txn, bool), Error> {
    if id == 0 || !(1..=MAX_MUTATIONS).contains(&mutations.len()) {
        return Err(Error::InvalidInput);
    }
    let mut keys = BTreeSet::new();
    let mut txn = kv::Txn::default();
    for mutation in mutations {
        let key = match &mutation {
            Mutation::Insert(row) | Mutation::Upsert(row) => table.key(row)?,
            Mutation::Delete(key) => *key,
        };
        if !keys.insert(key) {
            return Err(Error::DuplicateKey);
        }
        let key = row_key(key);
        if matches!(&mutation, Mutation::Insert(_)) {
            txn.compares.push(compare(key.clone(), 0));
        }
        txn.success.push(match mutation {
            Mutation::Insert(values) | Mutation::Upsert(values) => {
                let value = encode(&StoredRow::V1 {
                    schema_version: table.schema_version,
                    values,
                })?;
                if value.len() > MAX_ROW {
                    return Err(Error::InvalidInput);
                }
                store(key, value)
            }
            Mutation::Delete(_) => kv::Mutation::Delete { key },
        });
    }
    let first = *keys.first().ok_or(Error::InvalidInput)?;
    let last = *keys.last().ok_or(Error::InvalidInput)?;
    Ok((first, txn, table.partition(first) != table.partition(last)))
}

impl Service {
    fn range(
        &self,
        name: &str,
        start: u64,
        end: Option<u64>,
        limit: usize,
    ) -> Result<Reply, Error> {
        if !(1..=MAX_PAGE).contains(&limit) || end.is_some_and(|end| end < start) {
            return Err(Error::InvalidInput);
        }
        let (mut catalog, _) = self.lock_for_read()?;
        let table = catalog.table(name)?;
        let mut rows = Vec::new();
        if end == Some(start) {
            return Ok(Reply::Range { rows, next: None });
        }
        let mut more = false;
        for index in table.partition(start)..table.partitions.len() {
            let shard_start = table.partitions[index].start.max(start);
            let next = table.partitions.get(index + 1).map(|p| p.start);
            if end.is_some_and(|end| end <= shard_start) {
                break;
            }
            let stop = match (end, next) {
                (Some(end), Some(next)) => Some(end.min(next)),
                (end, next) => end.or(next),
            };
            let remaining = limit - rows.len();
            let target = Target::named(name, &table, index);
            let reply = self.route(
                &target,
                catalog.pending()?.as_ref(),
                worker::Operation::Raw(kv::Request::Scan {
                    start: row_key(shard_start),
                    exclusive: false,
                    end: Some(stop.map_or_else(|| ROW_END.to_vec(), row_key)),
                    limit: remaining.max(1),
                }),
                RoutingTiming::default(),
            )?;
            // Keep the catalog locked across the whole page when atomic
            // cross-shard statements are enabled. Otherwise a page could
            // combine reads from either side of their publication.
            let mut held = Some(catalog);
            if !self.cross_shard_writes {
                drop(held.take());
            }
            let Reply::Range {
                rows: page,
                next: continuation,
            } = reply.recv().map_err(|_| UNAVAILABLE)??
            else {
                return Err(Error::CorruptMetadata);
            };
            if remaining == 0 && !page.is_empty() {
                more = true;
                break;
            }
            rows.extend(page);
            if continuation.is_some() {
                more = true;
                break;
            }
            if next.is_none_or(|start| end.is_some_and(|end| end <= start)) {
                break;
            }
            catalog = match held {
                Some(guard) => guard,
                None => self.lock_for_read()?.0,
            };
            if catalog.table(name)?.partition_version != table.partition_version {
                return Err(Error::SplitInProgress);
            }
        }
        let next = if more {
            rows.last()
                .map(|row| table.key(row))
                .transpose()?
                .and_then(|key| key.checked_add(1))
        } else {
            None
        };
        Ok(Reply::Range { rows, next })
    }
}

#[derive(Clone)]
struct Target {
    name: String,
    id: u64,
    start: u64,
    end: Option<u64>,
    table: Table,
}

impl Target {
    fn new(table: &Table, index: usize) -> Self {
        Self::named("", table, index)
    }

    fn named(name: &str, table: &Table, index: usize) -> Self {
        let partition = &table.partitions[index];
        Self {
            name: name.to_owned(),
            id: partition.tablet,
            start: partition.start,
            end: table.partitions.get(index + 1).map(|p| p.start),
            table: table.clone(),
        }
    }

    fn schema(&self) -> ShardSchema {
        ShardSchema::V2 {
            table: self.table.id,
            schema_version: self.table.schema_version,
            start: self.start,
            end: self.end,
        }
    }

    fn matches(&self, stored: ShardSchema) -> bool {
        match stored {
            ShardSchema::V1 { table, partition } if partition < table.partitions.len() => {
                let original = Target::new(&table, partition);
                original.id == self.id
                    && original.schema() == self.schema()
                    && table.columns == self.table.columns
                    && table.primary_key == self.table.primary_key
            }
            other => self.schema() == other,
        }
    }
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().min(u64::MAX as u128) as u64
}

fn table_key(name: &str) -> Result<Vec<u8>, Error> {
    if !identifier(name) {
        return Err(Error::InvalidInput);
    }
    Ok(format!("t/{name}").into_bytes())
}

fn row_key(key: u64) -> Vec<u8> {
    let mut bytes = vec![ROW_PREFIX];
    bytes.extend_from_slice(&key.to_be_bytes());
    bytes
}

fn decode_row(table: &Table, entry: &kv::Entry) -> Result<Row, Error> {
    let StoredRow::V1 {
        schema_version,
        values,
    } = decode(&entry.value)?;
    let key = table.key(&values).map_err(|_| Error::CorruptMetadata)?;
    if schema_version != table.schema_version || entry.key != row_key(key) {
        return Err(Error::CorruptMetadata);
    }
    Ok(values)
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, Error> {
    postcard::to_allocvec(value).map_err(|_| Error::InvalidInput)
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    match postcard::take_from_bytes(bytes) {
        Ok((value, [])) => Ok(value),
        _ => Err(Error::CorruptMetadata),
    }
}

fn compare(key: Vec<u8>, mod_revision: u64) -> kv::Compare {
    kv::Compare { key, mod_revision }
}

fn store(key: Vec<u8>, value: Vec<u8>) -> kv::Mutation {
    kv::Mutation::Put { key, value }
}

fn read(response: kv::local::ResponseBody) -> Result<(u64, Option<kv::Entry>), Error> {
    match response? {
        kv::Reply::Get { revision, entry } => Ok((revision, entry)),
        _ => Err(Error::CorruptMetadata),
    }
}

fn write(response: kv::local::ResponseBody) -> Result<kv::TxnResult, Error> {
    match response? {
        kv::Reply::Txn(result) => Ok(result),
        _ => Err(Error::CorruptMetadata),
    }
}

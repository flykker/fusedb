use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{
    Error, MAX_MUTATIONS, MAX_PAGE, Mutation, Reply, Request, Row, StorageStats, Table, TableDef,
    identifier,
};
use crate::blobstorage::local as rpc;
use crate::kv::{
    self,
    local::{BlockCache, SstOptions, SstTablet, Tablet, bind_locked, wait_for_client},
};

const CATALOG: u64 = 1 << 63;
const NEXT: &[u8] = b"next";
const SHARD_SCHEMA: &[u8] = b"schema";
const ROW_PREFIX: u8 = b'r';
const ROW_END: &[u8] = b"s";
const MAX_ROW: usize = 64 * 1024;
const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const MAINTENANCE_INTERVAL: Duration = Duration::from_millis(250);
const FLUSH_POLL: Duration = Duration::from_millis(20);

#[derive(Serialize, Deserialize)]
enum CatalogEntry {
    V1(Table),
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
enum ShardSchema {
    V1 { table: Table, partition: usize },
}

#[derive(Serialize, Deserialize)]
enum StoredRow {
    V1 { schema_version: u64, values: Row },
}

pub fn call(root: impl AsRef<Path>, request: &Request) -> io::Result<Result<Reply, Error>> {
    rpc::exchange(&socket(root.as_ref()), request, RPC_TIMEOUT)
}

/// Run the local catalog and row-table owners. The upper half of the tablet ID
/// space is reserved for this service in the cluster directory.
pub fn serve(root: impl AsRef<Path>, snapshot_entries: u64) -> io::Result<()> {
    serve_with_options(
        root,
        ServeOptions {
            snapshot_entries,
            ..ServeOptions::default()
        },
    )
}

#[derive(Clone, Copy)]
pub struct ServeOptions {
    pub snapshot_entries: u64,
    pub cache_bytes: usize,
    pub compaction_bytes_per_sec: u64,
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            snapshot_entries: kv::local::DEFAULT_SNAPSHOT_ENTRIES,
            cache_bytes: 4 * 1024 * 1024,
            compaction_bytes_per_sec: 16 * 1024 * 1024,
        }
    }
}

pub fn serve_with_options(root: impl AsRef<Path>, options: ServeOptions) -> io::Result<()> {
    let snapshot_entries = options.snapshot_entries;
    let root = rpc::private_root(root.as_ref())?;
    let (_lock, listener) = bind_locked(&socket(&root))?;
    let mut service = Service {
        root: &root,
        catalog: Tablet::open(&root, CATALOG)
            .map_err(|err| io::Error::other(format!("opening row-table catalog: {err:?}")))?,
        shards: BTreeMap::new(),
        cache: Rc::new(RefCell::new(BlockCache::new(options.cache_bytes))),
        sst_options: SstOptions {
            automatic: snapshot_entries != 0,
            io_bytes_per_sec: options.compaction_bytes_per_sec,
        },
    };
    let mut maintenance = Instant::now();
    loop {
        match listener.accept() {
            Ok((mut stream, _)) => {
                let _ = rpc::set_timeouts(&stream, RPC_TIMEOUT).and_then(|()| {
                    let request = rpc::receive(&mut stream)?;
                    rpc::send(&mut stream, &service.handle(request))
                });
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => (),
            Err(error) => return Err(error),
        }
        let due = snapshot_entries != 0 && service.maintenance_due(snapshot_entries);
        if due && Instant::now() >= maintenance {
            service.maintain(snapshot_entries);
            maintenance = Instant::now()
                + if service.flush_running() {
                    FLUSH_POLL
                } else {
                    MAINTENANCE_INTERVAL
                };
        } else {
            wait_for_client(&listener, due.then_some(maintenance))?;
        }
    }
}

fn socket(root: &Path) -> PathBuf {
    root.join("ds.sock")
}

struct Service<'a> {
    root: &'a Path,
    catalog: Tablet<'a>,
    shards: BTreeMap<u64, (ShardSchema, SstTablet<'a>)>,
    cache: Rc<RefCell<BlockCache>>,
    sst_options: SstOptions,
}

impl<'a> Service<'a> {
    fn handle(&mut self, request: Request) -> Result<Reply, Error> {
        match request {
            Request::Create {
                request_id,
                table,
                definition,
            } => self
                .create(request_id, &table, &definition)
                .map(Reply::Table),
            Request::Describe { table } => self.table(&table).map(Reply::Table),
            Request::Get { table, key } => {
                let table = self.table(&table)?;
                let (_, entry) = read(
                    self.shard(&table, table.partition(key))?
                        .handle(kv::Request::Get { key: row_key(key) }),
                )?;
                let row = entry.map(|entry| decode_row(&table, &entry)).transpose()?;
                Ok(Reply::Row(row))
            }
            Request::ProfiledGet { table, key } => {
                let table = self.table(&table)?;
                let shard = self.shard(&table, table.partition(key))?;
                let maintenance = shard.maintenance_kind();
                let (entry, path) = shard.profiled_get(&row_key(key))?;
                let row = entry.map(|entry| decode_row(&table, &entry)).transpose()?;
                Ok(Reply::ProfiledRow {
                    row,
                    path,
                    maintenance,
                })
            }
            Request::Range {
                table,
                start,
                end,
                limit,
            } => {
                let table = self.table(&table)?;
                self.range(&table, start, end, limit)
            }
            Request::Transact {
                request_id,
                table,
                mutations,
            } => {
                let table = self.table(&table)?;
                self.transact(request_id, &table, mutations, false)
            }
            Request::ProfiledTransact {
                request_id,
                table,
                mutations,
            } => {
                let table = self.table(&table)?;
                self.transact(request_id, &table, mutations, true)
            }
            Request::Snapshot { table, key } => {
                let table = self.table(&table)?;
                match self
                    .shard(&table, table.partition(key))?
                    .handle(kv::Request::Snapshot)?
                {
                    kv::Reply::Snapshot { key, .. } => Ok(Reply::Snapshot { key }),
                    _ => Err(Error::CorruptMetadata),
                }
            }
            Request::Compact { table, key } => {
                let table = self.table(&table)?;
                match self
                    .shard(&table, table.partition(key))?
                    .handle(kv::Request::Compact)?
                {
                    kv::Reply::Compacted { before } => Ok(Reply::Compacted { before }),
                    _ => Err(Error::CorruptMetadata),
                }
            }
            Request::StorageStats { table, key } => {
                let table = self.table(&table)?;
                let shard = self.shard(&table, table.partition(key))?;
                let (checkpoint_through, runs, row_blocks, memtable_bytes, flushing) =
                    shard.stats();
                let maintenance = shard.maintenance_kind();
                Ok(Reply::StorageStats(StorageStats {
                    checkpoint_through,
                    runs,
                    row_blocks,
                    memtable_bytes,
                    flushing,
                    maintenance,
                    cache_bytes: self.cache.borrow().bytes(),
                }))
            }
        }
    }

    fn maintenance_due(&self, entries: u64) -> bool {
        self.catalog.maintenance_due(entries)
            || self
                .shards
                .values()
                .any(|(_, shard)| shard.busy() || shard.due(entries))
    }

    fn flush_running(&self) -> bool {
        self.shards.values().any(|(_, shard)| shard.busy())
    }

    fn maintain(&mut self, entries: u64) {
        if self.catalog.maintenance_due(entries) {
            let _ = self.catalog.maintain(entries);
        }
        let busy = self.flush_running();
        if let Some((_, shard)) = self.shards.values_mut().find(|(_, shard)| {
            if busy {
                shard.busy()
            } else {
                shard.due(entries)
            }
        }) && let Err(error) = shard.maintenance()
            && !matches!(error, kv::Error::Unavailable | kv::Error::OutcomeUnknown)
        {
            eprintln!("DataShard SST maintenance: {error:?}");
        }
    }

    fn table(&mut self, name: &str) -> Result<Table, Error> {
        let (_, entry) = read(self.catalog.handle(kv::Request::Get {
            key: table_key(name)?,
        }))?;
        let CatalogEntry::V1(table) = decode(&entry.ok_or(Error::TableNotFound)?.value)?;
        Ok(table)
    }

    fn create(&mut self, id: u64, name: &str, definition: &TableDef) -> Result<Table, Error> {
        definition.validate()?;
        let key = table_key(name)?;
        let mut request_key = vec![b'i'];
        request_key.extend_from_slice(&id.to_be_bytes());
        let (_, previous) = read(self.catalog.handle(kv::Request::Get {
            key: request_key.clone(),
        }))?;
        if let Some(previous) = previous {
            if previous.value == name.as_bytes() {
                let table = self.table(name)?;
                if table == Table::from_definition(table.id, definition) {
                    return Ok(table);
                }
            }
            return Err(kv::Error::RequestConflict.into());
        }
        if read(self.catalog.handle(kv::Request::Get { key: key.clone() }))?
            .1
            .is_some()
        {
            return Err(Error::TableExists);
        }
        let (_, next) = read(self.catalog.handle(kv::Request::Get { key: NEXT.to_vec() }))?;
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
        if !write(self.catalog.handle(kv::Request::Txn {
            request_id: id,
            txn,
        }))?
        .succeeded
        {
            return Err(Error::CorruptMetadata);
        }
        Ok(table)
    }

    fn shard(&mut self, table: &Table, partition: usize) -> Result<&mut SstTablet<'a>, Error> {
        let id = table.partitions[partition].tablet;
        let expected = ShardSchema::V1 {
            table: table.clone(),
            partition,
        };
        let (schema, tablet) = match self.shards.entry(id) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let mut tablet =
                    SstTablet::open(self.root, id, Rc::clone(&self.cache), self.sst_options)?;
                let (revision, stored) = read(tablet.handle(kv::Request::Get {
                    key: SHARD_SCHEMA.to_vec(),
                }))?;
                let schema = match stored {
                    Some(stored) => decode(&stored.value)?,
                    None if revision == 0 => {
                        let txn = kv::Txn {
                            compares: vec![compare(SHARD_SCHEMA.to_vec(), 0)],
                            success: vec![store(SHARD_SCHEMA.to_vec(), encode(&expected)?)],
                            failure: vec![],
                        };
                        if !write(tablet.handle(kv::Request::Txn { request_id: 0, txn }))?.succeeded
                        {
                            return Err(Error::CorruptMetadata);
                        }
                        ShardSchema::V1 {
                            table: table.clone(),
                            partition,
                        }
                    }
                    None => return Err(Error::CorruptMetadata),
                };
                entry.insert((schema, tablet))
            }
        };
        if schema != &expected {
            return Err(Error::CorruptMetadata);
        }
        Ok(tablet)
    }

    fn transact(
        &mut self,
        id: u64,
        table: &Table,
        mutations: Vec<Mutation>,
        profiled: bool,
    ) -> Result<Reply, Error> {
        if id == 0 || !(1..=MAX_MUTATIONS).contains(&mutations.len()) {
            return Err(Error::InvalidInput);
        }
        let mut keys = BTreeSet::new();
        let mut partition = None;
        let mut txn = kv::Txn::default();
        for mutation in mutations {
            let key = match &mutation {
                Mutation::Insert(row) | Mutation::Upsert(row) => table.key(row)?,
                Mutation::Delete(key) => *key,
            };
            let owner = table.partition(key);
            if partition
                .replace(owner)
                .is_some_and(|previous| previous != owner)
            {
                return Err(Error::CrossShardTransaction);
            }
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
        let tablet = self.shard(table, partition.ok_or(Error::InvalidInput)?)?;
        let maintenance = tablet.maintenance_kind();
        let result = write(tablet.handle(kv::Request::Txn {
            request_id: id,
            txn,
        }))?;
        if !result.succeeded {
            return Err(Error::DuplicateKey);
        }
        Ok(if profiled {
            Reply::ProfiledTransaction {
                result,
                maintenance,
            }
        } else {
            Reply::Transaction(result)
        })
    }

    fn range(
        &mut self,
        table: &Table,
        start: u64,
        end: Option<u64>,
        limit: usize,
    ) -> Result<Reply, Error> {
        if !(1..=MAX_PAGE).contains(&limit) || end.is_some_and(|end| end < start) {
            return Err(Error::InvalidInput);
        }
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
            let reply = self.shard(table, index)?.handle(kv::Request::Scan {
                start: row_key(shard_start),
                exclusive: false,
                end: Some(stop.map_or_else(|| ROW_END.to_vec(), row_key)),
                limit: remaining.max(1),
            })?;
            let kv::Reply::Range { entries, next, .. } = reply else {
                return Err(Error::CorruptMetadata);
            };
            if remaining == 0 && !entries.is_empty() {
                more = true;
                break;
            }
            for entry in entries {
                rows.push(decode_row(table, &entry)?);
            }
            if next.is_some() {
                more = true;
                break;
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

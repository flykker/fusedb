//! Typed row tables backed by fenced, replicated tablets.

mod local;
pub mod pg;

use serde::{Deserialize, Serialize};

pub(crate) use local::{CATALOG, serve_on};
pub use local::{ServeOptions, call};

pub const MAX_PAGE: usize = crate::kv::MAX_RANGE;
const MAX_COLUMNS: usize = 32;
const MAX_MUTATIONS: usize = 32;
const MAX_ROW: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Type {
    Uint64,
    Int64,
    Text,
    Bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDef {
    pub name: String,
    pub ty: Type,
    pub nullable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub id: u32,
    pub definition: ColumnDef,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableDef {
    pub columns: Vec<ColumnDef>,
    pub primary_key: String,
    /// Each split is the inclusive start of the following shard.
    pub splits: Vec<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Table {
    pub id: u64,
    pub schema_version: u64,
    pub partition_version: u64,
    pub columns: Vec<Column>,
    pub primary_key: u32,
    pub partitions: Vec<Partition>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Partition {
    pub start: u64,
    pub tablet: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Value {
    Null,
    Uint64(u64),
    Int64(i64),
    Text(String),
    Bool(bool),
}

/// Values are in schema column order. The primary key is one of the values.
pub type Row = Vec<Value>;

#[derive(Debug, Serialize, Deserialize)]
pub enum Mutation {
    Insert(Row),
    Upsert(Row),
    Delete(u64),
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Request {
    Create {
        request_id: u64,
        table: String,
        definition: TableDef,
    },
    Describe {
        table: String,
    },
    Get {
        table: String,
        key: u64,
    },
    /// Ascending half-open range. `None` is unbounded.
    Range {
        table: String,
        start: u64,
        end: Option<u64>,
        limit: usize,
    },
    Transact {
        request_id: u64,
        table: String,
        mutations: Vec<Mutation>,
    },
    Snapshot {
        table: String,
        key: u64,
    },
    Compact {
        table: String,
        key: u64,
    },
    StorageStats {
        table: String,
        key: u64,
    },
    ProfiledGet {
        table: String,
        key: u64,
    },
    ProfiledTransact {
        request_id: u64,
        table: String,
        mutations: Vec<Mutation>,
    },
    /// Start or check a durable split. `key` is the inclusive start of the right child.
    Split {
        request_id: u64,
        table: String,
        key: u64,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    Table(Table),
    Row(Option<Row>),
    Range {
        rows: Vec<Row>,
        next: Option<u64>,
    },
    Transaction(crate::kv::TxnResult),
    Snapshot {
        key: u64,
    },
    Compacted {
        before: u64,
    },
    StorageStats(StorageStats),
    ProfiledRow {
        row: Option<Row>,
        path: ReadPath,
        maintenance: Maintenance,
        timing: RoutingTiming,
    },
    ProfiledTransaction {
        result: crate::kv::TxnResult,
        maintenance: Maintenance,
        timing: RoutingTiming,
    },
    SplitPending {
        source: u64,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingTiming {
    pub catalog_micros: u64,
    pub shard_queue_micros: u64,
    pub catalog_lock_micros: u64,
    /// TabletRecovery RPC time, including Raft ReadIndex and transport.
    pub catalog_read_index_micros: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ReadPath {
    Memtable,
    Cache,
    Storage,
    Index,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Maintenance {
    Idle,
    Flush,
    Merge,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageStats {
    pub checkpoint_through: u64,
    pub runs: usize,
    pub row_blocks: usize,
    /// Estimated bytes of row keys, values and tombstones in memory tables.
    pub memtable_bytes: usize,
    pub flushing: bool,
    /// Estimated heap bytes in the process-wide cache.
    pub cache_bytes: usize,
    pub maintenance: Maintenance,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Error {
    InvalidInput,
    TableExists,
    TableNotFound,
    DuplicateKey,
    CrossShardTransaction,
    CorruptMetadata,
    Storage(crate::kv::Error),
    SplitInProgress,
}

impl From<crate::kv::Error> for Error {
    fn from(error: crate::kv::Error) -> Self {
        Self::Storage(error)
    }
}

impl TableDef {
    fn validate(&self) -> Result<(), Error> {
        let mut names = std::collections::BTreeSet::new();
        if self.columns.is_empty()
            || self.columns.len() > MAX_COLUMNS
            || self.splits.len() >= MAX_PAGE
            || self.splits.first() == Some(&0)
            || self.splits.windows(2).any(|pair| pair[0] >= pair[1])
            || self
                .columns
                .iter()
                .any(|c| !identifier(&c.name) || !names.insert(&c.name))
            || !self
                .columns
                .iter()
                .any(|c| c.name == self.primary_key && c.ty == Type::Uint64 && !c.nullable)
        {
            return Err(Error::InvalidInput);
        }
        Ok(())
    }
}

impl Table {
    fn from_definition(id: u64, definition: &TableDef) -> Self {
        let columns: Vec<_> = definition
            .columns
            .iter()
            .enumerate()
            .map(|(index, definition)| Column {
                id: index as u32 + 1,
                definition: definition.clone(),
            })
            .collect();
        let primary_key = columns
            .iter()
            .find(|c| c.definition.name == definition.primary_key)
            .expect("validated primary key")
            .id;
        let partitions = std::iter::once(0)
            .chain(definition.splits.iter().copied())
            .enumerate()
            .map(|(index, start)| Partition {
                start,
                tablet: id + index as u64,
            })
            .collect();
        Self {
            id,
            schema_version: 1,
            partition_version: 1,
            columns,
            primary_key,
            partitions,
        }
    }

    fn key(&self, row: &Row) -> Result<u64, Error> {
        if row.len() != self.columns.len()
            || self.columns.iter().zip(row).any(|(column, value)| {
                let def = &column.definition;
                !match value {
                    Value::Null => def.nullable,
                    Value::Uint64(_) => def.ty == Type::Uint64,
                    Value::Int64(_) => def.ty == Type::Int64,
                    Value::Text(text) => def.ty == Type::Text && !text.contains('\0'),
                    Value::Bool(_) => def.ty == Type::Bool,
                }
            })
        {
            return Err(Error::InvalidInput);
        }
        match row.get(self.primary_key as usize - 1) {
            Some(Value::Uint64(key)) => Ok(*key),
            _ => Err(Error::InvalidInput),
        }
    }

    fn partition(&self, key: u64) -> usize {
        self.partitions.partition_point(|p| p.start <= key) - 1
    }
}

fn identifier(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= 63
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

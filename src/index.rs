use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io;
use std::path::Path;

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

use crate::{Location, invalid_data};

pub(crate) trait SealedIndex {
    fn last_segment(&self) -> io::Result<Option<u64>>;
    fn segment_len(&self, id: u64) -> io::Result<Option<u64>>;
    fn get(&self, id: u64) -> io::Result<Option<Location>>;
    fn check_absent(&self, entries: &BTreeMap<u64, Location>) -> io::Result<()>;
    /// Store the blob locations and mark the segment indexed atomically.
    fn seal(&self, id: u64, len: u64, entries: &BTreeMap<u64, Location>) -> io::Result<()>;
}

const INDEX: &str = "blobs.redb";
const INDEX_TMP: &str = "blobs.redb.tmp";
const CACHE_BYTES: usize = 16 * 1024 * 1024;
const BLOBS: TableDefinition<u64, (u64, u64, u32, u32)> = TableDefinition::new("blobs_v1");
const SEGMENTS: TableDefinition<u64, u64> = TableDefinition::new("sealed_segment_lengths_v1");
const RETIRED: TableDefinition<u64, ()> = TableDefinition::new("retired_v1");

pub(crate) struct RedbIndex(Database);

impl RedbIndex {
    pub(crate) fn open(dir: &Path) -> io::Result<Self> {
        open_db(dir, INDEX, INDEX_TMP, |tx| {
            tx.open_table(BLOBS)?;
            tx.open_table(SEGMENTS)?;
            Ok(())
        })
        .map(Self)
    }

    pub(crate) fn last_id(&self, range: std::ops::RangeInclusive<u64>) -> io::Result<Option<u64>> {
        let tx = self.0.begin_read().map_err(index_error)?;
        let table = tx.open_table(BLOBS).map_err(index_error)?;
        let mut entries = table.range(range).map_err(index_error)?;
        Ok(entries
            .next_back()
            .transpose()
            .map_err(index_error)?
            .map(|(id, _)| id.value()))
    }

    pub(crate) fn ids(
        &self,
        range: std::ops::RangeInclusive<u64>,
        limit: usize,
    ) -> io::Result<Vec<u64>> {
        let tx = self.0.begin_read().map_err(index_error)?;
        let table = tx.open_table(BLOBS).map_err(index_error)?;
        table
            .range(range)
            .map_err(index_error)?
            .take(limit)
            .map(|row| row.map(|(id, _)| id.value()).map_err(index_error))
            .collect()
    }
}

/// Independent of the rebuildable blob index. It must survive index rebuilds.
pub(crate) struct GarbageLog(Database);

impl GarbageLog {
    pub(crate) fn open(dir: &Path) -> io::Result<Self> {
        open_db(dir, "gc.redb", "gc.redb.tmp", |tx| {
            tx.open_table(RETIRED)?;
            Ok(())
        })
        .map(Self)
    }

    pub(crate) fn retired(&self) -> io::Result<HashSet<u64>> {
        let tx = self.0.begin_read().map_err(index_error)?;
        let table = tx.open_table(RETIRED).map_err(index_error)?;
        table
            .iter()
            .map_err(index_error)?
            .map(|row| row.map(|(id, _)| id.value()).map_err(index_error))
            .collect()
    }

    pub(crate) fn retire(&self, ids: &[u64]) -> io::Result<()> {
        let tx = self.0.begin_write().map_err(index_error)?;
        {
            let mut table = tx.open_table(RETIRED).map_err(index_error)?;
            for id in ids {
                table.insert(id, ()).map_err(index_error)?;
            }
        }
        tx.commit().map_err(index_error)
    }
}

fn open_db(
    dir: &Path,
    name: &str,
    temp: &str,
    init: impl FnOnce(&redb::WriteTransaction) -> Result<(), redb::TableError>,
) -> io::Result<Database> {
    let path = dir.join(name);
    let mut builder = Database::builder();
    builder.set_cache_size(CACHE_BYTES);
    let db = match builder.open(&path) {
        Ok(db) => db,
        Err(redb::DatabaseError::Storage(redb::StorageError::Io(error)))
            if error.kind() == io::ErrorKind::NotFound =>
        {
            let staging = dir.join(temp);
            match fs::remove_file(&staging) {
                Ok(()) => (),
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(error),
            }
            // A crash during initial database creation may leave a partial
            // file. Publish it only when the tables are durable.
            let db = builder.create(&staging).map_err(index_error)?;
            let tx = db.begin_write().map_err(index_error)?;
            init(&tx).map_err(index_error)?;
            tx.commit().map_err(index_error)?;
            drop(db);
            fs::rename(staging, path)?;
            builder.open(dir.join(name)).map_err(index_error)?
        }
        Err(error) => return Err(index_error(error)),
    };
    Ok(db)
}

impl SealedIndex for RedbIndex {
    fn last_segment(&self) -> io::Result<Option<u64>> {
        let tx = self.0.begin_read().map_err(index_error)?;
        let table = tx.open_table(SEGMENTS).map_err(index_error)?;
        Ok(table.last().map_err(index_error)?.map(|(id, _)| id.value()))
    }

    fn segment_len(&self, id: u64) -> io::Result<Option<u64>> {
        let tx = self.0.begin_read().map_err(index_error)?;
        let table = tx.open_table(SEGMENTS).map_err(index_error)?;
        Ok(table.get(id).map_err(index_error)?.map(|len| len.value()))
    }

    fn get(&self, id: u64) -> io::Result<Option<Location>> {
        let tx = self.0.begin_read().map_err(index_error)?;
        let table = tx.open_table(BLOBS).map_err(index_error)?;
        Ok(table.get(id).map_err(index_error)?.map(|location| {
            let (segment, offset, len, checksum) = location.value();
            Location {
                segment,
                offset,
                len,
                checksum,
            }
        }))
    }

    fn check_absent(&self, entries: &BTreeMap<u64, Location>) -> io::Result<()> {
        if entries.is_empty() || self.last_segment()?.is_none() {
            return Ok(());
        }
        let tx = self.0.begin_read().map_err(index_error)?;
        let table = tx.open_table(BLOBS).map_err(index_error)?;
        for id in entries.keys() {
            if table.get(id).map_err(index_error)?.is_some() {
                return Err(invalid_data("duplicate blob ID"));
            }
        }
        Ok(())
    }

    fn seal(&self, id: u64, len: u64, entries: &BTreeMap<u64, Location>) -> io::Result<()> {
        let tx = self.0.begin_write().map_err(index_error)?;
        {
            let mut blobs = tx.open_table(BLOBS).map_err(index_error)?;
            for (
                &blob,
                &Location {
                    segment,
                    offset,
                    len,
                    checksum,
                },
            ) in entries
            {
                if blobs
                    .insert(blob, (segment, offset, len, checksum))
                    .map_err(index_error)?
                    .is_some()
                {
                    return Err(invalid_data("duplicate blob ID"));
                }
            }
            let mut segments = tx.open_table(SEGMENTS).map_err(index_error)?;
            if segments.insert(id, len).map_err(index_error)?.is_some() {
                return Err(invalid_data("segment is already indexed"));
            }
        }
        // redb's default Immediate durability syncs this transaction.
        tx.commit().map_err(index_error)
    }
}

fn index_error(error: impl Into<redb::Error>) -> io::Error {
    io::Error::other(format!("VDisk sealed index: {}", error.into()))
}

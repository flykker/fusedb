#![doc = include_str!("../README.md")]

pub mod blobstorage;
#[cfg(test)]
mod crash_tests;
pub mod datashard;
mod index;
pub mod kv;
mod local_rpc;
pub mod node;
mod storage;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Write};
use std::path::Path;

use index::SealedIndex;
use storage::{LocalStorage, SegmentFile, Storage};

const DEFAULT_SEGMENT_BYTES: u64 = 128 * 1024 * 1024;
const MAX_BLOB_BYTES: u32 = 128 * 1024 * 1024;
const MAGIC: &[u8; 4] = b"FDB1";
const HEADER_SIZE: usize = 24;

/// A local, single-writer store for immutable blobs on a Linux filesystem.
pub struct VDisk {
    disk: Disk<LocalStorage>,
}

struct Disk<S: Storage> {
    active_index: BTreeMap<u64, Location>,
    retired: HashSet<u64>,
    collected: HashSet<u64>,
    sealed_index: S::Index,
    active: S::File,
    active_id: u64,
    active_len: u64,
    segment_bytes: u64,
    write_failed: bool,
    storage: S,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Location {
    segment: u64,
    offset: u64,
    len: u32,
    checksum: u32,
}

impl VDisk {
    /// Open an existing directory, using 128 MiB segments for new writes.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with_segment_size(path, DEFAULT_SEGMENT_BYTES)
    }

    /// Set the maximum size of a segment created by future writes.
    /// The caller must ensure the directory entry itself is durable.
    pub fn open_with_segment_size(path: impl AsRef<Path>, segment_bytes: u64) -> io::Result<Self> {
        if segment_bytes < HEADER_SIZE as u64 {
            return Err(invalid_input("segment cannot fit a record header"));
        }
        let storage = LocalStorage::open(path.as_ref())?;
        let disk = Disk::open(storage, segment_bytes)?;
        Ok(Self { disk })
    }

    /// ID of the current append segment. A successful `put` that rotates the
    /// segment advances this ID.
    pub fn active_segment_id(&self) -> u64 {
        self.disk.active_id
    }

    /// Sync a new blob before returning success. An identical retry succeeds;
    /// reusing an ID for different bytes fails with `AlreadyExists`.
    /// After an append I/O error, the outcome is unknown. Close and reopen
    /// before retrying.
    pub fn put(&mut self, id: u64, bytes: &[u8]) -> io::Result<()> {
        self.disk.put(id, bytes)
    }

    /// Append a batch and sync once per segment touched. An identical retry
    /// succeeds; conflicting IDs and invalid sizes are rejected before writing.
    /// An I/O error can leave a durable prefix: reopen before retrying. A batch
    /// is a durability optimization, not a transaction.
    pub fn put_batch(&mut self, blobs: &[(u64, &[u8])]) -> io::Result<()> {
        self.disk.put_batch(blobs)
    }

    pub(crate) fn put_replicas(
        &mut self,
        blobs: &[(u64, &[u8])],
        synced: impl FnMut(std::time::Instant),
    ) -> Vec<bool> {
        self.disk.put_replicas(blobs, synced)
    }

    /// Read a blob and verify its checksum; return `None` for an unknown ID.
    /// After an append I/O error, a miss returns an error until reopen.
    pub fn get(&self, id: u64) -> io::Result<Option<Vec<u8>>> {
        self.disk.get(id)
    }

    /// Retire IDs named by committed BlobStorage metadata. The durable record
    /// of retirement precedes any modification of segment files.
    pub(crate) fn collect(&mut self, ids: &[u64]) -> io::Result<()> {
        self.disk.collect(ids)
    }

    pub(crate) fn last_id(&self, range: std::ops::RangeInclusive<u64>) -> io::Result<Option<u64>> {
        let active = self
            .disk
            .active_index
            .range(range.clone())
            .next_back()
            .map(|(&id, _)| id);
        Ok(active.max(self.disk.sealed_index.last_id(range)?))
    }

    /// Return a cursor even if all IDs in this page already have tombstones.
    pub(crate) fn inventory_page(
        &self,
        range: std::ops::RangeInclusive<u64>,
        limit: usize,
    ) -> io::Result<(Vec<u64>, Option<u64>)> {
        let mut ids = self.disk.sealed_index.ids(range.clone(), limit)?;
        ids.extend(
            self.disk
                .active_index
                .range(range)
                .take(limit)
                .map(|(&id, _)| id),
        );
        ids.sort_unstable();
        ids.truncate(limit);
        let last = ids.last().copied();
        ids.retain(|id| !self.disk.retired.contains(id));
        Ok((ids, last))
    }
}

impl<S: Storage> Disk<S> {
    fn open(storage: S, segment_bytes: u64) -> io::Result<Self> {
        let registered = storage.last_registered_segment()?;
        let mut segments = storage.segment_ids()?;
        if let Some(registered) = registered {
            match segments.last().copied() {
                Some(last) if last == registered => (),
                Some(last) if registered.checked_add(1) == Some(last) => {
                    // Rotation creates an empty file before publishing it.
                    if storage.open_segment(last, false)?.len()? != 0 {
                        return Err(invalid_data("unregistered segment is not empty"));
                    }
                }
                _ => return Err(invalid_data("segment files do not match the inventory")),
            }
        }
        if segments.is_empty() {
            create_segment(&storage, 0)?;
            segments.push(0);
        }

        let active_id = *segments.last().unwrap();
        let retired = storage.retired()?;
        let sealed_index = storage.open_index()?;
        let indexed_through = sealed_index.last_segment()?;
        if indexed_through.is_some_and(|id| id >= active_id) {
            return Err(invalid_data(
                "sealed index includes a missing or active segment",
            ));
        }
        if active_id > 0 && indexed_through != Some(active_id - 1) {
            // An interrupted rotation may have left a successor whose name is
            // visible but not yet durable. Persist it before indexing its predecessor.
            storage.sync_directory()?;
        }
        let mut active_index = BTreeMap::new();
        for &id in &segments[..segments.len() - 1] {
            let mut file = storage.open_segment(id, false)?;
            if indexed_through.is_some_and(|last| id <= last) {
                if sealed_index.segment_len(id)? != Some(file.len()?) {
                    return Err(invalid_data("sealed segment length does not match index"));
                }
            } else {
                let len = scan_segment(&mut file, id, false, &mut active_index, &retired)?;
                sealed_index.seal(id, len, &active_index)?;
                active_index.clear();
            }
        }
        let mut active = storage.open_segment(active_id, true)?;
        let active_len = scan_segment(&mut active, active_id, true, &mut active_index, &retired)?;
        sealed_index.check_absent(&active_index)?;
        // A previous process may have died before syncing a complete record.
        // Make the recovered records durable before accepting a retry as success.
        active.sync_data()?;
        if registered != Some(active_id) {
            // A previously interrupted rotation may have created an entry
            // without making it durable yet.
            storage.sync_directory()?;
            storage.register_segment(active_id)?;
        }
        // Also sync if a previous process renamed the inventory but did not
        // finish syncing the directory before it exited.
        storage.sync_directory()?;

        Ok(Self {
            active_index,
            retired,
            collected: HashSet::new(),
            sealed_index,
            active,
            active_id,
            active_len,
            segment_bytes,
            write_failed: false,
            storage,
        })
    }

    fn put(&mut self, id: u64, bytes: &[u8]) -> io::Result<()> {
        self.put_measured(id, bytes, |_| {})
    }

    fn put_measured(
        &mut self,
        id: u64,
        bytes: &[u8],
        synced: impl FnOnce(std::time::Instant),
    ) -> io::Result<()> {
        if self.write_failed {
            return Err(unknown_append());
        }
        if self.check_existing(id, bytes)? {
            return Ok(());
        }
        let record_len = self.record_len(bytes)?;
        let result = (|| {
            if self.active_len > self.segment_bytes - record_len {
                self.rotate()?;
            }
            let location = self.append_blob(id, record_len, bytes)?;
            let started = std::time::Instant::now();
            let sync = self.active.sync_data();
            synced(started);
            sync?;
            self.active_index.insert(id, location);
            Ok(())
        })();
        self.write_failed = result.is_err();
        result
    }

    fn put_batch(&mut self, blobs: &[(u64, &[u8])]) -> io::Result<()> {
        if blobs.len() == 1 {
            return self.put(blobs[0].0, blobs[0].1);
        }
        if self.write_failed {
            return Err(unknown_append());
        }
        let mut seen = HashMap::new();
        let mut appends = Vec::new();
        for &(id, bytes) in blobs {
            if let Some(previous) = seen.insert(id, bytes) {
                if previous != bytes {
                    return Err(id_in_use());
                }
            } else if !self.check_existing(id, bytes)? {
                appends.push((id, bytes, self.record_len(bytes)?));
            }
        }
        self.append_batch(appends, |_| {})
    }

    // RPCs in a group commit are independent. A conflict or retired ID in one
    // request must not reject the other requests sharing the sync.
    fn put_replicas(
        &mut self,
        blobs: &[(u64, &[u8])],
        mut synced: impl FnMut(std::time::Instant),
    ) -> Vec<bool> {
        if self.write_failed {
            return vec![false; blobs.len()];
        }
        if let [(id, bytes)] = blobs {
            return vec![self.put_measured(*id, bytes, synced).is_ok()];
        }
        let mut appends = Vec::with_capacity(blobs.len());
        let mut pending = HashMap::with_capacity(blobs.len());
        let mut results = vec![false; blobs.len()];
        let mut need_sync = Vec::with_capacity(blobs.len());
        for (index, &(id, bytes)) in blobs.iter().enumerate() {
            if let Some(previous) = pending.get(&id) {
                if *previous == bytes {
                    need_sync.push(index);
                }
                continue;
            }
            match self.check_existing(id, bytes) {
                Ok(true) => results[index] = true,
                Ok(false) => {
                    if let Ok(len) = self.record_len(bytes) {
                        pending.insert(id, bytes);
                        appends.push((id, bytes, len));
                        need_sync.push(index);
                    }
                }
                Err(_) => (),
            }
        }
        if self.append_batch(appends, &mut synced).is_ok() {
            for index in need_sync {
                results[index] = true;
            }
        }
        results
    }

    fn append_batch(
        &mut self,
        appends: Vec<(u64, &[u8], u64)>,
        mut synced: impl FnMut(std::time::Instant),
    ) -> io::Result<()> {
        let mut pending = Vec::new();
        let result = (|| {
            for (id, bytes, record_len) in appends {
                if self.active_len > self.segment_bytes - record_len {
                    self.sync_pending(&mut pending, &mut synced)?;
                    self.rotate()?;
                }
                let location = self.append_blob(id, record_len, bytes)?;
                pending.push((id, location));
            }
            self.sync_pending(&mut pending, &mut synced)
        })();
        self.write_failed = result.is_err();
        result
    }

    fn check_existing(&self, id: u64, bytes: &[u8]) -> io::Result<bool> {
        if self.retired.contains(&id) {
            return Err(id_in_use());
        }
        if let Some(location) = self.find_blob(id)? {
            if self.read_blob(id, location)? != bytes {
                return Err(id_in_use());
            }
            return Ok(true);
        }
        Ok(false)
    }

    fn record_len(&self, bytes: &[u8]) -> io::Result<u64> {
        let len = u32::try_from(bytes.len())
            .ok()
            .filter(|&len| len <= MAX_BLOB_BYTES)
            .ok_or_else(|| invalid_input("blob exceeds the format size limit"))?;
        let record_len = HEADER_SIZE as u64 + u64::from(len);
        if record_len > self.segment_bytes {
            return Err(invalid_input("blob does not fit in a segment"));
        }

        Ok(record_len)
    }

    fn get(&self, id: u64) -> io::Result<Option<Vec<u8>>> {
        if self.retired.contains(&id) {
            return Ok(None);
        }
        match self.find_blob(id)? {
            Some(location) => self.read_blob(id, location).map(Some),
            None if self.write_failed => Err(unknown_append()),
            None => Ok(None),
        }
    }

    fn collect(&mut self, ids: &[u64]) -> io::Result<()> {
        if self.write_failed {
            return Err(unknown_append());
        }
        let new: Vec<_> = ids
            .iter()
            .copied()
            .filter(|id| !self.retired.contains(id))
            .collect();
        if !new.is_empty() {
            if let Err(error) = self.storage.retire(&new) {
                self.write_failed = true;
                return Err(error);
            }
            self.retired.extend(new);
        }
        for &id in ids {
            if self.collected.contains(&id) {
                continue;
            }
            if let Some(location) = self.find_blob(id)?
                && location.len != 0
            {
                let file = self.storage.open_segment(location.segment, false)?;
                check_record(&file, id, location)?;
                let file_len = file.len()?;
                if location
                    .offset
                    .checked_add(u64::from(location.len))
                    .is_none_or(|end| end > file_len)
                {
                    return Err(invalid_data("retired blob extends past segment"));
                }
                self.storage
                    .punch(location.segment, location.offset, location.len)?;
            }
            // Cache completed work for this process. On restart, retry even
            // IDs with tombstones, which may have been persisted before a punch.
            self.collected.insert(id);
        }
        Ok(())
    }

    fn find_blob(&self, id: u64) -> io::Result<Option<Location>> {
        if let Some(&location) = self.active_index.get(&id) {
            return Ok(Some(location));
        }
        self.sealed_index.get(id)
    }

    fn read_blob(&self, id: u64, location: Location) -> io::Result<Vec<u8>> {
        let file;
        let source = if location.segment == self.active_id {
            &self.active
        } else {
            file = self.storage.open_segment(location.segment, false)?;
            &file
        };
        check_record(source, id, location)?;
        let mut bytes = vec![0; location.len as usize];
        source.read_exact_at(&mut bytes, location.offset)?;
        if crc32fast::hash(&bytes) != location.checksum {
            return Err(invalid_data("blob checksum mismatch"));
        }
        Ok(bytes)
    }

    fn sync_pending(
        &mut self,
        pending: &mut Vec<(u64, Location)>,
        synced: &mut impl FnMut(std::time::Instant),
    ) -> io::Result<()> {
        if !pending.is_empty() {
            let started = std::time::Instant::now();
            let sync = self.active.sync_data();
            synced(started);
            sync?;
            self.active_index.extend(pending.drain(..));
        }
        Ok(())
    }

    fn rotate(&mut self) -> io::Result<()> {
        let id = self
            .active_id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("segment IDs exhausted"))?;
        let active = create_segment(&self.storage, id)?;
        self.storage.register_segment(id)?;
        self.storage.sync_directory()?;
        // Only index the old segment after its successor is durable. An
        // interrupted transaction then leaves a sealed segment to replay.
        self.sealed_index
            .seal(self.active_id, self.active_len, &self.active_index)?;
        self.active_index.clear();
        self.active = active;
        self.active_id = id;
        self.active_len = 0;
        Ok(())
    }

    fn append_blob(&mut self, id: u64, record_len: u64, bytes: &[u8]) -> io::Result<Location> {
        let len = bytes.len() as u32;
        let checksum = crc32fast::hash(bytes);
        let mut header = [0; HEADER_SIZE];
        header[..4].copy_from_slice(MAGIC);
        header[4..8].copy_from_slice(&len.to_le_bytes());
        header[8..16].copy_from_slice(&id.to_le_bytes());
        header[16..20].copy_from_slice(&checksum.to_le_bytes());
        let header_checksum = crc32fast::hash(&header[..20]);
        header[20..24].copy_from_slice(&header_checksum.to_le_bytes());

        self.active.write_all(&header)?;
        self.active.write_all(bytes)?;
        let location = Location {
            segment: self.active_id,
            offset: self.active_len + HEADER_SIZE as u64,
            len,
            checksum,
        };
        self.active_len += record_len;
        Ok(location)
    }
}

fn check_record(file: &impl SegmentFile, id: u64, location: Location) -> io::Result<()> {
    let offset = location
        .offset
        .checked_sub(HEADER_SIZE as u64)
        .ok_or_else(|| invalid_data("invalid blob offset in index"))?;
    let mut header = [0; HEADER_SIZE];
    file.read_exact_at(&mut header, offset)?;
    if (id, location.len, location.checksum) != decode_header(&header)? {
        return Err(invalid_data("blob record does not match index"));
    }
    Ok(())
}

fn create_segment<S: Storage>(storage: &S, id: u64) -> io::Result<S::File> {
    let file = storage.create_segment(id)?;
    file.sync_all()?;
    storage.sync_directory()?;
    Ok(file)
}

fn scan_segment(
    file: &mut impl SegmentFile,
    segment: u64,
    active: bool,
    index: &mut BTreeMap<u64, Location>,
    retired: &HashSet<u64>,
) -> io::Result<u64> {
    let file_len = file.len()?;
    let mut offset = 0;
    let mut buffer = [0; 64 * 1024];
    while offset < file_len {
        if file_len - offset < HEADER_SIZE as u64 {
            break;
        }
        let mut header = [0; HEADER_SIZE];
        file.read_exact(&mut header)?;
        let (id, len, checksum) = decode_header(&header)?;
        let payload_offset = offset + HEADER_SIZE as u64;
        if u64::from(len) > file_len - payload_offset {
            break;
        }
        // A committed tombstone covers partial and completed hole punches.
        let verify_payload = !retired.contains(&id);
        let mut hasher = crc32fast::Hasher::new();
        let mut left = len as usize;
        while left > 0 {
            let count = left.min(buffer.len());
            file.read_exact(&mut buffer[..count])?;
            if verify_payload {
                hasher.update(&buffer[..count]);
            }
            left -= count;
        }
        if verify_payload && hasher.finalize() != checksum {
            return Err(invalid_data("blob checksum mismatch"));
        }
        if index
            .insert(
                id,
                Location {
                    segment,
                    offset: payload_offset,
                    len,
                    checksum,
                },
            )
            .is_some()
        {
            return Err(invalid_data("duplicate blob ID"));
        }
        offset = payload_offset + u64::from(len);
    }
    if offset != file_len {
        if !active {
            return Err(invalid_data("truncated record in a sealed segment"));
        }
        file.set_len(offset)?;
    }
    Ok(offset)
}

fn decode_header(header: &[u8; HEADER_SIZE]) -> io::Result<(u64, u32, u32)> {
    if &header[..4] != MAGIC
        || crc32fast::hash(&header[..20]) != u32::from_le_bytes(header[20..24].try_into().unwrap())
    {
        return Err(invalid_data("invalid record header"));
    }
    let len = u32::from_le_bytes(header[4..8].try_into().unwrap());
    if len > MAX_BLOB_BYTES {
        return Err(invalid_data("invalid blob length"));
    }
    let id = u64::from_le_bytes(header[8..16].try_into().unwrap());
    let checksum = u32::from_le_bytes(header[16..20].try_into().unwrap());
    Ok((id, len, checksum))
}

fn invalid_input(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn invalid_data(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn unknown_append() -> io::Error {
    io::Error::other("reopen VDisk after a failed append")
}

fn id_in_use() -> io::Error {
    io::Error::new(io::ErrorKind::AlreadyExists, "blob ID is in use")
}

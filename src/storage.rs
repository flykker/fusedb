use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::index::{GarbageLog, RedbIndex, SealedIndex};
use crate::invalid_data;

pub(crate) trait Storage {
    type File: SegmentFile;
    type Index: SealedIndex;

    fn segment_ids(&self) -> io::Result<Vec<u64>>;
    fn open_segment(&self, id: u64, writable: bool) -> io::Result<Self::File>;
    fn create_segment(&self, id: u64) -> io::Result<Self::File>;
    fn last_registered_segment(&self) -> io::Result<Option<u64>>;
    /// Replace the inventory. The caller syncs the directory before appending.
    fn register_segment(&self, id: u64) -> io::Result<()>;
    fn sync_directory(&self) -> io::Result<()>;
    fn open_index(&self) -> io::Result<Self::Index>;
    fn retired(&self) -> io::Result<HashSet<u64>>;
    fn retire(&self, ids: &[u64]) -> io::Result<()>;
    fn punch(&self, segment: u64, offset: u64, len: u32) -> io::Result<()>;
}

const INVENTORY: &str = "segments.manifest";
const INVENTORY_TMP: &str = "segments.manifest.tmp";
const INVENTORY_MAGIC: &[u8; 4] = b"FDM1";

pub(crate) trait SegmentFile: Read + Write {
    fn len(&self) -> io::Result<u64>;
    fn read_exact_at(&self, bytes: &mut [u8], offset: u64) -> io::Result<()>;
    fn set_len(&self, len: u64) -> io::Result<()>;
    fn sync_data(&self) -> io::Result<()>;
    fn sync_all(&self) -> io::Result<()>;
}

pub(crate) struct LocalStorage {
    path: PathBuf,
    directory: File,
    garbage: GarbageLog,
    _lock: File,
}

impl LocalStorage {
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        let path = path.canonicalize()?;
        let directory = File::open(&path)?;
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.join(".vdisk.lock"))?;
        lock.try_lock().map_err(io::Error::from)?;
        let garbage = GarbageLog::open(&path)?;
        Ok(Self {
            path,
            directory,
            garbage,
            _lock: lock,
        })
    }

    fn segment_path(&self, id: u64) -> PathBuf {
        self.path.join(format!("segment-{id:020}.dat"))
    }
}

impl Storage for LocalStorage {
    type File = File;
    type Index = RedbIndex;

    fn segment_ids(&self) -> io::Result<Vec<u64>> {
        let mut ids = Vec::new();
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            let name = entry.file_name();
            if let Some(digits) = name
                .to_str()
                .and_then(|name| name.strip_prefix("segment-"))
                .and_then(|name| name.strip_suffix(".dat"))
            {
                let id = digits
                    .parse::<u64>()
                    .map_err(|_| invalid_data("invalid segment ID"))?;
                if name != format!("segment-{id:020}.dat").as_str() || !entry.file_type()?.is_file()
                {
                    return Err(invalid_data("invalid segment file"));
                }
                ids.push(id);
            }
        }
        ids.sort_unstable();
        if ids
            .iter()
            .copied()
            .zip(0..)
            .any(|(id, expected)| id != expected)
        {
            return Err(invalid_data("missing segment"));
        }
        Ok(ids)
    }

    fn open_segment(&self, id: u64, writable: bool) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .append(writable)
            .open(self.segment_path(id))
    }

    fn create_segment(&self, id: u64) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .append(true)
            .create_new(true)
            .open(self.segment_path(id))
    }

    fn last_registered_segment(&self) -> io::Result<Option<u64>> {
        let mut file = match File::open(self.path.join(INVENTORY)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut record = [0; 16];
        if file.metadata()?.len() != record.len() as u64 {
            return Err(invalid_data("invalid segment inventory length"));
        }
        file.read_exact(&mut record)?;
        let checksum = u32::from_le_bytes(record[12..].try_into().unwrap());
        if &record[..4] != INVENTORY_MAGIC || crc32fast::hash(&record[..12]) != checksum {
            return Err(invalid_data("invalid segment inventory checksum or format"));
        }
        Ok(Some(u64::from_le_bytes(record[4..12].try_into().unwrap())))
    }

    fn register_segment(&self, id: u64) -> io::Result<()> {
        let temp = self.path.join(INVENTORY_TMP);
        let mut file = File::create(&temp)?;
        let mut record = [0; 16];
        record[..4].copy_from_slice(INVENTORY_MAGIC);
        record[4..12].copy_from_slice(&id.to_le_bytes());
        let checksum = crc32fast::hash(&record[..12]);
        record[12..].copy_from_slice(&checksum.to_le_bytes());
        file.write_all(&record)?;
        file.sync_all()?;
        fs::rename(temp, self.path.join(INVENTORY))
    }

    fn sync_directory(&self) -> io::Result<()> {
        self.directory.sync_all()
    }

    fn open_index(&self) -> io::Result<RedbIndex> {
        RedbIndex::open(&self.path)
    }

    fn retired(&self) -> io::Result<HashSet<u64>> {
        self.garbage.retired()
    }

    fn retire(&self, ids: &[u64]) -> io::Result<()> {
        self.garbage.retire(ids)
    }

    fn punch(&self, segment: u64, offset: u64, len: u32) -> io::Result<()> {
        let offset = i64::try_from(offset).map_err(|_| invalid_data("invalid blob offset"))?;
        let file = OpenOptions::new()
            .write(true)
            .open(self.segment_path(segment))?;
        // SAFETY: the descriptor is open and the range belongs to a retired
        // payload. KEEP_SIZE preserves the rest of the segment and its offsets.
        let result = unsafe {
            libc::fallocate64(
                file.as_raw_fd(),
                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                offset,
                i64::from(len),
            )
        };
        if result != 0 {
            return Err(io::Error::last_os_error());
        }
        file.sync_all()
    }
}

impl SegmentFile for File {
    fn len(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }

    fn read_exact_at(&self, bytes: &mut [u8], offset: u64) -> io::Result<()> {
        FileExt::read_exact_at(self, bytes, offset)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        File::set_len(self, len)
    }

    fn sync_data(&self) -> io::Result<()> {
        File::sync_data(self)
    }

    fn sync_all(&self) -> io::Result<()> {
        File::sync_all(self)
    }
}

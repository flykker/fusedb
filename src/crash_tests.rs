//! Crash tests for the real segment writer and scanner, backed by a small
//! filesystem model. See docs/roadmap.md for the persistence assumptions.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Read, Write};
use std::os::unix::fs::MetadataExt;
use std::rc::Rc;

use crate::index::SealedIndex;
use crate::storage::{SegmentFile, Storage};
use crate::{Disk, Location, VDisk, invalid_data};

const SEGMENT_BYTES: u64 = 96;

#[derive(Clone, Default)]
struct SimStorage(Rc<RefCell<Image>>);

#[derive(Default)]
struct Image {
    files: BTreeMap<u64, SimSegment>,
    visible_inventory: Option<u64>,
    stable_inventory: Option<u64>,
    indexed_segments: BTreeMap<u64, u64>,
    indexed_blobs: HashMap<u64, Location>,
    retired: HashSet<u64>,
    stop_at: Option<usize>,
    checkpoints: usize,
}

#[derive(Default)]
struct SimSegment {
    visible: Vec<u8>,
    stable: Vec<u8>,
    entry_synced: bool,
}

#[derive(Clone, Copy, Debug)]
enum Restart {
    Process,
    PowerLoss {
        persist_bytes: usize,
        keep_new_entry: bool,
    },
}

impl SimStorage {
    fn arm(&self, stop_at: Option<usize>) {
        let mut image = self.0.borrow_mut();
        image.checkpoints = 0;
        image.stop_at = stop_at;
    }

    fn restart(&self, restart: Restart) {
        self.arm(None);
        if let Restart::PowerLoss {
            persist_bytes,
            keep_new_entry,
        } = restart
        {
            let mut image = self.0.borrow_mut();
            if keep_new_entry {
                image.stable_inventory = image.visible_inventory;
            } else {
                image.visible_inventory = image.stable_inventory;
            }
            image.files.retain(|_, file| {
                if !file.entry_synced && !keep_new_entry {
                    return false;
                }
                // Power loss retains a prefix of unsynced appends. An unsynced
                // truncation may roll back or reach disk in full.
                if file.visible.len() >= file.stable.len() {
                    file.stable.extend_from_slice(
                        &file.visible[file.stable.len()..]
                            [..persist_bytes.min(file.visible.len() - file.stable.len())],
                    );
                } else if persist_bytes > 0 {
                    file.stable.clone_from(&file.visible);
                }
                file.visible.clone_from(&file.stable);
                file.entry_synced = true;
                true
            });
        }
    }

    fn change<T>(&self, change: impl FnOnce(&mut Image) -> io::Result<T>) -> io::Result<T> {
        let mut image = self.0.borrow_mut();
        image.checkpoint()?;
        let result = change(&mut image)?;
        image.checkpoint()?;
        Ok(result)
    }
}

impl Image {
    fn checkpoint(&mut self) -> io::Result<()> {
        let checkpoint = self.checkpoints;
        self.checkpoints += 1;
        if self.stop_at == Some(checkpoint) {
            return Err(io::Error::other("simulated interruption"));
        }
        assert!(self.stop_at.is_none_or(|stop| checkpoint < stop));
        Ok(())
    }
}

struct SimFile {
    storage: SimStorage,
    id: u64,
    position: usize,
    writable: bool,
}

impl Storage for SimStorage {
    type File = SimFile;
    type Index = Self;

    fn segment_ids(&self) -> io::Result<Vec<u64>> {
        Ok(self.0.borrow().files.keys().copied().collect())
    }

    fn open_segment(&self, id: u64, writable: bool) -> io::Result<SimFile> {
        if !self.0.borrow().files.contains_key(&id) {
            return Err(io::ErrorKind::NotFound.into());
        }
        Ok(SimFile {
            storage: self.clone(),
            id,
            position: 0,
            writable,
        })
    }

    fn create_segment(&self, id: u64) -> io::Result<SimFile> {
        self.change(|image| {
            if image.files.contains_key(&id) {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            image.files.insert(id, SimSegment::default());
            Ok(())
        })?;
        self.open_segment(id, true)
    }

    fn sync_directory(&self) -> io::Result<()> {
        self.change(|image| {
            for file in image.files.values_mut() {
                file.entry_synced = true;
            }
            image.stable_inventory = image.visible_inventory;
            Ok(())
        })
    }

    fn last_registered_segment(&self) -> io::Result<Option<u64>> {
        Ok(self.0.borrow().visible_inventory)
    }

    fn register_segment(&self, id: u64) -> io::Result<()> {
        // Model the temporary write and sync, followed by atomic replacement.
        // Before replacement, the temporary file is invisible to recovery.
        self.change(|_| Ok(()))?;
        self.change(|_| Ok(()))?;
        self.change(|image| {
            image.visible_inventory = Some(id);
            Ok(())
        })
    }

    fn open_index(&self) -> io::Result<Self> {
        Ok(self.clone())
    }

    fn retired(&self) -> io::Result<HashSet<u64>> {
        Ok(self.0.borrow().retired.clone())
    }

    fn retire(&self, ids: &[u64]) -> io::Result<()> {
        self.change(|image| {
            image.retired.extend(ids);
            Ok(())
        })
    }

    fn punch(&self, segment: u64, offset: u64, len: u32) -> io::Result<()> {
        let offset = offset as usize;
        let end = offset + len as usize;
        self.change(|image| {
            image.files.get_mut(&segment).unwrap().visible[offset..end].fill(0);
            Ok(())
        })?;
        self.change(|image| {
            image.files.get_mut(&segment).unwrap().stable[offset..end].fill(0);
            Ok(())
        })
    }
}

impl SealedIndex for SimStorage {
    fn last_segment(&self) -> io::Result<Option<u64>> {
        Ok(self
            .0
            .borrow()
            .indexed_segments
            .last_key_value()
            .map(|(&id, _)| id))
    }

    fn segment_len(&self, id: u64) -> io::Result<Option<u64>> {
        Ok(self.0.borrow().indexed_segments.get(&id).copied())
    }

    fn get(&self, id: u64) -> io::Result<Option<Location>> {
        Ok(self.0.borrow().indexed_blobs.get(&id).copied())
    }

    fn check_absent(&self, entries: &BTreeMap<u64, Location>) -> io::Result<()> {
        let image = self.0.borrow();
        if entries
            .keys()
            .any(|id| image.indexed_blobs.contains_key(id))
        {
            return Err(invalid_data("duplicate blob ID"));
        }
        Ok(())
    }

    fn seal(&self, id: u64, len: u64, entries: &BTreeMap<u64, Location>) -> io::Result<()> {
        self.check_absent(entries)?;
        self.change(|image| {
            assert!(image.files[&(id + 1)].entry_synced);
            assert_eq!(image.files[&id].stable.len() as u64, len);
            assert!(!image.indexed_segments.contains_key(&id));
            image.indexed_segments.insert(id, len);
            image
                .indexed_blobs
                .extend(entries.iter().map(|(&id, &location)| (id, location)));
            Ok(())
        })
    }
}

impl Read for SimFile {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let image = self.storage.0.borrow();
        let visible = &image.files[&self.id].visible;
        let count = visible
            .get(self.position..)
            .unwrap_or_default()
            .read(bytes)?;
        self.position += count;
        Ok(count)
    }
}

impl Write for SimFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        assert!(self.writable);
        self.storage.change(|image| {
            image
                .files
                .get_mut(&self.id)
                .unwrap()
                .visible
                .extend_from_slice(bytes);
            Ok(bytes.len())
        })
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl SegmentFile for SimFile {
    fn len(&self) -> io::Result<u64> {
        Ok(self.storage.0.borrow().files[&self.id].visible.len() as u64)
    }

    fn read_exact_at(&self, bytes: &mut [u8], offset: u64) -> io::Result<()> {
        self.storage.0.borrow().files[&self.id]
            .visible
            .get(offset as usize..)
            .unwrap_or_default()
            .read_exact(bytes)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        assert!(self.writable);
        self.storage.change(|image| {
            image
                .files
                .get_mut(&self.id)
                .unwrap()
                .visible
                .resize(len as usize, 0);
            Ok(())
        })
    }

    fn sync_data(&self) -> io::Result<()> {
        self.storage.change(|image| {
            let file = image.files.get_mut(&self.id).unwrap();
            file.stable.clone_from(&file.visible);
            Ok(())
        })
    }

    fn sync_all(&self) -> io::Result<()> {
        self.sync_data()
    }
}

fn open(storage: &SimStorage) -> Disk<SimStorage> {
    Disk::open(storage.clone(), SEGMENT_BYTES).expect("recover simulated disk")
}

fn power_loss(persist_bytes: usize, keep_new_entry: bool) -> Restart {
    Restart::PowerLoss {
        persist_bytes,
        keep_new_entry,
    }
}

#[test]
fn replica_batch_isolates_conflicts_and_syncs_duplicate_writes_once() {
    let storage = SimStorage::default();
    let mut disk = open(&storage);
    disk.put(1, b"old").unwrap();
    disk.collect(&[4]).unwrap();
    let mut syncs = 0;
    let writes: &[(u64, &[u8])] = &[
        (1, b"wrong"),
        (2, b"same"),
        (2, b"wrong"),
        (2, b"same"),
        (3, b"new"),
        (4, b"retired"),
        (5, &[0; SEGMENT_BYTES as usize]),
    ];
    assert_eq!(
        disk.put_replicas(writes, |_| syncs += 1),
        [false, true, false, true, true, false, false],
    );
    assert_eq!(syncs, 1);
    drop(disk);
    storage.restart(power_loss(0, false));
    let mut disk = open(&storage);
    assert_eq!(disk.get(2).unwrap().as_deref(), Some(b"same".as_slice()));
    assert_eq!(disk.get(3).unwrap().as_deref(), Some(b"new".as_slice()));
    assert_eq!(
        disk.put_replicas(&writes[1..2], |_| panic!("already durable")),
        [true]
    );
}

#[test]
fn replica_batch_does_not_acknowledge_new_records_when_sync_fails_after_rotation() {
    let (writes, last_sync) = {
        let bytes = &[7; 25];
        let writes: [(u64, &[u8]); 3] = [(1, b"existing"), (2, bytes), (3, bytes)];
        let storage = SimStorage::default();
        let mut disk = open(&storage);
        disk.put(1, b"existing").unwrap();
        // Detect the second sync checkpoint on a successful run before
        // injecting an error immediately before it on an equivalent disk.
        let mut checkpoints = Vec::new();
        storage.arm(None);
        assert_eq!(
            disk.put_replicas(&writes, |_| {
                checkpoints.push(storage.0.borrow().checkpoints);
            }),
            [true; 3]
        );
        assert_eq!(checkpoints.len(), 2);
        (writes, checkpoints[1] - 2)
    };
    let storage = SimStorage::default();
    let mut disk = open(&storage);
    disk.put(1, b"existing").unwrap();
    storage.arm(Some(last_sync));
    assert_eq!(disk.put_replicas(&writes, |_| {}), [true, false, false]);
    assert_eq!(disk.put_replicas(&writes[1..2], |_| {}), [false]);
    drop(disk);
    storage.restart(power_loss(0, false));
    let mut disk = open(&storage);
    assert_eq!(disk.get(2).unwrap().as_deref(), Some(writes[1].1));
    assert_eq!(disk.get(3).unwrap(), None);
    assert_eq!(disk.put_replicas(&writes, |_| {}), [true; 3]);
}

#[test]
fn garbage_collection_persists_retirement_before_punching() {
    for stop in 0..=6 {
        for restart in [Restart::Process, power_loss(0, false)] {
            let storage = SimStorage::default();
            let mut disk = open(&storage);
            disk.put(1, b"retired").unwrap();
            disk.put(2, b"keep").unwrap();
            storage.arm(Some(stop));
            assert_eq!(disk.collect(&[1, 3]).is_ok(), stop == 6);
            drop(disk);
            storage.restart(restart);

            let mut disk = open(&storage);
            assert_eq!(
                disk.get(1).unwrap(),
                (stop == 0).then(|| b"retired".to_vec())
            );
            assert_eq!(disk.get(2).unwrap().as_deref(), Some(b"keep".as_slice()));
            if stop != 0 {
                assert!(disk.put(1, b"retired").is_err());
                assert!(disk.put(3, b"late repair").is_err());
            }
            disk.collect(&[1, 3]).unwrap();
            assert_eq!(disk.get(1).unwrap(), None);
            assert_eq!(disk.get(2).unwrap().as_deref(), Some(b"keep".as_slice()));
        }
    }
}

#[test]
fn punched_segment_rebuild_preserves_live_records_and_rejects_late_stores() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut disk = VDisk::open_with_segment_size(path, 1024 * 1024).unwrap();
    let payload = vec![7; 768 * 1024];
    disk.put(1, b"neighbor").unwrap();
    disk.put(2, &payload).unwrap();
    disk.put(3, &payload).unwrap();
    assert_eq!(disk.active_segment_id(), 1);

    let segment = path.join("segment-00000000000000000000.dat");
    let before = segment.metadata().unwrap();
    disk.collect(&[2, 4]).unwrap();
    let after = segment.metadata().unwrap();
    assert_eq!(after.len(), before.len());
    // Filesystems that expose allocated blocks report fewer after the punch.
    if before.blocks() != 0 {
        assert!(after.blocks() < before.blocks());
    }
    drop(disk);

    std::fs::remove_file(path.join("blobs.redb")).unwrap();
    let mut disk = VDisk::open(path).unwrap();
    assert_eq!(
        disk.get(1).unwrap().as_deref(),
        Some(b"neighbor".as_slice())
    );
    assert_eq!(disk.get(2).unwrap(), None);
    assert_eq!(disk.get(3).unwrap().as_deref(), Some(payload.as_slice()));
    assert!(disk.put(2, &payload).is_err());
    assert!(disk.put(4, b"delayed copy").is_err());
}

#[test]
fn recover_at_each_append_and_rotation_checkpoint() {
    for (first_blob_size, checkpoints) in [(1, 6), (72, 22)] {
        // Include `checkpoints` itself: the write succeeds but its reply is lost.
        for stop in 0..=checkpoints {
            for restart in [
                Restart::Process,
                power_loss(0, false),
                power_loss(13, true),
                power_loss(27, true),
                power_loss(usize::MAX, true),
            ] {
                let storage = SimStorage::default();
                let mut disk = open(&storage);
                let first = vec![7; first_blob_size];
                disk.put(1, &first).unwrap();
                storage.arm(Some(stop));
                let result = disk.put(2, b"second");
                assert_eq!(
                    result.is_ok(),
                    stop == checkpoints,
                    "{stop} of {checkpoints}"
                );
                if result.is_err() {
                    assert!(disk.get(2).is_err());
                    assert_eq!(disk.get(1).unwrap(), Some(first.clone()));
                    assert!(disk.put(3, b"blocked until reopen").is_err());
                }
                drop(disk);

                // Calculate what can physically survive, independent of the
                // recovered index. The last two checkpoints bracket data sync.
                let payload_written = stop >= checkpoints - 3;
                let synced = stop >= checkpoints - 1;
                let recovered_second = synced
                    || (payload_written
                        && matches!(
                            restart,
                            Restart::Process
                                | Restart::PowerLoss {
                                    persist_bytes: 30..,
                                    ..
                                }
                        ));
                storage.restart(restart);
                let disk = open(&storage);
                assert_eq!(
                    disk.get(1).unwrap(),
                    Some(first.clone()),
                    "{restart:?}, stop {stop}"
                );
                assert_eq!(
                    disk.get(2).unwrap(),
                    recovered_second.then(|| b"second".to_vec()),
                    "{restart:?}, stop {stop} of {checkpoints}"
                );

                // Recovery must sync any complete record found in the OS cache.
                drop(disk);
                storage.restart(power_loss(0, false));
                let mut disk = open(&storage);
                assert_eq!(disk.get(2).unwrap().is_some(), recovered_second);
                disk.put(2, b"second").unwrap();
                assert_eq!(
                    disk.put(2, b"conflict").unwrap_err().kind(),
                    io::ErrorKind::AlreadyExists
                );
                assert_eq!(disk.get(2).unwrap(), Some(b"second".to_vec()));
            }
        }
    }
}

#[test]
fn batch_recovery_keeps_a_prefix_across_rotation_and_allows_retry() {
    let batch: &[(u64, &[u8])] = &[(2, b"first"), (3, b"second"), (4, b"third")];
    // One record fits after the old blob, then the batch rotates and writes two
    // more records. Count the checkpoints from an uninterrupted run.
    let storage = SimStorage::default();
    let mut disk = open(&storage);
    disk.put(1, &[7; 43]).unwrap();
    storage.arm(None);
    disk.put_batch(batch).unwrap();
    let checkpoints = storage.0.borrow().checkpoints;
    assert_eq!(disk.active_id, 1);
    assert_eq!(checkpoints, 32); // three record writes, two data syncs, one rotation

    for stop in 0..=checkpoints {
        for restart in [Restart::Process, power_loss(0, false), power_loss(27, true)] {
            let storage = SimStorage::default();
            let mut disk = open(&storage);
            disk.put(1, &[7; 43]).unwrap();
            storage.arm(Some(stop));
            assert_eq!(disk.put_batch(batch).is_ok(), stop == checkpoints);
            drop(disk);
            storage.restart(restart);

            let mut disk = open(&storage);
            assert_eq!(disk.get(1).unwrap(), Some(vec![7; 43]));
            let mut missing = false;
            for &(id, bytes) in batch {
                match disk.get(id).unwrap() {
                    Some(found) => {
                        assert!(!missing, "hole after {restart:?}, stop {stop}");
                        assert_eq!(found, bytes);
                    }
                    None => missing = true,
                }
            }
            if stop == checkpoints {
                assert!(!missing);
            }
            disk.put_batch(batch).unwrap();
            drop(disk);
            storage.restart(power_loss(0, false));
            let disk = open(&storage);
            for &(id, bytes) in batch {
                assert_eq!(disk.get(id).unwrap().as_deref(), Some(bytes));
            }
        }
    }
}

#[test]
fn reopen_can_be_interrupted_while_indexing_a_sealed_segment() {
    for stop in 0..4 {
        let storage = SimStorage::default();
        let mut disk = open(&storage);
        let durable = vec![7; 72];
        disk.put(1, &durable).unwrap();
        // Successor created, its directory entry not yet synced.
        storage.arm(Some(1));
        assert!(disk.put(2, b"not written").is_err());
        drop(disk);
        storage.restart(Restart::Process);

        // Interrupt recovery around the directory sync and index commit.
        storage.arm(Some(stop));
        assert!(Disk::open(storage.clone(), SEGMENT_BYTES).is_err());
        storage.restart(power_loss(0, false));

        let mut disk = open(&storage);
        assert_eq!(disk.get(1).unwrap(), Some(durable));
        assert_eq!(disk.get(2).unwrap(), None);
        disk.put(2, b"retry").unwrap();
    }
}

#[test]
fn reopen_can_be_interrupted_while_repairing_a_tail() {
    // Persist an incomplete payload, then interrupt each recovery mutation.
    for stop in 0..6 {
        let storage = SimStorage::default();
        let mut disk = open(&storage);
        disk.put(1, b"durable").unwrap();
        storage.arm(Some(3)); // payload write finished, data sync not yet started
        assert!(disk.put(2, b"incomplete").is_err());
        drop(disk);
        storage.restart(power_loss(27, false));

        storage.arm(Some(stop));
        assert!(Disk::open(storage.clone(), SEGMENT_BYTES).is_err());
        storage.restart(power_loss(0, false));
        let mut disk = open(&storage);
        assert_eq!(disk.get(1).unwrap(), Some(b"durable".to_vec()));
        assert_eq!(disk.get(2).unwrap(), None);
        disk.put(2, b"retry").unwrap();
    }
}

#[test]
fn seeded_restarts_match_immutable_blob_model() {
    for seed in 1_u64..=16 {
        let mut random = seed;
        let mut next = |limit| {
            // Fixed LCG for reproducibility without an external dependency.
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            (random >> 32) as usize % limit
        };
        let storage = SimStorage::default();
        let mut disk = open(&storage);
        let mut committed = BTreeMap::new();
        for step in 0..256 {
            let id = next(128) as u64;
            let value = vec![next(256) as u8; next(73)];
            let stop = next(24);
            let restart = if next(4) == 0 {
                Restart::Process
            } else {
                power_loss(next(128), next(2) == 0)
            };
            let context = || format!("seed {seed}, step {step}, checkpoint {stop}, {restart:?}");
            storage.arm(Some(stop));
            match disk.put(id, &value) {
                Ok(()) => {
                    if let Some(old) = committed.insert(id, value.clone()) {
                        assert_eq!(old, value, "{}", context());
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    assert_ne!(
                        committed.get(&id).expect("conflicting ID"),
                        &value,
                        "{}",
                        context()
                    );
                }
                Err(error) => {
                    assert_eq!(error.to_string(), "simulated interruption", "{}", context())
                }
            }
            drop(disk);
            storage.restart(restart);
            disk = Disk::open(storage.clone(), SEGMENT_BYTES)
                .unwrap_or_else(|error| panic!("{}: {error}", context()));
            // Only the current unacknowledged write may have appeared since the
            // previous open; older entries must remain immutable and readable.
            if let std::collections::btree_map::Entry::Vacant(entry) = committed.entry(id)
                && let Some(bytes) = disk.get(id).unwrap()
            {
                assert_eq!(bytes, value, "{}", context());
                entry.insert(bytes);
            }
            for key in 0..128 {
                assert_eq!(
                    disk.get(key).unwrap().as_ref(),
                    committed.get(&key),
                    "{}",
                    context()
                );
            }
        }
    }
}

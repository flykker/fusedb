use std::fs::OpenOptions;
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use fusedb::VDisk;
use tempfile::tempdir;

fn segment(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("segment-{id:020}.dat"))
}

#[test]
fn rotates_and_reopens_segments() -> io::Result<()> {
    let dir = tempdir()?;
    let mut disk = VDisk::open_with_segment_size(dir.path(), 64)?;
    assert_eq!(disk.active_segment_id(), 0);
    disk.put(1, &[7; 40])?;
    assert_eq!(disk.active_segment_id(), 0);
    disk.put(2, b"second")?;
    assert_eq!(disk.active_segment_id(), 1);
    assert_eq!(disk.get(1)?, Some(vec![7; 40]));
    assert_eq!(segment(dir.path(), 0).metadata()?.len(), 64);
    assert!(segment(dir.path(), 1).metadata()?.len() <= 64);
    drop(disk);

    let disk = VDisk::open_with_segment_size(dir.path(), 64)?;
    assert_eq!(disk.active_segment_id(), 1);
    assert_eq!(disk.get(1)?, Some(vec![7; 40]));
    assert_eq!(disk.get(2)?, Some(b"second".to_vec()));
    assert_eq!(disk.get(3)?, None);
    Ok(())
}

#[test]
fn retries_are_idempotent_and_ids_are_immutable() -> io::Result<()> {
    let dir = tempdir()?;
    let mut disk = VDisk::open(dir.path())?;
    disk.put(1, b"")?;
    drop(disk);

    let mut disk = VDisk::open(dir.path())?;
    let path = segment(dir.path(), 0);
    let size = path.metadata()?.len();
    disk.put(1, b"")?;
    assert_eq!(
        disk.put(1, b"different").unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(path.metadata()?.len(), size);
    assert_eq!(disk.get(1)?, Some(Vec::new()));
    Ok(())
}

#[test]
fn repairs_every_partial_prefix_of_the_final_record() -> io::Result<()> {
    let source = tempdir()?;
    let mut disk = VDisk::open(source.path())?;
    disk.put(2, b"incomplete payload")?;
    drop(disk);
    let tail = std::fs::read(segment(source.path(), 0))?;

    for stop in 1..tail.len() {
        let dir = tempdir()?;
        let mut disk = VDisk::open(dir.path())?;
        disk.put(1, b"durable")?;
        drop(disk);
        let path = segment(dir.path(), 0);
        let good_len = path.metadata()?.len();
        OpenOptions::new()
            .append(true)
            .open(&path)?
            .write_all(&tail[..stop])?;

        let mut disk = VDisk::open(dir.path())?;
        assert_eq!(path.metadata()?.len(), good_len, "prefix length {stop}");
        assert_eq!(disk.get(1)?, Some(b"durable".to_vec()));
        assert_eq!(disk.get(2)?, None);
        disk.put(2, b"retry")?;
        drop(disk);
        assert_eq!(VDisk::open(dir.path())?.get(2)?, Some(b"retry".to_vec()));
    }
    Ok(())
}

#[test]
fn rejects_checksum_errors_and_does_not_truncate() -> io::Result<()> {
    let dir = tempdir()?;
    let mut disk = VDisk::open(dir.path())?;
    disk.put(1, b"original")?;
    let path = segment(dir.path(), 0);
    let len = path.metadata()?.len();
    OpenOptions::new()
        .write(true)
        .open(&path)?
        .write_all_at(b"X", len - 1)?;
    assert_eq!(disk.get(1).unwrap_err().kind(), io::ErrorKind::InvalidData);
    drop(disk);
    assert!(
        matches!(VDisk::open(dir.path()), Err(error) if error.kind() == io::ErrorKind::InvalidData)
    );
    assert_eq!(path.metadata()?.len(), len);
    Ok(())
}

#[test]
fn rejects_truncation_of_a_sealed_segment() -> io::Result<()> {
    let dir = tempdir()?;
    let mut disk = VDisk::open_with_segment_size(dir.path(), 32)?;
    disk.put(1, b"sealed")?;
    disk.put(2, b"active")?;
    drop(disk);
    let path = segment(dir.path(), 0);
    let len = path.metadata()?.len();
    OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(len - 1)?;
    assert!(
        matches!(VDisk::open(dir.path()), Err(error) if error.kind() == io::ErrorKind::InvalidData)
    );
    assert_eq!(path.metadata()?.len(), len - 1);
    Ok(())
}

#[test]
fn excludes_other_handles_until_drop() -> io::Result<()> {
    let dir = tempdir()?;
    let disk = VDisk::open(dir.path())?;
    assert!(
        matches!(VDisk::open(dir.path()), Err(error) if error.kind() == io::ErrorKind::WouldBlock)
    );
    drop(disk);
    VDisk::open(dir.path())?;
    Ok(())
}

#[test]
fn oversized_blob_does_not_prevent_later_writes() -> io::Result<()> {
    let dir = tempdir()?;
    let mut disk = VDisk::open_with_segment_size(dir.path(), 32)?;
    assert_eq!(
        disk.put(1, &[0; 9]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    disk.put(1, &[0; 8])?;
    assert_eq!(disk.get(1)?, Some(vec![0; 8]));
    Ok(())
}

#[test]
fn rejects_loss_of_the_last_registered_segment() -> io::Result<()> {
    for last_id in [0, 1] {
        let dir = tempdir()?;
        let mut disk = VDisk::open_with_segment_size(dir.path(), 32)?;
        for id in 0..=last_id {
            disk.put(id, &[0; 8])?;
        }
        drop(disk);
        std::fs::remove_file(segment(dir.path(), last_id))?;
        assert!(
            matches!(VDisk::open(dir.path()), Err(error) if error.kind() == io::ErrorKind::InvalidData)
        );
        assert!(!segment(dir.path(), last_id).exists());
    }
    Ok(())
}

#[test]
fn opens_legacy_segments_and_builds_inventory() -> io::Result<()> {
    let dir = tempdir()?;
    let mut disk = VDisk::open_with_segment_size(dir.path(), 32)?;
    disk.put(1, b"first")?;
    disk.put(2, b"second")?;
    drop(disk);
    let manifest = dir.path().join("segments.manifest");
    std::fs::remove_file(&manifest)?;

    let disk = VDisk::open(dir.path())?;
    assert_eq!(disk.get(1)?, Some(b"first".to_vec()));
    assert_eq!(disk.get(2)?, Some(b"second".to_vec()));
    assert!(manifest.is_file());
    Ok(())
}

#[test]
fn refuses_to_rebuild_a_corrupt_inventory() -> io::Result<()> {
    let dir = tempdir()?;
    let mut disk = VDisk::open(dir.path())?;
    disk.put(1, b"durable")?;
    drop(disk);
    let path = dir.path().join("segments.manifest");
    OpenOptions::new()
        .write(true)
        .open(&path)?
        .write_all_at(b"X", 4)?;
    let corrupted = std::fs::read(&path)?;
    assert!(
        matches!(VDisk::open(dir.path()), Err(error) if error.kind() == io::ErrorKind::InvalidData)
    );
    assert_eq!(std::fs::read(&path)?, corrupted);
    Ok(())
}

#[test]
fn rebuilds_a_missing_index_from_segments() -> io::Result<()> {
    let dir = tempdir()?;
    let mut disk = VDisk::open_with_segment_size(dir.path(), 32)?;
    for id in [u64::MAX, 20, 0] {
        disk.put(id, &id.to_le_bytes())?;
    }
    drop(disk);
    let index = dir.path().join("blobs.redb");
    std::fs::remove_file(&index)?;
    std::fs::write(dir.path().join("blobs.redb.tmp"), b"interrupted creation")?;

    for _ in 0..2 {
        let mut disk = VDisk::open_with_segment_size(dir.path(), 32)?;
        for id in [u64::MAX, 20, 0] {
            assert_eq!(disk.get(id)?, Some(id.to_le_bytes().to_vec()));
            disk.put(id, &id.to_le_bytes())?;
            assert_eq!(
                disk.put(id, b"conflict").unwrap_err().kind(),
                io::ErrorKind::AlreadyExists
            );
        }
        assert_eq!(disk.get(1)?, None);
    }
    assert!(index.is_file());
    Ok(())
}

#[test]
fn indexed_segment_payload_is_verified_when_read() -> io::Result<()> {
    let dir = tempdir()?;
    let mut disk = VDisk::open_with_segment_size(dir.path(), 32)?;
    disk.put(1, b"sealed")?;
    disk.put(2, b"active")?;
    drop(disk);
    let path = segment(dir.path(), 0);
    let last_byte = path.metadata()?.len() - 1;
    OpenOptions::new()
        .write(true)
        .open(&path)?
        .write_all_at(b"X", last_byte)?;

    let disk = VDisk::open(dir.path())?;
    assert_eq!(disk.get(1).unwrap_err().kind(), io::ErrorKind::InvalidData);
    assert_eq!(disk.get(2)?, Some(b"active".to_vec()));
    drop(disk);

    // A full rebuild also checks payloads and refuses to index damaged data.
    std::fs::remove_file(dir.path().join("blobs.redb"))?;
    assert!(
        matches!(VDisk::open(dir.path()), Err(error) if error.kind() == io::ErrorKind::InvalidData)
    );
    Ok(())
}

#[test]
fn failed_index_rebuild_can_resume_from_the_last_committed_segment() -> io::Result<()> {
    let dir = tempdir()?;
    let mut disk = VDisk::open_with_segment_size(dir.path(), 64)?;
    for id in 0_u64..5 {
        disk.put(id, &id.to_le_bytes())?;
    }
    drop(disk);
    std::fs::remove_file(dir.path().join("blobs.redb"))?;

    // Replace a complete record in the second closed segment with a valid
    // record from the first. The checksums pass, but the blob ID conflicts.
    let first = std::fs::read(segment(dir.path(), 0))?;
    let second_path = segment(dir.path(), 1);
    let second = std::fs::read(&second_path)?;
    let record_len = first.len() / 2;
    OpenOptions::new()
        .write(true)
        .open(&second_path)?
        .write_all_at(&first[..record_len], record_len as u64)?;
    assert!(matches!(VDisk::open(dir.path()), Err(error)
        if error.kind() == io::ErrorKind::InvalidData && error.to_string() == "duplicate blob ID"));

    std::fs::write(second_path, second)?;
    let disk = VDisk::open(dir.path())?;
    for id in 0_u64..5 {
        assert_eq!(disk.get(id)?, Some(id.to_le_bytes().to_vec()));
    }
    Ok(())
}
#[test]
fn batch_preflights_conflicts_and_sizes_before_appending() -> std::io::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut disk = VDisk::open_with_segment_size(dir.path(), 64)?;
    disk.put(1, b"existing")?;
    for (batch, expected) in [
        (
            [(2, b"new".as_slice()), (1, b"conflict")],
            std::io::ErrorKind::AlreadyExists,
        ),
        (
            [(2, b"new".as_slice()), (2, b"conflict")],
            std::io::ErrorKind::AlreadyExists,
        ),
        (
            [(2, b"new".as_slice()), (3, &[0; 41])],
            std::io::ErrorKind::InvalidInput,
        ),
    ] {
        assert_eq!(disk.put_batch(&batch).unwrap_err().kind(), expected);
        assert_eq!(disk.get(2)?, None);
    }
    let batch: &[(u64, &[u8])] = &[(1, b"existing"), (2, b"new"), (2, b"new"), (3, b"third")];
    disk.put_batch(batch)?;
    drop(disk);
    let mut disk = VDisk::open_with_segment_size(dir.path(), 64)?;
    disk.put_batch(batch)?;
    assert_eq!(disk.get(2)?.as_deref(), Some(b"new".as_slice()));
    assert_eq!(disk.get(3)?.as_deref(), Some(b"third".as_slice()));
    Ok(())
}

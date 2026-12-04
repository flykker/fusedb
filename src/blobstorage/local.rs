//! A fixed three-process group on a trusted local Unix filesystem.

mod server;

use std::fs::{self, DirBuilder, File};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{Blob, BlobKey, Member, Rejection, SstCheckpoint};
use crate::{DEFAULT_SEGMENT_BYTES, invalid_data};

pub(crate) use server::bind;

const MAX_FRAME: usize = DEFAULT_SEGMENT_BYTES as usize + 64 * 1024;
const CLIENT_TIMEOUT: Duration = Duration::from_secs(15);

/// Bootstrap a new private directory. Its parent must already exist.
pub fn init(root: impl AsRef<Path>) -> io::Result<()> {
    let root = root.as_ref();
    DirBuilder::new().mode(0o700).create(root)?;
    super::group::Group::create(root)?;
    File::open(
        root.canonicalize()?
            .parent()
            .expect("new cluster directory has a parent"),
    )?
    .sync_all()
}

/// Run one member until the process is stopped or a local Raft failure occurs.
pub fn serve(root: impl AsRef<Path>, member: Member) -> io::Result<()> {
    serve_with_gc(root, member, true)
}

/// Run a member with optional automatic collection on its VDisk.
pub fn serve_with_gc(root: impl AsRef<Path>, member: Member, automatic_gc: bool) -> io::Result<()> {
    serve_with_workers(root, member, automatic_gc, DEFAULT_RPC_WORKERS)
}

pub const DEFAULT_RPC_WORKERS: usize = 4;

/// Bound the number of simultaneous client RPCs per member (1 to 16).
pub fn serve_with_workers(
    root: impl AsRef<Path>,
    member: Member,
    automatic_gc: bool,
    workers: usize,
) -> io::Result<()> {
    if !(1..=16).contains(&workers) {
        return Err(crate::invalid_input(
            "RPC worker count must be between 1 and 16",
        ));
    }
    server::serve(private_root(root.as_ref())?, member, automatic_gc, workers)
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Request {
    Status,
    Fence {
        tablet: u64,
        expected_epoch: u64,
        request_id: u64,
    },
    Put {
        key: BlobKey,
        epoch: u64,
        bytes: Vec<u8>,
    },
    Get {
        key: BlobKey,
    },
    Repair {
        target: Member,
        after: Option<BlobKey>,
    },
    /// Observe the epoch and highest published key together at a read barrier.
    TabletHead {
        tablet: u64,
    },
    /// As TabletHead, with the latest committed snapshot in the same view.
    TabletRecovery {
        tablet: u64,
    },
    /// Appends a checkpoint blob at the next key and publishes its pointer.
    PutSnapshot {
        key: BlobKey,
        epoch: u64,
        bytes: Vec<u8>,
    },
    CompactTablet {
        tablet: u64,
        epoch: u64,
        snapshot_key: u64,
    },
    CollectGarbage {
        target: Member,
        after: Option<u64>,
    },
    /// Save this member's applied metadata and compact its local Raft log.
    CheckpointRaft,
    StageSst {
        tablet: u64,
        epoch: u64,
        base: Option<u64>,
        bytes: Vec<u8>,
    },
    PublishSst {
        tablet: u64,
        epoch: u64,
        base: Option<u64>,
        checkpoint: SstCheckpoint,
        blocks: Vec<u64>,
    },
    RecoverSst {
        tablet: u64,
    },
    /// Internal DataShard operation. Submit only after the catalog switch commits.
    RetireTablet {
        tablet: u64,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Response {
    /// A routing hint, not a quorum-backed claim of leadership.
    Status {
        leader: Option<Member>,
        term: u64,
    },
    NotLeader {
        leader: Option<Member>,
    },
    Fenced(u64),
    Stored(Blob),
    Data(Option<Vec<u8>>),
    Repaired {
        copied: usize,
        next: Option<BlobKey>,
    },
    Rejected(Rejection),
    Unavailable,
    OutcomeUnknown,
    InvalidInput,
    TabletHead {
        epoch: u64,
        last_key: Option<u64>,
    },
    TabletRecovery {
        epoch: u64,
        last_key: Option<u64>,
        snapshot_key: Option<u64>,
    },
    Compacted {
        before: u64,
    },
    GarbageCollected {
        processed: usize,
        next: Option<u64>,
    },
    RaftCheckpoint {
        index: u64,
    },
    RaftSnapshotTooLarge,
    SstStaged(u64),
    SstPublished(SstCheckpoint),
    SstRecovery {
        epoch: u64,
        last_key: Option<u64>,
        snapshot_key: Option<u64>,
        checkpoint: Option<SstCheckpoint>,
        staged_blocks: usize,
    },
    TabletRetired,
}

/// Send a single request to a member. Follow `NotLeader` or probe `Status`
/// on other members after a failure. A transport error may lose a write reply.
pub fn call(root: impl AsRef<Path>, member: Member, request: &Request) -> io::Result<Response> {
    exchange(&socket(root.as_ref(), 'c', member), request, CLIENT_TIMEOUT)
}

pub(crate) fn private_root(root: &Path) -> io::Result<PathBuf> {
    let root = root.canonicalize()?;
    let metadata = fs::metadata(&root)?;
    if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "local cluster needs a private directory (chmod 700)",
        ));
    }
    Ok(root)
}

fn socket(root: &Path, kind: char, member: Member) -> PathBuf {
    root.join(format!("{kind}{}.sock", member.raft_id()))
}

pub(crate) fn exchange<T: Serialize, R: DeserializeOwned>(
    path: &Path,
    request: &T,
    timeout: Duration,
) -> io::Result<R> {
    let mut stream = UnixStream::connect(path)?;
    set_timeouts(&stream, timeout)?;
    send(&mut stream, request)?;
    receive(&mut stream)
}

pub(crate) fn set_timeouts(stream: &UnixStream, timeout: Duration) -> io::Result<()> {
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))
}

pub(crate) fn send(stream: &mut UnixStream, value: &impl Serialize) -> io::Result<()> {
    let bytes = postcard::to_allocvec(value).map_err(super::raft_node::other)?;
    if bytes.len() > MAX_FRAME {
        return Err(invalid_data("local RPC frame is too large"));
    }
    stream.write_all(&(bytes.len() as u32).to_le_bytes())?;
    stream.write_all(&bytes)
}

pub(crate) fn receive<T: DeserializeOwned>(stream: &mut UnixStream) -> io::Result<T> {
    let mut header = [0; 4];
    stream.read_exact(&mut header)?;
    let len = u32::from_le_bytes(header) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(invalid_data("invalid local RPC frame length"));
    }
    let mut bytes = vec![0; len];
    stream.read_exact(&mut bytes)?;
    let (value, trailing) = postcard::take_from_bytes(&bytes).map_err(super::raft_node::other)?;
    if !trailing.is_empty() {
        return Err(invalid_data("trailing local RPC bytes"));
    }
    Ok(value)
}

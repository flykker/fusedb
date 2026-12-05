//! A fixed three-member group over isolated TCP.

pub(crate) mod metrics;
mod network;
mod server;

pub use metrics::Metrics;

use std::fs::{self, DirBuilder, File};
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::{Blob, BlobKey, Member, Rejection, SstCheckpoint};
use crate::DEFAULT_SEGMENT_BYTES;

use network::{Addresses, Lane};

const MAX_FRAME: usize = DEFAULT_SEGMENT_BYTES as usize + 64 * 1024;
const CLIENT_TIMEOUT: Duration = Duration::from_secs(15);

/// Bootstrap three local members with distinct loopback endpoints for development.
pub fn init(root: impl AsRef<Path>) -> io::Result<()> {
    let root = root.as_ref();
    let mut listeners = Vec::new();
    let mut config = String::new();
    use std::fmt::Write as _;
    for id in 1..=3 {
        write!(config, "{id}").unwrap();
        for _ in 0..4 {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
            write!(config, " {}", listener.local_addr()?).unwrap();
            listeners.push(listener);
        }
        config.push('\n');
    }
    DirBuilder::new().mode(0o700).create(root)?;
    super::group::Group::create(root)?;
    let path = root.join("members.conf");
    fs::write(&path, config)?;
    File::open(path)?.sync_all()?;
    File::open(root)?.sync_all()?;
    sync_parent(root)
}

/// Bootstrap only the local member of a three-host group.
pub fn init_member(root: impl AsRef<Path>, member: Member) -> io::Result<()> {
    let root = root.as_ref();
    DirBuilder::new().mode(0o700).create(root)?;
    let path = member_path(root, member);
    fs::create_dir(&path)?;
    drop(super::raft_node::Node::open(&path, member, true)?);
    File::open(root)?.sync_all()?;
    sync_parent(root)
}

fn sync_parent(root: &Path) -> io::Result<()> {
    File::open(
        root.canonicalize()?
            .parent()
            .expect("new cluster root has a parent"),
    )?
    .sync_all()
}

fn member_path(root: &Path, member: Member) -> PathBuf {
    root.join(format!("member-{}", member.raft_id()))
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

pub(crate) struct ServeOptions {
    pub automatic_gc: bool,
    pub workers: usize,
    pub replica_batch: bool,
}

/// Bound the number of simultaneous client RPCs per member (1 to 16).
pub fn serve_with_workers(
    root: impl AsRef<Path>,
    member: Member,
    automatic_gc: bool,
    workers: usize,
) -> io::Result<()> {
    serve_with_local(
        root.as_ref(),
        member,
        ServeOptions {
            automatic_gc,
            workers,
            replica_batch: true,
        },
        &AtomicBool::new(false),
        None::<fn(Client, &AtomicBool) -> io::Result<()>>,
    )
}

pub(crate) fn serve_with_local(
    root: &Path,
    member: Member,
    options: ServeOptions,
    shutdown: &AtomicBool,
    companion: Option<impl FnOnce(Client, &AtomicBool) -> io::Result<()> + Send>,
) -> io::Result<()> {
    if !(1..=16).contains(&options.workers) {
        return Err(crate::invalid_input(
            "RPC worker count must be between 1 and 16",
        ));
    }
    let root = private_root(root)?;
    let addresses = Arc::new(Addresses::read(&root)?);
    server::serve(&root, addresses, member, options, shutdown, companion)
}

/// Route typed requests to the colocated member and use gRPC for remote members.
#[derive(Clone)]
pub(crate) struct Client {
    addresses: Arc<Addresses>,
    local: Option<server::Client>,
}

impl Client {
    pub(crate) fn connect(root: &Path) -> io::Result<Self> {
        Ok(Self {
            addresses: Arc::new(Addresses::read(root)?),
            local: None,
        })
    }

    pub(crate) fn local_member(&self) -> Option<Member> {
        self.local.as_ref().map(|client| client.member)
    }

    pub(crate) fn request(&self, member: Member, request: &Request) -> io::Result<Response> {
        if let Some(client) = &self.local
            && member == client.member
        {
            return client.admit(request);
        }
        network::exchange(
            &self.addresses,
            member,
            Lane::Client,
            request,
            CLIENT_TIMEOUT,
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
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
    /// Internal inventory sweep. Raft rechecks every candidate at apply time.
    RetireUnpublished {
        ids: Vec<u64>,
    },
    Metrics,
    PublishAppends(Vec<super::JournalAppend>),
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
    UnpublishedRetired,
    Metrics(Metrics),
    AppendsPublished,
}

/// Send a single request to a member. Follow `NotLeader` or probe `Status`
/// on other members after a failure. A transport error may lose a write reply.
pub fn call(root: impl AsRef<Path>, member: Member, request: &Request) -> io::Result<Response> {
    Client::connect(root.as_ref())?.request(member, request)
}

/// Static endpoints for diagnostics, in RAFT, SNAPSHOT, PEER, CLIENT order.
pub fn endpoints(root: impl AsRef<Path>, member: Member) -> io::Result<[SocketAddr; 4]> {
    let addresses = Addresses::read(root.as_ref())?;
    Ok([Lane::Raft, Lane::Snapshot, Lane::Peer, Lane::Client]
        .map(|lane| addresses.get(member, lane)))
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

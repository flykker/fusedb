//! A fixed three-member Raft group and direct journal replicas over isolated TCP.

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
    for member in Member::ALL {
        super::journal::Replica::init(&member_path(root, member))?;
    }
    let path = root.join("members.conf");
    fs::write(&path, config)?;
    File::open(path)?.sync_all()?;
    File::open(root)?.sync_all()?;
    sync_parent(root)
}

/// Bootstrap the local member. Member 4 hosts direct journals only.
pub fn init_member(root: impl AsRef<Path>, member: Member) -> io::Result<()> {
    let root = root.as_ref();
    DirBuilder::new().mode(0o700).create(root)?;
    let path = member_path(root, member);
    fs::create_dir(&path)?;
    if Member::ALL.contains(&member) {
        drop(super::raft_node::Node::open(&path, member, true)?);
    }
    super::journal::Replica::init(&path)?;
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

pub(super) fn member_path(root: &Path, member: Member) -> PathBuf {
    root.join(format!("member-{}", member.raft_id()))
}

/// Copy an offline three-member direct KV journal to a fresh local cluster.
/// Supply the root of each source replica in member order (repeat a shared root).
pub fn migrate_kv_journal(target: &Path, sources: [&Path; 3]) -> io::Result<()> {
    let target = private_root(target)?;
    endpoints(&target, Member::Four)?;
    super::journal::migrate_kv(sources, &target)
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
    journal: Option<Arc<super::journal::Replica>>,
}

impl Client {
    pub(crate) fn start_journal_generation(
        &self,
        tablet: u64,
        observed: u64,
    ) -> io::Result<super::journal::Generation> {
        self.journal
            .as_ref()
            .ok_or_else(|| io::Error::other("journal owner requires a local replica"))?
            .start(tablet, observed)
    }

    pub(crate) fn journal_members(&self, tablet: u64) -> Option<(Member, [Member; 3], bool)> {
        let replica = self.journal.as_ref()?;
        Some((
            replica.member(),
            replica.members(tablet)?,
            replica.configured_group(tablet).is_some(),
        ))
    }

    pub(crate) fn journal_request(
        &self,
        member: Member,
        request: super::journal::Request,
    ) -> super::journal::Response {
        if let Some(replica) = &self.journal
            && member == replica.member()
        {
            return replica.respond(request);
        }
        self.start_remote_journal(member, request)()
    }

    pub(crate) fn start_remote_journal(
        &self,
        member: Member,
        request: super::journal::Request,
    ) -> impl FnOnce() -> super::journal::Response + use<> {
        use super::journal::Request;
        use super::journal::Response;
        let maintenance = matches!(
            request,
            Request::InstallCheckpoint { .. }
                | Request::Collect { .. }
                | Request::Repair { .. }
                | Request::Probe { .. }
                | Request::ProbeCheckpoint { .. }
        );
        let group = self
            .journal
            .as_ref()
            .and_then(|replica| replica.configured_group(request.tablet_generation().0));
        let request = match group {
            Some(group) => server::PeerRequest::PlacedTabletJournal(group, request),
            None => server::PeerRequest::TabletJournal(request),
        };
        let exchange = network::start_exchange::<_, server::PeerResponse>(
            &self.addresses,
            member,
            Lane::Peer,
            &request,
            Duration::from_secs(if maintenance { 3 } else { 1 }),
        );
        move || match exchange.and_then(network::Exchange::wait) {
            Ok(server::PeerResponse::TabletJournal(reply)) => reply,
            Err(error) if maintenance => {
                eprintln!("tablet journal maintenance RPC to {member:?}: {error}");
                Response::Unavailable
            }
            _ => Response::Unavailable,
        }
    }

    pub(crate) fn connect(root: &Path) -> io::Result<Self> {
        Ok(Self {
            addresses: Arc::new(Addresses::read(root)?),
            local: None,
            journal: None,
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
}

/// Send a single request to a member. Follow `NotLeader` or probe `Status`
/// on other members after a failure. A transport error may lose a write reply.
pub fn call(root: impl AsRef<Path>, member: Member, request: &Request) -> io::Result<Response> {
    Client::connect(root.as_ref())?.request(member, request)
}

/// Static endpoints for diagnostics, in RAFT, SNAPSHOT, PEER, CLIENT order.
pub fn endpoints(root: impl AsRef<Path>, member: Member) -> io::Result<[SocketAddr; 4]> {
    let addresses = Addresses::read(root.as_ref())?;
    Ok([
        addresses.get(member, Lane::Raft)?,
        addresses.get(member, Lane::Snapshot)?,
        addresses.get(member, Lane::Peer)?,
        addresses.get(member, Lane::Client)?,
    ])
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

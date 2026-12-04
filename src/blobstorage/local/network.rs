use std::collections::{HashMap, HashSet};
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use serde::{Serialize, de::DeserializeOwned};
use tokio::runtime::Runtime;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, Sleep};
use tokio_stream::Stream;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};

use super::metrics::Failure;
use super::{MAX_FRAME, Member};
use crate::{invalid_data, invalid_input};

pub(super) mod wire {
    tonic::include_proto!("fusedb.storage.v1");
}

use wire::blob_storage_client::BlobStorageClient;
use wire::blob_storage_server::{BlobStorage, BlobStorageServer};
use wire::{Accepted, Frame};

const CHUNK: usize = 64 * 1024;
// Raft's append target is 256 KiB, but raft-rs always sends at least one
// entry. PublishSst can carry up to 100,000 encoded physical IDs.
pub(super) const MAX_CONTROL: usize = 2 * 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_millis(250);
pub(super) const BULK_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CACHED_CHANNELS: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lane {
    Raft,
    Snapshot,
    Peer,
    Client,
}

#[derive(Clone)]
pub(super) struct Addresses([[SocketAddr; 4]; 3]);

impl Addresses {
    pub(super) fn read(root: &Path) -> io::Result<Self> {
        let path = root.join("members.conf");
        let text = std::fs::read_to_string(&path).map_err(|error| {
            io::Error::new(error.kind(), format!("{}: {error}", path.display()))
        })?;
        let invalid = || {
            invalid_input(&format!(
                "{}: expected one row per member: ID RAFT SNAPSHOT PEER CLIENT (numeric IP:port)",
                path.display()
            ))
        };
        let mut members = [None; 3];
        let mut seen = HashSet::new();
        for line in text.lines() {
            let line = line.split('#').next().unwrap_or_default();
            let fields: Vec<_> = line.split_whitespace().collect();
            let [id, endpoints @ ..] = fields.as_slice() else {
                continue;
            };
            let member = id
                .parse()
                .ok()
                .and_then(Member::from_id)
                .ok_or_else(invalid)?;
            let addresses: [SocketAddr; 4] = endpoints
                .iter()
                .map(|value| value.parse())
                .collect::<Result<Vec<_>, _>>()
                .ok()
                .and_then(|addresses| addresses.try_into().ok())
                .ok_or_else(invalid)?;
            for addr in addresses {
                if addr.ip().is_unspecified()
                    || addr.ip().is_multicast()
                    || addr.port() == 0
                    || !seen.insert(addr)
                {
                    return Err(invalid());
                }
            }
            if members[member.raft_id() as usize - 1]
                .replace(addresses)
                .is_some()
            {
                return Err(invalid());
            }
        }
        match members {
            [Some(one), Some(two), Some(three)] => Ok(Self([one, two, three])),
            _ => Err(invalid()),
        }
    }

    pub(super) fn get(&self, member: Member, lane: Lane) -> SocketAddr {
        self.0[member.raft_id() as usize - 1][lane as usize]
    }
}

static RUNTIME: LazyLock<io::Result<Runtime>> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
});
static CHANNELS: LazyLock<Mutex<HashMap<SocketAddr, Channel>>> = LazyLock::new(Mutex::default);

fn runtime() -> io::Result<&'static Runtime> {
    RUNTIME.as_ref().map_err(io::Error::other)
}

fn connection(address: SocketAddr) -> BlobStorageClient<Channel> {
    let mut channels = CHANNELS.lock().unwrap();
    if channels.len() >= MAX_CACHED_CHANNELS && !channels.contains_key(&address) {
        channels.clear();
    }
    let channel = channels.entry(address).or_insert_with(|| {
        Endpoint::from_shared(format!("http://{address}"))
            .expect("address is a SocketAddr")
            .connect_timeout(CONNECT_TIMEOUT)
            .tcp_nodelay(true)
            .connect_lazy()
    });
    BlobStorageClient::new(channel.clone()).max_decoding_message_size(CHUNK + 16)
}

pub(super) fn send_raft(
    addresses: &Addresses,
    member: Member,
    bytes: Vec<u8>,
    snapshot: bool,
    timeout: Duration,
) -> io::Result<()> {
    let lane = if snapshot { Lane::Snapshot } else { Lane::Raft };
    call(
        addresses.get(member, lane),
        timeout,
        move |mut client| async move {
            if snapshot {
                client
                    .snapshot(with_timeout(frames(bytes), timeout))
                    .await?;
            } else {
                client
                    .raft(with_timeout(Frame { payload: bytes }, timeout))
                    .await?;
            }
            Ok(())
        },
    )
}

pub(super) fn exchange<T: Serialize, R: DeserializeOwned>(
    addresses: &Addresses,
    member: Member,
    lane: Lane,
    value: &T,
    timeout: Duration,
) -> io::Result<R> {
    let bytes = serialize(value)?;
    let response = call(
        addresses.get(member, lane),
        timeout,
        move |mut client| async move {
            let request = with_timeout(frames(bytes), timeout);
            let stream = match lane {
                Lane::Peer => client.peer(request).await?,
                Lane::Client => client.client(request).await?,
                _ => unreachable!(),
            };
            assemble(stream.into_inner()).await
        },
    )?;
    deserialize(&response)
}

fn call<R: Send + 'static, F>(
    address: SocketAddr,
    timeout: Duration,
    operation: impl FnOnce(BlobStorageClient<Channel>) -> F + Send + 'static,
) -> io::Result<R>
where
    F: Future<Output = Result<R, Status>> + Send + 'static,
{
    // Allow synchronous API users to call from outside or inside a Tokio task.
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    let runtime = runtime()?;
    runtime.spawn(async move {
        let result = tokio::time::timeout(timeout, operation(connection(address))).await;
        let _ = send.send(result);
    });
    receive
        .recv()
        .map_err(io::Error::other)?
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "BlobStorage RPC deadline"))?
        .map_err(io::Error::other)
}

fn with_timeout<T>(body: T, timeout: Duration) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(timeout);
    request
}

pub(crate) fn serialize(value: &impl Serialize) -> io::Result<Vec<u8>> {
    let bytes = postcard::to_allocvec(value).map_err(io::Error::other)?;
    if bytes.len() > MAX_FRAME {
        return Err(invalid_data("BlobStorage payload too large"));
    }
    Ok(bytes)
}

pub(crate) fn deserialize<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    let (value, tail) = postcard::take_from_bytes(bytes).map_err(io::Error::other)?;
    if !tail.is_empty() {
        return Err(invalid_data("trailing BlobStorage payload bytes"));
    }
    Ok(value)
}

struct Chunks {
    bytes: Vec<u8>,
    offset: usize,
}

impl Iterator for Chunks {
    type Item = Frame;
    fn next(&mut self) -> Option<Frame> {
        if self.offset >= self.bytes.len() {
            return None;
        }
        let end = (self.offset + CHUNK).min(self.bytes.len());
        let payload = self.bytes[self.offset..end].to_vec();
        self.offset = end;
        Some(Frame { payload })
    }
}

fn frames(bytes: Vec<u8>) -> tokio_stream::Iter<Chunks> {
    tokio_stream::iter(Chunks { bytes, offset: 0 })
}

async fn assemble(stream: Streaming<Frame>) -> Result<Vec<u8>, Status> {
    read_stream(stream, None).await.map(|(bytes, _)| bytes)
}

async fn read_stream(
    mut stream: Streaming<Frame>,
    budget: Option<&Arc<Semaphore>>,
) -> Result<(Vec<u8>, Option<OwnedSemaphorePermit>), Status> {
    let mut bytes = Vec::new();
    let mut reserved: Option<OwnedSemaphorePermit> = None;
    while let Some(frame) = stream.message().await? {
        if frame.payload.is_empty()
            || frame.payload.len() > CHUNK
            || bytes.len() + frame.payload.len() > MAX_FRAME
        {
            return Err(Status::invalid_argument(
                "invalid BlobStorage chunk or total size",
            ));
        }
        if let Some(budget) = budget {
            let permit = budget
                .clone()
                .try_acquire_many_owned(frame.payload.len() as u32)
                .map_err(|_| {
                    Failure::PeerBusy.increment();
                    Status::resource_exhausted("BlobStorage peer payload budget exhausted")
                })?;
            if let Some(reserved) = &mut reserved {
                reserved.merge(permit);
            } else {
                reserved = Some(permit);
            }
        }
        bytes.extend_from_slice(&frame.payload);
    }
    Ok((bytes, reserved))
}

struct ReplyStream {
    chunks: Chunks,
    deadline: Pin<Box<Sleep>>,
    permit: Option<OwnedSemaphorePermit>,
}

impl Stream for ReplyStream {
    type Item = Result<Frame, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.permit.is_none() {
            return Poll::Ready(None);
        }
        if self.deadline.as_mut().poll(cx).is_ready() {
            self.permit.take();
            self.chunks.bytes = Vec::new();
            return Poll::Ready(Some(Err(Status::deadline_exceeded(
                "BlobStorage reply deadline",
            ))));
        }
        let next = self.chunks.next();
        if next.is_none() {
            self.permit.take();
        }
        Poll::Ready(next.map(Ok))
    }
}

type Handler = dyn Fn(Vec<u8>) -> io::Result<Vec<u8>> + Send + Sync;

struct Service {
    lane: Lane,
    slots: Arc<Semaphore>,
    handle: Arc<Handler>,
    timeout: Duration,
    peer_budget: Option<Arc<Semaphore>>,
}

impl Service {
    fn admit(&self, lane: Lane) -> Result<tokio::sync::OwnedSemaphorePermit, Status> {
        if self.lane != lane {
            return Err(Status::unimplemented("wrong BlobStorage endpoint"));
        }
        self.slots.clone().try_acquire_owned().map_err(|_| {
            match lane {
                Lane::Client => Failure::ClientBusy.increment(),
                Lane::Peer => Failure::PeerBusy.increment(),
                _ => (),
            }
            Status::resource_exhausted("BlobStorage endpoint busy")
        })
    }

    async fn exchange(
        &self,
        lane: Lane,
        stream: Streaming<Frame>,
    ) -> Result<Response<ReplyStream>, Status> {
        let permit = self.admit(lane)?;
        let deadline = Instant::now() + self.timeout;
        let (bytes, payload) = read_stream(stream, self.peer_budget.as_ref()).await?;
        let handle = self.handle.clone();
        let (bytes, permit) = tokio::task::spawn_blocking(move || {
            let _payload = payload;
            handle(bytes).map(|bytes| (bytes, permit))
        })
        .await
        .map_err(|_| Status::internal("BlobStorage worker failed"))?
        .map_err(status)?;
        // Tonic's service timeout ends at response headers. Keep checking the
        // deadline while streaming the reply and hold admission until it ends.
        Ok(Response::new(ReplyStream {
            chunks: Chunks { bytes, offset: 0 },
            deadline: Box::pin(tokio::time::sleep_until(deadline)),
            permit: Some(permit),
        }))
    }
}

fn status(error: io::Error) -> Status {
    Status::unavailable(error.to_string())
}

#[tonic::async_trait]
impl BlobStorage for Service {
    type PeerStream = ReplyStream;
    type ClientStream = ReplyStream;

    async fn raft(&self, request: Request<Frame>) -> Result<Response<Accepted>, Status> {
        let _permit = self.admit(Lane::Raft)?;
        let bytes = request.into_inner().payload;
        if bytes.len() > MAX_CONTROL {
            return Err(Status::invalid_argument("Raft message too large"));
        }
        (self.handle)(bytes).map_err(status)?;
        Ok(Response::new(Accepted {}))
    }

    async fn snapshot(
        &self,
        request: Request<Streaming<Frame>>,
    ) -> Result<Response<Accepted>, Status> {
        let permit = self.admit(Lane::Snapshot)?;
        let bytes = assemble(request.into_inner()).await?;
        let handle = self.handle.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            handle(bytes)
        })
        .await
        .map_err(|_| Status::internal("snapshot worker failed"))?
        .map_err(status)?;
        Ok(Response::new(Accepted {}))
    }

    async fn peer(
        &self,
        request: Request<Streaming<Frame>>,
    ) -> Result<Response<Self::PeerStream>, Status> {
        self.exchange(Lane::Peer, request.into_inner()).await
    }

    async fn client(
        &self,
        request: Request<Streaming<Frame>>,
    ) -> Result<Response<Self::ClientStream>, Status> {
        self.exchange(Lane::Client, request.into_inner()).await
    }
}

pub(super) fn handler<T: DeserializeOwned, R: Serialize>(
    f: impl Fn(T) -> R + Send + Sync + 'static,
) -> impl Fn(Vec<u8>) -> io::Result<Vec<u8>> + Send + Sync + 'static {
    move |bytes| serialize(&f(deserialize(&bytes)?))
}

pub(super) struct Listener(tokio::task::JoinHandle<Result<(), tonic::transport::Error>>);

impl Drop for Listener {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(super) fn listen(
    address: SocketAddr,
    lane: Lane,
    slots: usize,
    timeout: Duration,
    handle: impl Fn(Vec<u8>) -> io::Result<Vec<u8>> + Send + Sync + 'static,
) -> io::Result<Listener> {
    listen_with_slots(
        address,
        lane,
        Arc::new(Semaphore::new(slots)),
        timeout,
        handle,
    )
}

pub(super) fn listen_with_slots(
    address: SocketAddr,
    lane: Lane,
    slots: Arc<Semaphore>,
    timeout: Duration,
    handle: impl Fn(Vec<u8>) -> io::Result<Vec<u8>> + Send + Sync + 'static,
) -> io::Result<Listener> {
    let listener = TcpListener::bind(address)?;
    listener.set_nonblocking(true)?;
    let runtime = runtime()?;
    let _context = runtime.enter();
    let incoming = TcpListenerStream::new(tokio::net::TcpListener::from_std(listener)?);
    let service = Service {
        lane,
        slots,
        handle: Arc::new(handle),
        timeout,
        peer_budget: (lane == Lane::Peer)
            .then(|| Arc::new(Semaphore::new(MAX_FRAME + 4 * 1024 * 1024))),
    };
    Ok(Listener(runtime.spawn(async move {
        Server::builder()
            .timeout(timeout)
            .tcp_nodelay(true)
            .add_service(BlobStorageServer::new(service).max_decoding_message_size(
                if lane == Lane::Raft {
                    MAX_CONTROL + 16
                } else {
                    CHUNK + 16
                },
            ))
            .serve_with_incoming(incoming)
            .await
    })))
}

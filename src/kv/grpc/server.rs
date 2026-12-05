use std::io;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use tokio::sync::{Semaphore, oneshot, watch};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Server;
use tonic::{Request as RpcRequest, Response, Status};

use crate::blobstorage::local as storage;
use crate::blobstorage::local::metrics::Timer;
use crate::kv::local::{
    LEASE_POLL_INTERVAL, MAINTENANCE_INTERVAL, OVERSIZED_RETRY_INTERVAL, PreparedCheckpoint,
    RETRY_INTERVAL, ResponseBody, Routes, Tablet,
};
use crate::kv::{
    Error, Event, LeaseCommand, Mutation, Reply, Request, Txn, valid_key, validate_range,
};

use super::{MAX_MESSAGE, Options, TIMEOUT, status, wire};
use wire::key_value_server::{KeyValue, KeyValueServer};

const MAX_IN_FLIGHT: usize = 64;
const MAX_WATCHES: usize = 16;
const WATCH_POLL_INTERVAL: Duration = Duration::from_millis(250);
const TABLET_QUEUE: usize = 8;
const POLL_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) struct Bound {
    listener: TcpListener,
    routes: Routes,
    snapshot_entries: u64,
}

impl Bound {
    pub(crate) fn bind(options: Options) -> io::Result<Self> {
        if options.address.ip().is_unspecified() || options.address.ip().is_multicast() {
            return Err(crate::invalid_input(
                "KV gRPC requires a concrete unicast address",
            ));
        }
        let routes = Routes::new(options.first_tablet, options.splits)?;
        if routes
            .tablets()
            .any(|id| !(1..crate::datashard::CATALOG).contains(&id))
        {
            return Err(crate::invalid_input("KV tablet IDs must be in 1..2^63"));
        }
        let listener = TcpListener::bind(options.address)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            routes,
            snapshot_entries: options.snapshot_entries,
        })
    }

    pub(crate) fn serve(self, storage: storage::Client, shutdown: &AtomicBool) -> io::Result<()> {
        let stop_startup = AtomicBool::new(false);
        thread::scope(|owners| {
            let result = (|| {
                let (started, readiness) = mpsc::channel();
                let mut workers = Vec::new();
                for tablet in self.routes.tablets() {
                    let (send, receive) = mpsc::sync_channel(TABLET_QUEUE);
                    let started = started.clone();
                    let storage = storage.clone();
                    let stop_startup = &stop_startup;
                    let snapshot_entries = self.snapshot_entries;
                    thread::Builder::new()
                        .name(format!("kv-{tablet}"))
                        .spawn_scoped(owners, move || {
                            match open_tablet(storage, tablet, shutdown, stop_startup) {
                                Ok(owner) => {
                                    if started.send(Ok(())).is_ok() {
                                        drop(started);
                                        run_tablet(owner, receive, snapshot_entries, shutdown);
                                    }
                                }
                                Err(error) => {
                                    let _ = started.send(Err(error));
                                }
                            }
                        })?;
                    workers.push(send);
                }
                drop(started);
                for _ in 0..workers.len() {
                    readiness.recv().map_err(io::Error::other)??;
                }
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(serve_grpc(self.listener, self.routes, workers, shutdown))
            })();
            stop_startup.store(true, Ordering::Relaxed);
            match result {
                Err(error)
                    if error.kind() == io::ErrorKind::Interrupted
                        && shutdown.load(Ordering::Relaxed) =>
                {
                    Ok(())
                }
                result => result,
            }
        })
    }
}

fn open_tablet(
    storage: storage::Client,
    tablet: u64,
    shutdown: &AtomicBool,
    stop: &AtomicBool,
) -> io::Result<Tablet> {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !shutdown.load(Ordering::Relaxed) && !stop.load(Ordering::Relaxed) {
        match Tablet::open_kv(storage.clone(), tablet) {
            Ok(owner) => return Ok(owner),
            Err(Error::Unavailable | Error::OutcomeUnknown) if Instant::now() < deadline => {
                thread::sleep(MAINTENANCE_INTERVAL);
            }
            Err(error) => {
                return Err(io::Error::other(format!(
                    "opening KV tablet {tablet}: {error:?}"
                )));
            }
        }
    }
    Err(io::Error::new(
        io::ErrorKind::Interrupted,
        "KV startup stopped",
    ))
}

struct Work {
    request: Request,
    reply: oneshot::Sender<ResponseBody>,
    queued_at: Instant,
}

fn run_tablet(
    owner: Tablet,
    receive: mpsc::Receiver<Work>,
    snapshot_entries: u64,
    shutdown: &AtomicBool,
) {
    let stop_checkpoint = AtomicBool::new(false);
    thread::scope(|scope| {
        run_tablet_loop(
            owner,
            receive,
            snapshot_entries,
            shutdown,
            scope,
            &stop_checkpoint,
        );
        stop_checkpoint.store(true, Ordering::Relaxed);
    });
}

fn run_tablet_loop<'scope, 'env>(
    mut owner: Tablet,
    receive: mpsc::Receiver<Work>,
    snapshot_entries: u64,
    shutdown: &AtomicBool,
    scope: &'scope thread::Scope<'scope, 'env>,
    stop_checkpoint: &'env AtomicBool,
) {
    let mut checkpoint: Option<thread::ScopedJoinHandle<'_, Result<PreparedCheckpoint, Error>>> =
        None;
    let mut next_maintenance = Instant::now();
    let mut automatic = snapshot_entries != 0;
    let mut next_expiration = Instant::now();
    let mut expire = true;
    while !shutdown.load(Ordering::Relaxed) {
        let due = automatic && checkpoint.is_none() && owner.maintenance_due(snapshot_entries);
        let wait = if due {
            POLL_INTERVAL.min(next_maintenance.saturating_duration_since(Instant::now()))
        } else {
            POLL_INTERVAL
        };
        match receive.recv_timeout(wait) {
            Ok(work) if !work.reply.is_closed() && !shutdown.load(Ordering::Relaxed) => {
                Timer::KvShardQueue.record(work.queued_at);
                let _ = work.reply.send(owner.handle(work.request));
            }
            Ok(_) | Err(mpsc::RecvTimeoutError::Timeout) => (),
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
        if shutdown.load(Ordering::Relaxed) {
            break;
        }
        if expire && owner.leases_need_attention() && Instant::now() >= next_expiration {
            let delay = match owner.maintain_leases() {
                Ok(()) => LEASE_POLL_INTERVAL,
                Err(Error::StaleEpoch { .. }) => {
                    expire = false;
                    automatic = false;
                    continue;
                }
                Err(_) => RETRY_INTERVAL,
            };
            next_expiration = Instant::now() + delay;
        }
        let result = if checkpoint
            .as_ref()
            .is_some_and(thread::ScopedJoinHandle::is_finished)
        {
            let prepared = checkpoint.take().unwrap().join().unwrap();
            Some(
                prepared
                    .and_then(|prepared| owner.publish_checkpoint(prepared))
                    .map(|_| ()),
            )
        } else if automatic
            && checkpoint.is_none()
            && Instant::now() >= next_maintenance
            && owner.maintenance_due(snapshot_entries)
        {
            match owner.checkpoint_job(snapshot_entries) {
                Ok(Some(job)) => match thread::Builder::new()
                    .name("kv-checkpoint".into())
                    .spawn_scoped(scope, move || job.prepare(stop_checkpoint))
                {
                    Ok(worker) => {
                        checkpoint = Some(worker);
                        None
                    }
                    Err(_) => Some(Err(Error::Unavailable)),
                },
                Ok(None) => Some(Ok(())),
                Err(error) => Some(Err(error)),
            }
        } else {
            None
        };
        if let Some(result) = result {
            let delay = match result {
                Ok(()) => MAINTENANCE_INTERVAL,
                Err(Error::StaleEpoch { .. }) => {
                    automatic = false;
                    continue;
                }
                Err(Error::SnapshotTooLarge) => OVERSIZED_RETRY_INTERVAL,
                Err(_) => RETRY_INTERVAL,
            };
            next_maintenance = Instant::now() + delay;
        }
    }
}

async fn serve_grpc(
    listener: TcpListener,
    routes: Routes,
    workers: Vec<mpsc::SyncSender<Work>>,
    shutdown: &AtomicBool,
) -> io::Result<()> {
    let incoming = TcpListenerStream::new(tokio::net::TcpListener::from_std(listener)?);
    let (stop, stopped) = watch::channel(false);
    let service = KeyValueServer::new(Service::new(routes, workers, stopped))
        .max_decoding_message_size(MAX_MESSAGE)
        .max_encoding_message_size(MAX_MESSAGE);
    Server::builder()
        .max_concurrent_streams(MAX_IN_FLIGHT as u32)
        .timeout(TIMEOUT)
        .add_service(service)
        .serve_with_incoming_shutdown(incoming, async {
            while !shutdown.load(Ordering::Relaxed) {
                tokio::time::sleep(POLL_INTERVAL).await;
            }
            let _ = stop.send(true);
        })
        .await
        .map_err(io::Error::other)
}

#[derive(Clone)]
struct Service {
    tablet_calls: Arc<TabletCalls>,
    watches: Arc<Semaphore>,
    stopped: watch::Receiver<bool>,
}

struct TabletCalls {
    routes: Routes,
    workers: Vec<mpsc::SyncSender<Work>>,
    slots: Semaphore,
}

impl Service {
    fn new(
        routes: Routes,
        workers: Vec<mpsc::SyncSender<Work>>,
        stopped: watch::Receiver<bool>,
    ) -> Self {
        Self {
            tablet_calls: Arc::new(TabletCalls {
                routes,
                workers,
                slots: Semaphore::new(MAX_IN_FLIGHT),
            }),
            watches: Arc::new(Semaphore::new(MAX_WATCHES)),
            stopped,
        }
    }

    async fn call(&self, request: Request) -> Result<Reply, Status> {
        self.tablet_calls.call(request).await
    }
}

impl TabletCalls {
    async fn call(&self, request: Request) -> Result<Reply, Status> {
        let _slot = self
            .slots
            .try_acquire()
            .map_err(|_| status(Error::Overloaded))?;
        validate(&request).map_err(status)?;
        let forward = |index, request| self.forward(index, request);
        let reply = if self.workers.len() == 1 {
            forward(0, request).await
        } else {
            self.routes.handle(request, forward).await
        };
        reply.map_err(status)
    }

    async fn forward(&self, index: usize, request: Request) -> ResponseBody {
        let lost = match request {
            Request::Put { .. }
            | Request::Delete { .. }
            | Request::Txn { .. }
            | Request::Lease { .. } => Error::OutcomeUnknown,
            _ => Error::Unavailable,
        };
        let (reply, receive) = oneshot::channel();
        self.workers[index]
            .try_send(Work {
                request,
                reply,
                queued_at: Instant::now(),
            })
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => Error::Overloaded,
                mpsc::TrySendError::Disconnected(_) => Error::Unavailable,
            })?;
        receive.await.map_err(|_| lost)?
    }
}

fn validate(request: &Request) -> Result<(), Error> {
    match request {
        Request::Get { key } | Request::GetAt { key, .. } | Request::Delete { key, .. }
            if valid_key(key) =>
        {
            Ok(())
        }
        Request::Put { key, value, .. }
            if valid_key(key) && value.len() <= crate::kv::MAX_VALUE =>
        {
            Ok(())
        }
        Request::Range {
            prefix,
            after,
            limit,
        }
        | Request::RangeAt {
            prefix,
            after,
            limit,
            ..
        } => validate_range(prefix, after.as_deref(), *limit),
        Request::WatchPage { prefix, .. } if prefix.len() <= crate::kv::MAX_KEY => Ok(()),
        Request::Lease {
            route_key, command, ..
        } if valid_key(route_key) => command.validate(false),
        Request::Txn { txn, .. } => txn.validate(),
        _ => Err(Error::InvalidInput),
    }
}

#[tonic::async_trait]
impl KeyValue for Service {
    type WatchStream = ReceiverStream<Result<wire::WatchReply, Status>>;

    async fn get(
        &self,
        request: RpcRequest<wire::GetRequest>,
    ) -> Result<Response<wire::GetReply>, Status> {
        let wire::GetRequest { key, revision } = request.into_inner();
        let request = match revision {
            Some(revision) => Request::GetAt { key, revision },
            None => Request::Get { key },
        };
        match self.call(request).await? {
            Reply::Get { revision, entry } => Ok(Response::new(wire::GetReply {
                revision,
                entry: entry.map(wire::Entry::from),
            })),
            _ => Err(unexpected_reply()),
        }
    }

    async fn range(
        &self,
        request: RpcRequest<wire::RangeRequest>,
    ) -> Result<Response<wire::RangeReply>, Status> {
        let wire::RangeRequest {
            prefix,
            after,
            limit,
            revision,
        } = request.into_inner();
        let limit = limit as usize;
        let request = match revision {
            Some(revision) => Request::RangeAt {
                prefix,
                after,
                limit,
                revision,
            },
            None => Request::Range {
                prefix,
                after,
                limit,
            },
        };
        let (revision, entries, next) = match self.call(request).await? {
            Reply::Range {
                revision,
                entries,
                next,
            } => (Some(revision), entries, next),
            Reply::ShardedRange { entries, next } => (None, entries, next),
            _ => return Err(unexpected_reply()),
        };
        Ok(Response::new(wire::RangeReply {
            entries: entries.into_iter().map(wire::Entry::from).collect(),
            next,
            revision,
        }))
    }

    async fn put(
        &self,
        request: RpcRequest<wire::PutRequest>,
    ) -> Result<Response<wire::TxnReply>, Status> {
        let wire::PutRequest {
            request_id,
            key,
            value,
        } = request.into_inner();
        let request_id = request_id.ok_or_else(|| status(Error::InvalidInput))?;
        txn_reply(
            self.call(Request::Put {
                request_id,
                key,
                value,
            })
            .await?,
        )
    }

    async fn delete(
        &self,
        request: RpcRequest<wire::DeleteRequest>,
    ) -> Result<Response<wire::TxnReply>, Status> {
        let wire::DeleteRequest { request_id, key } = request.into_inner();
        let request_id = request_id.ok_or_else(|| status(Error::InvalidInput))?;
        txn_reply(self.call(Request::Delete { request_id, key }).await?)
    }

    async fn txn(
        &self,
        request: RpcRequest<wire::TxnRequest>,
    ) -> Result<Response<wire::TxnReply>, Status> {
        let wire::TxnRequest {
            request_id,
            compares,
            success,
            failure,
        } = request.into_inner();
        let request_id = request_id.ok_or_else(|| status(Error::InvalidInput))?;
        let txn = Txn {
            compares: compares
                .into_iter()
                .map(|c| crate::kv::Compare {
                    key: c.key,
                    mod_revision: c.mod_revision,
                })
                .collect(),
            success: decode_branch(success).map_err(status)?,
            failure: decode_branch(failure).map_err(status)?,
        };
        txn_reply(self.call(Request::Txn { request_id, txn }).await?)
    }

    async fn watch(
        &self,
        request: RpcRequest<wire::WatchRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let mut stopped = self.stopped.clone();
        if *stopped.borrow_and_update() {
            return Err(status(Error::Unavailable));
        }
        let slot = self
            .watches
            .clone()
            .try_acquire_owned()
            .map_err(|_| status(Error::Overloaded))?;
        let wire::WatchRequest {
            prefix,
            after_revision,
        } = request.into_inner();
        let calls = self.tablet_calls.clone();
        let first = watch_page(&calls, &prefix, after_revision).await?;
        let (send, receive) = tokio::sync::mpsc::channel(1);
        tokio::spawn(async move {
            let _slot = slot;
            tokio::select! {
                _ = stopped.changed() => (),
                _ = run_watch(calls, prefix, first, send) => (),
            }
        });
        Ok(Response::new(ReceiverStream::new(receive)))
    }

    async fn lease(
        &self,
        request: RpcRequest<wire::LeaseRequest>,
    ) -> Result<Response<wire::LeaseReply>, Status> {
        use wire::lease_request::Operation;
        let wire::LeaseRequest {
            route_key,
            request_id,
            operation,
        } = request.into_inner();
        let request_id = request_id.ok_or_else(|| status(Error::InvalidInput))?;
        let command = match operation {
            Some(Operation::GrantTtlMs(ttl_ms)) => LeaseCommand::Grant { ttl_ms },
            Some(Operation::KeepAlive(lease_id)) => LeaseCommand::KeepAlive { lease_id },
            Some(Operation::Revoke(lease_id)) => LeaseCommand::Revoke { lease_id },
            Some(Operation::Put(put)) => LeaseCommand::Put {
                lease_id: put.lease_id,
                key: route_key.clone(),
                value: put.value,
            },
            None => return Err(status(Error::InvalidInput)),
        };
        let Reply::Lease(result) = self
            .call(Request::Lease {
                route_key,
                request_id,
                command,
            })
            .await?
        else {
            return Err(unexpected_reply());
        };
        Ok(Response::new(wire::LeaseReply {
            lease_id: result.lease_id,
            deadline_ms: result.deadline_ms,
            revision: result.revision,
            changed: result.changed as u32,
        }))
    }
}

async fn watch_page(
    calls: &TabletCalls,
    prefix: &[u8],
    after_revision: Option<u64>,
) -> Result<wire::WatchReply, Status> {
    let Reply::Watch(batch) = calls
        .call(Request::WatchPage {
            prefix: prefix.to_vec(),
            after_revision,
        })
        .await?
    else {
        return Err(unexpected_reply());
    };
    Ok(wire::WatchReply {
        revision: batch.revision,
        events: batch
            .events
            .into_iter()
            .map(|event| wire::WatchEvent {
                change: Some(match event {
                    Event::Put(entry) => wire::watch_event::Change::Put(entry.into()),
                    Event::Delete { key } => wire::watch_event::Change::DeletedKey(key),
                }),
            })
            .collect(),
    })
}

async fn run_watch(
    calls: Arc<TabletCalls>,
    prefix: Vec<u8>,
    first: wire::WatchReply,
    send: tokio::sync::mpsc::Sender<Result<wire::WatchReply, Status>>,
) {
    let mut cursor = first.revision;
    let mut caught_up = first.events.is_empty();
    if send.send(Ok(first)).await.is_err() {
        return;
    }
    loop {
        if caught_up {
            tokio::time::sleep(WATCH_POLL_INTERVAL).await;
        }
        // A stalled stream cannot accumulate pages or hold a tablet queue slot.
        let Ok(permit) = send.reserve().await else {
            break;
        };
        match watch_page(&calls, &prefix, Some(cursor)).await {
            Ok(page) => {
                caught_up = page.events.is_empty();
                if page.revision != cursor {
                    cursor = page.revision;
                    permit.send(Ok(page));
                }
            }
            Err(error) => {
                permit.send(Err(error));
                break;
            }
        }
    }
}

fn decode_branch(branch: Vec<wire::Mutation>) -> Result<Vec<Mutation>, Error> {
    use wire::mutation::Operation;
    branch
        .into_iter()
        .map(|mutation| match mutation.operation {
            Some(Operation::Put(wire::Put { key, value })) => Ok(Mutation::Put { key, value }),
            Some(Operation::Delete(wire::Delete { key })) => Ok(Mutation::Delete { key }),
            None => Err(Error::InvalidInput),
        })
        .collect()
}

fn unexpected_reply() -> Status {
    Status::internal("unexpected KV reply")
}

#[allow(clippy::result_large_err)]
fn txn_reply(reply: Reply) -> Result<Response<wire::TxnReply>, Status> {
    let Reply::Txn(result) = reply else {
        return Err(unexpected_reply());
    };
    Ok(Response::new(wire::TxnReply {
        succeeded: result.succeeded,
        revision: result.revision,
        changed: result.changed as u32,
    }))
}

impl From<crate::kv::Entry> for wire::Entry {
    fn from(value: crate::kv::Entry) -> Self {
        Self {
            key: value.key,
            value: value.value,
            mod_revision: value.mod_revision,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::grpc::CallError;

    #[test]
    fn full_tablet_queue_does_not_block_requests_to_another_tablet() {
        let (left, left_work) = mpsc::sync_channel(1);
        let (right, right_work) = mpsc::sync_channel(1);
        let (reply, _receive) = oneshot::channel();
        left.try_send(Work {
            request: Request::Get { key: b"a".to_vec() },
            reply,
            queued_at: Instant::now(),
        })
        .unwrap();
        let (_stop, stopped) = watch::channel(false);
        let service = Service::new(
            Routes::new(
                100,
                vec![crate::kv::local::Split {
                    start: b"m".to_vec(),
                    tablet: 101,
                }],
            )
            .unwrap(),
            vec![left, right],
            stopped,
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let rejected = service
                .call(Request::Delete {
                    request_id: 1,
                    key: b"a".to_vec(),
                })
                .await;
            assert!(matches!(
                rejected.map_err(CallError::from),
                Err(CallError::Kv(Error::Overloaded))
            ));
        });

        thread::scope(|scope| {
            scope.spawn(move || {
                let work = right_work.recv_timeout(Duration::from_secs(1)).unwrap();
                assert!(matches!(&work.request, Request::Get { key } if key == b"z"));
                work.reply
                    .send(Ok(Reply::Get {
                        revision: 1,
                        entry: None,
                    }))
                    .unwrap();
            });
            assert_eq!(
                runtime
                    .block_on(service.call(Request::Get { key: b"z".to_vec() }))
                    .unwrap(),
                Reply::Get {
                    revision: 1,
                    entry: None
                }
            );
        });
        assert!(matches!(
            left_work.try_recv().unwrap().request,
            Request::Get { .. }
        ));
        assert!(matches!(
            left_work.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
    }
}

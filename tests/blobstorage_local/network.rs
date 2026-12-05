use super::*;
use std::io::Read;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;

use protobuf::Message as _;
use raft::eraftpb::{Message, MessageType};
use tokio_postgres::NoTls;
use tokio_postgres::types::Type as PgType;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request as RpcRequest, Response as RpcResponse, Status, Streaming};

fn reserve(ip: &str) -> TcpListener {
    TcpListener::bind((ip, 0)).unwrap()
}

#[test]
fn kv_grpc_migrates_legacy_snapshot_and_replays_disk_checkpoint_tail() {
    use fusedb::kv::grpc::Client;

    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start_all(dir.path().join("cluster"));
    cluster.leader();
    let legacy = KvProcess::start(&cluster.root, "legacy");
    let key = b"legacy".to_vec();
    let old = kv::Request::Put {
        request_id: 1,
        key: key.clone(),
        value: vec![17; 64 * 1024],
    };
    let result = eventually(
        || {
            kv::local::call(&cluster.root, "legacy", &old)
                .ok()
                .and_then(Result::ok)
        },
        "legacy owner did not write the value",
    );
    assert!(matches!(
        kv::local::call(&cluster.root, "legacy", &kv::Request::Snapshot).unwrap(),
        Ok(kv::Reply::Snapshot { key: 2, .. })
    ));
    assert_eq!(
        kv::local::call(&cluster.root, "legacy", &kv::Request::Compact).unwrap(),
        Ok(kv::Reply::Compacted { before: 2 })
    );
    drop(legacy);

    let listener = reserve("127.0.0.1");
    let address = listener.local_addr().unwrap();
    let endpoint = address.to_string();
    let tablet = TABLET.to_string();
    drop(listener);
    cluster.stop(Member::One);
    cluster.start_with(Member::One, &["--kv", &endpoint, &tablet]);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let ready = || async {
        let client = Client::connect_lazy(address).unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            while client.get(key.clone()).await.is_err() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        client
    };
    let client = runtime.block_on(ready());
    eventually(
        || {
            let (leader, _) = cluster.leader();
            match cluster.call(leader, Request::RecoverSst { tablet: TABLET }) {
                Response::SstRecovery {
                    checkpoint: Some(checkpoint),
                    snapshot_key: None,
                    ..
                } if checkpoint.through == 2 => Some(()),
                _ => None,
            }
        },
        "gRPC owner did not convert the legacy snapshot",
    );
    let later = runtime
        .block_on(client.put(2, key.clone(), vec![29; 64 * 1024]))
        .unwrap();
    cluster.stop(Member::One);
    cluster.start_with(
        Member::One,
        &["--kv", &endpoint, &tablet, "--kv-snapshot-entries", "0"],
    );
    runtime.block_on(async {
        let client = ready().await;
        let current = client.get(key.clone()).await.unwrap().entry.unwrap();
        assert_eq!(current.mod_revision, later.revision);
        assert_eq!(current.value, vec![29; 64 * 1024]);
        let historical = client.get_at(key.clone(), 1).await.unwrap().entry.unwrap();
        assert_eq!(historical.value, vec![17; 64 * 1024]);
        assert_eq!(
            kv::Reply::Txn(client.put(1, key.clone(), historical.value).await.unwrap()),
            result
        );
    });
}

#[test]
fn kv_grpc_recovers_committed_checkpoint_after_lost_reply_and_physical_gc() {
    use fusedb::kv::grpc::Client;

    let dir = tempfile::tempdir().unwrap();
    let mut cluster = TcpCluster::new(dir.path(), None);
    for node in &mut cluster.nodes {
        node.auto_gc = false;
    }
    let owner = Member::Three;
    cluster.start(Member::One);
    cluster.start(Member::Two);
    let (leader, _) = cluster.leader();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (committed, published) = mpsc::channel();
    let (staging, stage_entered) = mpsc::channel();
    let (resume_stage, paused_stage) = tokio::sync::oneshot::channel();
    let mut routes = cluster.addresses;
    routes[slot(leader)][3] = publish_proxy(
        &runtime,
        routes[slot(leader)][3],
        PublishFault::DropCheckpointReply {
            committed,
            pause_stage: std::sync::Mutex::new(Some((staging, paused_stage))),
        },
    );
    TcpCluster::write_routes(&cluster.node(owner).root, &routes);

    let key = b"checkpoint".to_vec();
    let ready = |address| {
        let key = &key;
        async move {
            let client = Client::connect_lazy(address).unwrap();
            tokio::time::timeout(Duration::from_secs(20), async {
                while client.get(key.clone()).await.is_err() {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .unwrap();
            client
        }
    };
    let listener = reserve("127.0.0.3");
    let address = listener.local_addr().unwrap();
    drop(listener);
    let tablet = TABLET.to_string();
    cluster.nodes[slot(owner)].start_with(
        owner,
        &[
            "--kv",
            &address.to_string(),
            &tablet,
            "--kv-snapshot-entries",
            "2",
        ],
    );
    let old = runtime.block_on(ready(address));
    let first = vec![17; 64 * 1024];
    let second = vec![29; 64 * 1024];
    let last = vec![42; 64 * 1024];
    let original = runtime
        .block_on(old.put(1, key.clone(), first.clone()))
        .unwrap();

    let storage = cluster.node(leader);
    let Response::Data(Some(journal)) = storage.get(leader, 1) else {
        panic!("first journal record was not published");
    };
    let blob = stored(storage.put(leader, 1, 1, &journal));
    // The first record starts after its 24-byte segment header. Sample a
    // complete page inside the payload so the check exercises hole punching.
    let payload_page = |member| {
        let path = cluster.node(member).root.join(format!(
            "member-{}/segment-00000000000000000000.dat",
            id(member)
        ));
        let file = std::fs::File::open(path).unwrap();
        let mut physical_id = [0; 8];
        file.read_exact_at(&mut physical_id, 8).unwrap();
        assert_eq!(u64::from_le_bytes(physical_id), blob.physical_id);
        let mut page = [0; 4096];
        file.read_exact_at(&mut page, 4096).unwrap();
        page
    };
    for target in Member::ALL {
        assert!(matches!(
            storage.call(
                leader,
                Request::Repair {
                    target,
                    after: None
                }
            ),
            Response::Repaired { next: None, .. }
        ));
        assert_eq!(payload_page(target), journal[4096 - 24..8192 - 24]);
    }
    let update = runtime
        .block_on(old.put(2, key.clone(), second.clone()))
        .unwrap();
    stage_entered.recv_timeout(Duration::from_secs(20)).unwrap();
    // Progress while checkpoint I/O is paused. This moves one captured value
    // into the live history and leaves the latest value in the journal tail.
    let tail = runtime
        .block_on(old.put(3, key.clone(), last.clone()))
        .unwrap();
    resume_stage.send(()).unwrap();
    let checkpoint = published
        .recv_timeout(Duration::from_secs(20))
        .expect("PublishSst did not commit through the proxy");
    assert_eq!(checkpoint.through, 2);
    assert_eq!(storage.get(leader, 1), Response::Data(None));
    assert_eq!(storage.get(leader, 2), Response::Data(None));
    assert!(matches!(storage.get(leader, 3), Response::Data(Some(_))));
    for target in Member::ALL {
        assert_eq!(
            storage.call(
                leader,
                Request::CollectGarbage {
                    target,
                    after: None
                }
            ),
            Response::GarbageCollected {
                processed: 2,
                next: None
            }
        );
        assert_eq!(payload_page(target), [0; 4096]);
    }

    // The old owner must reconcile after the lost response without reading
    // the deleted journal. A new owner must then restore the same checkpoint.
    runtime.block_on(async {
        let current = old.get(key.clone()).await.unwrap().entry.unwrap();
        assert_eq!(current.value, last);
        assert_eq!(current.mod_revision, tail.revision);
        let previous = old
            .get_at(key.clone(), update.revision)
            .await
            .unwrap()
            .entry
            .unwrap();
        assert_eq!(previous.value, second);
        assert_eq!(previous.mod_revision, update.revision);
    });
    cluster.stop(owner);
    let replacement = Member::ALL
        .into_iter()
        .find(|&member| member != leader && member != owner)
        .unwrap();
    let listener = reserve("127.0.0.2");
    let address = listener.local_addr().unwrap();
    drop(listener);
    cluster.stop(replacement);
    cluster.start(owner);
    cluster.leader();
    cluster.nodes[slot(replacement)].start_with(
        replacement,
        &[
            "--kv",
            &address.to_string(),
            &tablet,
            "--kv-snapshot-entries",
            "0",
        ],
    );
    runtime.block_on(async {
        let new = ready(address).await;
        let current = new.get(key.clone()).await.unwrap().entry.unwrap();
        assert_eq!(current.value, last);
        assert_eq!(current.mod_revision, tail.revision);
        let historical = new
            .get_at(key.clone(), original.revision)
            .await
            .unwrap()
            .entry
            .unwrap();
        assert_eq!(historical.value, first);
        assert_eq!(historical.mod_revision, original.revision);
        let previous = new
            .get_at(key.clone(), update.revision)
            .await
            .unwrap()
            .entry
            .unwrap();
        assert_eq!(previous.value, second);
        assert_eq!(previous.mod_revision, update.revision);
        assert_eq!(new.put(1, key.clone(), first).await.unwrap(), original);
        assert_eq!(new.put(2, key.clone(), second).await.unwrap(), update);
        assert_eq!(new.put(3, key.clone(), last).await.unwrap(), tail);
    });
}

#[test]
fn kv_grpc_history_watch_and_leases_survive_compaction_and_transfer() {
    use fusedb::kv::Event;
    use fusedb::kv::grpc::{CallError, Client};

    let dir = tempfile::tempdir().unwrap();
    let old = reserve("127.0.0.1");
    let new = reserve("127.0.0.1");
    let old_addr = old.local_addr().unwrap();
    let new_addr = new.local_addr().unwrap();
    drop((old, new));
    let mut cluster = Cluster::start_all_with(
        dir.path().join("cluster"),
        true,
        &[
            "--kv",
            &old_addr.to_string(),
            "102",
            "--kv-split",
            "m",
            "103",
            "--kv-snapshot-entries",
            "1",
        ],
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        async fn ready(address: SocketAddr) -> Client {
            let client = Client::connect_lazy(address).unwrap();
            tokio::time::timeout(Duration::from_secs(20), async {
                while client.get(b"a".to_vec()).await.is_err() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            client
        }

        let old = ready(old_addr).await;
        let prefix = b"a".to_vec();
        let a = b"a\0".to_vec();
        let b = b"a\xff".to_vec();
        let mut watch = old.watch(prefix.clone(), None).await.unwrap();
        assert_eq!(watch.message().await.unwrap().unwrap().revision, 0);
        let txn = Txn {
            success: vec![
                Mutation::Put {
                    key: a.clone(),
                    value: vec![1],
                },
                Mutation::Put {
                    key: b.clone(),
                    value: vec![2],
                },
            ],
            ..Txn::default()
        };
        let first = old.txn(1, txn.clone()).await.unwrap();
        let batch = watch.message().await.unwrap().unwrap();
        assert_eq!(batch.revision, first.revision);
        assert_eq!(batch.events.len(), 2);

        let lease = old.grant_lease(2, a.clone(), 60_000).await.unwrap();
        let leased = old
            .put_with_lease(3, a.clone(), vec![3], lease.lease_id)
            .await
            .unwrap();
        assert_eq!(
            watch.message().await.unwrap().unwrap().revision,
            leased.revision
        );
        let kept = old.keep_alive(4, b.clone(), lease.lease_id).await.unwrap();
        assert!(kept.deadline_ms >= lease.deadline_ms);
        assert!(matches!(
            old.put(4, a.clone(), vec![]).await,
            Err(CallError::Kv(kv::Error::RequestConflict))
        ));
        assert!(matches!(
            old.range_at(Vec::new(), None, 1, 0).await,
            Err(CallError::Kv(kv::Error::CrossShardRange))
        ));
        assert!(matches!(
            old.watch(Vec::new(), None).await,
            Err(CallError::Kv(kv::Error::CrossShardRange))
        ));

        let page = old
            .range_at(prefix.clone(), None, 1, first.revision)
            .await
            .unwrap();
        assert_eq!(page.revision, Some(first.revision));
        assert_eq!(page.entries[0].value, vec![1]);
        assert_eq!(page.next, Some(a.clone()));
        // Require a checkpoint containing the lease and verify actual log compaction.
        eventually(
            || {
                let (leader, _) = cluster.leader();
                let Ok(Response::SstRecovery {
                    checkpoint: Some(checkpoint),
                    last_key: Some(head),
                    ..
                }) = local::call(&cluster.root, leader, &Request::RecoverSst { tablet: 102 })
                else {
                    return None;
                };
                if checkpoint.through != head || head < 4 {
                    return None;
                }
                matches!(
                    local::call(
                        &cluster.root,
                        leader,
                        &Request::Get {
                            key: BlobKey {
                                tablet: 102,
                                key: head
                            },
                        }
                    ),
                    Ok(Response::Data(None))
                )
                .then_some(())
            },
            "KV owner did not checkpoint the lease and compact the log",
        );
        cluster.stop(Member::Two);
        cluster.start_with(
            Member::Two,
            &[
                "--kv",
                &new_addr.to_string(),
                "102",
                "--kv-split",
                "m",
                "103",
                "--kv-snapshot-entries",
                "0",
            ],
        );
        let new = ready(new_addr).await;
        assert!(
            tokio::time::timeout(Duration::from_secs(10), watch.message())
                .await
                .unwrap()
                .is_err()
        );
        assert!(matches!(
            old.get(a.clone()).await,
            Err(CallError::Kv(kv::Error::StaleEpoch { .. }))
        ));
        assert_eq!(new.txn(1, txn).await.unwrap(), first);
        assert_eq!(
            new.keep_alive(4, b.clone(), lease.lease_id).await.unwrap(),
            kept
        );
        assert_eq!(
            new.get_at(a.clone(), first.revision)
                .await
                .unwrap()
                .entry
                .unwrap()
                .value,
            vec![1]
        );
        assert_eq!(
            new.range_at(prefix.clone(), page.next, 1, first.revision)
                .await
                .unwrap()
                .entries[0]
                .key,
            b
        );

        let mut watch = new
            .watch(prefix.clone(), Some(first.revision))
            .await
            .unwrap();
        let resumed = watch.message().await.unwrap().unwrap();
        assert_eq!(resumed.revision, leased.revision);
        assert!(matches!(resumed.events.as_slice(), [Event::Put(entry)] if entry.value == vec![3]));
        let revoked = new
            .revoke_lease(5, a.clone(), lease.lease_id)
            .await
            .unwrap();
        assert_eq!(revoked.changed, 1);
        assert_eq!(
            watch.message().await.unwrap().unwrap().events,
            vec![Event::Delete { key: a.clone() }]
        );
        assert_eq!(
            new.revoke_lease(5, a.clone(), lease.lease_id)
                .await
                .unwrap(),
            revoked
        );
        assert!(
            new.get_at(a.clone(), revoked.revision)
                .await
                .unwrap()
                .entry
                .is_none()
        );

        let short = new.grant_lease(6, a.clone(), 2_000).await.unwrap();
        new.put_with_lease(7, a.clone(), vec![4], short.lease_id)
            .await
            .unwrap();
        new.put_with_lease(8, b.clone(), vec![5], short.lease_id)
            .await
            .unwrap();
        new.put(9, b.clone(), vec![6]).await.unwrap(); // A plain put detaches b.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let batch = watch.message().await.unwrap().unwrap();
                if batch.events == [Event::Delete { key: a.clone() }] {
                    break;
                }
            }
        })
        .await
        .expect("lease did not expire with snapshot maintenance disabled");
        assert!(new.get(a.clone()).await.unwrap().entry.is_none());
        assert_eq!(new.get(b).await.unwrap().entry.unwrap().value, vec![6]);
        assert!(matches!(
            new.keep_alive(10, a.clone(), short.lease_id).await,
            Err(CallError::Kv(kv::Error::LeaseNotFound))
        ));
        assert!(matches!(
            new.get_at(a, u64::MAX).await,
            Err(CallError::Kv(kv::Error::FutureRevision { .. }))
        ));

        let child = cluster.children[slot(Member::Two)].as_mut().unwrap();
        // SAFETY: this PID belongs to the live test node.
        assert_eq!(
            unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) },
            0
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(status) = child.try_wait().unwrap() {
                    assert!(status.success());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("KV node did not stop with an open watch");
    });
}

#[test]
fn kv_grpc_routes_and_recovers_across_owner_transfer() {
    use fusedb::kv::grpc::{CallError, Client, wire};

    let dir = tempfile::tempdir().unwrap();
    let old = reserve("127.0.0.1");
    let new = reserve("127.0.0.1");
    let pg = reserve("127.0.0.1");
    let old_addr = old.local_addr().unwrap();
    let new_addr = new.local_addr().unwrap();
    let pg_addr = pg.local_addr().unwrap();
    drop((old, new, pg));
    let mut cluster = Cluster::start_all_with(
        dir.path().join("cluster"),
        false,
        &[
            "--kv",
            &old_addr.to_string(),
            "100",
            "--kv-split",
            "m",
            "101",
            "--kv-snapshot-entries",
            "2",
            "--pg",
            &pg_addr.to_string(),
        ],
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        async fn ready(address: SocketAddr) -> Client {
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    if let Ok(client) = Client::connect(address).await
                        && client.get(b"m".to_vec()).await.is_ok()
                    {
                        return client;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("KV owner did not start")
        }

        let old = ready(old_addr).await;
        let (sql, connection) = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let config = format!("host=127.0.0.1 port={} user=fusedb", pg_addr.port());
                if let Ok(connection) = tokio_postgres::connect(&config, NoTls).await {
                    break connection;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let sql_task = tokio::spawn(connection);
        sql.simple_query("CREATE TABLE kv_colocated (id UINT64 PRIMARY KEY)")
            .await
            .unwrap();

        let left = b"a\0\xff".to_vec();
        let boundary = b"m".to_vec();
        let right = b"z".to_vec();
        let value = b"\xff\0".to_vec();
        assert!(old.get(left.clone()).await.unwrap().entry.is_none());
        // ID 1 can be used independently on both tablets.
        assert_eq!(
            old.put(1, left.clone(), value.clone())
                .await
                .unwrap()
                .revision,
            1
        );
        assert_eq!(
            old.put(1, boundary.clone(), value.clone())
                .await
                .unwrap()
                .revision,
            1
        );
        let txn = Txn {
            compares: vec![Compare {
                key: boundary.clone(),
                mod_revision: 1,
            }],
            success: vec![Mutation::Put {
                key: right.clone(),
                value: value.clone(),
            }],
            failure: vec![Mutation::Delete {
                key: boundary.clone(),
            }],
        };
        let committed = old.txn(2, txn.clone()).await.unwrap();
        assert_eq!(
            committed,
            TxnResult {
                succeeded: true,
                revision: 2,
                changed: 1
            }
        );
        let cross = Txn {
            compares: vec![Compare {
                key: left.clone(),
                mod_revision: 1,
            }],
            ..txn.clone()
        };
        assert!(matches!(
            old.txn(3, cross).await,
            Err(CallError::Kv(kv::Error::CrossShardTransaction))
        ));
        assert!(matches!(
            old.range(Vec::new(), None, 0).await,
            Err(CallError::Kv(kv::Error::InvalidInput))
        ));
        let channel = Endpoint::from_shared(format!("http://{old_addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let missing_id = wire::key_value_client::KeyValueClient::new(channel)
            .put(wire::PutRequest {
                request_id: None,
                key: left.clone(),
                value: Vec::new(),
            })
            .await
            .unwrap_err();
        assert_eq!(missing_id.code(), tonic::Code::InvalidArgument);

        let first = old.range(Vec::new(), None, 2).await.unwrap();
        assert!(first.revision.is_none());
        assert_eq!(
            first
                .entries
                .iter()
                .map(|entry| &entry.key)
                .collect::<Vec<_>>(),
            [&left, &boundary]
        );
        assert_eq!(first.next.as_ref(), Some(&boundary));
        let second = old.range(Vec::new(), first.next, 2).await.unwrap();
        assert_eq!(second.entries[0].key, right);
        assert!(second.next.is_none());

        let (leader, _) = cluster.leader();
        eventually(
            || match local::call(&cluster.root, leader, &Request::RecoverSst { tablet: 101 }) {
                Ok(Response::SstRecovery {
                    checkpoint: Some(checkpoint),
                    ..
                }) if checkpoint.through == 2 => Some(()),
                _ => None,
            },
            "KV owner did not publish its snapshot",
        );
        cluster.stop(Member::Two);
        cluster.start_with(
            Member::Two,
            &[
                "--kv",
                &new_addr.to_string(),
                "100",
                "--kv-split",
                "m",
                "101",
            ],
        );
        let new = ready(new_addr).await;
        let stale = old.get(left.clone()).await;
        assert!(
            matches!(stale, Err(CallError::Kv(kv::Error::StaleEpoch { .. }))),
            "old owner: {stale:?}"
        );
        assert_eq!(
            new.get(left.clone()).await.unwrap().entry.unwrap().value,
            value
        );
        assert_eq!(new.txn(2, txn).await.unwrap(), committed);
        assert!(matches!(
            new.put(2, right.clone(), vec![1]).await,
            Err(CallError::Kv(kv::Error::RequestConflict))
        ));
        assert_eq!(new.delete(3, right.clone()).await.unwrap().changed, 1);
        assert!(new.get(right).await.unwrap().entry.is_none());
        sql.simple_query("INSERT INTO kv_colocated VALUES (1)")
            .await
            .unwrap();

        let child = cluster.children[slot(Member::Two)].as_mut().unwrap();
        // SAFETY: the PID belongs to the child process we just started.
        assert_eq!(
            unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) },
            0
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(status) = child.try_wait().unwrap() {
                    assert!(status.success());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("KV node did not stop with an open gRPC channel");
        drop(sql);
        sql_task.await.unwrap().unwrap();
    });
}

pub(super) fn free_pg_address() -> SocketAddr {
    reserve("127.0.0.1").local_addr().unwrap()
}

mod wire {
    tonic::include_proto!("fusedb.storage.v1");
}

enum PublishFault {
    BlockAppend {
        blocked: Arc<AtomicBool>,
        intercepted: mpsc::Sender<(u64, u64)>,
    },
    DropCheckpointReply {
        committed: mpsc::Sender<fusedb::blobstorage::SstCheckpoint>,
        pause_stage: std::sync::Mutex<Option<StagePause>>,
    },
}

type StagePause = (mpsc::Sender<()>, tokio::sync::oneshot::Receiver<()>);

struct PublishProxy {
    target: Channel,
    fault: PublishFault,
}

#[tonic::async_trait]
impl wire::blob_storage_server::BlobStorage for PublishProxy {
    async fn raft(
        &self,
        request: RpcRequest<wire::Frame>,
    ) -> Result<RpcResponse<wire::Accepted>, Status> {
        let frame = request.into_inner();
        let message = Message::parse_from_bytes(&frame.payload).unwrap();
        if let PublishFault::BlockAppend {
            blocked,
            intercepted,
        } = &self.fault
            && blocked.load(Ordering::Relaxed)
            && message.get_msg_type() == MessageType::MsgAppend
            && message.get_entries().iter().any(|entry| {
                // The first byte is FuseDB's Raft command format version.
                entry.data.strip_prefix(&[1]).is_some_and(|data| {
                    matches!(
                        postcard::from_bytes(data),
                        Ok(fusedb::blobstorage::Command::PublishAppends { .. })
                    )
                })
            })
        {
            let _ = intercepted.send((message.from, message.term));
            return Err(Status::unavailable("test dropped PublishAppends"));
        }
        wire::blob_storage_client::BlobStorageClient::new(self.target.clone())
            .raft(frame)
            .await
    }

    async fn snapshot(
        &self,
        _: RpcRequest<Streaming<wire::Frame>>,
    ) -> Result<RpcResponse<wire::Accepted>, Status> {
        Err(Status::unimplemented("test proxies only the Raft lane"))
    }

    type PeerStream = tokio_stream::Empty<Result<wire::Frame, Status>>;

    async fn peer(
        &self,
        _: RpcRequest<Streaming<wire::Frame>>,
    ) -> Result<RpcResponse<Self::PeerStream>, Status> {
        Err(Status::unimplemented("test proxies only the Raft lane"))
    }

    type ClientStream = Streaming<wire::Frame>;

    async fn client(
        &self,
        request: RpcRequest<Streaming<wire::Frame>>,
    ) -> Result<RpcResponse<Self::ClientStream>, Status> {
        let PublishFault::DropCheckpointReply {
            committed,
            pause_stage,
        } = &self.fault
        else {
            return Err(Status::unimplemented("test proxies only the Raft lane"));
        };
        let mut request = request.into_inner();
        let mut frames = Vec::new();
        let mut bytes = Vec::new();
        while let Some(frame) = request.message().await? {
            bytes.extend_from_slice(&frame.payload);
            frames.push(frame);
        }
        let decoded = postcard::from_bytes(&bytes);
        if matches!(decoded, Ok(Request::StageSst { .. })) {
            let pause = pause_stage.lock().unwrap().take();
            if let Some((staging, resume)) = pause {
                staging
                    .send(())
                    .map_err(|_| Status::cancelled("test ended"))?;
                resume.await.map_err(|_| Status::cancelled("test ended"))?;
            }
        }
        let publish = matches!(decoded, Ok(Request::PublishSst { .. }));
        let mut response = wire::blob_storage_client::BlobStorageClient::new(self.target.clone())
            .client(tokio_stream::iter(frames))
            .await?;
        if publish {
            let mut bytes = Vec::new();
            while let Some(frame) = response.get_mut().message().await? {
                bytes.extend_from_slice(&frame.payload);
            }
            if let Ok(Response::SstPublished(checkpoint)) = postcard::from_bytes(&bytes) {
                let _ = committed.send(checkpoint);
                return Err(Status::unavailable(
                    "test dropped committed PublishSst reply",
                ));
            }
            return Err(Status::unavailable(
                "test did not observe a committed PublishSst",
            ));
        }
        Ok(response)
    }
}

fn publish_proxy(
    runtime: &tokio::runtime::Runtime,
    target: SocketAddr,
    fault: PublishFault,
) -> SocketAddr {
    let listener = reserve("127.0.0.1");
    let address = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    runtime.spawn(async move {
        let target = Endpoint::from_shared(format!("http://{target}"))
            .unwrap()
            .connect_timeout(Duration::from_millis(250))
            .connect_lazy();
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        Server::builder()
            .add_service(wire::blob_storage_server::BlobStorageServer::new(
                PublishProxy { target, fault },
            ))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    address
}

pub(super) fn stall_client(
    address: SocketAddr,
) -> (
    tokio::runtime::Runtime,
    tokio::sync::mpsc::Sender<wire::Frame>,
) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (send, receive) = tokio::sync::mpsc::channel(1);
    let mut client = runtime
        .block_on(wire::blob_storage_client::BlobStorageClient::connect(
            format!("http://{address}"),
        ))
        .unwrap();
    // Send the first valid frame and leave the gRPC request body open.
    send.try_send(wire::Frame { payload: vec![0] }).unwrap();
    runtime.spawn(async move {
        let _ = client
            .client(tokio_stream::wrappers::ReceiverStream::new(receive))
            .await;
    });
    (runtime, send)
}

// Open an HTTP/2 connection to the real receiver and wait for the first
// request DATA frame. Hold the rest of the stream until the leader dies.
fn stall_transfer(proxy: &TcpListener, target: SocketAddr) -> (TcpStream, TcpStream) {
    proxy.set_nonblocking(true).unwrap();
    let mut source = eventually(
        || proxy.accept().ok().map(|(stream, _)| stream),
        "gRPC sender did not connect",
    );
    let mut sink = TcpStream::connect_timeout(&target, Duration::from_secs(2)).unwrap();
    for stream in [&source, &sink] {
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(3)))
            .unwrap();
    }
    // Forward server settings and window updates while reading the request.
    let mut back_source = source.try_clone().unwrap();
    let mut back_sink = sink.try_clone().unwrap();
    thread::spawn(move || {
        let _ = std::io::copy(&mut back_sink, &mut back_source);
    });
    let mut preface = [0; 24];
    source.read_exact(&mut preface).unwrap();
    assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
    sink.write_all(&preface).unwrap();
    loop {
        let mut header = [0; 9];
        source.read_exact(&mut header).unwrap();
        let length = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
        let mut body = vec![0; length];
        source.read_exact(&mut body).unwrap();
        if header[3] == 0 && length > 0 {
            // Indicate an in-progress frame to the receiver, without allowing
            // tonic to decode or acknowledge the complete transfer.
            sink.write_all(&header).unwrap();
            sink.write_all(&body[..1]).unwrap();
            return (source, sink);
        }
        sink.write_all(&header).unwrap();
        sink.write_all(&body).unwrap();
    }
}

struct TcpCluster {
    nodes: [Cluster; 3],
    addresses: [[SocketAddr; 4]; 3],
}

impl TcpCluster {
    fn new(dir: &Path, snapshot_proxy: Option<SocketAddr>) -> Self {
        let listeners = ["127.0.0.1", "127.0.0.2", "127.0.0.3"]
            .map(|ip| std::array::from_fn::<_, 4, _>(|_| reserve(ip)));
        let addresses = listeners.each_ref().map(|row| {
            row.each_ref()
                .map(|listener| listener.local_addr().unwrap())
        });
        let nodes = Member::ALL.map(|member| {
            let root = dir.join(id(member));
            local::init_member(&root, member).unwrap();
            let mut routes = addresses;
            if member != Member::Three
                && let Some(proxy) = snapshot_proxy
            {
                routes[slot(Member::Three)][1] = proxy;
            }
            Self::write_routes(&root, &routes);
            Cluster {
                root,
                children: [None, None, None],
                auto_gc: true,
            }
        });
        drop(listeners);
        Self { nodes, addresses }
    }

    fn write_routes(root: &Path, addresses: &[[SocketAddr; 4]; 3]) {
        let mut routes = String::new();
        for (index, [raft, snapshot, peer, client]) in addresses.iter().enumerate() {
            use std::fmt::Write;
            writeln!(routes, "{} {raft} {snapshot} {peer} {client}", index + 1).unwrap();
        }
        std::fs::write(root.join("members.conf"), routes).unwrap();
    }

    fn start(&mut self, member: Member) {
        self.nodes[slot(member)].start(member);
    }
    fn stop(&mut self, member: Member) {
        self.nodes[slot(member)].stop(member);
    }
    fn node(&self, member: Member) -> &Cluster {
        &self.nodes[slot(member)]
    }

    fn leader(&self) -> (Member, u64) {
        eventually(
            || {
                Member::ALL.into_iter().find_map(|member| {
                    if let Ok(Response::Status {
                        leader: Some(leader),
                        term,
                    }) = local::call(&self.node(member).root, member, &Request::Status)
                        && leader == member
                    {
                        return Some((member, term));
                    }
                    None
                })
            },
            "no gRPC leader elected",
        )
    }
}

#[test]
fn grpc_snapshot_interruption_repair_and_minority() {
    let dir = tempfile::tempdir().unwrap();
    let proxy = reserve("127.0.0.3");
    let mut cluster = TcpCluster::new(dir.path(), Some(proxy.local_addr().unwrap()));
    cluster.start(Member::One);
    cluster.start(Member::Two);
    let (leader, term) = cluster.leader();
    let follower = if leader == Member::One {
        Member::Two
    } else {
        Member::One
    };
    let lagging = Member::Three;
    assert_eq!(cluster.node(leader).fence(leader, 0), Response::Fenced(1));
    let bytes = vec![0xA7; 2 * 1024 * 1024];
    let blob = stored(cluster.node(leader).put(leader, 1, 1, &bytes));
    // This member has the durable bytes of an unpublished attempt but will
    // learn their retirement only by installing the Raft snapshot.
    let orphan = blob.physical_id + 1;
    let orphan_bytes = vec![0xA5; 128 * 1024];
    let lagging_disk = cluster.node(lagging).root.join("member-3");
    fusedb::VDisk::open(&lagging_disk)
        .unwrap()
        .put(orphan, &orphan_bytes)
        .unwrap();
    let orphan_segment =
        std::fs::File::open(lagging_disk.join("segment-00000000000000000000.dat")).unwrap();
    let orphan_offset = orphan_segment.metadata().unwrap().len() - orphan_bytes.len() as u64 + 8192;
    assert_eq!(
        cluster.node(leader).call(
            leader,
            Request::RetireUnpublished {
                ids: vec![blob.physical_id, orphan],
            },
        ),
        Response::UnpublishedRetired
    );
    let Response::RaftCheckpoint { index } =
        cluster.node(leader).call(leader, Request::CheckpointRaft)
    else {
        panic!("leader checkpoint failed")
    };
    eventually(
        || match cluster
            .node(follower)
            .call(follower, Request::CheckpointRaft)
        {
            Response::RaftCheckpoint { index: applied } if applied >= index => Some(()),
            _ => None,
        },
        "second quorum member did not checkpoint",
    );

    cluster.start(lagging);
    let (source, sink) = stall_transfer(&proxy, cluster.addresses[slot(lagging)][1]);
    let head = Request::TabletHead { tablet: TABLET };
    let before = Instant::now();
    assert_eq!(
        cluster.node(leader).call(leader, Request::Status),
        Response::Status {
            leader: Some(leader),
            term
        }
    );
    for _ in 0..8 {
        assert_eq!(
            cluster
                .node(leader)
                .call(leader, Request::TabletHead { tablet: TABLET }),
            Response::TabletHead {
                epoch: 1,
                last_key: Some(1)
            }
        );
    }
    assert!(
        before.elapsed() < Duration::from_secs(2),
        "ReadIndex stalled behind the snapshot stream"
    );
    cluster.stop(leader);
    source.shutdown(Shutdown::Both).ok();
    sink.shutdown(Shutdown::Both).ok();
    drop((source, sink, proxy));

    // Restore a direct route on the survivor. The old leader stays down, so
    // the follower needs the lagging member for the next quorum.
    cluster.stop(follower);
    TcpCluster::write_routes(&cluster.node(follower).root, &cluster.addresses);
    cluster.start(follower);
    let (new_leader, new_term) = cluster.leader();
    assert_eq!(new_leader, follower);
    assert!(new_term > term);
    eventually(
        || match local::call(
            &cluster.node(lagging).root,
            lagging,
            &Request::CheckpointRaft,
        ) {
            Ok(Response::RaftCheckpoint { index: applied }) if applied >= index => Some(()),
            _ => None,
        },
        "lagging member did not install the checkpoint",
    );
    assert_eq!(
        cluster.node(follower).get(follower, 1),
        Response::Data(Some(bytes.clone()))
    );
    assert_eq!(
        cluster.node(follower).put(follower, 1, 1, &bytes),
        Response::Stored(blob)
    );
    thread::scope(|scope| {
        let node = cluster.node(follower);
        let repair = scope.spawn(|| {
            node.call(
                follower,
                Request::Repair {
                    target: lagging,
                    after: None,
                },
            )
        });
        assert_eq!(
            node.call(follower, head),
            Response::TabletHead {
                epoch: 1,
                last_key: Some(1)
            }
        );
        assert_eq!(
            repair.join().unwrap(),
            Response::Repaired {
                copied: 1,
                next: None
            }
        );
    });

    TcpCluster::write_routes(&cluster.node(leader).root, &cluster.addresses);
    cluster.start(leader);
    eventually(
        || match local::call(&cluster.node(leader).root, leader, &Request::CheckpointRaft) {
            Ok(Response::RaftCheckpoint { index: applied }) if applied > index => Some(()),
            _ => None,
        },
        "restarted leader did not catch up",
    );
    eventually(
        || {
            let mut byte = [0xA5];
            orphan_segment
                .read_exact_at(&mut byte, orphan_offset)
                .unwrap();
            (byte == [0]).then_some(())
        },
        "lagging member did not collect the orphan from the snapshot tombstone",
    );
    cluster.stop(leader);
    cluster.stop(lagging);
    let mut disk = fusedb::VDisk::open(lagging_disk).unwrap();
    assert_eq!(disk.get(blob.physical_id).unwrap(), Some(bytes.clone()));
    assert_eq!(disk.get(orphan).unwrap(), None);
    assert!(disk.put(orphan, &orphan_bytes).is_err());
    drop(disk);
    // Restore quorum and retry the unpublished logical write. It must use a
    // fresh physical ID, while the earlier acknowledged write keeps its ID.
    cluster.start(lagging);
    let (current, _) = cluster.leader();
    let node = cluster.node(current);
    let retry = eventually(
        || match local::call(
            &node.root,
            current,
            &Request::Put {
                key: blob_key(2),
                epoch: 1,
                bytes: orphan_bytes.clone(),
            },
        )
        .ok()?
        {
            Response::Stored(blob) => Some(blob),
            Response::Unavailable | Response::NotLeader { .. } | Response::OutcomeUnknown => None,
            reply => panic!("unexpected response to orphan retry: {reply:?}"),
        },
        "logical write did not recover after the orphan was collected",
    );
    assert_ne!(retry.physical_id, orphan);
    assert_eq!(
        node.get(current, 2),
        Response::Data(Some(orphan_bytes.clone()))
    );
    assert_eq!(
        node.put(current, 2, 1, &orphan_bytes),
        Response::Stored(retry)
    );
    assert_eq!(node.put(current, 1, 1, &bytes), Response::Stored(blob));
    cluster.stop(lagging);
    assert!(matches!(
        cluster.node(follower).get(follower, 1),
        Response::Unavailable | Response::NotLeader { .. }
    ));
    assert!(matches!(
        cluster.node(follower).put(follower, 3, 1, b"minority"),
        Response::Unavailable | Response::NotLeader { .. } | Response::OutcomeUnknown
    ));
}

#[test]
fn sst_gc_reclaims_copy_written_before_stage_commit_after_leader_crash() {
    let dir = tempfile::tempdir().unwrap();
    let proxy = reserve("127.0.0.1");
    let mut cluster = TcpCluster::new(dir.path(), None);
    // Block only the first Store RPC. The Raft lanes stay connected, and the
    // third member is down so a fallback cannot finish staging the block.
    for (member, peer) in [(Member::One, Member::Two), (Member::Two, Member::One)] {
        let mut routes = cluster.addresses;
        routes[slot(peer)][2] = proxy.local_addr().unwrap();
        TcpCluster::write_routes(&cluster.node(member).root, &routes);
        cluster.start(member);
    }
    let (leader, _) = cluster.leader();
    let peer = if leader == Member::One {
        Member::Two
    } else {
        Member::One
    };
    let tablet = (1_u64 << 63) + 1;
    let fence = |expected_epoch| Request::Fence {
        tablet,
        expected_epoch,
        request_id: expected_epoch,
    };
    assert_eq!(
        cluster.node(leader).call(leader, fence(0)),
        Response::Fenced(1)
    );
    let root = cluster.node(leader).root.clone();
    let segment_path = root.join(format!(
        "member-{}/segment-00000000000000000000.dat",
        id(leader)
    ));
    let probe = || {
        let mut byte = [0];
        std::fs::File::open(&segment_path)
            .ok()?
            .read_exact_at(&mut byte, 24 + 4096)
            .ok()?;
        Some(byte[0])
    };
    let writer = thread::spawn(move || {
        local::call(
            root,
            leader,
            &Request::StageSst {
                tablet,
                epoch: 1,
                base: None,
                bytes: vec![0x7a; 16 * 1024],
            },
        )
    });
    let (source, sink) = stall_transfer(&proxy, cluster.addresses[slot(peer)][2]);
    eventually(
        || (probe() == Some(0x7a)).then_some(()),
        "leader did not write the reserved bytes",
    );
    assert!(matches!(
        cluster
            .node(leader)
            .call(leader, Request::RecoverSst { tablet }),
        Response::SstRecovery {
            staged_blocks: 0,
            ..
        }
    ));
    assert!(matches!(
        cluster.node(leader).call(leader, Request::CheckpointRaft),
        Response::RaftCheckpoint { .. }
    ));
    cluster.stop(leader);
    source.shutdown(Shutdown::Both).ok();
    sink.shutdown(Shutdown::Both).ok();
    drop((source, sink, proxy));
    assert!(writer.join().unwrap().is_err());

    cluster.start(Member::Three);
    let (new_leader, _) = cluster.leader();
    assert_eq!(
        cluster.node(new_leader).call(new_leader, fence(1)),
        Response::Fenced(2)
    );
    TcpCluster::write_routes(&cluster.node(leader).root, &cluster.addresses);
    cluster.start(leader);
    eventually(
        || (probe() == Some(0)).then_some(()),
        "VDisk retained the copy from before the stage commit",
    );
}

#[test]
fn cross_shard_write_fences_uncommitted_publication_after_leader_loss() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = TcpCluster::new(dir.path(), None);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let blocked = Arc::new(AtomicBool::new(true));
    let (intercepted, proposals) = mpsc::channel();
    let proxies = Member::ALL.map(|member| {
        publish_proxy(
            &runtime,
            cluster.addresses[slot(member)][0],
            PublishFault::BlockAppend {
                blocked: blocked.clone(),
                intercepted: intercepted.clone(),
            },
        )
    });
    for member in Member::ALL {
        let mut routes = cluster.addresses;
        for peer in Member::ALL.into_iter().filter(|&peer| peer != member) {
            routes[slot(peer)][0] = proxies[slot(peer)];
        }
        TcpCluster::write_routes(&cluster.node(member).root, &routes);
    }
    cluster.start(Member::One);
    cluster.start(Member::Two);
    let (leader, term) = cluster.leader();
    let owner = Member::Three;
    let root = cluster.node(owner).root.clone();
    cluster.nodes[slot(owner)].start_with(
        owner,
        &[
            "--datashard-diagnostics",
            "--snapshot-entries",
            "0",
            "--cross-shard-writes",
        ],
    );
    let execute = |request: &ds::Request| {
        eventually(
            || match ds::call(&root, request).ok()? {
                Err(ds::Error::Storage(kv::Error::Unavailable | kv::Error::OutcomeUnknown)) => None,
                reply => Some(reply),
            },
            "DataShard request did not finish",
        )
    };
    let table = || "distributed_rows".to_owned();
    let created = execute(&ds::Request::Create {
        request_id: 1,
        table: table(),
        definition: TableDef {
            columns: vec![ColumnDef {
                name: "id".into(),
                ty: Type::Uint64,
                nullable: false,
            }],
            primary_key: "id".into(),
            splits: vec![10],
        },
    });
    assert!(matches!(created, Ok(ds::Reply::Table(_))), "{created:?}");
    let catalog = 1_u64 << 63;
    let head = |cluster: &TcpCluster, leader| match cluster
        .node(leader)
        .call(leader, Request::TabletHead { tablet: catalog })
    {
        Response::TabletHead {
            epoch,
            last_key: Some(key),
        } => (epoch, key),
        reply => panic!("expected catalog head, got {reply:?}"),
    };
    let before = head(&cluster, leader);
    let insert = |keys: [u64; 2]| ds::Request::Transact {
        request_id: 2,
        table: table(),
        mutations: keys
            .into_iter()
            .map(|key| RowMutation::Insert(vec![Value::Uint64(key)]))
            .collect(),
    };
    let request = insert([1, 11]);
    thread::scope(|scope| {
        let attempt = scope.spawn(|| ds::call(&root, &request).unwrap());
        let (from, proposed_term) = proposals.recv_timeout(Duration::from_secs(8)).unwrap();
        assert_eq!((from, proposed_term), (slot(leader) as u64 + 1, term));
        cluster.stop(leader);
        assert_eq!(
            attempt.join().unwrap(),
            Err(ds::Error::Storage(kv::Error::OutcomeUnknown))
        );
    });
    let (new_leader, new_term) = cluster.leader();
    assert!(new_term > term);
    blocked.store(false, Ordering::Relaxed);
    let read = ds::Request::Range {
        table: table(),
        start: 0,
        end: None,
        limit: 16,
    };
    // Keep the owner running so its uncertainty is resolved by the next call,
    // without relying on the epoch bump at owner startup.
    assert_eq!(
        execute(&read),
        Ok(ds::Reply::Range {
            rows: vec![],
            next: None
        })
    );
    assert_eq!(head(&cluster, new_leader), (before.0 + 1, before.1));
    let committed = execute(&request);
    assert!(matches!(
        committed,
        Ok(ds::Reply::Transaction(TxnResult {
            succeeded: true,
            changed: 2,
            ..
        }))
    ));
    assert_eq!(execute(&request), committed);
    assert_eq!(
        execute(&insert([2, 12])),
        Err(ds::Error::Storage(kv::Error::RequestConflict))
    );
    assert_eq!(head(&cluster, new_leader), (before.0 + 1, before.1 + 1));
    assert_eq!(
        execute(&read),
        Ok(ds::Reply::Range {
            rows: vec![vec![Value::Uint64(1)], vec![Value::Uint64(11)]],
            next: None,
        })
    );
}

#[test]
fn grpc_failover_during_reads_and_writes_preserves_acknowledged_blobs() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let mut cluster = TcpCluster::new(dir.path(), None);
    for member in Member::ALL {
        cluster.start(member);
    }
    let (leader, term) = cluster.leader();
    assert_eq!(cluster.node(leader).fence(leader, 0), Response::Fenced(1));
    let root = cluster.node(leader).root.clone();
    let payload = |key: u64| {
        let mut bytes = vec![0xB7; 128 * 1024];
        bytes[..8].copy_from_slice(&key.to_le_bytes());
        bytes
    };
    let committed = AtomicU64::new(0);
    let observed = AtomicU64::new(0);
    let phase = AtomicU64::new(0);
    let targets =
        || std::iter::once(leader).chain(Member::ALL.into_iter().filter(|m| *m != leader));
    let expected = thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut blobs = Vec::new();
            for key in 1..=24 {
                let request = Request::Put {
                    key: blob_key(key),
                    epoch: 1,
                    bytes: payload(key),
                };
                if key == 9 {
                    phase.store(1, Ordering::Release);
                }
                let blob = eventually_within(
                    Duration::from_secs(20),
                    || {
                        if key == 10 && phase.load(Ordering::Acquire) < 2 {
                            return None;
                        }
                        targets().find_map(|member| match local::call(&root, member, &request) {
                            Ok(Response::Stored(blob)) => Some(blob),
                            Ok(
                                Response::Unavailable
                                | Response::OutcomeUnknown
                                | Response::NotLeader { .. },
                            )
                            | Err(_) => None,
                            Ok(reply) => {
                                panic!("unexpected write response for key {key}: {reply:?}")
                            }
                        })
                    },
                    "write did not recover during failover",
                );
                blobs.push(blob);
                committed.store(key, Ordering::Release);
            }
            blobs
        });
        let reader = scope.spawn(|| {
            for key in 1..=24 {
                let request = Request::Get { key: blob_key(key) };
                eventually_within(
                    Duration::from_secs(20),
                    || {
                        if committed.load(Ordering::Acquire) < key {
                            return None;
                        }
                        targets().find_map(|member| match local::call(&root, member, &request) {
                            Ok(Response::Data(bytes)) => {
                                assert_eq!(
                                    bytes,
                                    Some(payload(key)),
                                    "confirmed value for key {key}"
                                );
                                Some(())
                            }
                            Ok(Response::Unavailable | Response::NotLeader { .. }) | Err(_) => None,
                            Ok(reply) => {
                                panic!("unexpected read response for key {key}: {reply:?}")
                            }
                        })
                    },
                    "acknowledged key did not become readable",
                );
                observed.store(key, Ordering::Release);
            }
        });
        eventually(
            || {
                (phase.load(Ordering::Acquire) == 1 && observed.load(Ordering::Acquire) != 0)
                    .then_some(())
            },
            "read/write workload did not reach the failure point",
        );
        cluster.stop(leader);
        phase.store(2, Ordering::Release);
        let (new_leader, new_term) = cluster.leader();
        assert_ne!(new_leader, leader);
        assert!(new_term > term);
        reader.join().unwrap();
        writer.join().unwrap()
    });
    let (leader, _) = cluster.leader();
    for (key, blob) in (1..=24).zip(expected) {
        let node = cluster.node(leader);
        assert_eq!(node.get(leader, key), Response::Data(Some(payload(key))));
        assert_eq!(
            node.put(leader, key, 1, &payload(key)),
            Response::Stored(blob)
        );
    }
}

#[test]
fn postgres_tcp_simple_and_extended_survive_node_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = TcpCluster::new(dir.path(), None);
    for member in Member::ALL {
        cluster.start(member);
    }
    let (leader, _) = cluster.leader();
    let root = cluster.node(leader).root.clone();
    let rejected = Command::new(env!("CARGO_BIN_EXE_fusedb"))
        .arg("serve")
        .arg(&root)
        .args([id(leader), "--pg", "0.0.0.0:0"])
        .output()
        .unwrap();
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("loopback"));

    let address = free_pg_address();
    let addr = address.to_string();
    let options = ["--pg", &addr, "--cross-shard-writes"];
    cluster.stop(leader);
    cluster.nodes[slot(leader)].start_with(leader, &options);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let connect = || {
        let config = format!(
            "host=127.0.0.1 port={} user=fusedb dbname=fusedb sslmode=disable",
            address.port()
        );
        let (client, connection) = eventually(
            || {
                runtime
                    .block_on(async {
                        tokio::time::timeout(
                            Duration::from_millis(500),
                            tokio_postgres::connect(&config, NoTls),
                        )
                        .await
                    })
                    .ok()?
                    .ok()
            },
            "PostgreSQL TCP did not start",
        );
        let _guard = runtime.enter();
        let task = tokio::spawn(connection);
        (client, task)
    };
    let (client, connection) = connect();
    use std::os::unix::fs::FileTypeExt;
    assert!(!root.join("ds.addr").exists());
    assert!(
        std::fs::read_dir(&root).unwrap().all(|entry| !entry
            .unwrap()
            .file_type()
            .unwrap()
            .is_socket())
    );
    let create = "CREATE TABLE accounts (id UINT64 PRIMARY KEY, name TEXT, active BOOLEAN, balance BIGINT) SPLIT AT (2)";
    let insert = "INSERT INTO accounts VALUES (1, 'psql', true, 1), (3, 'peer', false, 3)";
    let psql = |sql| {
        Command::new("psql")
            .args(["-XAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p"])
            .arg(address.port().to_string())
            .args(["-U", "fusedb", "-d", "fusedb", "-c", sql])
            .output()
            .ok()
    };
    eventually(
        || {
            // A syntactically valid catalog lookup distinguishes a starting
            // owner from an available catalog that has no such table yet.
            let error = runtime
                .block_on(client.simple_query("SELECT * FROM missing"))
                .err()?;
            (error.code() == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE)).then_some(())
        },
        "DataShard owner did not start",
    );
    if let Some(output) = psql(create) {
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let output = psql(insert).unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    } else {
        runtime.block_on(client.batch_execute(create)).unwrap();
        runtime.block_on(client.batch_execute(insert)).unwrap();
    }
    runtime.block_on(async {
        let insert = client
            .prepare_typed(
                "INSERT INTO accounts VALUES ($1, $2, $3, $4)",
                &[PgType::INT8, PgType::TEXT, PgType::BOOL, PgType::INT8],
            )
            .await
            .unwrap();
        let params: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[
            &2_i64,
            &"'); DELETE FROM accounts; --",
            &false,
            &None::<i64>,
        ];
        assert_eq!(client.execute(&insert, params).await.unwrap(), 1);
        let error = client.execute(&insert, params).await.unwrap_err();
        assert_eq!(
            error.code(),
            Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION)
        );
        let select = client
            .prepare_typed(
                "SELECT name, active, balance FROM accounts WHERE id = $1",
                &[PgType::INT4],
            )
            .await
            .unwrap();
        let row = client.query_one(&select, &[&2_i32]).await.unwrap();
        assert_eq!(row.get::<_, &str>(0), "'); DELETE FROM accounts; --");
        assert!(!row.get::<_, bool>(1));
        assert_eq!(row.get::<_, Option<i64>>(2), None);
        let inferred = client
            .prepare("SELECT name FROM accounts WHERE id = $1")
            .await
            .unwrap();
        assert_eq!(inferred.params(), &[PgType::NUMERIC]);
        let cross_insert = client
            .prepare_typed(
                "INSERT INTO accounts VALUES ($1, 'fresh', true, 0), ($2, 'duplicate', true, 0)",
                &[PgType::INT8, PgType::INT8],
            )
            .await
            .unwrap();
        let error = client
            .execute(&cross_insert, &[&0_i64, &3_i64])
            .await
            .unwrap_err();
        assert_eq!(
            error.code(),
            Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION)
        );
    });

    drop(client);
    runtime.block_on(connection).unwrap().unwrap();
    cluster.stop(leader);
    cluster.nodes[slot(leader)].start_with(leader, &options);
    let (client, connection) = connect();
    eventually(
        || {
            runtime
                .block_on(client.simple_query("SELECT name FROM accounts WHERE id = 1"))
                .ok()
        },
        "DataShard did not recover",
    );
    if let Some(output) = psql("SELECT name FROM accounts ORDER BY id") {
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.stdout, b"psql\n'); DELETE FROM accounts; --\npeer\n");
    }
    runtime.block_on(async {
        let rows = client
            .query_typed(
                "SELECT name FROM accounts WHERE id >= $1 ORDER BY id",
                &[(&0_i64, PgType::INT8)],
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].get::<_, &str>(0), "psql");
        assert_eq!(rows[1].get::<_, &str>(0), "'); DELETE FROM accounts; --");
        assert_eq!(rows[2].get::<_, &str>(0), "peer");
    });
    // SIGTERM should close an idle session and let the entire node exit.
    let child = cluster.nodes[slot(leader)].children[slot(leader)]
        .as_mut()
        .unwrap();
    // SAFETY: the PID belongs to this live test child.
    assert_eq!(
        unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) },
        0
    );
    let status = eventually(
        || child.try_wait().unwrap(),
        "SQL node did not stop on SIGTERM",
    );
    assert!(status.success());
    assert!(runtime.block_on(client.simple_query("SELECT 1")).is_err());
    drop(client);
    let _ = runtime.block_on(connection).unwrap();
}

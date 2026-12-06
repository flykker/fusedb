use super::*;
use std::io::Read;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc;

use tokio_postgres::NoTls;
use tokio_postgres::types::Type as PgType;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request as RpcRequest, Response as RpcResponse, Status, Streaming};

fn reserve(ip: &str) -> TcpListener {
    TcpListener::bind((ip, 0)).unwrap()
}

async fn journal_ready(addr: SocketAddr) -> kv::grpc::Client {
    let client = kv::grpc::Client::connect_lazy(addr).unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while client.get(b"key".to_vec()).await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    client
}

#[test]
fn placed_journal_recovers_on_member_four_and_rejects_unassigned_disks() {
    let dir = tempfile::tempdir().unwrap();
    let members = [Member::One, Member::Two, Member::Three, Member::Four];
    let lanes = members.map(|_| std::array::from_fn::<_, 4, _>(|_| reserve("127.0.0.1")));
    let addresses = lanes.each_ref().map(|row| {
        row.each_ref()
            .map(|listener| listener.local_addr().unwrap())
    });
    let mut nodes = members.map(|member| {
        let root = dir.path().join(id(member));
        local::init_member(&root, member).unwrap();
        TcpCluster::write_routes(&root, &addresses);
        std::fs::write(root.join("journal-placement.conf"), "42 1 2 4\n").unwrap();
        Cluster {
            root,
            children: [None, None, None, None],
            auto_gc: false,
        }
    });
    let endpoints = [reserve("127.0.0.1"), reserve("127.0.0.1")];
    let [initial, replacement] = endpoints
        .each_ref()
        .map(|listener| listener.local_addr().unwrap());
    drop(lanes);
    drop(endpoints);
    nodes[0].start_with(
        Member::One,
        &["--kv", &initial.to_string(), "42", "--kv-quorum-journal"],
    );
    nodes[1].start(Member::Two);
    nodes[2].start(Member::Three);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let key = b"key".to_vec();
    let value = vec![42; 64 * 1024];
    let saved = runtime.block_on(async {
        let owner = journal_ready(initial).await;
        let saved = owner.put(42, key.clone(), value.clone()).await.unwrap();
        for audit in [false, true] {
            assert!(matches!(
                owner.repair_journal(42, 3, None, audit).await,
                Err(kv::grpc::CallError::Kv(kv::Error::InvalidInput))
            ));
        }
        saved
    });
    nodes[3].start_with(
        Member::Four,
        &[
            "--kv",
            &replacement.to_string(),
            "42",
            "--kv-quorum-journal",
            "--kv-standby-tablet",
            "42",
        ],
    );
    eventually(
        || local::call(&nodes[3].root, Member::Four, &Request::Metrics).ok(),
        "member 4 did not start",
    );
    runtime.block_on(async {
        let standby = kv::grpc::Client::connect_lazy(replacement).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match standby.repair_journal(42, 4, None, true).await {
                    Err(kv::grpc::CallError::Kv(kv::Error::Unavailable)) => break,
                    Err(kv::grpc::CallError::Rpc(status))
                        if status.code() == tonic::Code::Unavailable => {}
                    other => panic!("standby audit before takeover: {other:?}"),
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let owner = journal_ready(initial).await;
        let repair = owner.repair_journal(42, 4, None, false).await.unwrap();
        assert_eq!((repair.copied, repair.next), (1, None));
    });
    nodes[0].stop(Member::One);
    runtime.block_on(async {
        let owner = journal_ready(replacement).await;
        assert_eq!(
            owner.get(key.clone()).await.unwrap().entry.unwrap().value,
            value
        );
        assert_eq!(owner.put(42, key, value).await.unwrap(), saved);
    });
    nodes[3].stop(Member::Four);
    let root = &nodes[3].root;
    std::fs::write(root.join("journal-placement.conf"), "42 1 3 4\n").unwrap();
    let failed = Command::new(env!("CARGO_BIN_EXE_fusedb"))
        .arg("serve")
        .arg(root)
        .arg("4")
        .output()
        .unwrap();
    assert!(!failed.status.success());
    assert!(
        String::from_utf8_lossy(&failed.stderr).contains("journal placement differs from disk")
    );
}

#[test]
fn populated_kv_journal_migrates_to_four_members() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let target = dir.path().join("target");
    let endpoints = [reserve("127.0.0.1"), reserve("127.0.0.1")];
    let [old, new] = endpoints
        .each_ref()
        .map(|listener| listener.local_addr().unwrap());
    drop(endpoints);
    let mut source = Cluster::start_all_with(
        source,
        false,
        &[
            "--kv",
            &old.to_string(),
            "42",
            "--kv-quorum-journal",
            "--kv-split",
            "b",
            "43",
            "--kv-split",
            "c",
            "44",
            "--kv-split",
            "d",
            "45",
            "--kv-snapshot-entries",
            "4",
        ],
    );
    local::init(&target).unwrap();
    let fourth: [TcpListener; 4] = std::array::from_fn(|_| reserve("127.0.0.1"));
    let mut routes: Vec<_> = Member::ALL
        .into_iter()
        .map(|member| local::endpoints(&target, member).unwrap())
        .collect();
    routes.push(fourth.each_ref().map(|socket| socket.local_addr().unwrap()));
    TcpCluster::write_routes(&target, &routes);
    let maps = [
        (42, [1, 2, 3]),
        (43, [1, 2, 4]),
        (44, [1, 3, 4]),
        (45, [2, 3, 4]),
    ];
    std::fs::write(
        target.join("journal-placement.conf"),
        "42 1 2 3\n43 1 2 4\n44 1 3 4\n45 2 3 4\n",
    )
    .unwrap();
    drop(fourth);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let bytes = |prefix, version| {
        (0..64 * 1024)
            .map(|i| (i as u8).wrapping_add(prefix).wrapping_mul(version))
            .collect::<Vec<_>>()
    };
    let repair = |tablet, node, head| async move {
        let client = kv::grpc::Client::connect_lazy(old).unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                match client.repair_journal(tablet, node, None, false).await {
                    Ok(page) if page.checkpoint == 4 => {
                        assert_eq!((page.head, page.next), (head, None));
                        assert_eq!(page.missing, page.copied);
                        break;
                    }
                    Ok(_) | Err(kv::grpc::CallError::Kv(kv::Error::Unavailable)) => (),
                    Err(error) => panic!("journal check for {tablet}/{node}: {error:?}"),
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
    };
    let saved = runtime.block_on(async {
        let owner = journal_ready(old).await;
        let mut saved = Vec::new();
        for (prefix, (tablet, _)) in (b'a'..=b'd').zip(maps) {
            let key = vec![prefix, b'0'];
            let initial = owner.put(1, key.clone(), bytes(prefix, 1)).await.unwrap();
            let lease = owner.grant_lease(2, key.clone(), 120_000).await.unwrap();
            let attached = owner
                .put_with_lease(3, key.clone(), bytes(prefix, 2), lease.lease_id)
                .await
                .unwrap();
            owner
                .put(4, vec![prefix, b'1'], vec![prefix])
                .await
                .unwrap();
            for node in 1..=3 {
                repair(tablet, node, 4).await;
            }
            owner
                .put(5, vec![prefix, b'2'], bytes(prefix, 3))
                .await
                .unwrap();
            for node in 1..=3 {
                repair(tablet, node, 5).await;
            }
            saved.push((initial, lease, attached));
        }
        saved
    });
    let source_root = source.root.clone();
    let migrate = || {
        Command::new(env!("CARGO_BIN_EXE_fusedb"))
            .arg("migrate-kv-journal")
            .arg(&target)
            .args([&source_root; 3])
            .output()
            .unwrap()
    };
    assert!(
        !migrate().status.success(),
        "migration opened a live source"
    );
    for member in Member::ALL {
        source.stop(member);
    }
    let result = migrate();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );

    let mut target = Cluster {
        root: target,
        children: [None, None, None, None],
        auto_gc: false,
    };
    let start = |target: &mut Cluster, first_addr: SocketAddr| {
        target.start_with(
            Member::One,
            &[
                "--kv",
                &first_addr.to_string(),
                "42",
                "--kv-quorum-journal",
                "--kv-snapshot-entries",
                "4",
            ],
        );
        target.start(Member::Two);
        target.start(Member::Three);
        target.start_with(
            Member::Four,
            &[
                "--kv",
                &new.to_string(),
                "43",
                "--kv-quorum-journal",
                "--kv-split",
                "c",
                "44",
                "--kv-split",
                "d",
                "45",
                "--kv-snapshot-entries",
                "4",
            ],
        );
    };
    // The first tablet stays on the old three members. The other three are
    // recovered by member 4, including after a full restart.
    for run in 0..2 {
        let first = reserve("127.0.0.1");
        let first_addr = first.local_addr().unwrap();
        drop(first);
        start(&mut target, first_addr);
        runtime.block_on(async {
            for (index, ((tablet, nodes), (initial, lease, attached))) in
                maps.into_iter().zip(&saved).enumerate()
            {
                let owner = journal_ready(if index == 0 { first_addr } else { new }).await;
                let prefix = b'a' + index as u8;
                let key = vec![prefix, b'0'];
                assert_eq!(
                    owner.get(key.clone()).await.unwrap().entry.unwrap().value,
                    bytes(prefix, 2)
                );
                assert_eq!(
                    owner
                        .get_at(key.clone(), 1)
                        .await
                        .unwrap()
                        .entry
                        .unwrap()
                        .value,
                    bytes(prefix, 1)
                );
                assert_eq!(
                    owner
                        .get(vec![prefix, b'1'])
                        .await
                        .unwrap()
                        .entry
                        .unwrap()
                        .value,
                    vec![prefix]
                );
                assert_eq!(
                    owner
                        .get(vec![prefix, b'2'])
                        .await
                        .unwrap()
                        .entry
                        .unwrap()
                        .value,
                    bytes(prefix, 3)
                );
                assert_eq!(
                    &owner.put(1, key.clone(), bytes(prefix, 1)).await.unwrap(),
                    initial
                );
                assert_eq!(
                    &owner.grant_lease(2, key.clone(), 120_000).await.unwrap(),
                    lease
                );
                assert_eq!(
                    &owner
                        .put_with_lease(3, key, bytes(prefix, 2), lease.lease_id)
                        .await
                        .unwrap(),
                    attached
                );
                if run == 1 {
                    for node in nodes {
                        let page = tokio::time::timeout(Duration::from_secs(15), async {
                            loop {
                                match owner.repair_journal(tablet, node, None, true).await {
                                    Ok(page) => break page,
                                    Err(kv::grpc::CallError::Kv(kv::Error::Unavailable)) => {
                                        tokio::time::sleep(Duration::from_millis(25)).await;
                                    }
                                    Err(error) => panic!("audit for {tablet}/{node}: {error:?}"),
                                }
                            }
                        })
                        .await
                        .unwrap_or_else(|_| panic!("audit for {tablet}/{node} timed out"));
                        assert_eq!(
                            (
                                page.head,
                                page.checkpoint,
                                page.missing,
                                page.copied,
                                page.next
                            ),
                            (5, 4, 0, 0, None)
                        );
                    }
                }
            }
        });
        for member in [Member::One, Member::Two, Member::Three, Member::Four] {
            target.stop(member);
        }
    }
}

#[test]
fn quorum_journal_repairs_checkpoint_and_records_before_full_restart() {
    let dir = tempfile::tempdir().unwrap();
    let first = reserve("127.0.0.1");
    let addr = first.local_addr().unwrap();
    let endpoint = addr.to_string();
    let options = [
        "--kv",
        &endpoint,
        "42",
        "--kv-quorum-journal",
        "--kv-snapshot-entries",
        "4",
    ];
    let mut cluster = TcpCluster::new(dir.path(), None);
    drop(first);
    cluster.nodes[0].start_with(Member::One, &options);
    cluster.start(Member::Two);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let key = b"key".to_vec();
    let original = vec![7; 64 * 1024];
    let newest = vec![9; 64 * 1024];
    let (initial, lease, attached) = runtime.block_on(async {
        let owner = journal_ready(addr).await;
        let initial = owner.put(1, key.clone(), original.clone()).await.unwrap();
        let lease = owner.grant_lease(2, key.clone(), 120_000).await.unwrap();
        let attached = owner
            .put_with_lease(3, key.clone(), newest.clone(), lease.lease_id)
            .await
            .unwrap();
        owner.put(4, b"small".to_vec(), vec![4]).await.unwrap();
        (initial, lease, attached)
    });
    cluster.start(Member::Three);

    let snapshot = runtime.block_on(async {
        let owner = journal_ready(addr).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(page) = owner.repair_journal(42, 3, None, true).await
                    && page.checkpoint >= 4
                {
                    assert_eq!((page.head, page.checkpoint), (4, 4));
                    assert!(page.missing >= 3, "{page:?}");
                    assert_eq!(page.copied, 0);
                    break page.checkpoint;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap()
    });
    runtime.block_on(async {
        let owner = journal_ready(addr).await;
        owner.put(5, b"small".to_vec(), vec![5]).await.unwrap();
        let page = owner.repair_journal(42, 3, None, false).await.unwrap();
        assert_eq!(page.missing, page.copied);
        assert!(page.copied >= 3 && page.next.is_none(), "{page:?}");
    });
    for member in Member::ALL {
        cluster.stop(member);
    }

    // Recover from every pair, including both pairs with the repaired disk.
    for (serving, peer, offline) in [
        (Member::Three, Member::Two, Member::One),
        (Member::One, Member::Three, Member::Two),
        (Member::Two, Member::One, Member::Three),
    ] {
        cluster.start(peer);
        let listener = reserve("127.0.0.1");
        let recovered_addr = listener.local_addr().unwrap();
        drop(listener);
        cluster.nodes[serving as usize].start_with(
            serving,
            &[
                "--kv",
                &recovered_addr.to_string(),
                "42",
                "--kv-quorum-journal",
                "--kv-snapshot-entries",
                "4",
            ],
        );
        let owner = runtime.block_on(journal_ready(recovered_addr));
        cluster.start(offline);
        runtime.block_on(async {
            assert_eq!(
                owner.get(key.clone()).await.unwrap().entry.unwrap().value,
                newest
            );
            assert_eq!(
                owner
                    .get_at(key.clone(), 1)
                    .await
                    .unwrap()
                    .entry
                    .unwrap()
                    .value,
                original
            );
            assert_eq!(
                owner.put(1, key.clone(), original.clone()).await.unwrap(),
                initial
            );
            assert_eq!(
                owner.grant_lease(2, key.clone(), 120_000).await.unwrap(),
                lease
            );
            assert_eq!(
                owner
                    .put_with_lease(3, key.clone(), newest.clone(), lease.lease_id)
                    .await
                    .unwrap(),
                attached
            );
            assert_eq!(
                owner
                    .get(b"small".to_vec())
                    .await
                    .unwrap()
                    .entry
                    .unwrap()
                    .value,
                vec![5]
            );
            tokio::time::timeout(Duration::from_secs(10), async {
                for target in 1..=3 {
                    loop {
                        match owner.repair_journal(42, target, None, true).await {
                            Ok(page) => {
                                assert_eq!(
                                    (
                                        page.head,
                                        page.checkpoint,
                                        page.missing,
                                        page.copied,
                                        page.next
                                    ),
                                    (5, snapshot, 0, 0, None)
                                );
                                break;
                            }
                            Err(kv::grpc::CallError::Kv(kv::Error::Unavailable)) => {
                                tokio::time::sleep(Duration::from_millis(25)).await
                            }
                            Err(error) => panic!("unexpected audit error: {error:?}"),
                        }
                    }
                }
            })
            .await
            .unwrap();
        });
        for member in Member::ALL {
            cluster.stop(member);
        }
    }
}

#[test]
fn quorum_journal_recovers_after_only_one_checkpoint_receipt() {
    use kv::grpc::CallError;
    use redb::ReadableDatabase;

    let dir = tempfile::tempdir().unwrap();
    let mut cluster = TcpCluster::new(dir.path(), None);
    let proxy_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (attempted, attempts) = mpsc::channel();
    let mut routes = cluster.addresses;
    routes[slot(Member::Two)][2] = publish_proxy(
        &proxy_runtime,
        routes[slot(Member::Two)][2],
        PublishFault::RejectJournalCheckpoint { attempted },
    );
    TcpCluster::write_routes(&cluster.node(Member::One).root, &routes);

    let first = reserve("127.0.0.1");
    let second = reserve("127.0.0.2");
    let first_addr = first.local_addr().unwrap();
    let second_addr = second.local_addr().unwrap();
    let first_endpoint = first_addr.to_string();
    let second_endpoint = second_addr.to_string();
    let options = |endpoint| {
        [
            "--kv",
            endpoint,
            "42",
            "--kv-quorum-journal",
            "--kv-snapshot-entries",
            "8",
        ]
    };
    drop(first);
    cluster.nodes[0].start_with(Member::One, &options(&first_endpoint));
    cluster.start(Member::Two);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let overwrite = |byte| kv::Txn {
        success: (0..16)
            .map(|slot| kv::Mutation::Put {
                key: vec![b'k', slot],
                value: vec![byte; 64 * 1024],
            })
            .collect(),
        ..kv::Txn::default()
    };
    let last = runtime.block_on(async {
        let owner = journal_ready(first_addr).await;
        let mut last = None;
        for step in 1..=8u8 {
            last = Some(owner.txn(step.into(), overwrite(step)).await.unwrap());
        }
        last.unwrap()
    });
    attempts.recv_timeout(Duration::from_secs(10)).unwrap();
    runtime.block_on(async {
        let owner = journal_ready(first_addr).await;
        assert!(matches!(
            owner.repair_journal(42, 1, None, true).await,
            Err(CallError::Kv(kv::Error::Unavailable))
        ));
    });

    // The first owner completed its local install while the proxy rejected
    // the second. Stop both processes before inspecting the durable state.
    cluster.stop(Member::One);
    cluster.stop(Member::Two);
    type Payload = (u64, [u8; 32], u64, &'static [u8]);
    let inspect = |cluster: &TcpCluster, member| {
        let db = redb::Database::open(
            cluster
                .node(member)
                .root
                .join(format!("member-{}", id(member)))
                .join("tablet-journal.redb"),
        )
        .unwrap();
        let read = db.begin_read().unwrap();
        let checkpoints = read
            .open_table(redb::TableDefinition::<u64, (u64, Payload)>::new(
                "checkpoint-v2",
            ))
            .unwrap();
        let records = read
            .open_table(redb::TableDefinition::<(u64, u64), (u64, u64, Payload)>::new("record-v3"))
            .unwrap();
        (
            checkpoints.get(42).unwrap().map(|row| row.value().0),
            records.get((42, 1)).unwrap().is_some(),
        )
    };
    assert_eq!(inspect(&cluster, Member::One), (Some(8), true));
    assert_eq!(inspect(&cluster, Member::Two), (None, true));

    cluster.start(Member::One);
    drop(second);
    cluster.nodes[1].start_with(Member::Two, &options(&second_endpoint));
    runtime.block_on(async {
        let owner = journal_ready(second_addr).await;
        assert_eq!(
            owner.get(vec![b'k', 0]).await.unwrap().entry.unwrap().value,
            vec![8; 64 * 1024]
        );
        assert_eq!(owner.txn(8, overwrite(8)).await.unwrap(), last);
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match owner.repair_journal(42, 2, None, true).await {
                    Ok(page) => {
                        assert_eq!(
                            (page.head, page.checkpoint, page.missing, page.next),
                            (8, 8, 0, None)
                        );
                        break;
                    }
                    Err(CallError::Kv(kv::Error::Unavailable)) => {
                        tokio::time::sleep(Duration::from_millis(25)).await
                    }
                    Err(error) => panic!("unexpected audit error: {error:?}"),
                }
            }
        })
        .await
        .unwrap();
    });
    cluster.stop(Member::Two);
    cluster.stop(Member::One);
    assert_eq!(inspect(&cluster, Member::One), (Some(8), false));
    assert_eq!(inspect(&cluster, Member::Two), (Some(8), false));
}

#[test]
fn quorum_journal_collects_overwritten_records_and_repairs_live_history() {
    use kv::grpc::CallError;
    use redb::ReadableDatabase;

    let dir = tempfile::tempdir().unwrap();
    let listener = reserve("127.0.0.1");
    let addr = listener.local_addr().unwrap();
    let endpoint = addr.to_string();
    let options = [
        "--kv",
        &endpoint,
        "42",
        "--kv-quorum-journal",
        "--kv-snapshot-entries",
        "4",
    ];
    let mut cluster = TcpCluster::new(dir.path(), None);
    drop(listener);
    cluster.nodes[0].start_with(Member::One, &options);
    cluster.start(Member::Two);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let value = |revision, slot| vec![revision ^ slot; 64 * 1024];
    let key = |slot| vec![b'k', slot];
    let overwrite = |revision| kv::Txn {
        success: (0..16)
            .map(|slot| kv::Mutation::Put {
                key: key(slot),
                value: value(revision, slot),
            })
            .collect(),
        ..kv::Txn::default()
    };

    let tail = runtime.block_on(async {
        let owner = journal_ready(addr).await;
        owner.put(1, b"anchor".to_vec(), value(1, 0)).await.unwrap();
        for revision in 2..=12 {
            owner
                .txn(revision.into(), overwrite(revision))
                .await
                .unwrap();
            if revision % 4 == 0 {
                tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        match owner.repair_journal(42, 1, None, true).await {
                            Ok(page) if page.checkpoint == u64::from(revision) => {
                                assert_eq!((page.missing, page.copied, page.next), (0, 0, None));
                                break;
                            }
                            Ok(_) | Err(CallError::Kv(kv::Error::Unavailable)) => {
                                tokio::time::sleep(Duration::from_millis(25)).await;
                            }
                            Err(error) => panic!("unexpected audit error: {error:?}"),
                        }
                    }
                })
                .await
                .unwrap();
            }
        }
        owner.txn(13, overwrite(13)).await.unwrap()
    });

    cluster.start(Member::Three);
    runtime.block_on(async {
        let owner = journal_ready(addr).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match owner.repair_journal(42, 3, None, false).await {
                    Ok(page) => {
                        assert_eq!((page.head, page.checkpoint, page.next), (13, 12, None));
                        assert_eq!(page.missing, page.copied);
                        let audit = owner.repair_journal(42, 3, None, true).await.unwrap();
                        assert_eq!((audit.missing, audit.copied), (0, 0));
                        break;
                    }
                    Err(CallError::Kv(kv::Error::Unavailable)) => {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    Err(error) => panic!("unexpected repair error: {error:?}"),
                }
            }
        })
        .await
        .unwrap();
    });
    for member in Member::ALL {
        cluster.stop(member);
        let disk = cluster
            .node(member)
            .root
            .join(format!("member-{}", id(member)))
            .join("tablet-journal.redb");
        let db = redb::Database::open(disk).unwrap();
        let read = db.begin_read().unwrap();
        type Payload = (u64, [u8; 32], u64, &'static [u8]);
        let records = read
            .open_table(redb::TableDefinition::<(u64, u64), (u64, u64, Payload)>::new("record-v3"))
            .unwrap();
        let (_, _, (_, _, anchor, _)) = records.get((42, 1)).unwrap().unwrap().value();
        let (_, _, (_, _, history, _)) = records.get((42, 11)).unwrap().unwrap().value();
        assert!(records.get((42, 2)).unwrap().is_none());
        let payloads = fusedb::VDisk::open(
            cluster
                .node(member)
                .root
                .join(format!("member-{}", id(member)))
                .join("tablet-journal-segments"),
        )
        .unwrap();
        for id in [anchor, history] {
            assert_ne!(id, 0);
            assert!(payloads.get(id).unwrap().is_some());
        }
    }

    cluster.start(Member::Two);
    cluster.nodes[2].start_with(Member::Three, &options);
    runtime.block_on(async {
        let owner = journal_ready(addr).await;
        assert!(matches!(
            owner.get_at(key(0), 2).await,
            Err(CallError::Kv(kv::Error::RevisionCompacted { .. }))
        ));
        for slot in 0..16 {
            assert_eq!(
                owner.get(key(slot)).await.unwrap().entry.unwrap().value,
                value(13, slot)
            );
            assert_eq!(
                owner
                    .get_at(key(slot), 11)
                    .await
                    .unwrap()
                    .entry
                    .unwrap()
                    .value,
                value(11, slot)
            );
        }
        assert_eq!(
            owner
                .get(b"anchor".to_vec())
                .await
                .unwrap()
                .entry
                .unwrap()
                .value,
            value(1, 0)
        );
        assert_eq!(owner.txn(13, overwrite(13)).await.unwrap(), tail);
    });
}

#[test]
fn quorum_journal_blocks_previous_owner_and_replays_after_restart() {
    use fusedb::kv::grpc::{CallError, Client};

    let dir = tempfile::tempdir().unwrap();
    let first = reserve("127.0.0.1");
    let second = reserve("127.0.0.2");
    let (first_addr, second_addr) = (first.local_addr().unwrap(), second.local_addr().unwrap());
    let first_endpoint = first_addr.to_string();
    let second_endpoint = second_addr.to_string();
    let first_options = ["--kv", &first_endpoint, "42", "--kv-quorum-journal"];
    let second_options = ["--kv", &second_endpoint, "42", "--kv-quorum-journal"];
    let mut cluster = TcpCluster::new(dir.path(), None);
    drop(first);
    cluster.nodes[0].start_with(Member::One, &first_options);
    cluster.start(Member::Two);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let old = runtime.block_on(journal_ready(first_addr));
    let key = b"key".to_vec();
    let first_value = vec![7; 64 * 1024];
    let first_result = runtime
        .block_on(old.put(1, key.clone(), first_value.clone()))
        .unwrap();

    cluster.start(Member::Three);
    cluster.stop(Member::Two);
    drop(second);
    cluster.nodes[1].start_with(Member::Two, &second_options);
    let new = runtime.block_on(journal_ready(second_addr));
    runtime.block_on(async {
        assert!(matches!(
            old.get(key.clone()).await,
            Err(CallError::Kv(kv::Error::StaleEpoch { .. }))
        ));
        assert!(matches!(
            old.put(2, key.clone(), vec![99]).await,
            Err(CallError::Kv(kv::Error::StaleEpoch { .. }))
        ));
        assert_eq!(
            new.put(1, key.clone(), first_value.clone()).await.unwrap(),
            first_result
        );
        assert!(matches!(
            new.put(1, key.clone(), vec![99]).await,
            Err(CallError::Kv(kv::Error::RequestConflict))
        ));
        assert_eq!(
            new.put(2, key.clone(), vec![11; 64 * 1024])
                .await
                .unwrap()
                .revision,
            2
        );
    });

    for member in Member::ALL {
        cluster.stop(member);
    }
    // The restart recovers from a quorum that excludes the most recent owner.
    cluster.start(Member::Three);
    cluster.nodes[0].start_with(Member::One, &first_options);
    runtime.block_on(async {
        let recovered = journal_ready(first_addr).await;
        assert_eq!(
            recovered
                .get(key.clone())
                .await
                .unwrap()
                .entry
                .unwrap()
                .value,
            vec![11; 64 * 1024]
        );
        assert_eq!(
            recovered
                .get_at(key.clone(), 1)
                .await
                .unwrap()
                .entry
                .unwrap()
                .value,
            first_value
        );
        assert_eq!(
            recovered.put(1, key.clone(), first_value).await.unwrap(),
            first_result
        );
    });

    // One disk may durably accept a record without a write quorum. It may
    // neither acknowledge that write nor serve a linearizable read alone.
    cluster.stop(Member::Three);
    let pending_txn = kv::Txn {
        compares: vec![kv::Compare {
            key: key.clone(),
            mod_revision: 2,
        }],
        success: vec![
            kv::Mutation::Put {
                key: key.clone(),
                value: vec![13],
            },
            kv::Mutation::Put {
                key: b"second".to_vec(),
                value: vec![17],
            },
        ],
        ..kv::Txn::default()
    };
    runtime.block_on(async {
        let client = Client::connect_lazy(first_addr).unwrap();
        assert!(matches!(
            client.get(key.clone()).await,
            Err(CallError::Kv(kv::Error::Unavailable))
        ));
        assert!(matches!(
            client.txn(3, pending_txn.clone()).await,
            Err(CallError::Kv(kv::Error::OutcomeUnknown))
        ));
    });
    cluster.stop(Member::One);
    cluster.start(Member::Three);
    cluster.nodes[0].start_with(Member::One, &first_options);
    runtime.block_on(async {
        let recovered = journal_ready(first_addr).await;
        assert_eq!(
            recovered
                .get(key.clone())
                .await
                .unwrap()
                .entry
                .unwrap()
                .value,
            vec![13]
        );
        assert_eq!(
            recovered
                .get(b"second".to_vec())
                .await
                .unwrap()
                .entry
                .unwrap()
                .value,
            vec![17]
        );
        assert_eq!(
            recovered.txn(3, pending_txn).await.unwrap(),
            kv::TxnResult {
                succeeded: true,
                revision: 3,
                changed: 2,
            }
        );
    });
}

#[test]
fn quorum_journal_replays_transaction_after_lost_client_reply() {
    use kv::grpc::{CallError, wire as kv_wire};

    let dir = tempfile::tempdir().unwrap();
    let first = reserve("127.0.0.1");
    let third = reserve("127.0.0.3");
    let (first_addr, third_addr) = (first.local_addr().unwrap(), third.local_addr().unwrap());
    drop((first, third));
    let mut cluster = TcpCluster::new(dir.path(), None);
    cluster.nodes[0].start_with(
        Member::One,
        &["--kv", &first_addr.to_string(), "42", "--kv-quorum-journal"],
    );
    cluster.start(Member::Two);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let txn = kv::Txn {
        compares: vec![kv::Compare {
            key: b"row/a".to_vec(),
            mod_revision: 0,
        }],
        success: vec![
            kv::Mutation::Put {
                key: b"row/a".to_vec(),
                value: vec![19; 64 * 1024],
            },
            kv::Mutation::Put {
                key: b"row/b".to_vec(),
                value: vec![23; 64 * 1024],
            },
        ],
        failure: vec![kv::Mutation::Delete {
            key: b"row/b".to_vec(),
        }],
    };
    let (committed, observed) = mpsc::channel();
    runtime.block_on(async {
        journal_ready(first_addr).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxied = listener.local_addr().unwrap();
        let target = Endpoint::from_shared(format!("http://{first_addr}"))
            .unwrap()
            .connect_lazy();
        let proxy = tokio::spawn(async move {
            Server::builder()
                .add_service(kv_wire::key_value_server::KeyValueServer::new(
                    DropTxnReply { target, committed },
                ))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let client = kv::grpc::Client::connect_lazy(proxied).unwrap();
        assert!(matches!(
            client.txn(100, txn.clone()).await,
            Err(CallError::Rpc(status)) if status.code() == tonic::Code::Unavailable
        ));
        proxy.abort();
    });
    let original = observed.try_recv().expect("the proxy did not see an ACK");
    assert_eq!(
        (original.succeeded, original.revision, original.changed),
        (true, 1, 2)
    );

    // Power off both replicas that accepted the transaction. Recover from the
    // restarted peer and a third member that never saw the write.
    cluster.stop(Member::One);
    cluster.stop(Member::Two);
    cluster.start(Member::Two);
    cluster.nodes[2].start_with(
        Member::Three,
        &["--kv", &third_addr.to_string(), "42", "--kv-quorum-journal"],
    );
    runtime.block_on(async {
        let new = journal_ready(third_addr).await;
        assert_eq!(
            new.txn(100, txn).await.unwrap(),
            kv::TxnResult {
                succeeded: true,
                revision: 1,
                changed: 2,
            }
        );
        let page = new.range(b"row/".to_vec(), None, 8).await.unwrap();
        assert_eq!(page.revision, Some(1));
        assert_eq!(page.entries.len(), 2);
        for (entry, (key, byte)) in page
            .entries
            .into_iter()
            .zip([(b"row/a", 19), (b"row/b", 23)])
        {
            assert_eq!(&entry.key, key);
            assert_eq!(entry.value, vec![byte; 64 * 1024]);
            assert_eq!(entry.mod_revision, 1);
        }
    });
}

#[test]
fn quorum_journal_reads_disk_values_from_another_replica() {
    let dir = tempfile::tempdir().unwrap();
    let first = reserve("127.0.0.1");
    let third = reserve("127.0.0.3");
    let (first_addr, third_addr) = (first.local_addr().unwrap(), third.local_addr().unwrap());
    drop((first, third));
    let mut cluster = TcpCluster::new(dir.path(), None);
    cluster.nodes[0].start_with(
        Member::One,
        &["--kv", &first_addr.to_string(), "42", "--kv-quorum-journal"],
    );
    cluster.start(Member::Two);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let key = b"row/b".to_vec();
    let prefix = b"row/".to_vec();
    let from_failure = vec![42; 64 * 1024];
    let leased = vec![79; 64 * 1024];
    let txn = kv::Txn {
        compares: vec![kv::Compare {
            key: key.clone(),
            mod_revision: 10,
        }],
        success: vec![kv::Mutation::Put {
            key: key.clone(),
            value: vec![1; 64 * 1024],
        }],
        failure: vec![kv::Mutation::Put {
            key: key.clone(),
            value: from_failure.clone(),
        }],
    };
    let (original, put) = runtime.block_on(async {
        let old = journal_ready(first_addr).await;
        let original = old.txn(1, txn.clone()).await.unwrap();
        assert_eq!((original.succeeded, original.revision), (false, 1));
        let lease = old.grant_lease(2, key.clone(), 60_000).await.unwrap();
        let put = old
            .put_with_lease(3, key.clone(), leased.clone(), lease.lease_id)
            .await
            .unwrap();
        // Move the head beyond both records so recovery does not re-accept
        // either value on the replacement's local disk.
        old.put(4, b"tail".to_vec(), vec![8]).await.unwrap();
        (original, put)
    });
    cluster.stop(Member::One);
    cluster.stop(Member::Two);
    cluster.start(Member::Two);
    cluster.nodes[2].start_with(
        Member::Three,
        &["--kv", &third_addr.to_string(), "42", "--kv-quorum-journal"],
    );
    runtime.block_on(async {
        let new = journal_ready(third_addr).await;
        assert_eq!(new.txn(1, txn).await.unwrap(), original);
        assert_eq!(
            new.put_with_lease(3, key.clone(), leased.clone(), put.lease_id)
                .await
                .unwrap(),
            put
        );
        assert_eq!(
            new.get(key.clone()).await.unwrap().entry.unwrap().value,
            leased
        );
        let page = new.range_at(prefix.clone(), None, 8, 1).await.unwrap();
        assert_eq!(page.revision, Some(1));
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].value, from_failure);

        let mut watch = new.watch(prefix, Some(1)).await.unwrap();
        let batch = tokio::time::timeout(Duration::from_secs(5), watch.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            batch.events,
            vec![kv::Event::Put(kv::Entry {
                key,
                value: leased,
                mod_revision: put.revision,
            })]
        );
    });
}

struct DropTxnReply {
    target: Channel,
    committed: mpsc::Sender<kv::grpc::wire::TxnReply>,
}

macro_rules! txn_reply_proxy {
    ($($method:ident: $request:ident => $reply:ty),* $(,)?) => {
        #[tonic::async_trait]
        impl kv::grpc::wire::key_value_server::KeyValue for DropTxnReply {
            type WatchStream = tokio_stream::Empty<Result<kv::grpc::wire::WatchReply, Status>>;

            $(async fn $method(
                &self,
                _: RpcRequest<kv::grpc::wire::$request>,
            ) -> Result<RpcResponse<$reply>, Status> {
                Err(Status::unimplemented("test proxies only Txn"))
            })*

            async fn txn(
                &self,
                request: RpcRequest<kv::grpc::wire::TxnRequest>,
            ) -> Result<RpcResponse<kv::grpc::wire::TxnReply>, Status> {
                let reply = kv::grpc::wire::key_value_client::KeyValueClient::new(self.target.clone())
                    .txn(request.into_inner())
                    .await?;
                self.committed.send(reply.into_inner()).unwrap();
                Err(Status::unavailable("test dropped committed Txn reply"))
            }
        }
    };
}

txn_reply_proxy!(
    get: GetRequest => kv::grpc::wire::GetReply,
    range: RangeRequest => kv::grpc::wire::RangeReply,
    put: PutRequest => kv::grpc::wire::TxnReply,
    delete: DeleteRequest => kv::grpc::wire::TxnReply,
    watch: WatchRequest => Self::WatchStream,
    lease: LeaseRequest => kv::grpc::wire::LeaseReply,
    repair_journal: RepairJournalRequest => kv::grpc::wire::RepairJournalReply,
);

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
            "--kv-cache-blocks",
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
        // Read the checkpointed value twice to exercise the warm block path
        // before the replacement owner fences this process.
        for _ in 0..2 {
            assert_eq!(
                old.get(right.clone()).await.unwrap().entry.unwrap().value,
                value
            );
        }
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
        let stale = old.get(right.clone()).await;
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

pub(super) fn block_journal(
    root: &Path,
    member: Member,
    tablet: u64,
    generation: (u64, u64),
) -> Option<(u64, u64)> {
    // PeerRequest::TabletJournal and journal::Request::Block.
    let bytes = journal_rpc(root, member, (4_u8, 0_u8, tablet, generation))?;
    postcard::from_bytes(bytes.strip_prefix(&[4, 0])?).ok()
}

pub(super) fn journal_entry(root: &Path, member: Member, tablet: u64, key: u64) -> Option<Vec<u8>> {
    // ReadEntry permits an observer generation above the local promise.
    let response = journal_rpc(root, member, (4_u8, 4_u8, tablet, (u64::MAX, 1_u64), key))?;
    let (_, bytes): ((u64, u64), Vec<u8>) =
        postcard::from_bytes(response.strip_prefix(&[4, 7, 1])?).ok()?;
    Some(bytes)
}

pub(super) fn journal_head(
    root: &Path,
    member: Member,
    tablet: u64,
) -> Option<((u64, u64), u64, u64)> {
    // ReadCheckpoint returns the persisted generation on any mismatch.
    let response = journal_rpc(root, member, (4_u8, 5_u8, tablet, (u64::MAX, 1_u64), 1_u64))?;
    let generation: (u64, u64) = postcard::from_bytes(response.strip_prefix(&[4, 4])?).ok()?;
    if generation.0 == 0 {
        return None;
    }
    let (head, through) = block_journal(root, member, tablet, generation)?;
    Some((generation, head, through))
}

type JournalPins = Vec<(u64, fusedb::blobstorage::Content)>;

pub(super) fn journal_checkpoint(
    root: &Path,
    member: Member,
    tablet: u64,
) -> Option<(u64, JournalPins)> {
    let (generation, _, through) = journal_head(root, member, tablet)?;
    if through == 0 {
        return None;
    }
    let response = journal_rpc(root, member, (4_u8, 5_u8, tablet, generation, through))?;
    let (_, pins): (Vec<u8>, Vec<_>) =
        postcard::from_bytes(response.strip_prefix(&[4, 8])?).ok()?;
    Some((through, pins))
}

fn journal_rpc(root: &Path, member: Member, request: impl serde::Serialize) -> Option<Vec<u8>> {
    let address = local::endpoints(root, member).ok()?[2];
    let payload = postcard::to_allocvec(&request).unwrap();
    let frames = payload
        .chunks(64 * 1024)
        .map(|chunk| wire::Frame {
            payload: chunk.to_vec(),
        })
        .collect::<Vec<_>>();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(1), async {
                let channel = Endpoint::from_shared(format!("http://{address}"))
                    .unwrap()
                    .connect_lazy();
                let mut response = wire::blob_storage_client::BlobStorageClient::new(channel)
                    .max_decoding_message_size(64 * 1024 + 16)
                    .peer(tokio_stream::iter(frames))
                    .await
                    .ok()?
                    .into_inner();
                let mut bytes = Vec::new();
                while let Some(frame) = response.message().await.ok()? {
                    bytes.extend(frame.payload);
                }
                Some(bytes)
            })
            .await
            .ok()?
        })
}

enum PublishFault {
    DropCheckpointReply {
        committed: mpsc::Sender<fusedb::blobstorage::SstCheckpoint>,
        pause_stage: std::sync::Mutex<Option<StagePause>>,
    },
    RejectJournalCheckpoint {
        attempted: mpsc::Sender<()>,
    },
    RejectJournalAccept {
        key: BlobKey,
        intercepted: mpsc::Sender<()>,
        after_sync: bool,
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
        _: RpcRequest<wire::Frame>,
    ) -> Result<RpcResponse<wire::Accepted>, Status> {
        Err(Status::unimplemented("test does not proxy the Raft lane"))
    }

    async fn snapshot(
        &self,
        _: RpcRequest<Streaming<wire::Frame>>,
    ) -> Result<RpcResponse<wire::Accepted>, Status> {
        Err(Status::unimplemented("test proxies only the Raft lane"))
    }

    type PeerStream = Streaming<wire::Frame>;

    async fn peer(
        &self,
        request: RpcRequest<Streaming<wire::Frame>>,
    ) -> Result<RpcResponse<Self::PeerStream>, Status> {
        let mut request = request.into_inner();
        let mut frames = Vec::new();
        while let Some(frame) = request.message().await? {
            frames.push(frame);
        }
        // Postcard enum tags for PeerRequest::TabletJournal (4) and
        // journal::Request::InstallCheckpoint (6).
        let mut prefix = frames
            .iter()
            .flat_map(|frame| frame.payload.iter().copied());
        let tag = (prefix.next(), prefix.next());
        if let PublishFault::RejectJournalCheckpoint { attempted } = &self.fault
            && tag == (Some(4), Some(6))
        {
            let _ = attempted.send(());
            return Err(Status::unavailable("test blocked checkpoint installation"));
        }
        let mut drop_reply = None;
        if let PublishFault::RejectJournalAccept {
            key,
            intercepted,
            after_sync,
        } = &self.fault
            && tag == (Some(4), Some(3))
        {
            // Accept carries tablet, generation round/issuer, step, then bytes.
            let bytes: Vec<_> = prefix.collect();
            if let Ok(((tablet, _, _, step), _)) =
                postcard::take_from_bytes::<(u64, u64, u64, u64)>(&bytes)
                && (tablet, step) == (key.tablet, key.key)
            {
                if !after_sync {
                    let _ = intercepted.send(());
                    return Err(Status::unavailable("test blocked journal append"));
                }
                drop_reply = Some(intercepted);
            }
        }
        let mut response = wire::blob_storage_client::BlobStorageClient::new(self.target.clone())
            .max_decoding_message_size(64 * 1024 + 16)
            .peer(tokio_stream::iter(frames))
            .await?;
        if let Some(intercepted) = drop_reply {
            let frame = response.get_mut().message().await?;
            // PeerResponse::TabletJournal(4), journal::Response::Accepted(3).
            if frame.is_some_and(|frame| frame.payload == [4, 3]) {
                let _ = intercepted.send(());
            }
            return Err(Status::unavailable("test dropped journal receipt"));
        }
        Ok(response)
    }

    type ClientStream = Streaming<wire::Frame>;

    async fn client(
        &self,
        request: RpcRequest<Streaming<wire::Frame>>,
    ) -> Result<RpcResponse<Self::ClientStream>, Status> {
        let mut request = request.into_inner();
        let mut frames = Vec::new();
        let mut bytes = Vec::new();
        while let Some(frame) = request.message().await? {
            bytes.extend_from_slice(&frame.payload);
            frames.push(frame);
        }
        let decoded = postcard::from_bytes(&bytes);
        let PublishFault::DropCheckpointReply {
            committed,
            pause_stage,
        } = &self.fault
        else {
            return Err(Status::unimplemented(
                "test does not proxy this client lane",
            ));
        };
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
                children: [None, None, None, None],
                auto_gc: true,
            }
        });
        drop(listeners);
        Self { nodes, addresses }
    }

    fn write_routes(root: &Path, addresses: &[[SocketAddr; 4]]) {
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
fn grpc_replication_uses_recovered_peer_before_backoff_expires() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = TcpCluster::new(dir.path(), None);
    cluster.start(Member::Two);
    cluster.start(Member::Three);
    let (leader, _) = cluster.leader();
    let preferred = if leader == Member::Two {
        Member::Three
    } else {
        Member::Two
    };
    assert_eq!(cluster.node(leader).fence(leader, 0), Response::Fenced(1));

    // Member 1 is first in the default order. The failed store puts it
    // behind the other peer and the write commits using that second peer.
    let started = Instant::now();
    let first = stored(cluster.node(leader).put(leader, 1, 1, b"before restart"));
    let Response::RaftCheckpoint { index } =
        cluster.node(leader).call(leader, Request::CheckpointRaft)
    else {
        panic!("leader checkpoint failed")
    };
    cluster.start(Member::One);
    eventually(
        || match local::call(
            &cluster.node(Member::One).root,
            Member::One,
            &Request::CheckpointRaft,
        ) {
            Ok(Response::RaftCheckpoint { index: applied }) if applied >= index => Some(()),
            _ => None,
        },
        "restarted peer did not catch up",
    );
    let second = stored(cluster.node(leader).put(leader, 2, 1, b"preferred peer"));

    // Lose the preferred replica while member 1 is still penalized.
    // The quorum can publish only if the leader stores the second copy there.
    cluster.stop(preferred);
    let request = Request::Put {
        key: blob_key(3),
        epoch: 1,
        bytes: b"recovered peer".to_vec(),
    };
    let third = eventually(
        || match local::call(&cluster.node(leader).root, leader, &request) {
            Ok(Response::Stored(blob)) => Some(blob),
            Ok(Response::Unavailable | Response::OutcomeUnknown) => None,
            reply => panic!("unexpected write reply during peer fallback: {reply:?}"),
        },
        "replication did not fall back to the recovered peer",
    );
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "write only recovered after the peer penalty could have expired"
    );

    cluster.stop(Member::One);
    let disk = fusedb::VDisk::open(cluster.node(Member::One).root.join("member-1")).unwrap();
    assert_eq!(disk.get(first.physical_id).unwrap(), None);
    assert_eq!(disk.get(second.physical_id).unwrap(), None);
    assert_eq!(
        disk.get(third.physical_id).unwrap(),
        Some(b"recovered peer".to_vec())
    );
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
    let request = Request::Put {
        key: blob_key(2),
        epoch: 1,
        bytes: orphan_bytes.clone(),
    };
    let (current, retry) = eventually(
        || {
            // The first Status after restart can report a leader that has
            // not yet heard the survivor's higher term. Follow the two live
            // members until one can commit the same logical write.
            [follower, lagging].into_iter().find_map(|member| {
                match local::call(&cluster.node(member).root, member, &request).ok()? {
                    Response::Stored(blob) => Some((member, blob)),
                    Response::Unavailable
                    | Response::NotLeader { .. }
                    | Response::OutcomeUnknown => None,
                    reply => panic!("unexpected response to orphan retry: {reply:?}"),
                }
            })
        },
        "logical write did not recover after the orphan was collected",
    );
    let node = cluster.node(current);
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
fn sql_quorum_aborts_without_a_decision() {
    sql_quorum_recovery(1 << 63, 3, false, false);
}

#[test]
fn sql_quorum_finishes_after_partial_apply() {
    sql_quorum_recovery((1 << 63) + 2, 3, false, true);
}

#[test]
fn sql_quorum_recovers_lost_receipts() {
    sql_quorum_recovery(1 << 63, 3, true, true);
}

#[test]
fn sql_quorum_repairs_sole_checkpoint_and_recovers_with_a_different_quorum() {
    use redb::ReadableDatabase;

    let dir = tempfile::tempdir().unwrap();
    let mut cluster = TcpCluster::new(dir.path(), None);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (attempted, attempts) = mpsc::channel();
    let mut routes = cluster.addresses;
    routes[slot(Member::Two)][2] = publish_proxy(
        &runtime,
        routes[slot(Member::Two)][2],
        PublishFault::RejectJournalCheckpoint { attempted },
    );
    let options = ["--datashard-diagnostics", "--snapshot-entries", "0"];
    let root = |cluster: &TcpCluster, member| cluster.node(member).root.clone();
    let first = root(&cluster, Member::One);
    TcpCluster::write_routes(&first, &routes);
    cluster.start(Member::Two);
    cluster.nodes[slot(Member::One)].start_with(Member::One, &options);
    let table = || "checkpoint_rows".to_owned();
    let result = eventually(
        || {
            ds::call(
                &first,
                &ds::Request::Create {
                    request_id: 1,
                    table: table(),
                    definition: TableDef {
                        columns: vec![
                            ColumnDef {
                                name: "id".into(),
                                ty: Type::Uint64,
                                nullable: false,
                            },
                            ColumnDef {
                                name: "body".into(),
                                ty: Type::Text,
                                nullable: false,
                            },
                        ],
                        primary_key: "id".into(),
                        splits: vec![],
                    },
                },
            )
            .ok()?
            .ok()
        },
        "SQL table did not open",
    );
    let ds::Reply::Table(created) = result else {
        panic!("unexpected create reply: {result:?}")
    };
    let tablet = created.partitions[0].tablet;
    let row = vec![Value::Uint64(1), Value::Text("x".repeat(32 * 1024))];
    let write = ds::Request::Transact {
        request_id: 2,
        table: table(),
        mutations: vec![RowMutation::Insert(row.clone())],
    };
    let saved = ds::call(&first, &write).unwrap().unwrap();
    let snapshot = ds::Request::Snapshot {
        table: table(),
        key: 1,
    };
    assert_eq!(
        ds::call(&first, &snapshot).unwrap(),
        Err(ds::Error::Storage(kv::Error::Unavailable))
    );
    attempts.recv_timeout(Duration::from_secs(5)).unwrap();
    cluster.stop(Member::One);
    cluster.stop(Member::Two);

    let inspect = |cluster: &TcpCluster, member| {
        type Payload = (u64, [u8; 32], u64, &'static [u8]);
        let db = redb::Database::open(
            root(cluster, member)
                .join(format!("member-{}", id(member)))
                .join("tablet-journal.redb"),
        )
        .unwrap();
        let read = db.begin_read().unwrap();
        let checkpoints = read
            .open_table(redb::TableDefinition::<u64, (u64, Payload)>::new(
                "checkpoint-v2",
            ))
            .unwrap();
        let records = read
            .open_table(redb::TableDefinition::<(u64, u64), (u64, u64, Payload)>::new("record-v3"))
            .unwrap();
        (
            checkpoints.get(tablet).unwrap().map(|row| row.value().0),
            records.get((tablet, 1)).unwrap().is_some(),
        )
    };
    // The sole receipt never authorizes prefix collection.
    assert_eq!(inspect(&cluster, Member::One), (Some(2), true));
    assert_eq!(inspect(&cluster, Member::Two), (None, true));

    let verify = |root: &Path| {
        let request = ds::Request::Range {
            table: table(),
            start: 0,
            end: None,
            limit: 16,
        };
        assert_eq!(
            eventually(
                || ds::call(root, &request).ok()?.ok(),
                "checkpoint did not recover"
            ),
            ds::Reply::Range {
                rows: vec![row.clone()],
                next: None
            }
        );
        assert_eq!(ds::call(root, &write).unwrap().unwrap(), saved);
    };
    // Only member one has the manifest. Member three has neither the
    // checkpoint nor any of its staged blocks.
    TcpCluster::write_routes(&first, &cluster.addresses);
    cluster.start(Member::One);
    cluster.nodes[slot(Member::Three)].start_with(Member::Three, &options);
    verify(&root(&cluster, Member::Three));
    cluster.stop(Member::Three);
    cluster.stop(Member::One);
    assert_eq!(inspect(&cluster, Member::Three), (Some(2), false));

    // Lose the sole original receipt. The repaired keep set must serve both
    // row reads and deduplication without it.
    cluster.start(Member::Three);
    cluster.nodes[slot(Member::Two)].start_with(Member::Two, &options);
    verify(&root(&cluster, Member::Two));
}

fn sql_quorum_recovery(tablet: u64, step: u64, after_sync: bool, committed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = TcpCluster::new(dir.path(), None);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let owner = Member::Three;
    let mut routes = cluster.addresses;
    let (intercepted, faults) = mpsc::channel();
    for peer in [Member::One, Member::Two] {
        routes[slot(peer)][2] = publish_proxy(
            &runtime,
            cluster.addresses[slot(peer)][2],
            PublishFault::RejectJournalAccept {
                key: BlobKey { tablet, key: step },
                intercepted: intercepted.clone(),
                after_sync,
            },
        );
        cluster.start(peer);
    }
    let options = [
        "--datashard-diagnostics",
        "--cross-shard-writes",
        "--snapshot-entries",
        "0",
    ];
    let root = cluster.node(owner).root.clone();
    TcpCluster::write_routes(&root, &routes);
    cluster.nodes[slot(owner)].start_with(owner, &options);
    let execute = |root: &Path, request: &ds::Request| {
        eventually(
            || match ds::call(root, request).ok()? {
                Err(ds::Error::Storage(
                    kv::Error::Unavailable | kv::Error::OutcomeUnknown | kv::Error::Overloaded,
                )) => None,
                reply => Some(reply),
            },
            "direct SQL request did not finish",
        )
    };
    let table = || "direct_rows".to_owned();
    assert!(matches!(
        execute(
            &root,
            &ds::Request::Create {
                request_id: 1,
                table: table(),
                definition: TableDef {
                    columns: vec![
                        ColumnDef {
                            name: "id".into(),
                            ty: Type::Uint64,
                            nullable: false
                        },
                        ColumnDef {
                            name: "body".into(),
                            ty: Type::Text,
                            nullable: false
                        }
                    ],
                    primary_key: "id".into(),
                    splits: vec![10],
                },
            }
        ),
        Ok(ds::Reply::Table(_))
    ));
    let row = |key| vec![Value::Uint64(key), Value::Text("x".repeat(16 * 1024))];
    let insert = |request_id, keys: [u64; 2]| ds::Request::Transact {
        request_id,
        table: table(),
        mutations: keys
            .into_iter()
            .map(|key| RowMutation::Insert(row(key)))
            .collect(),
    };
    let write = insert(2, [1, 11]);
    assert_eq!(
        ds::call(&root, &write).unwrap(),
        Err(ds::Error::Storage(kv::Error::OutcomeUnknown))
    );
    faults.recv_timeout(Duration::from_secs(5)).unwrap();
    // Exclude the old owner from recovery. A lone local Accept is discarded.
    cluster.stop(owner);
    let replacement = Member::One;
    cluster.stop(replacement);
    cluster.nodes[slot(replacement)].start_with(replacement, &options);
    let new_root = cluster.node(replacement).root.clone();
    let read = ds::Request::Range {
        table: table(),
        start: 0,
        end: None,
        limit: 16,
    };
    assert_eq!(
        execute(&new_root, &read),
        Ok(ds::Reply::Range {
            rows: if committed {
                vec![row(1), row(11)]
            } else {
                Vec::new()
            },
            next: None,
        })
    );
    let saved = Ok(ds::Reply::Transaction(kv::TxnResult {
        succeeded: true,
        revision: 2,
        changed: 2,
    }));
    assert_eq!(execute(&new_root, &write), saved);
    assert_eq!(
        execute(&new_root, &insert(2, [2, 12])),
        Err(ds::Error::Storage(kv::Error::RequestConflict))
    );
    assert_eq!(
        execute(&new_root, &insert(3, [1, 13])),
        Err(ds::Error::DuplicateKey)
    );
    for key in [1, 11] {
        assert!(matches!(
            execute(
                &new_root,
                &ds::Request::Snapshot {
                    table: table(),
                    key
                }
            ),
            Ok(ds::Reply::Snapshot { .. })
        ));
    }
    let split = ds::Request::Split {
        request_id: 4,
        table: table(),
        key: 12,
    };
    eventually(
        || match execute(&new_root, &split) {
            Ok(ds::Reply::Table(table)) if table.partitions.len() == 3 => Some(()),
            Ok(ds::Reply::SplitPending { .. }) | Err(ds::Error::SplitInProgress) => None,
            other => panic!("unexpected split result: {other:?}"),
        },
        "direct SQL split did not publish",
    );
    cluster.stop(replacement);
    cluster.stop(Member::Two);
    TcpCluster::write_routes(&root, &cluster.addresses);
    // A full restart with a different quorum must find the checkpoint, blocks,
    // participant state and catalog reply even with a lagging local disk.
    cluster.start(Member::Two);
    cluster.nodes[slot(owner)].start_with(owner, &options);
    assert_eq!(
        execute(&root, &read),
        Ok(ds::Reply::Range {
            rows: vec![row(1), row(11)],
            next: None
        })
    );
    assert_eq!(execute(&root, &write), saved);
    assert_eq!(
        execute(&root, &insert(3, [1, 13])),
        Err(ds::Error::DuplicateKey)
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

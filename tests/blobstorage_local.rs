use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use std::{
    io::Write,
    net::{Shutdown, TcpStream},
};

use fusedb::blobstorage::local::{self, Request, Response};
use fusedb::blobstorage::{Blob, BlobKey, Member, Rejection};
use fusedb::datashard::{self as ds, ColumnDef, Mutation as RowMutation, TableDef, Type, Value};
use fusedb::kv::{self, Compare, Mutation, Txn, TxnResult};

#[path = "blobstorage_local/network.rs"]
mod network;

const TABLET: u64 = 42;

struct Cluster {
    root: PathBuf,
    children: [Option<Child>; 3],
    auto_gc: bool,
}

impl Cluster {
    fn start_all(root: PathBuf) -> Self {
        Self::start_all_with_gc(root, true)
    }

    fn start_all_with_gc(root: PathBuf, auto_gc: bool) -> Self {
        Self::start_all_with(root, auto_gc, &[])
    }

    fn start_all_with(root: PathBuf, auto_gc: bool, first_options: &[&str]) -> Self {
        init(&root);
        let mut cluster = Self {
            root,
            children: [None, None, None],
            auto_gc,
        };
        cluster.start_with(Member::One, first_options);
        for member in [Member::Two, Member::Three] {
            cluster.start(member);
        }
        cluster
    }

    fn start(&mut self, member: Member) {
        self.start_with(member, &[]);
    }

    fn start_with(&mut self, member: Member, options: &[&str]) {
        let slot = &mut self.children[slot(member)];
        assert!(slot.is_none());
        let mut command = Command::new(env!("CARGO_BIN_EXE_fusedb"));
        command
            .arg("serve")
            .arg(&self.root)
            .arg(id(member))
            .args(options);
        if !self.auto_gc {
            command.arg("--no-auto-gc");
        }
        *slot = Some(command.stdin(Stdio::null()).spawn().unwrap());
    }

    fn stop(&mut self, member: Member) {
        let mut child = self.children[slot(member)].take().unwrap();
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
    }

    fn leader(&self) -> (Member, u64) {
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            for member in Member::ALL {
                if self.children[slot(member)].is_some()
                    && let Ok(Response::Status {
                        leader: Some(leader),
                        term,
                    }) = local::call(&self.root, member, &Request::Status)
                    && leader == member
                {
                    return (leader, term);
                }
            }
            assert!(Instant::now() < deadline, "no leader elected");
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn call(&self, member: Member, request: Request) -> Response {
        local::call(&self.root, member, &request).unwrap()
    }

    fn fence(&self, leader: Member, expected_epoch: u64) -> Response {
        self.call(
            leader,
            Request::Fence {
                tablet: TABLET,
                expected_epoch,
                request_id: 10 + expected_epoch,
            },
        )
    }

    fn put(&self, leader: Member, key: u64, epoch: u64, bytes: &[u8]) -> Response {
        self.call(
            leader,
            Request::Put {
                key: blob_key(key),
                epoch,
                bytes: bytes.to_vec(),
            },
        )
    }

    fn get(&self, leader: Member, key: u64) -> Response {
        self.call(leader, Request::Get { key: blob_key(key) })
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for child in self.children.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn id(member: Member) -> &'static str {
    match member {
        Member::One => "1",
        Member::Two => "2",
        Member::Three => "3",
    }
}

fn slot(member: Member) -> usize {
    id(member).parse::<usize>().unwrap() - 1
}

fn blob_key(key: u64) -> BlobKey {
    BlobKey {
        tablet: TABLET,
        key,
    }
}

fn stored(response: Response) -> Blob {
    let Response::Stored(blob) = response else {
        panic!("expected Stored, got {response:?}")
    };
    blob
}

fn init(root: &Path) {
    assert!(
        Command::new(env!("CARGO_BIN_EXE_fusedb"))
            .arg("init")
            .arg(root)
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn separate_processes_elect_recover_and_repair_after_a_leader_crash() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start_all(dir.path().join("g"));

    let (old_leader, old_term) = cluster.leader();
    assert_eq!(cluster.fence(old_leader, 0), Response::Fenced(1));
    let before = stored(cluster.put(old_leader, 1, 1, b"before"));
    cluster.stop(old_leader);

    let (leader, term) = cluster.leader();
    assert_ne!(leader, old_leader);
    assert!(term > old_term);
    assert_eq!(
        cluster.get(leader, 1),
        Response::Data(Some(b"before".to_vec()))
    );
    assert_eq!(
        cluster.put(leader, 1, 1, b"before"),
        Response::Stored(before)
    );
    assert_eq!(cluster.fence(leader, 1), Response::Fenced(2));
    assert_eq!(
        cluster.put(leader, 2, 1, b"stale"),
        Response::Rejected(Rejection::StaleEpoch { current: 2 })
    );
    assert_eq!(cluster.get(leader, 2), Response::Data(None));
    let after = stored(cluster.put(leader, 2, 2, b"after"));
    for key in 3..=6 {
        stored(cluster.put(leader, key, 2, b"another"));
    }

    cluster.start(old_leader);
    let deadline = Instant::now() + Duration::from_secs(8);
    let next = loop {
        let reply = cluster.call(
            leader,
            Request::Repair {
                target: old_leader,
                after: None,
            },
        );
        match reply {
            Response::Repaired {
                copied: 3,
                next: Some(next),
            } => break next,
            Response::Unavailable if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(20))
            }
            _ => panic!("unexpected first repair reply: {reply:?}"),
        }
    };
    assert_eq!(next, blob_key(4));
    assert_eq!(
        cluster.call(
            leader,
            Request::Repair {
                target: old_leader,
                after: Some(next)
            }
        ),
        Response::Repaired {
            copied: 2,
            next: None
        }
    );

    cluster.stop(leader);
    let (leader, _) = cluster.leader();
    assert_eq!(
        cluster.get(leader, 2),
        Response::Data(Some(b"after".to_vec()))
    );
    assert_eq!(cluster.put(leader, 2, 2, b"after"), Response::Stored(after));

    let follower = Member::ALL
        .into_iter()
        .find(|&member| member != leader && cluster.children[slot(member)].is_some())
        .unwrap();
    cluster.stop(follower);
    assert!(matches!(
        cluster.get(leader, 99),
        Response::Unavailable | Response::NotLeader { .. }
    ));

    // Inspect the repaired replica's data directly; a Get could use another disk.
    if cluster.children[slot(old_leader)].is_some() {
        cluster.stop(old_leader);
    }
    let disk =
        fusedb::VDisk::open(cluster.root.join(format!("member-{}", id(old_leader)))).unwrap();
    assert_eq!(
        disk.get(after.physical_id).unwrap().as_deref(),
        Some(b"after".as_slice())
    );
}

#[test]
fn blobstorage_serves_other_clients_while_one_rpc_is_stalled() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = Cluster::start_all(dir.path().join("g"));
    let (leader, _) = cluster.leader();
    let stalled = network::stall_client(local::endpoints(&cluster.root, leader).unwrap()[3]);
    let before = Instant::now();
    assert_eq!(cluster.fence(leader, 0), Response::Fenced(1));
    assert!(before.elapsed() < Duration::from_secs(12));
    thread::scope(|scope| {
        for key in 1_u64..=3 {
            let cluster = &cluster;
            scope.spawn(move || {
                let bytes = key.to_le_bytes();
                // Each of the two replica endpoints can admit one Store at a
                // time. Retry the same logical key and contents after overload.
                let put = || {
                    eventually(
                        || match cluster.put(leader, key, 1, &bytes) {
                            Response::Stored(blob) => Some(blob),
                            Response::Unavailable | Response::OutcomeUnknown => None,
                            reply => panic!("unexpected Put reply: {reply:?}"),
                        },
                        "Put did not recover from replica admission pressure",
                    )
                };
                let first = put();
                assert_eq!(put(), first);
                assert_eq!(
                    cluster.get(leader, key),
                    Response::Data(Some(bytes.to_vec()))
                );
            });
        }
    });
    drop(stalled);
}

struct KvProcess(Child);

impl KvProcess {
    fn start(root: &Path, instance: &str) -> Self {
        Self::start_with_interval(root, instance, 0)
    }

    fn start_with_interval(root: &Path, instance: &str, entries: u64) -> Self {
        Self(
            Command::new(env!("CARGO_BIN_EXE_fusedb"))
                .arg("kv")
                .arg("serve")
                .arg(root)
                .arg(instance)
                .arg(TABLET.to_string())
                .arg(entries.to_string())
                .spawn()
                .unwrap(),
        )
    }
}

impl Drop for KvProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn eventually<T>(probe: impl FnMut() -> Option<T>, reason: &str) -> T {
    eventually_within(Duration::from_secs(8), probe, reason)
}

fn eventually_within<T>(
    timeout: Duration,
    mut probe: impl FnMut() -> Option<T>,
    reason: &str,
) -> T {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(result) = probe() {
            return result;
        }
        assert!(Instant::now() < deadline, "{reason}");
        thread::sleep(Duration::from_millis(20));
    }
}

fn diagnostic_stream(endpoint: PathBuf) -> TcpStream {
    TcpStream::connect(std::fs::read_to_string(endpoint).unwrap()).unwrap()
}

fn send_without_reading_reply(endpoint: PathBuf, request: &impl serde::Serialize) {
    let mut stream = diagnostic_stream(endpoint);
    let bytes = postcard::to_allocvec(request).unwrap();
    stream
        .write_all(&(bytes.len() as u32).to_le_bytes())
        .unwrap();
    stream.write_all(&bytes).unwrap();
    stream.shutdown(Shutdown::Write).unwrap();
}

#[test]
fn datashard_recovers_catalog_schema_snapshot_and_atomic_row_batch() {
    let dir = tempfile::tempdir().unwrap();
    let options = ["--datashard-diagnostics", "--snapshot-entries", "0"];
    let mut cluster = Cluster::start_all_with(dir.path().join("g"), true, &options);
    let root = &cluster.root.clone();
    let name = || "accounts".to_string();
    let call = |request| ds::call(root, &request).unwrap();
    let open = |request: &ds::Request| {
        eventually(|| ds::call(root, request).ok(), "DataShard did not start")
    };
    let define = ds::Request::Create {
        request_id: 90,
        table: name(),
        definition: TableDef {
            columns: vec![
                ColumnDef {
                    name: "note".into(),
                    ty: Type::Text,
                    nullable: true,
                },
                ColumnDef {
                    name: "id".into(),
                    ty: Type::Uint64,
                    nullable: false,
                },
                ColumnDef {
                    name: "balance".into(),
                    ty: Type::Int64,
                    nullable: false,
                },
            ],
            primary_key: "id".into(),
            splits: vec![100],
        },
    };
    let Ok(ds::Reply::Table(schema)) = open(&define) else {
        panic!("table was not created")
    };
    assert_eq!(
        (
            schema.schema_version,
            schema.partition_version,
            schema.primary_key
        ),
        (1, 1, 2)
    );
    assert_eq!(
        schema
            .partitions
            .iter()
            .map(|s| s.start)
            .collect::<Vec<_>>(),
        [0, 100]
    );
    let row = |key, balance| vec![Value::Null, Value::Uint64(key), Value::Int64(balance)];
    let txn = |request_id, mutations| ds::Request::Transact {
        request_id,
        table: name(),
        mutations,
    };
    let get = |key| ds::Request::Get { table: name(), key };
    let range = |start, limit| ds::Request::Range {
        table: name(),
        start,
        end: None,
        limit,
    };
    let initial = || txn(1, vec![RowMutation::Insert(row(1, -10))]);
    let seeded = call(initial());
    assert!(matches!(
        seeded,
        Ok(ds::Reply::Transaction(TxnResult { changed: 1, .. }))
    ));
    // An old DataShard used the same KV journal and full snapshot as this binary.
    cluster.stop(Member::One);
    cluster.leader();
    let legacy = KvProcess(
        Command::new(env!("CARGO_BIN_EXE_fusedb"))
            .arg("kv")
            .arg("serve")
            .arg(root)
            .arg("legacy")
            .arg(schema.partitions[0].tablet.to_string())
            .arg("0")
            .spawn()
            .unwrap(),
    );
    assert_eq!(
        eventually(
            || kv::local::call(root, "legacy", &kv::Request::Snapshot).ok(),
            "legacy owner unavailable"
        ),
        Ok(kv::Reply::Snapshot {
            key: 3,
            revision: 2
        })
    );
    assert_eq!(
        kv::local::call(root, "legacy", &kv::Request::Compact).unwrap(),
        Ok(kv::Reply::Compacted { before: 3 })
    );
    drop(legacy);
    cluster.start_with(Member::One, &options);
    assert_eq!(open(&get(1)), Ok(ds::Reply::Row(Some(row(1, -10)))));
    assert_eq!(call(initial()), seeded);
    let Ok(ds::Reply::Snapshot { key: checkpoint }) = call(ds::Request::Snapshot {
        table: name(),
        key: 1,
    }) else {
        panic!("snapshot not committed")
    };
    assert_eq!(
        call(ds::Request::Compact {
            table: name(),
            key: 1
        }),
        Ok(ds::Reply::Compacted { before: checkpoint })
    );
    let tail = || {
        txn(
            2,
            vec![
                RowMutation::Upsert(row(1, 10)),
                RowMutation::Insert(row(2, 20)),
            ],
        )
    };
    let committed = call(tail());
    assert!(matches!(
        committed,
        Ok(ds::Reply::Transaction(TxnResult { changed: 2, .. }))
    ));
    assert!(call(txn(1, vec![RowMutation::Insert(row(u64::MAX, 50))])).is_ok());
    assert_eq!(
        call(txn(
            3,
            vec![RowMutation::Delete(1), RowMutation::Delete(u64::MAX)]
        )),
        Err(ds::Error::CrossShardTransaction)
    );
    let duplicate = || {
        txn(
            4,
            vec![RowMutation::Insert(row(1, 1000)), RowMutation::Delete(2)],
        )
    };
    assert_eq!(call(duplicate()), Err(ds::Error::DuplicateKey));
    assert_eq!(
        call(txn(
            5,
            vec![RowMutation::Upsert(vec![
                Value::Null,
                Value::Uint64(1),
                Value::Null
            ])]
        )),
        Err(ds::Error::InvalidInput)
    );

    cluster.stop(Member::One);
    cluster.start_with(Member::One, &options);
    assert_eq!(open(&define), Ok(ds::Reply::Table(schema.clone())));
    assert_eq!(
        call(ds::Request::Describe { table: name() }),
        Ok(ds::Reply::Table(schema))
    );
    assert_eq!(call(tail()), committed);
    assert_eq!(call(initial()), seeded);
    assert_eq!(call(duplicate()), Err(ds::Error::DuplicateKey));
    assert_eq!(call(get(2)), Ok(ds::Reply::Row(Some(row(2, 20)))));
    assert_eq!(
        call(range(0, 2)),
        Ok(ds::Reply::Range {
            rows: vec![row(1, 10), row(2, 20)],
            next: Some(3)
        })
    );
    assert_eq!(
        call(range(3, 1)),
        Ok(ds::Reply::Range {
            rows: vec![row(u64::MAX, 50)],
            next: None
        })
    );
    assert!(matches!(
        call(txn(6, vec![RowMutation::Delete(2)])),
        Ok(ds::Reply::Transaction(TxnResult { changed: 1, .. }))
    ));
    assert_eq!(call(get(2)), Ok(ds::Reply::Row(None)));
}

#[test]
fn datashard_sst_cache_preserves_the_owner_read_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = Cluster::start_all_with(
        dir.path().join("g"),
        true,
        &[
            "--datashard-diagnostics",
            "--snapshot-entries",
            "0",
            "--cache-mib",
            "1",
        ],
    );
    let (leader, _) = cluster.leader();
    let root = &cluster.root;
    let name = || "cached".to_string();
    let create = ds::Request::Create {
        request_id: 1,
        table: name(),
        definition: TableDef {
            columns: vec![ColumnDef {
                name: "id".into(),
                ty: Type::Uint64,
                nullable: false,
            }],
            primary_key: "id".into(),
            splits: vec![],
        },
    };
    let ds::Reply::Table(table) =
        eventually(|| ds::call(root, &create).ok(), "owner unavailable").unwrap()
    else {
        panic!("table was not created");
    };
    let row = || vec![Value::Uint64(1)];
    let call = |request| ds::call(root, &request).unwrap();
    call(ds::Request::Transact {
        request_id: 1,
        table: name(),
        mutations: vec![RowMutation::Insert(row())],
    })
    .unwrap();
    let get = || ds::Request::ProfiledGet {
        table: name(),
        key: 1,
    };
    let check = |expected| {
        assert!(matches!(call(get()), Ok(ds::Reply::ProfiledRow {
            row: Some(found), path, maintenance: ds::Maintenance::Idle, ..
        }) if path == expected && found == row()));
    };
    check(ds::ReadPath::Memtable);
    call(ds::Request::Snapshot {
        table: name(),
        key: 1,
    })
    .unwrap();
    check(ds::ReadPath::Storage);
    check(ds::ReadPath::Cache);
    assert_eq!(
        cluster.call(
            leader,
            Request::Fence {
                tablet: table.partitions[0].tablet,
                expected_epoch: 1,
                request_id: 77,
            }
        ),
        Response::Fenced(2)
    );
    assert_eq!(
        call(get()),
        Err(ds::Error::Storage(kv::Error::StaleEpoch { current: 2 }))
    );
}

#[test]
fn datashard_slow_compaction_does_not_hold_other_shards() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = Cluster::start_all_with(
        dir.path().join("g"),
        true,
        &[
            "--datashard-diagnostics",
            "--snapshot-entries",
            "3",
            "--cache-mib",
            "0",
            "--compaction-mib-per-sec",
            "1",
        ],
    );
    let root = &cluster.root;
    let table = || "parallel_rows".to_owned();
    let create = ds::Request::Create {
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
                    name: "payload".into(),
                    ty: Type::Text,
                    nullable: false,
                },
            ],
            primary_key: "id".into(),
            splits: vec![100],
        },
    };
    assert!(matches!(
        eventually(|| ds::call(root, &create).ok(), "DataShard unavailable"),
        Ok(ds::Reply::Table(_))
    ));
    let call = |request| ds::call(root, &request).unwrap().unwrap();
    let insert = |request_id, rows: Vec<ds::Row>| {
        call(ds::Request::Transact {
            request_id,
            table: table(),
            mutations: rows.into_iter().map(RowMutation::Insert).collect(),
        })
    };
    let outside = vec![Value::Uint64(100), Value::Text("fast".into())];
    insert(1, vec![outside.clone()]);
    let stalled = diagnostic_stream(root.join("ds.addr"));
    let large = "x".repeat(60 * 1024);
    for (request_id, start) in [(1, 1), (2, 33)] {
        insert(
            request_id,
            (start..start + 32)
                .map(|key| vec![Value::Uint64(key), Value::Text(large.clone())])
                .collect(),
        );
    }
    eventually(
        || {
            matches!(call(ds::Request::StorageStats { table: table(), key: 1 }),
        ds::Reply::StorageStats(stats) if stats.flushing)
            .then_some(())
        },
        "automatic flush not started",
    );

    let (done, completion) = std::sync::mpsc::channel();
    thread::scope(|scope| {
        scope.spawn(|| {
            let result = call(ds::Request::Compact {
                table: table(),
                key: 1,
            });
            done.send(result).unwrap();
        });
        assert_eq!(
            call(ds::Request::Get {
                table: table(),
                key: 100
            }),
            ds::Reply::Row(Some(outside))
        );
        assert!(matches!(
            call(ds::Request::Describe { table: table() }),
            ds::Reply::Table(_)
        ));
        assert!(matches!(
            completion.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        assert!(matches!(
            completion.recv_timeout(Duration::from_secs(20)).unwrap(),
            ds::Reply::Compacted { .. }
        ));
    });
    drop(stalled);
}

#[test]
fn automatic_split_routes_rows_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let options = [
        "--datashard-diagnostics",
        "--snapshot-entries",
        "0",
        "--auto-split-mib",
        "1",
        "--compaction-mib-per-sec",
        "1",
    ];
    let mut cluster = Cluster::start_all_with(dir.path().join("g"), true, &options);
    let root = cluster.root.clone();
    let table = || "auto_rows".to_owned();
    let create = ds::Request::Create {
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
                    name: "payload".into(),
                    ty: Type::Text,
                    nullable: false,
                },
            ],
            primary_key: "id".into(),
            splits: vec![],
        },
    };
    let exec = |request: &ds::Request| {
        eventually(
            || ds::call(&root, request).ok().and_then(Result::ok),
            "automatic split request failed",
        )
    };
    let ds::Reply::Table(original) = exec(&create) else {
        panic!("table layout unavailable");
    };
    assert_eq!(original.partition_version, 1);
    let payload = "x".repeat(48 * 1024);
    let row = |key| vec![Value::Uint64(key), Value::Text(payload.clone())];
    let write = ds::Request::Transact {
        table: table(),
        request_id: 2,
        mutations: (1..=24).map(|key| RowMutation::Upsert(row(key))).collect(),
    };
    exec(&write);
    let describe = ds::Request::Describe { table: table() };
    let manual = ds::Request::Split {
        request_id: 3,
        table: table(),
        key: 11,
    };
    let (leader, _) = cluster.leader();
    let source = original.partitions[0].tablet;
    // A child is opened only after the automatic intent has been published.
    // Its paced import leaves the original source frozen for the manual call.
    eventually(
        || match local::call(&root, leader, &Request::TabletHead { tablet: source + 1 }).ok()? {
            Response::TabletHead {
                last_key: Some(1), ..
            } => Some(()),
            _ => None,
        },
        "automatic split did not open a child",
    );
    assert_eq!(
        ds::call(&root, &manual).unwrap(),
        Err(ds::Error::SplitInProgress)
    );
    let layout = eventually(
        || match ds::call(&root, &describe) {
            Ok(Ok(ds::Reply::Table(table))) if table.partition_version == 2 => Some(table),
            _ => None,
        },
        "size threshold did not trigger a split",
    );
    assert_eq!(layout.partitions.len(), 2);
    assert_ne!(layout.partitions[1].start, 11);
    cluster.stop(Member::One);
    cluster.start_with(Member::One, &options);
    assert_eq!(exec(&describe), ds::Reply::Table(layout));
    let list = ds::Request::Range {
        table: table(),
        start: 0,
        end: None,
        limit: 32,
    };
    assert_eq!(
        exec(&list),
        ds::Reply::Range {
            rows: (1..=24).map(row).collect(),
            next: None
        }
    );
    assert!(matches!(
        exec(&write),
        ds::Reply::Transaction(TxnResult { changed: 24, .. })
    ));
}

#[test]
fn cross_shard_write_recovers_lost_reply_after_owner_restart() {
    let dir = tempfile::tempdir().unwrap();
    let options = [
        "--datashard-diagnostics",
        "--snapshot-entries",
        "0",
        "--cross-shard-writes",
    ];
    let mut cluster = Cluster::start_all_with(dir.path().join("g"), true, &options);
    let root = cluster.root.clone();
    let table = || "distributed_rows".to_owned();
    let exec = |request: &ds::Request| {
        eventually(
            || match ds::call(&root, request).ok()? {
                Err(ds::Error::Storage(
                    kv::Error::Unavailable | kv::Error::OutcomeUnknown | kv::Error::Overloaded,
                )) => None,
                reply => Some(reply),
            },
            "cross-shard request did not finish",
        )
    };
    let row = |key| vec![Value::Uint64(key)];
    let insert = |request_id, keys: &[u64]| ds::Request::Transact {
        request_id,
        table: table(),
        mutations: keys
            .iter()
            .map(|&key| RowMutation::Insert(row(key)))
            .collect(),
    };
    let ds::Reply::Table(layout) = exec(&ds::Request::Create {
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
    })
    .unwrap() else {
        panic!("create did not return a layout")
    };
    exec(&insert(2, &[1, 11])).unwrap();
    assert_eq!(exec(&insert(3, &[2, 11])), Err(ds::Error::DuplicateKey));
    assert_eq!(
        exec(&ds::Request::Get {
            table: table(),
            key: 2
        }),
        Ok(ds::Reply::Row(None))
    );

    let retry = insert(4, &[3, 13]);
    let (leader, _) = cluster.leader();
    let head = |tablet| match local::call(&root, leader, &Request::TabletHead { tablet }).ok()? {
        Response::TabletHead { last_key, .. } => last_key,
        _ => None,
    };
    let before = layout
        .partitions
        .iter()
        .map(|p| head(p.tablet).unwrap())
        .collect::<Vec<_>>();
    send_without_reading_reply(root.join("ds.addr"), &retry);
    eventually(
        || {
            layout
                .partitions
                .iter()
                .zip(&before)
                .all(|(p, &old)| head(p.tablet) == Some(old + 1))
                .then_some(())
        },
        "one-shot cross-shard append did not commit",
    );
    cluster.stop(Member::One);
    cluster.start_with(Member::One, &options);
    let confirmed = exec(&retry);
    assert!(matches!(
        confirmed,
        Ok(ds::Reply::Transaction(TxnResult {
            succeeded: true,
            changed: 2,
            ..
        }))
    ));
    assert_eq!(
        exec(&insert(4, &[4, 14])),
        Err(ds::Error::Storage(kv::Error::RequestConflict))
    );
    assert_eq!(
        exec(&ds::Request::Range {
            table: table(),
            start: 0,
            end: None,
            limit: 16
        }),
        Ok(ds::Reply::Range {
            rows: [1, 3, 11, 13].into_iter().map(row).collect(),
            next: None,
        })
    );
    let split = ds::Request::Split {
        request_id: 5,
        table: table(),
        key: 12,
    };
    eventually(
        || match exec(&split).ok()? {
            ds::Reply::Table(table) if table.partition_version == 2 => Some(()),
            _ => None,
        },
        "split did not complete after the cross-shard write",
    );
    assert_eq!(exec(&retry), confirmed);
    exec(&ds::Request::Transact {
        request_id: 6,
        table: table(),
        mutations: vec![RowMutation::Delete(11)],
    })
    .unwrap();
    // An aborted Insert stays aborted, even without the original conflict.
    assert_eq!(exec(&insert(3, &[2, 11])), Err(ds::Error::DuplicateKey));
    assert_eq!(
        exec(&ds::Request::Get {
            table: table(),
            key: 2
        }),
        Ok(ds::Reply::Row(None))
    );
}

#[test]
fn automatic_gc_reclaims_unpublished_copies_and_preserves_published_data() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("g");
    let mut cluster = Cluster::start_all_with_gc(root.clone(), false);
    let (leader, _) = cluster.leader();
    assert_eq!(cluster.fence(leader, 0), Response::Fenced(1));
    let published = stored(cluster.put(leader, 1, 1, b"live"));
    for member in Member::ALL {
        cluster.stop(member);
    }
    // Model a coordinator that lost its process after the stores, before
    // proposing publication. Seed a distinct immutable ID on all three disks.
    let orphan = published.physical_id + 1;
    let path = |member| root.join(format!("member-{}", id(member)));
    let bytes = vec![0xA5; 128 * 1024];
    let mut payloads = Vec::new();
    for member in Member::ALL {
        let mut disk = fusedb::VDisk::open(path(member)).unwrap();
        disk.put(orphan, &bytes).unwrap();
        let segment =
            std::fs::File::open(path(member).join("segment-00000000000000000000.dat")).unwrap();
        let offset = segment.metadata().unwrap().len() - bytes.len() as u64 + 8192;
        payloads.push((segment, offset));
    }
    cluster.auto_gc = true;
    for member in Member::ALL {
        cluster.start(member);
    }
    let (leader, _) = cluster.leader();
    eventually_within(
        Duration::from_secs(75),
        || {
            payloads
                .iter()
                .all(|(file, offset)| {
                    let mut byte = [0xA5];
                    file.read_exact_at(&mut byte, *offset).is_ok() && byte == [0]
                })
                .then_some(())
        },
        "orphan payload was not punched on all members",
    );
    assert_eq!(
        cluster.get(leader, 1),
        Response::Data(Some(b"live".to_vec()))
    );
    for member in Member::ALL {
        cluster.stop(member);
        let mut disk = fusedb::VDisk::open(path(member)).unwrap();
        assert_eq!(disk.get(orphan).unwrap(), None);
        assert!(disk.put(orphan, &bytes).is_err());
    }
}

#[test]
fn datashard_split_recovers_before_and_after_catalog_switch() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start_all(dir.path().join("g"));
    let (leader, _) = cluster.leader();
    let member = Member::ALL
        .into_iter()
        .find(|&member| member != leader)
        .unwrap();
    let root = &cluster.root.clone();
    let restart = |cluster: &mut Cluster| {
        cluster.stop(member);
        cluster.start_with(
            member,
            &[
                "--datashard-diagnostics",
                "--snapshot-entries",
                "0",
                "--compaction-mib-per-sec",
                "1",
            ],
        );
    };
    restart(&mut cluster);
    let name = || "split_rows".to_owned();
    let create = ds::Request::Create {
        request_id: 1,
        table: name(),
        definition: TableDef {
            columns: vec![
                ColumnDef {
                    name: "id".into(),
                    ty: Type::Uint64,
                    nullable: false,
                },
                ColumnDef {
                    name: "payload".into(),
                    ty: Type::Text,
                    nullable: false,
                },
            ],
            primary_key: "id".into(),
            splits: vec![1000],
        },
    };
    let Ok(ds::Reply::Table(original)) =
        eventually(|| ds::call(root, &create).ok(), "DataShard unavailable")
    else {
        panic!("cannot create test table");
    };
    let source = original.partitions[0].tablet;
    let left = original.partitions[1].tablet + 1;
    let right = left + 1;
    let body = "x".repeat(60 * 1024);
    let row = |key| vec![Value::Uint64(key), Value::Text(body.clone())];
    let txn = |request_id, mutations| ds::Request::Transact {
        request_id,
        table: name(),
        mutations,
    };
    let call = |request| ds::call(root, &request).unwrap();
    let crossing = || {
        txn(
            10,
            vec![RowMutation::Insert(row(1)), RowMutation::Insert(row(100))],
        )
    };
    let confirmed = call(crossing()).unwrap();
    assert!(matches!(
        confirmed,
        ds::Reply::Transaction(TxnResult { changed: 2, .. })
    ));
    call(txn(
        11,
        (101..133)
            .map(|key| RowMutation::Insert(row(key)))
            .collect(),
    ))
    .unwrap();
    call(txn(10, vec![RowMutation::Insert(row(u64::MAX))])).unwrap();
    call(ds::Request::Snapshot {
        table: name(),
        key: 1,
    })
    .unwrap();
    call(txn(12, vec![RowMutation::Delete(101)])).unwrap();
    let failed_insert = || {
        txn(
            13,
            vec![RowMutation::Insert(row(1)), RowMutation::Insert(row(2))],
        )
    };
    assert_eq!(call(failed_insert()), Err(ds::Error::DuplicateKey));
    let split = || ds::Request::Split {
        request_id: 50,
        table: name(),
        key: 100,
    };
    assert_eq!(call(split()), Ok(ds::Reply::SplitPending { source }));
    let describe = || ds::Request::Describe { table: name() };
    let get = |key| ds::Request::Get { table: name(), key };
    let checkpoint =
        |tablet| match local::call(root, leader, &Request::RecoverSst { tablet }).unwrap() {
            Response::SstRecovery { checkpoint, .. } => checkpoint,
            reply => panic!("unexpected recovery reply: {reply:?}"),
        };
    let source_manifest = BlobKey {
        tablet: source,
        key: checkpoint(source).unwrap().manifest,
    };
    let copied_left = eventually(|| checkpoint(left), "left split checkpoint missing");
    assert!(checkpoint(right).is_none());
    assert_eq!(call(describe()), Ok(ds::Reply::Table(original.clone())));
    assert!(matches!(
        cluster.call(
            leader,
            Request::Get {
                key: source_manifest
            }
        ),
        Response::Data(Some(_))
    ));
    assert_eq!(call(get(100)), Err(ds::Error::SplitInProgress));
    assert_eq!(call(get(u64::MAX)), Ok(ds::Reply::Row(Some(row(u64::MAX)))));
    // The new owner resumes the accepted operation without a repeat Split RPC.
    restart(&mut cluster);
    let updated = eventually(
        || match ds::call(root, &describe()) {
            Ok(Ok(ds::Reply::Table(table))) if table.partition_version == 2 => Some(table),
            _ => None,
        },
        "split did not resume after owner kill",
    );
    assert_eq!(checkpoint(left), Some(copied_left));
    assert!(checkpoint(right).is_some());
    assert_eq!(updated.id, original.id);
    assert_eq!(updated.schema_version, original.schema_version);
    assert_eq!(
        updated.partitions,
        vec![
            ds::Partition {
                start: 0,
                tablet: left
            },
            ds::Partition {
                start: 100,
                tablet: right
            },
            original.partitions[1].clone(),
        ]
    );
    restart(&mut cluster);
    assert_eq!(
        eventually(
            || ds::call(root, &describe()).ok(),
            "replacement unavailable"
        ),
        Ok(ds::Reply::Table(updated.clone()))
    );
    assert_eq!(call(split()), Ok(ds::Reply::Table(updated.clone())));
    eventually(
        || {
            (cluster.call(leader, Request::RecoverSst { tablet: source })
                == Response::Rejected(Rejection::TabletRetired))
            .then_some(())
        },
        "catalog did not retire the split source",
    );
    assert_eq!(
        cluster.call(
            leader,
            Request::Get {
                key: source_manifest
            }
        ),
        Response::Data(None)
    );
    assert_eq!(call(create), Ok(ds::Reply::Table(updated)));
    assert_eq!(call(crossing()), Ok(confirmed));
    assert_eq!(call(failed_insert()), Err(ds::Error::DuplicateKey));
    assert_eq!(
        call(txn(
            14,
            vec![RowMutation::Insert(row(2)), RowMutation::Insert(row(101))]
        )),
        Err(ds::Error::CrossShardTransaction)
    );
    assert_eq!(call(get(2)), Ok(ds::Reply::Row(None)));
    assert_eq!(call(get(101)), Ok(ds::Reply::Row(None)));
    let range = |start, limit| ds::Request::Range {
        table: name(),
        start,
        end: None,
        limit,
    };
    assert_eq!(
        call(range(0, 2)),
        Ok(ds::Reply::Range {
            rows: vec![row(1), row(100)],
            next: Some(101)
        })
    );
    let expected: Vec<_> = (102..133).chain([u64::MAX]).map(row).collect();
    assert_eq!(
        call(range(101, 64)),
        Ok(ds::Reply::Range {
            rows: expected,
            next: None
        })
    );
    assert!(matches!(
        call(txn(15, vec![RowMutation::Delete(100)])),
        Ok(ds::Reply::Transaction(TxnResult { changed: 1, .. }))
    ));
    call(ds::Request::Snapshot {
        table: name(),
        key: 100,
    })
    .unwrap();
    assert_eq!(call(get(100)), Ok(ds::Reply::Row(None)));

    let second = ds::Request::Split {
        request_id: 51,
        table: name(),
        key: 50,
    };
    assert_eq!(call(second), Ok(ds::Reply::SplitPending { source: left }));
    eventually(
        || match ds::call(root, &describe()) {
            Ok(Ok(ds::Reply::Table(table))) if table.partition_version == 3 => Some(()),
            _ => None,
        },
        "repeated split did not finish",
    );
    assert_eq!(call(get(50)), Ok(ds::Reply::Row(None)));
    assert!(matches!(
        call(crossing()),
        Ok(ds::Reply::Transaction(TxnResult { changed: 2, .. }))
    ));
}

#[test]
fn retired_tablet_stays_fenced_and_physical_gc_resumes_after_crash() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start_all_with_gc(dir.path().join("g"), false);
    let (leader, _) = cluster.leader();
    let tablet = (1 << 63) + 1;
    let key = |key| BlobKey { tablet, key };
    let fence = || Request::Fence {
        tablet,
        expected_epoch: 0,
        request_id: 1,
    };
    assert_eq!(cluster.call(leader, fence()), Response::Fenced(1));
    let payload = vec![42; 64 * 1024];
    let put = |sequence| Request::Put {
        key: key(sequence),
        epoch: 1,
        bytes: payload.clone(),
    };
    for sequence in 1..=65 {
        stored(cluster.call(leader, put(sequence)));
    }
    let open_segment = |member| {
        let disk_path = cluster.root.join(format!("member-{}", id(member)));
        std::fs::File::open(disk_path.join("segment-00000000000000000000.dat")).unwrap()
    };
    let segment = open_segment(leader);
    // The leader stages a durable copy on the first other member in order.
    let lagging = Member::ALL
        .into_iter()
        .find(|&member| member != leader)
        .unwrap();
    let lagging_segment = open_segment(lagging);
    let allocated = segment.metadata().unwrap().blocks();
    let lagging_allocated = lagging_segment.metadata().unwrap().blocks();
    let payload_byte = |file: &std::fs::File, index: u64| {
        let mut byte = [0];
        // All writes are the same size and this is a fresh VDisk.
        file.read_exact_at(&mut byte, index * (24 + payload.len() as u64) + 4096)
            .unwrap();
        byte[0]
    };
    assert_eq!(
        (payload_byte(&segment, 0), payload_byte(&segment, 64)),
        (42, 42)
    );
    assert_eq!(payload_byte(&lagging_segment, 64), 42);
    cluster.stop(lagging);
    assert_eq!(
        cluster.call(leader, Request::RetireTablet { tablet }),
        Response::TabletRetired
    );
    assert_eq!(
        cluster.call(leader, Request::Get { key: key(65) }),
        Response::Data(None)
    );
    assert_eq!(
        cluster.call(
            leader,
            Request::Repair {
                target: leader,
                after: None
            }
        ),
        Response::Repaired {
            copied: 0,
            next: None
        }
    );
    let Response::RaftCheckpoint { index } = cluster.call(leader, Request::CheckpointRaft) else {
        panic!("leader did not checkpoint retirement")
    };
    assert!(matches!(
        cluster.call(
            leader,
            Request::CollectGarbage {
                target: leader,
                after: None
            }
        ),
        Response::GarbageCollected {
            processed: 64,
            next: Some(_)
        }
    ));
    assert_eq!(
        (payload_byte(&segment, 0), payload_byte(&segment, 64)),
        (0, 42)
    );
    let after_first_page = segment.metadata().unwrap().blocks();
    assert!(after_first_page < allocated);

    // The retirement entry is gone from the leader's log. The offline member
    // has to install the snapshot before its VDisk can collect the retired IDs.
    assert_eq!(payload_byte(&lagging_segment, 64), 42);
    cluster.auto_gc = true;
    cluster.start(lagging);
    eventually(
        || match local::call(&cluster.root, lagging, &Request::CheckpointRaft) {
            Ok(Response::RaftCheckpoint { index: applied }) if applied >= index => Some(()),
            _ => None,
        },
        "lagging member did not install retirement checkpoint",
    );
    eventually(
        || {
            (payload_byte(&lagging_segment, 64) == 0
                && lagging_segment.metadata().unwrap().blocks() < lagging_allocated)
                .then_some(())
        },
        "lagging VDisk did not collect the retired tablet",
    );
    // Kill between GC pages. The restart loads the Raft checkpoint and
    // resumes GC on its own, including the page that never ran.
    cluster.stop(leader);
    cluster.start(leader);
    let (new_leader, _) = cluster.leader();
    eventually(
        || {
            (payload_byte(&segment, 64) == 0
                && segment.metadata().unwrap().blocks() < after_first_page)
                .then_some(())
        },
        "GC did not resume after restart",
    );
    assert_eq!(
        cluster.call(new_leader, fence()),
        Response::Rejected(Rejection::TabletRetired)
    );
    assert_eq!(
        cluster.call(new_leader, put(65)),
        Response::Rejected(Rejection::TabletRetired)
    );
    assert_eq!(
        cluster.call(new_leader, Request::RetireTablet { tablet }),
        Response::TabletRetired
    );
    assert_eq!(
        cluster.call(new_leader, Request::RecoverSst { tablet }),
        Response::Rejected(Rejection::TabletRetired)
    );
}

#[test]
fn datashard_psql_reads_committed_rows_after_owner_restart() {
    if let Err(error) = Command::new("psql").arg("--version").output() {
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        eprintln!("skipping PostgreSQL client check: psql is not installed");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start_all(dir.path().join("g"));
    let (member, _) = cluster.leader();
    let root = cluster.root.clone();
    let address = network::free_pg_address();
    let port = address.port().to_string();
    let address = address.to_string();
    let options = ["--pg", &address, "--datashard-diagnostics"];
    cluster.stop(member);
    cluster.start_with(member, &options);
    let root = &root;
    let psql = |sql| {
        Command::new("psql")
            .args([
                "-X",
                "-w",
                "-A",
                "-t",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "fusedb",
                "-d",
                "fusedb",
                "-p",
                &port,
            ])
            .arg("-h")
            .arg("127.0.0.1")
            .arg("-c")
            .arg(sql)
            .output()
            .unwrap()
    };
    let query = |sql| {
        let output = psql(sql);
        assert!(
            output.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let probe = ds::Request::Describe {
        table: "items".into(),
    };
    let ready = || {
        eventually(
            || ds::call(root, &probe).ok(),
            "table service did not start",
        )
    };
    assert_eq!(ready(), Err(ds::Error::TableNotFound));
    eventually(
        || psql(";").status.success().then_some(()),
        "pg listener did not start",
    );
    assert_eq!(
        query(
            "CREATE TABLE items (id UINT64 PRIMARY KEY, label TEXT, active BOOL, amount BIGINT NOT NULL) SPLIT AT (100);"
        ),
        "CREATE TABLE\n"
    );
    assert_eq!(
        query(
            "INSERT INTO items (id,label,active,amount) VALUES (1,'a''b',true,-5),(2,NULL,false,6)"
        ),
        "INSERT 0 2\n"
    );
    assert!(matches!(
        ds::call(
            root,
            &ds::Request::Snapshot {
                table: "items".into(),
                key: 1
            }
        )
        .unwrap(),
        Ok(ds::Reply::Snapshot { .. })
    ));
    assert_eq!(
        query("UPSERT INTO items VALUES (100,'boundary',true,8)"),
        "INSERT 0 1\n"
    );
    assert!(
        !psql("INSERT INTO items VALUES (3,'x',true,1), (101,'y',true,2)")
            .status
            .success()
    );
    assert_eq!(query("SELECT id FROM items WHERE id = 3"), "");

    let split = ds::Request::Split {
        request_id: 1,
        table: "items".into(),
        key: 2,
    };
    assert!(matches!(
        ds::call(root, &split).unwrap(),
        Ok(ds::Reply::SplitPending { .. })
    ));
    eventually(
        || match ds::call(root, &split) {
            Ok(Ok(ds::Reply::Table(table))) if table.partition_version == 2 => Some(()),
            _ => None,
        },
        "split did not publish",
    );
    cluster.stop(member);
    cluster.start_with(member, &options);
    assert!(matches!(ready(), Ok(ds::Reply::Table(_))));
    assert_eq!(
        query(
            "SELECT id, label, active, amount FROM items WHERE id >= 1 AND id <= 100 ORDER BY id;"
        ),
        "1|a'b|t|-5\n2||f|6\n100|boundary|t|8\n"
    );
    assert_eq!(query("DELETE FROM items WHERE id = 2"), "DELETE 1\n");
    assert_eq!(
        query("SELECT id FROM items WHERE id < 100 ORDER BY id LIMIT 2"),
        "1\n"
    );
}

#[test]
#[ignore = "writes over 128 MiB to a three-member cluster; requires psql"]
fn datashard_sst_large_table_survives_interrupted_merge() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start_all(dir.path().join("g"));
    let (leader, _) = cluster.leader();
    let root = cluster.root.clone();
    let member = Member::ALL
        .into_iter()
        .find(|&member| member != leader)
        .unwrap();
    let address = network::free_pg_address();
    let port = address.port().to_string();
    let address = address.to_string();
    let restart = |cluster: &mut Cluster, entries| {
        cluster.stop(member);
        cluster.start_with(
            member,
            &[
                "--pg",
                &address,
                "--datashard-diagnostics",
                "--snapshot-entries",
                entries,
            ],
        );
    };
    restart(&mut cluster, "0");
    let name = || "large_table".to_owned();
    let create = ds::Request::Create {
        request_id: 1,
        table: name(),
        definition: TableDef {
            columns: vec![
                ColumnDef {
                    name: "id".into(),
                    ty: Type::Uint64,
                    nullable: false,
                },
                ColumnDef {
                    name: "payload".into(),
                    ty: Type::Text,
                    nullable: false,
                },
            ],
            primary_key: "id".into(),
            splits: vec![],
        },
    };
    let ds::Reply::Table(table) =
        eventually(|| ds::call(&root, &create).ok(), "owner unavailable").unwrap()
    else {
        panic!("missing table")
    };
    let tablet = table.partitions[0].tablet;
    let call = |request| {
        let operation = match &request {
            ds::Request::Transact { .. } => "Transact",
            ds::Request::Snapshot { .. } => "Snapshot",
            ds::Request::StorageStats { .. } => "StorageStats",
            ds::Request::Get { .. } => "Get",
            ds::Request::Range { .. } => "Range",
            _ => unreachable!("unexpected request in the large table test"),
        };
        ds::call(&root, &request)
            .unwrap_or_else(|error| panic!("DataShard {operation} transport: {error}"))
            .unwrap_or_else(|error| panic!("DataShard {operation}: {error:?}"))
    };
    let payload = "x".repeat(60 * 1024);
    let snapshot = || ds::Request::Snapshot {
        table: name(),
        key: 1,
    };
    // Seed three runs while keeping each synchronous snapshot bounded. The
    // next automatic flush will merge all three runs, totaling over 128 MiB.
    for batch in 0..70 {
        call(ds::Request::Transact {
            request_id: batch + 1,
            table: name(),
            mutations: (1..=32)
                .map(|i| {
                    RowMutation::Upsert(vec![
                        Value::Uint64(batch * 32 + i),
                        Value::Text(payload.clone()),
                    ])
                })
                .collect(),
        });
        if matches!(batch + 1, 24 | 47 | 70) {
            assert!(matches!(call(snapshot()), ds::Reply::Snapshot { .. }));
        }
    }
    assert!(70 * 32 * payload.len() > 128 * 1024 * 1024);
    let checkpoint =
        |member| match local::call(&root, member, &Request::RecoverSst { tablet }).unwrap() {
            Response::SstRecovery {
                checkpoint: Some(checkpoint),
                staged_blocks,
                ..
            } => (checkpoint, staged_blocks),
            response => panic!("unexpected recovery state: {response:?}"),
        };
    let (first, 0) = checkpoint(leader) else {
        panic!("SST was not published")
    };
    let stat = || ds::Request::StorageStats {
        table: name(),
        key: 1,
    };
    assert!(matches!(call(stat()), ds::Reply::StorageStats(stats) if stats.runs == 3));
    restart(&mut cluster, "1");
    eventually(
        || ds::call(&root, &stat()).ok().and_then(Result::ok),
        "automatic owner unavailable",
    );
    let tail = || ds::Request::Transact {
        request_id: 100,
        table: name(),
        mutations: vec![
            RowMutation::Delete(1),
            RowMutation::Upsert(vec![Value::Uint64(2), Value::Text("new".into())]),
            RowMutation::Upsert(vec![Value::Uint64(2241), Value::Text("tail".into())]),
        ],
    };
    let committed = call(tail());
    eventually(
        || {
            let (current, staged) = checkpoint(leader);
            assert_eq!(current, first);
            (staged > 0).then_some(())
        },
        "merge did not stage blocks",
    );
    let during_merge = || ds::Request::Transact {
        request_id: 101,
        table: name(),
        mutations: vec![RowMutation::Upsert(vec![
            Value::Uint64(2242),
            Value::Text("during merge".into()),
        ])],
    };
    let concurrent_commit = call(during_merge());
    assert!(matches!(
        concurrent_commit,
        ds::Reply::Transaction(TxnResult { changed: 1, .. })
    ));
    assert!(
        matches!(call(stat()), ds::Reply::StorageStats(stats) if stats.flushing && stats.checkpoint_through == first.through)
    );
    cluster.stop(member);
    let (still, staged) = checkpoint(leader);
    assert_eq!(still, first);
    assert!(staged > 0);

    // Force a restart from persisted Raft metadata as well as a new tablet epoch.
    assert!(matches!(
        cluster.call(leader, Request::CheckpointRaft),
        Response::RaftCheckpoint { .. }
    ));
    cluster.stop(leader);
    cluster.start(leader);
    cluster.start_with(
        member,
        &[
            "--pg",
            &address,
            "--datashard-diagnostics",
            "--snapshot-entries",
            "0",
        ],
    );
    let (leader, _) = cluster.leader();
    let get = || ds::Request::Get {
        table: name(),
        key: 2,
    };
    assert_eq!(
        eventually(
            || ds::call(&root, &get()).ok().and_then(Result::ok),
            "failed to reopen SST shard"
        ),
        ds::Reply::Row(Some(vec![Value::Uint64(2), Value::Text("new".into())]))
    );
    assert_eq!(checkpoint(leader), (first, 0));
    assert_eq!(call(tail()), committed);
    assert_eq!(call(during_merge()), concurrent_commit);
    assert_eq!(
        call(ds::Request::Get {
            table: name(),
            key: 1
        }),
        ds::Reply::Row(None)
    );
    // Check every acknowledged row after recovery, including the values in
    // the original SST, the overrides, and the write made during compaction.
    let mut start_key = 0;
    let mut expected_key = 2;
    loop {
        let ds::Reply::Range { rows, next } = call(ds::Request::Range {
            table: name(),
            start: start_key,
            end: None,
            limit: 64,
        }) else {
            panic!("large shard scan failed")
        };
        for row in rows {
            let expected_value = match expected_key {
                2 => "new",
                2241 => "tail",
                2242 => "during merge",
                _ => &payload,
            };
            assert!(
                matches!(row.as_slice(), [Value::Uint64(key), Value::Text(value)] if *key == expected_key && value == expected_value),
                "unexpected recovered row at key {expected_key}"
            );
            expected_key += 1;
        }
        let Some(next) = next else { break };
        assert_eq!(next, expected_key);
        start_key = next;
    }
    assert_eq!(expected_key, 2243);
    let query = |sql| {
        let output = Command::new("psql")
            .args([
                "-XAwqt",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "fusedb",
                "-d",
                "fusedb",
                "-h",
            ])
            .arg("127.0.0.1")
            .args(["-p", &port, "-c", sql])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    assert_eq!(
        query("SELECT id FROM large_table WHERE id >= 2239 ORDER BY id"),
        "2239\n2240\n2241\n2242\n"
    );
    assert_eq!(
        query("SELECT payload FROM large_table WHERE id = 2240"),
        format!("{payload}\n")
    );

    // A full merge can take longer than the client RPC deadline. Observe its
    // durable publication directly and check the deletion after a restart.
    send_without_reading_reply(
        root.join("ds.addr"),
        &ds::Request::Compact {
            table: name(),
            key: 1,
        },
    );
    eventually_within(
        Duration::from_secs(120),
        || {
            let (merged, staged) = checkpoint(leader);
            (merged.manifest != first.manifest
                && merged.through == first.through + 2
                && staged == 0)
                .then_some(())
        },
        "full merge did not publish a checkpoint",
    );
    assert_eq!(
        cluster.call(
            leader,
            Request::Get {
                key: BlobKey {
                    tablet,
                    key: first.manifest
                }
            }
        ),
        Response::Data(None)
    );
    restart(&mut cluster, "0");
    eventually(
        || ds::call(&root, &get()).ok().and_then(Result::ok),
        "merged SST did not recover",
    );
    assert_eq!(
        query("SELECT id FROM large_table WHERE id < 4 ORDER BY id"),
        "2\n3\n"
    );
}

#[test]
fn sst_gc_reclaims_replaced_and_abandoned_blocks() {
    use fusedb::blobstorage::SstCheckpoint;

    let dir = tempfile::tempdir().unwrap();
    let cluster = Cluster::start_all(dir.path().join("g"));
    let (leader, _) = cluster.leader();
    let tablet = (1 << 63) + 1;
    let key = |key| BlobKey { tablet, key };
    let fence = |expected_epoch| {
        cluster.call(
            leader,
            Request::Fence {
                tablet,
                expected_epoch,
                request_id: expected_epoch,
            },
        )
    };
    let stage = |epoch, base, byte| {
        let Response::SstStaged(id) = cluster.call(
            leader,
            Request::StageSst {
                tablet,
                epoch,
                base,
                bytes: vec![byte; 16 * 1024],
            },
        ) else {
            panic!("SST not staged")
        };
        id
    };
    let publish = |epoch, base, manifest| {
        let checkpoint = SstCheckpoint {
            manifest,
            through: 1,
        };
        assert_eq!(
            cluster.call(
                leader,
                Request::PublishSst {
                    tablet,
                    epoch,
                    base,
                    checkpoint,
                    blocks: vec![],
                }
            ),
            Response::SstPublished(checkpoint)
        );
    };
    assert_eq!(fence(0), Response::Fenced(1));
    let _journal = stored(cluster.call(
        leader,
        Request::Put {
            key: key(1),
            epoch: 1,
            bytes: vec![10; 16 * 1024],
        },
    ));
    let old = stage(1, None, 20);
    publish(1, None, old);
    let abandoned = stage(1, Some(old), 30);

    // All records above were stored on the leader in order. Check one byte
    // at least a page inside each payload, where GC can punch a full block.
    let segment = std::fs::File::open(cluster.root.join(format!(
        "member-{}/segment-00000000000000000000.dat",
        id(leader)
    )))
    .unwrap();
    let probe = |record: u64| {
        let mut byte = [0];
        segment
            .read_exact_at(&mut byte, record * (16 * 1024 + 24) + 24 + 4096)
            .unwrap();
        byte[0]
    };
    assert_eq!((probe(1), probe(2)), (20, 30));

    assert_eq!(fence(1), Response::Fenced(2));
    assert_eq!(
        cluster.call(
            leader,
            Request::Get {
                key: key(abandoned)
            }
        ),
        Response::Data(None)
    );
    let replacement = stage(2, Some(old), 40);
    publish(2, Some(old), replacement);
    eventually(
        || (probe(1) == 0 && probe(2) == 0).then_some(()),
        "VDisk did not reclaim retired SSTs",
    );
    assert_eq!(
        cluster.call(leader, Request::Get { key: key(old) }),
        Response::Data(None)
    );
    assert_eq!(
        cluster.call(
            leader,
            Request::Get {
                key: key(replacement)
            }
        ),
        Response::Data(Some(vec![40; 16 * 1024]))
    );
}

#[test]
fn kv_routes_by_key_and_recovers_one_shard_behind_the_same_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = Cluster::start_all(dir.path().join("g"));
    let (leader, _) = cluster.leader();
    let root = &cluster.root;
    let start = |command, args: &[&str]| {
        KvProcess(
            Command::new(env!("CARGO_BIN_EXE_fusedb"))
                .arg("kv")
                .arg(command)
                .arg(root)
                .args(args)
                .spawn()
                .unwrap(),
        )
    };
    let _left = start("serve-shard", &["42", "0"]);
    let right = start("serve-shard", &["43", "0"]);
    let _router = start("serve-router", &["store", "42", "m", "43"]);
    let call = |request: &kv::Request| kv::local::call(root, "store", request).unwrap();
    let get = |key: &[u8]| kv::Request::Get { key: key.to_vec() };
    for key in [b"a", b"m"] {
        eventually(
            || match kv::local::call(root, "store", &get(key)) {
                Ok(Ok(kv::Reply::Get { entry: None, .. })) => Some(()),
                _ => None,
            },
            "routed shard did not start",
        );
    }

    let put = |request_id, key: &[u8]| kv::Request::Put {
        request_id,
        key: key.to_vec(),
        value: key.to_vec(),
    };
    let original = call(&put(1, b"a"));
    assert_eq!(original, call(&put(1, b"m"))); // IDs and revisions are shard-local.
    assert!(matches!(
        original,
        Ok(kv::Reply::Txn(TxnResult { revision: 1, .. }))
    ));
    let snapshot = kv::Request::SnapshotShard { key: b"m".to_vec() };
    assert!(matches!(
        call(&snapshot),
        Ok(kv::Reply::Snapshot { key: 2, .. })
    ));
    assert_eq!(
        call(&kv::Request::CompactShard { key: b"m".to_vec() }),
        Ok(kv::Reply::Compacted { before: 2 })
    );
    assert!(matches!(
        cluster.call(leader, Request::TabletRecovery { tablet: TABLET }),
        Response::TabletRecovery {
            last_key: Some(1),
            snapshot_key: None,
            ..
        }
    ));

    let tail = kv::Request::Txn {
        request_id: 2,
        txn: Txn {
            compares: vec![Compare {
                key: b"m".to_vec(),
                mod_revision: 1,
            }],
            success: vec![Mutation::Put {
                key: b"ma".to_vec(),
                value: b"tail".to_vec(),
            }],
            ..Txn::default()
        },
    };
    let committed = call(&tail);
    assert!(matches!(
        committed,
        Ok(kv::Reply::Txn(TxnResult {
            succeeded: true,
            revision: 2,
            ..
        }))
    ));
    assert_eq!(
        call(&kv::Request::Txn {
            request_id: 3,
            txn: Txn {
                compares: vec![Compare {
                    key: b"m".to_vec(),
                    mod_revision: 1
                }],
                success: vec![Mutation::Delete { key: b"m".to_vec() }],
                failure: vec![Mutation::Delete { key: b"a".to_vec() }],
            },
        }),
        Err(kv::Error::CrossShardTransaction)
    );

    let range = |prefix: &[u8], after: Option<&[u8]>, limit| kv::Request::Range {
        prefix: prefix.to_vec(),
        after: after.map(<[u8]>::to_vec),
        limit,
    };
    let page = |request, keys: &[&[u8]], cursor: Option<&[u8]>| {
        let Ok(kv::Reply::ShardedRange { entries, next }) = call(&request) else {
            panic!("expected a routed range page: {request:?}");
        };
        let actual: Vec<_> = entries.iter().map(|entry| entry.key.as_slice()).collect();
        assert_eq!(actual, keys);
        assert_eq!(next.as_deref(), cursor);
    };
    page(range(b"", None, 1), &[b"a"], Some(b"a"));
    page(range(b"", None, 2), &[b"a", b"m"], Some(b"m"));
    page(range(b"", Some(b"m"), 2), &[b"ma"], None);
    page(range(b"m", None, 2), &[b"m", b"ma"], None);

    drop(right);
    assert_eq!(call(&get(b"m")), Err(kv::Error::Unavailable));
    assert_eq!(call(&range(b"", None, 2)), Err(kv::Error::Unavailable));
    page(range(b"a", None, 2), &[b"a"], None);

    let _right = start("serve-shard", &["43", "0"]);
    eventually(
        || (call(&tail) == committed).then_some(()),
        "recovered shard did not deduplicate the journal tail",
    );
    assert_eq!(call(&put(1, b"m")), original);
    page(range(b"", None, 3), &[b"a", b"m", b"ma"], None);
    assert!(matches!(
        call(&kv::Request::Delete {
            request_id: 4,
            key: b"m".to_vec()
        }),
        Ok(kv::Reply::Txn(TxnResult {
            revision: 3,
            changed: 1,
            ..
        }))
    ));
    page(range(b"", None, 3), &[b"a", b"ma"], None);
}

#[test]
fn automatic_maintenance_recovers_after_owner_and_leader_loss() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start_all(dir.path().join("g"));
    let (leader, term) = cluster.leader();
    let lagging = Member::ALL
        .into_iter()
        .find(|&member| member != leader)
        .unwrap();
    let other = Member::ALL
        .into_iter()
        .find(|&member| member != leader && member != lagging)
        .unwrap();
    let root = cluster.root.clone();
    let owner = KvProcess::start(&root, "a");
    let payload = vec![42; 16 * 1024];
    let seed = kv::Request::Put {
        request_id: 1,
        key: b"key".to_vec(),
        value: payload.clone(),
    };
    let original = eventually(
        || kv::local::call(&root, "a", &seed).ok(),
        "KV a did not start",
    );
    assert!(matches!(
        original,
        Ok(kv::Reply::Txn(TxnResult { revision: 1, .. }))
    ));
    let blob = stored(cluster.put(
        leader,
        1,
        1,
        &match cluster.get(leader, 1) {
            Response::Data(Some(bytes)) => bytes,
            response => panic!("cannot read first journal entry: {response:?}"),
        },
    ));
    for target in Member::ALL {
        assert!(matches!(
            cluster.call(
                leader,
                Request::Repair {
                    target,
                    after: None
                }
            ),
            Response::Repaired { next: None, .. }
        ));
    }
    // Ensure the offline member starts with bytes to reclaim and misses the
    // removal command. Inspect the first payload directly across processes.
    let payload_byte = |member| {
        let segment = root.join(format!(
            "member-{}/segment-00000000000000000000.dat",
            id(member)
        ));
        let file = std::fs::File::open(segment).unwrap();
        let mut physical_id = [0; 8];
        file.read_exact_at(&mut physical_id, 8).unwrap();
        assert_eq!(u64::from_le_bytes(physical_id), blob.physical_id);
        let mut byte = [0];
        file.read_exact_at(&mut byte, 4096).unwrap();
        byte[0]
    };
    for member in Member::ALL {
        assert_eq!(payload_byte(member), 42);
    }
    cluster.stop(lagging);
    send_without_reading_reply(root.join("kv-a.addr"), &kv::Request::Snapshot);
    eventually(
        || {
            matches!(
                cluster.call(leader, Request::TabletRecovery { tablet: TABLET }),
                Response::TabletRecovery {
                    snapshot_key: Some(2),
                    ..
                }
            )
            .then_some(())
        },
        "first snapshot not published",
    );
    assert!(matches!(cluster.get(leader, 1), Response::Data(Some(_))));
    drop(owner);

    let _owner = KvProcess::start_with_interval(&root, "b", 4);
    eventually(
        || (cluster.get(leader, 1) == Response::Data(None)).then_some(()),
        "new owner did not compact existing snapshot while idle",
    );
    eventually(
        || (payload_byte(leader) == 0 && payload_byte(other) == 0).then_some(()),
        "available VDisks did not collect the prefix",
    );
    assert_eq!(payload_byte(lagging), 42);
    let Response::RaftCheckpoint { index } = cluster.call(leader, Request::CheckpointRaft) else {
        panic!("Raft checkpoint failed");
    };
    cluster.start(lagging);
    eventually(
        || match local::call(&root, lagging, &Request::CheckpointRaft) {
            Ok(Response::RaftCheckpoint { index: applied }) if applied >= index => Some(()),
            _ => None,
        },
        "offlined VDisk did not install updated Raft metadata",
    );
    cluster.stop(leader);
    let (new_leader, new_term) = cluster.leader();
    assert!(new_term > term);
    eventually(
        || (payload_byte(lagging) == 0).then_some(()),
        "restarted VDisk did not collect the prefix",
    );
    assert_eq!(kv::local::call(&root, "b", &seed).unwrap(), original);
    assert_eq!(
        cluster.put(new_leader, 1, 2, b"late"),
        Response::Rejected(Rejection::Compacted)
    );
    assert!(matches!(
        cluster.call(
            new_leader,
            Request::Repair {
                target: lagging,
                after: None
            }
        ),
        Response::Repaired {
            copied: 0..=1,
            next: None
        }
    ));

    for id in 2..=5 {
        assert!(matches!(
            kv::local::call(
                &root,
                "b",
                &kv::Request::Put {
                    request_id: id,
                    key: b"key".to_vec(),
                    value: payload.clone(),
                }
            )
            .unwrap(),
            Ok(kv::Reply::Txn(_))
        ));
    }
    eventually(
        || {
            matches!(
                cluster.call(new_leader, Request::TabletRecovery { tablet: TABLET }),
                Response::TabletRecovery {
                    epoch: 2,
                    snapshot_key: Some(7),
                    ..
                }
            )
            .then_some(())
        },
        "automatic snapshot not published at threshold",
    );
    eventually(
        || (cluster.get(new_leader, 2) == Response::Data(None)).then_some(()),
        "automatic snapshot prefix not compacted while idle",
    );
    cluster.stop(lagging);
    let mut disk = fusedb::VDisk::open(root.join(format!("member-{}", id(lagging)))).unwrap();
    assert_eq!(disk.get(blob.physical_id).unwrap(), None);
    assert!(disk.put(blob.physical_id, &payload).is_err());
}

fn config_txn(request_id: u64) -> kv::Request {
    kv::Request::Txn {
        request_id,
        txn: Txn {
            compares: vec![Compare {
                key: b"/config/retries".to_vec(),
                mod_revision: 0,
            }],
            success: vec![
                Mutation::Put {
                    key: b"/config/timeout".to_vec(),
                    value: b"30".to_vec(),
                },
                Mutation::Put {
                    key: b"/config/retries".to_vec(),
                    value: b"3".to_vec(),
                },
            ],
            failure: Vec::new(),
        },
    }
}

#[test]
fn kv_transaction_survives_lost_reply_and_owner_crash() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start_all(dir.path().join("g"));
    let (leader, _) = cluster.leader();
    let root = &cluster.root;
    let a = KvProcess::start(root, "a");
    let get = kv::Request::Get {
        key: b"/config/timeout".to_vec(),
    };
    let call = |instance, request: &kv::Request| kv::local::call(root, instance, request).unwrap();
    assert_eq!(
        eventually(
            || kv::local::call(root, "a", &get).ok(),
            "KV a did not start"
        ),
        Ok(kv::Reply::Get {
            revision: 0,
            entry: None
        })
    );

    // Transmit a valid request and close the connection without reading its
    // response. Observe only the BlobStorage head before killing the tablet.
    send_without_reading_reply(root.join("kv-a.addr"), &config_txn(10));
    eventually(
        || match cluster.call(leader, Request::TabletHead { tablet: TABLET }) {
            Response::TabletHead {
                epoch: 1,
                last_key: Some(1),
            } => Some(()),
            _ => None,
        },
        "transaction did not commit",
    );
    drop(a);

    let _b = KvProcess::start(root, "b");
    assert_eq!(
        eventually(
            || kv::local::call(root, "b", &config_txn(10)).ok(),
            "KV b did not start"
        ),
        Ok(kv::Reply::Txn(TxnResult {
            succeeded: true,
            revision: 1,
            changed: 2
        }))
    );
    assert_eq!(
        call(
            "b",
            &kv::Request::Delete {
                request_id: 10,
                key: b"/config/retries".to_vec()
            }
        ),
        Err(kv::Error::RequestConflict)
    );
    // The same comparison now fails. Persist its result without increasing
    // the KV revision, then remove the key that made the comparison fail.
    let failed = Ok(kv::Reply::Txn(TxnResult {
        succeeded: false,
        revision: 1,
        changed: 0,
    }));
    assert_eq!(call("b", &config_txn(11)), failed);

    let range = |after| kv::Request::Range {
        prefix: b"/config/".to_vec(),
        after,
        limit: 1,
    };
    let retries = b"/config/retries".to_vec();
    assert_eq!(
        call("b", &range(None)),
        Ok(kv::Reply::Range {
            revision: 1,
            entries: vec![kv::Entry {
                key: retries.clone(),
                value: b"3".to_vec(),
                mod_revision: 1
            }],
            next: Some(retries.clone()),
        })
    );
    assert_eq!(
        call("b", &range(Some(retries.clone()))),
        Ok(kv::Reply::Range {
            revision: 1,
            entries: vec![kv::Entry {
                key: b"/config/timeout".to_vec(),
                value: b"30".to_vec(),
                mod_revision: 1
            }],
            next: None,
        })
    );
    let delete = kv::Request::Delete {
        request_id: 12,
        key: retries.clone(),
    };
    assert_eq!(
        call("b", &delete),
        Ok(kv::Reply::Txn(TxnResult {
            succeeded: true,
            revision: 2,
            changed: 1
        }))
    );

    let _c = KvProcess::start(root, "c");
    assert_eq!(
        eventually(
            || kv::local::call(root, "c", &config_txn(11)).ok(),
            "KV c did not start"
        ),
        failed
    );
    assert_eq!(call("b", &get), Err(kv::Error::StaleEpoch { current: 3 }));
    assert_eq!(
        call("b", &config_txn(13)),
        Err(kv::Error::StaleEpoch { current: 3 })
    );

    let put = kv::Request::Put {
        request_id: 13,
        key: retries,
        value: b"5".to_vec(),
    };
    cluster.stop(leader);
    cluster.leader();
    let root = &cluster.root;
    assert_eq!(
        kv::local::call(root, "c", &put).unwrap(),
        Ok(kv::Reply::Txn(TxnResult {
            succeeded: true,
            revision: 3,
            changed: 1
        }))
    );

    let (leader, _) = cluster.leader();
    let follower = Member::ALL
        .into_iter()
        .find(|&member| member != leader && cluster.children[slot(member)].is_some())
        .unwrap();
    cluster.stop(follower);
    assert_eq!(
        kv::local::call(&cluster.root, "c", &get).unwrap(),
        Err(kv::Error::Unavailable)
    );
}

#[test]
fn kv_recovers_checkpoint_and_tail_after_compaction_and_process_failover() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start_all(dir.path().join("g"));
    let (leader, _) = cluster.leader();
    let lagging = Member::ALL
        .into_iter()
        .find(|&member| member != leader)
        .unwrap();
    cluster.stop(lagging);
    let root = &cluster.root;
    let a = KvProcess::start(root, "a");
    let read = kv::Request::Range {
        prefix: b"/config/".to_vec(),
        after: None,
        limit: 10,
    };
    let call = |instance, request: &kv::Request| kv::local::call(root, instance, request).unwrap();
    let applied = Ok(kv::Reply::Txn(TxnResult {
        succeeded: true,
        revision: 1,
        changed: 2,
    }));
    assert_eq!(
        eventually(
            || kv::local::call(root, "a", &config_txn(1)).ok(),
            "KV a did not start"
        ),
        applied
    );
    let rejected = Ok(kv::Reply::Txn(TxnResult {
        succeeded: false,
        revision: 1,
        changed: 0,
    }));
    assert_eq!(
        call("a", &kv::Request::Compact),
        Err(kv::Error::SnapshotRequired)
    );
    assert_eq!(call("a", &config_txn(2)), rejected);
    assert_eq!(
        call("a", &kv::Request::Snapshot),
        Ok(kv::Reply::Snapshot {
            key: 3,
            revision: 1
        })
    );

    let delete = kv::Request::Delete {
        request_id: 3,
        key: b"/config/retries".to_vec(),
    };
    let deleted = Ok(kv::Reply::Txn(TxnResult {
        succeeded: true,
        revision: 2,
        changed: 1,
    }));
    assert_eq!(call("a", &delete), deleted);

    // Lose the reply to a newer checkpoint. The current owner must still
    // append mutations, and the next owner must recover from the new pointer.
    send_without_reading_reply(root.join("kv-a.addr"), &kv::Request::Snapshot);
    eventually(
        || match cluster.call(leader, Request::TabletRecovery { tablet: TABLET }) {
            Response::TabletRecovery {
                epoch: 1,
                snapshot_key: Some(5),
                last_key: Some(5),
            } => Some(()),
            _ => None,
        },
        "latest checkpoint did not commit",
    );
    let put = kv::Request::Put {
        request_id: 4,
        key: b"/config/other".to_vec(),
        value: b"new".to_vec(),
    };
    let appended = Ok(kv::Reply::Txn(TxnResult {
        succeeded: true,
        revision: 3,
        changed: 1,
    }));
    assert_eq!(call("a", &put), appended);
    send_without_reading_reply(root.join("kv-a.addr"), &kv::Request::Compact);
    eventually(
        || (cluster.get(leader, 1) == Response::Data(None)).then_some(()),
        "journal prefix was not compacted",
    );
    assert_eq!(
        call("a", &kv::Request::Compact),
        Ok(kv::Reply::Compacted { before: 5 })
    );
    for key in 1..5 {
        assert_eq!(cluster.get(leader, key), Response::Data(None));
    }
    assert_eq!(
        cluster.put(leader, 1, 1, b"late write"),
        Response::Rejected(Rejection::Compacted)
    );
    let Response::RaftCheckpoint { index } = cluster.call(leader, Request::CheckpointRaft) else {
        panic!("Raft checkpoint failed");
    };
    assert!(index > 1);
    cluster.start(lagging);
    eventually(
        || match local::call(&cluster.root, lagging, &Request::CheckpointRaft) {
            Ok(Response::RaftCheckpoint { index: applied }) if applied >= index => Some(()),
            _ => None,
        },
        "lagging member did not install the Raft snapshot",
    );
    for target in Member::ALL {
        let gc = cluster.call(
            leader,
            Request::CollectGarbage {
                target,
                after: None,
            },
        );
        assert_eq!(
            gc,
            Response::GarbageCollected {
                processed: 4,
                next: None
            }
        );
        assert_eq!(
            cluster.call(
                leader,
                Request::CollectGarbage {
                    target,
                    after: None
                }
            ),
            gc
        );
        assert!(matches!(
            cluster.call(
                leader,
                Request::Repair {
                    target,
                    after: None
                }
            ),
            Response::Repaired {
                copied: 0..=2,
                next: None
            }
        ));
    }
    drop(a);
    cluster.stop(leader);
    // Require the snapshot receiver to participate in the new quorum from disk.
    cluster.stop(lagging);
    cluster.start(lagging);
    let (leader, _) = cluster.leader();
    assert_eq!(cluster.get(leader, 1), Response::Data(None));
    assert_eq!(
        cluster.call(
            leader,
            Request::CollectGarbage {
                target: lagging,
                after: None
            }
        ),
        Response::GarbageCollected {
            processed: 4,
            next: None
        },
    );
    assert_eq!(
        cluster.call(leader, Request::TabletRecovery { tablet: TABLET }),
        Response::TabletRecovery {
            epoch: 1,
            snapshot_key: Some(5),
            last_key: Some(6)
        }
    );

    let root = &cluster.root;
    let _b = KvProcess::start(root, "b");
    let call = |request: &kv::Request| kv::local::call(root, "b", request).unwrap();
    assert_eq!(
        eventually(
            || kv::local::call(root, "b", &read).ok(),
            "KV b did not recover"
        ),
        Ok(kv::Reply::Range {
            revision: 3,
            entries: vec![
                kv::Entry {
                    key: b"/config/other".to_vec(),
                    value: b"new".to_vec(),
                    mod_revision: 3
                },
                kv::Entry {
                    key: b"/config/timeout".to_vec(),
                    value: b"30".to_vec(),
                    mod_revision: 1
                },
            ],
            next: None
        })
    );
    assert_eq!(call(&config_txn(1)), applied);
    assert_eq!(call(&config_txn(2)), rejected);
    assert_eq!(call(&delete), deleted);
    assert_eq!(call(&put), appended);
    assert_eq!(
        cluster.call(leader, Request::TabletRecovery { tablet: TABLET }),
        Response::TabletRecovery {
            epoch: 2,
            snapshot_key: Some(5),
            last_key: Some(6)
        }
    );
}

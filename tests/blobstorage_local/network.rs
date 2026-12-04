use super::*;
use std::io::Read;
use std::net::{SocketAddr, TcpListener, TcpStream};
use tokio_postgres::NoTls;
use tokio_postgres::types::Type as PgType;

fn reserve(ip: &str) -> TcpListener {
    TcpListener::bind((ip, 0)).unwrap()
}

pub(super) fn free_pg_address() -> SocketAddr {
    reserve("127.0.0.1").local_addr().unwrap()
}

mod wire {
    tonic::include_proto!("fusedb.storage.v1");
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
fn stall_snapshot(proxy: &TcpListener, target: SocketAddr) -> (TcpStream, TcpStream) {
    proxy.set_nonblocking(true).unwrap();
    let mut source = eventually(
        || proxy.accept().ok().map(|(stream, _)| stream),
        "snapshot sender did not connect",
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
            // tonic to decode or acknowledge the complete snapshot.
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
    let (source, sink) = stall_snapshot(&proxy, cluster.addresses[slot(lagging)][1]);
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
    cluster.stop(leader);
    cluster.stop(lagging);
    let disk = fusedb::VDisk::open(cluster.node(lagging).root.join("member-3")).unwrap();
    assert_eq!(disk.get(blob.physical_id).unwrap(), Some(bytes));
    assert!(matches!(
        cluster.node(follower).get(follower, 1),
        Response::Unavailable | Response::NotLeader { .. }
    ));
    assert!(matches!(
        cluster.node(follower).put(follower, 2, 1, b"minority"),
        Response::Unavailable | Response::NotLeader { .. } | Response::OutcomeUnknown
    ));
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
    cluster.stop(leader);
    cluster.nodes[slot(leader)].start_with(leader, &["--pg", &addr]);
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
    let create =
        "CREATE TABLE accounts (id UINT64 PRIMARY KEY, name TEXT, active BOOLEAN, balance BIGINT)";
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
        let output = psql("INSERT INTO accounts VALUES (1, 'psql', true, 1)").unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    } else {
        runtime.block_on(client.batch_execute(create)).unwrap();
        runtime
            .block_on(client.batch_execute("INSERT INTO accounts VALUES (1, 'psql', true, 1)"))
            .unwrap();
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
    });

    drop(client);
    runtime.block_on(connection).unwrap().unwrap();
    cluster.stop(leader);
    cluster.nodes[slot(leader)].start_with(leader, &["--pg", &addr]);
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
        assert_eq!(output.stdout, b"psql\n'); DELETE FROM accounts; --\n");
    }
    runtime.block_on(async {
        let rows = client
            .query_typed(
                "SELECT name FROM accounts WHERE id >= $1 ORDER BY id",
                &[(&1_i64, PgType::INT8)],
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get::<_, &str>(0), "psql");
        assert_eq!(rows[1].get::<_, &str>(0), "'); DELETE FROM accounts; --");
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

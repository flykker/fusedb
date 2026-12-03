//! Compare row-table reads, writes, memory and recovery with automatic SSTs on/off.
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

use fusedb::blobstorage::{Member, local};
use fusedb::datashard::{
    self as ds, ColumnDef, Mutation, Reply, Request, StorageStats, TableDef, Type, Value,
};

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    let batches = args
        .next()
        .map_or(Ok(256), |arg| arg.parse::<u64>())
        .map_err(io::Error::other)?;
    if batches < 128 {
        return Err(io::Error::other("use at least 128 batches"));
    }
    let on_first = args.next().as_deref() == Some("on-first");
    let bin = std::env::current_exe()?
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("target/release"));
    for automatic in [on_first, !on_first] {
        run(&bin, batches, automatic)?;
    }
    Ok(())
}

fn run(bin: &Path, batches: u64, automatic: bool) -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("g");
    local::init(&root)?;
    let mut members = Vec::new();
    for member in ["1", "2", "3"] {
        members.push(Process(
            Command::new(bin.join("fusedb-local"))
                .arg("serve")
                .arg(&root)
                .arg(member)
                .spawn()?,
        ));
    }
    wait(|| {
        Member::ALL.into_iter().find(|&member| {
            matches!(
                local::call(&root, member, &local::Request::Status),
                Ok(local::Response::Status { leader: Some(leader), .. }) if leader == member
            )
        })
    })?;
    let start = || {
        Command::new(bin.join("fusedb-datashard"))
            .arg("serve")
            .arg(&root)
            .arg(if automatic { "32" } else { "0" })
            .spawn()
            .map(Process)
    };
    let owner = start()?;
    let table = || "bench".to_owned();
    let describe = Request::Describe { table: table() };
    wait(|| {
        matches!(
            ds::call(&root, &describe),
            Ok(Err(ds::Error::TableNotFound))
        )
        .then_some(())
    })?;
    let call = |request| {
        ds::call(&root, &request)?.map_err(|error| io::Error::other(format!("{error:?}")))
    };
    let read = |key| Request::Get {
        table: table(),
        key,
    };
    let stats = || match call(Request::StorageStats {
        table: table(),
        key: 1,
    })? {
        Reply::StorageStats(stats) => Ok(stats),
        reply => Err(io::Error::other(format!(
            "unexpected stats reply: {reply:?}"
        ))),
    };
    call(Request::Create {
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
    })?;
    let payload = "x".repeat(16 * 1024);
    let mut reads = Vec::new();
    let mut writes = Vec::new();
    let mut flushing_reads = Vec::new();
    let mut flushing_writes = Vec::new();
    for batch in 0..batches {
        let StorageStats { flushing, .. } = stats()?;
        let key = batch * 4 + 1;
        let txn = Request::Transact {
            request_id: batch + 1,
            table: table(),
            mutations: (key..key + 4)
                .map(|id| Mutation::Upsert(vec![Value::Uint64(id), Value::Text(payload.clone())]))
                .collect(),
        };
        let before = Instant::now();
        if !matches!(call(txn)?, Reply::Transaction(result) if result.changed == 4) {
            return Err(io::Error::other("four rows did not commit"));
        }
        let write_ms = millis(before.elapsed());
        // Read from across the growing table, including already flushed keys.
        let key = batch.wrapping_mul(1307) % (key + 3) + 1;
        let before = Instant::now();
        if !matches!(call(read(key))?, Reply::Row(Some(row)) if row[0] == Value::Uint64(key)) {
            return Err(io::Error::other("point read did not return its row"));
        }
        let read_ms = millis(before.elapsed());
        writes.push(write_ms);
        reads.push(read_ms);
        if flushing {
            flushing_reads.push(read_ms);
            flushing_writes.push(write_ms);
        }
    }
    let storage = if automatic {
        wait(|| {
            stats()
                .ok()
                .filter(|s| s.checkpoint_through != 0 && !s.flushing)
        })?
    } else {
        stats()?
    };
    let rss = fs::read_to_string(format!("/proc/{}/status", owner.0.id()))?;
    let rss = rss
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .map(str::trim)
        .unwrap_or("n/a");
    drop(owner);
    let before = Instant::now();
    let _owner = start()?;
    wait(|| match ds::call(&root, &read(1)) {
        Ok(Ok(Reply::Row(Some(row)))) if row[0] == Value::Uint64(1) => Some(()),
        _ => None,
    })?;
    let recovery_ms = millis(before.elapsed());
    println!(
        "auto={automatic} batches={batches} read_p99={:.2}ms write_p99={:.2}ms memtable={}B rss={rss} restart_first_read={recovery_ms:.2}ms {storage:?}",
        p99(&mut reads),
        p99(&mut writes),
        storage.memtable_bytes
    );
    if !flushing_reads.is_empty() {
        println!(
            "  flush-observed samples={} read_p99={:.2}ms write_p99={:.2}ms",
            flushing_reads.len(),
            p99(&mut flushing_reads),
            p99(&mut flushing_writes)
        );
    }
    Ok(())
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn p99(times: &mut [f64]) -> f64 {
    times.sort_unstable_by(f64::total_cmp);
    times[(times.len() * 99).div_ceil(100) - 1]
}

fn wait<T>(mut probe: impl FnMut() -> Option<T>) -> io::Result<T> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(result) = probe() {
            return Ok(result);
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "cluster or tablet not ready",
            ));
        }
        thread::sleep(Duration::from_millis(15));
    }
}

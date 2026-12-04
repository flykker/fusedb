//! Compare end-to-end KV latency in a local cluster with maintenance off/on.
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

use fusedb::blobstorage::Member;
use fusedb::blobstorage::local::{self, Request, Response};
use fusedb::kv::{self, Reply};

#[derive(Default)]
struct Processes(Vec<Child>);

impl Drop for Processes {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.kill();
        }
        for child in &mut self.0 {
            let _ = child.wait();
        }
    }
}

fn main() -> io::Result<()> {
    let ops = std::env::args()
        .nth(1)
        .map_or(Ok(1200), |arg| arg.parse::<u64>())
        .map_err(io::Error::other)?;
    if ops < 512 {
        return Err(io::Error::other("run at least 512 operations"));
    }
    let bin = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/release");
    // Alternate the order between runs by passing `on-first` as the second argument.
    let first = std::env::args().nth(2).as_deref() == Some("on-first");
    for automatic in [first, !first] {
        run(&bin, automatic, ops)?;
    }
    Ok(())
}

fn run(bin: &Path, automatic: bool, ops: u64) -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("g");
    local::init(&root)?;
    let mut processes = Processes::default();
    for member in ["1", "2", "3"] {
        let mut command = Command::new(bin.join("fusedb"));
        command.arg("serve").arg(&root).arg(member);
        if !automatic {
            command.arg("--no-auto-gc");
        }
        processes.0.push(command.spawn()?);
    }
    let leader = wait(|| {
        Member::ALL.into_iter().find(|&member| {
            matches!(local::call(&root, member, &Request::Status),
            Ok(Response::Status { leader: Some(leader), .. }) if leader == member)
        })
    })?;

    let mut command = Command::new(bin.join("fusedb"));
    command
        .args(["kv", "serve"])
        .arg(&root)
        .args(["bench", "42"]);
    if !automatic {
        command.arg("0");
    }
    processes.0.push(command.spawn()?);
    wait(|| {
        matches!(
            kv::local::call(&root, "bench", &kv::Request::Get { key: b"k".to_vec() }),
            Ok(Ok(Reply::Get { .. }))
        )
        .then_some(())
    })?;

    let write = |id| kv::Request::Put {
        request_id: id,
        key: format!("key-{}", id % 128).into_bytes(),
        value: vec![42; 16 * 1024],
    };
    let run_write = |id| match kv::local::call(&root, "bench", &write(id))? {
        Ok(Reply::Txn(result)) if result.revision == id => Ok(()),
        reply => Err(io::Error::other(format!("write {id}: {reply:?}"))),
    };
    for id in 1..=64 {
        run_write(id)?;
    }
    let mut times = Vec::new();
    let start = Instant::now();
    for id in 65..=64 + ops {
        let write_start = Instant::now();
        run_write(id)?;
        times.push(write_start.elapsed().as_secs_f64() * 1000.0);
    }
    let seconds = start.elapsed().as_secs_f64();
    times.sort_unstable_by(f64::total_cmp);
    let percentile = |n: usize| times[(times.len() * n).div_ceil(100) - 1];
    let head = local::call(&root, leader, &Request::TabletRecovery { tablet: 42 })?;
    let first = local::call(
        &root,
        leader,
        &Request::Get {
            key: fusedb::blobstorage::BlobKey { tablet: 42, key: 1 },
        },
    )?;
    if automatic && !matches!(first, Response::Data(None)) {
        return Err(io::Error::other(
            "maintenance did not compact the journal during the benchmark",
        ));
    }
    println!(
        "automatic={automatic} ops={ops} ops/s={:.1} p50={:.2}ms p95={:.2}ms p99={:.2}ms max={:.2}ms {head:?}",
        ops as f64 / seconds,
        percentile(50),
        percentile(95),
        percentile(99),
        times[times.len() - 1]
    );
    Ok(())
}

fn wait<T>(mut probe: impl FnMut() -> Option<T>) -> io::Result<T> {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Some(result) = probe() {
            return Ok(result);
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "cluster did not start",
            ));
        }
        thread::sleep(Duration::from_millis(20));
    }
}

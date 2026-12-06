//! Direct BlobStorage load against three already running FuseDB members.
use std::env;
use std::fs;
use std::io;
use std::path::Path;
use std::sync::Barrier;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::thread;
use std::time::{Duration, Instant};

use fusedb::blobstorage::local::{self, Metrics, Request, Response};
use fusedb::blobstorage::{Blob, BlobKey, Content, Member};

const BLOB_BYTES: usize = 4096;
const TABLET: u64 = 8201;
const EPOCH: u64 = 1;
const RETRY_PAUSE: Duration = Duration::from_millis(25);

struct Sample {
    key: BlobKey,
    blob: Blob,
    latency: Duration,
    retries: u64,
    ambiguous: u64,
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [root, clients, warmup, seconds, fault @ ..] = args.as_slice() else {
        return Err(io::Error::other(
            "usage: blobstorage_grpc_load ROOT CLIENTS WARMUP_SECONDS SECONDS [KILL_LEADER_FILE]",
        ));
    };
    let fault = match fault {
        [] => None,
        [path] if !Path::new(path).exists() => Some(Path::new(path)),
        _ => return Err(io::Error::other("expected absent kill-leader marker path")),
    };
    let root = Path::new(root);
    let clients = integer(clients, 1, 16)? as usize;
    let warmup = Duration::from_secs(integer(warmup, 0, 3600)?);
    let duration = Duration::from_secs(integer(seconds, 1, 3600)?);
    let leader = AtomicU64::new(0);
    let initial = retry(
        root,
        &leader,
        &Request::Status,
        |member, reply| match reply {
            Response::Status {
                leader: Some(current),
                term,
            } if member == current => Some((member, term)),
            _ => None,
        },
    )?
    .0;
    match local::call(
        root,
        initial.0,
        &Request::Fence {
            tablet: TABLET,
            expected_epoch: 0,
            request_id: 1,
        },
    )? {
        Response::Fenced(EPOCH) => (),
        reply => return Err(io::Error::other(format!("fence failed: {reply:?}"))),
    }
    match local::call(root, initial.0, &Request::TabletHead { tablet: TABLET })? {
        Response::TabletHead { last_key: None, .. } => (),
        reply => return Err(io::Error::other(format!("use a fresh group: {reply:?}"))),
    }

    let next = AtomicU64::new(1);
    let completed = AtomicU64::new(0);
    let warmup_samples = if warmup.is_zero() {
        Vec::new()
    } else {
        load(root, &leader, &next, &completed, clients, warmup, None)?
    };
    let before = snapshots(root);
    let started = Instant::now();
    let samples = load(
        root,
        &leader,
        &next,
        &completed,
        clients,
        duration,
        fault.map(|path| (path, initial.0)),
    )?;
    let elapsed = started.elapsed();
    let after = snapshots(root);
    let current = retry(
        root,
        &leader,
        &Request::Status,
        |member, reply| match reply {
            Response::Status {
                leader: Some(current),
                term,
            } if member == current => Some((member, term)),
            _ => None,
        },
    )?
    .0;
    if fault.is_some() && (current.0 == initial.0 || current.1 <= initial.1) {
        return Err(io::Error::other("leader loss was not observed"));
    }
    if fault.is_none() && current != initial {
        return Err(io::Error::other(
            "leader changed during a healthy measurement",
        ));
    }

    let mut latencies: Vec<_> = samples.iter().map(|sample| sample.latency).collect();
    latencies.sort_unstable();
    let percentile =
        |p| latencies[(latencies.len() * p as usize).div_ceil(100) - 1].as_secs_f64() * 1000.0;
    let retries: u64 = samples.iter().map(|sample| sample.retries).sum();
    let ambiguous: u64 = samples.iter().map(|sample| sample.ambiguous).sum();
    println!(
        "clients={clients} blob_bytes={BLOB_BYTES} leader_before={} leader_after={} puts={} seconds={:.3} puts/s={:.1} p50_ms={:.3} p99_ms={:.3} retries={retries} ambiguous_attempts={ambiguous}",
        member_id(initial.0),
        member_id(current.0),
        samples.len(),
        elapsed.as_secs_f64(),
        samples.len() as f64 / elapsed.as_secs_f64(),
        percentile(50),
        percentile(99)
    );

    let mut syncs = 0;
    for ((member, before), (_, after)) in before.into_iter().zip(after) {
        let (Some(before), Some(after)) = (before, after) else {
            if fault.is_none() || member != initial.0 {
                return Err(io::Error::other(format!("missing metrics for {member:?}")));
            }
            continue;
        };
        let mut count = 0;
        for metric in [
            "vdisk_queue",
            "vdisk_lock",
            "vdisk_sync_data",
            "vdisk_put",
            "raft_queue",
            "put_prepare",
            "peer_store_rpc",
            "raft_publish",
        ] {
            let hist = delta(&before, &after, metric)?;
            let total: u64 = hist.iter().sum();
            let p99 = bucket_p99(&hist, total);
            println!(
                "member={} metric={metric} count={total} p99_upper_us={p99}",
                member_id(member)
            );
            if metric == "vdisk_sync_data" {
                count = total;
            }
        }
        for metric in ["vdisk_batch_records", "vdisk_batch_bytes"] {
            let hist = delta(&before, &after, metric)?;
            println!(
                "member={} metric={metric} buckets={hist:?}",
                member_id(member)
            );
        }
        for ((name, start), (end_name, end)) in before.failures.iter().zip(&after.failures) {
            let count = end
                .checked_sub(*start)
                .filter(|_| name == end_name)
                .ok_or_else(|| io::Error::other("failure metric changed during measurement"))?;
            if count != 0 {
                println!("member={} failure={name} count={count}", member_id(member));
            }
        }
        syncs += count;
    }
    if fault.is_none() {
        println!(
            "syncs_total={syncs} syncs_per_put={:.3}",
            syncs as f64 / samples.len() as f64
        );
    } else {
        if ambiguous == 0 {
            return Err(io::Error::other(
                "no ambiguous write observed during leader loss",
            ));
        }
        verify(root, &leader, &warmup_samples)?;
        verify(root, &leader, &samples)?;
        println!(
            "verified_and_replayed={} writes_with_ambiguous_attempts={}",
            warmup_samples.len() + samples.len(),
            samples.iter().filter(|sample| sample.ambiguous > 0).count(),
        );
    }
    Ok(())
}

fn load(
    root: &Path,
    leader: &AtomicU64,
    next: &AtomicU64,
    completed: &AtomicU64,
    clients: usize,
    duration: Duration,
    fault: Option<(&Path, Member)>,
) -> io::Result<Vec<Sample>> {
    let gate = Barrier::new(clients + 1);
    let deadline = Instant::now() + duration;
    let first = completed.load(Relaxed);
    thread::scope(|scope| {
        let workers: Vec<_> = (0..clients)
            .map(|_| {
                scope.spawn(|| {
                    let mut samples = Vec::new();
                    gate.wait();
                    loop {
                        let key = BlobKey {
                            tablet: TABLET,
                            key: next.fetch_add(1, Relaxed),
                        };
                        let bytes = payload(key);
                        let content = Content::of(&bytes);
                        let start = Instant::now();
                        let (blob, retries, ambiguous) = retry(
                            root,
                            leader,
                            &Request::Put {
                                key,
                                epoch: EPOCH,
                                bytes,
                            },
                            stored,
                        )?;
                        if blob.content != content {
                            return Err(io::Error::other(format!(
                                "wrong blob identity for {key:?}"
                            )));
                        }
                        samples.push(Sample {
                            key,
                            blob,
                            latency: start.elapsed(),
                            retries,
                            ambiguous,
                        });
                        completed.fetch_add(1, Relaxed);
                        if Instant::now() >= deadline {
                            return Ok::<_, io::Error>(samples);
                        }
                    }
                })
            })
            .collect();
        gate.wait();
        if let Some((path, member)) = fault {
            while completed.load(Relaxed) - first < clients as u64 * 2 && Instant::now() < deadline
            {
                thread::sleep(RETRY_PAUSE);
            }
            if Instant::now() >= deadline {
                return Err(io::Error::other(
                    "insufficient acknowledged writes to start fault",
                ));
            }
            let temporary = path.with_extension("tmp");
            fs::write(&temporary, format!("{}\n", member_id(member)))?;
            fs::rename(temporary, path)?;
        }
        let mut samples = Vec::new();
        for worker in workers {
            samples.extend(
                worker
                    .join()
                    .map_err(|_| io::Error::other("load worker panicked"))??,
            );
        }
        Ok(samples)
    })
}

fn verify(root: &Path, leader: &AtomicU64, samples: &[Sample]) -> io::Result<()> {
    for sample in samples {
        let bytes = payload(sample.key);
        let read = retry(
            root,
            leader,
            &Request::Get { key: sample.key },
            |_, reply| match reply {
                Response::Data(value) => Some(value),
                _ => None,
            },
        )?
        .0;
        if read.as_deref() != Some(bytes.as_slice()) {
            return Err(io::Error::other(format!(
                "confirmed blob lost: {:?}",
                sample.key
            )));
        }
        let repeated = retry(
            root,
            leader,
            &Request::Put {
                key: sample.key,
                epoch: EPOCH,
                bytes,
            },
            stored,
        )?
        .0;
        if repeated != sample.blob {
            return Err(io::Error::other(format!(
                "retry changed the physical ID: {:?}",
                sample.key
            )));
        }
    }
    Ok(())
}

fn retry<T>(
    root: &Path,
    leader: &AtomicU64,
    request: &Request,
    accept: impl Fn(Member, Response) -> Option<T>,
) -> io::Result<(T, u64, u64)> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut attempts = 0;
    let mut ambiguous = 0;
    let mut member = Member::from_id(leader.load(Relaxed)).unwrap_or(Member::One);
    loop {
        let mut hint = None;
        match local::call(root, member, request) {
            Ok(Response::NotLeader { leader }) => hint = leader.filter(|&hint| hint != member),
            Ok(Response::Unavailable) => (),
            Ok(Response::OutcomeUnknown) | Err(_) => ambiguous += 1,
            Ok(reply @ (Response::Rejected(_) | Response::InvalidInput)) => {
                return Err(io::Error::other(format!("{request:?}: {reply:?}")));
            }
            Ok(reply) => {
                if let Some(value) = accept(member, reply) {
                    leader.store(member_id(member), Relaxed);
                    return Ok((value, attempts, ambiguous));
                }
            }
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "BlobStorage RPC did not recover",
            ));
        }
        member = hint.unwrap_or(Member::ALL[member_id(member) as usize % 3]);
        attempts += 1;
        thread::sleep(RETRY_PAUSE);
    }
}

fn snapshots(root: &Path) -> Vec<(Member, Option<Metrics>)> {
    Member::ALL
        .into_iter()
        .map(|member| {
            let metrics = match local::call(root, member, &Request::Metrics) {
                Ok(Response::Metrics(metrics)) => Some(metrics),
                _ => None,
            };
            (member, metrics)
        })
        .collect()
}

fn delta(before: &Metrics, after: &Metrics, metric: &str) -> io::Result<[u64; 32]> {
    let hist = |metrics: &Metrics| {
        metrics
            .latency
            .iter()
            .find(|(name, _)| name == metric)
            .map(|(_, hist)| *hist)
            .ok_or_else(|| io::Error::other(format!("missing metric {metric}")))
    };
    let (before, after) = (hist(before)?, hist(after)?);
    let mut delta = [0; 32];
    for i in 0..32 {
        delta[i] = after[i]
            .checked_sub(before[i])
            .ok_or_else(|| io::Error::other("metric reset during measurement"))?;
    }
    Ok(delta)
}

fn bucket_p99(hist: &[u64; 32], total: u64) -> u64 {
    if total == 0 {
        return 0;
    }
    let mut remaining = (total * 99).div_ceil(100);
    for (i, &count) in hist.iter().enumerate() {
        if remaining <= count {
            return if i == 31 { u64::MAX } else { (1 << i) - 1 };
        }
        remaining -= count;
    }
    unreachable!()
}

fn payload(key: BlobKey) -> Vec<u8> {
    let mut bytes = vec![0xB7; BLOB_BYTES];
    bytes[..8].copy_from_slice(&key.key.to_le_bytes());
    bytes
}

fn stored(_: Member, reply: Response) -> Option<Blob> {
    match reply {
        Response::Stored(blob) => Some(blob),
        _ => None,
    }
}

fn member_id(member: Member) -> u64 {
    match member {
        Member::One => 1,
        Member::Two => 2,
        Member::Three => 3,
        Member::Four => 4,
    }
}

fn integer(value: &str, min: u64, max: u64) -> io::Result<u64> {
    value
        .parse()
        .ok()
        .filter(|n| (min..=max).contains(n))
        .ok_or_else(|| io::Error::other(format!("expected {min}..={max}, got {value}")))
}

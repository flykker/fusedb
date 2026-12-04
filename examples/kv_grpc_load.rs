//! Mixed KV workload against an already-running two-tablet namespace.
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use fusedb::kv::grpc::{CallError, Client};
use fusedb::kv::{Compare, Error, Mutation, Txn, TxnResult};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tonic::Code;

const PREFIX: &str = "kvbench";
const TABLETS: [char; 2] = ['a', 'z'];
const ATTEMPT: Duration = Duration::from_secs(2);
const CONTROL_POLL: Duration = Duration::from_millis(20);
const BACKOFF: Duration = Duration::from_millis(50);

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [path, run_id, clients, seconds] = args.as_slice() else {
        return Err(io::Error::other(
            "usage: kv_grpc_load CONTROL_FILE RUN_ID CLIENTS MAX_SECONDS",
        ));
    };
    let run_id: u32 = run_id.parse().map_err(io::Error::other)?;
    let clients: u32 = clients.parse().map_err(io::Error::other)?;
    let seconds: u64 = seconds.parse().map_err(io::Error::other)?;
    if run_id == 0 || !(1..=256).contains(&clients) || !(1..=3600).contains(&seconds) {
        return Err(io::Error::other(
            "run ID must be nonzero, clients 1..=256, and max seconds 1..=3600",
        ));
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(run(PathBuf::from(path), run_id, clients, seconds))
}

fn keyspace(side: usize, run: u32) -> String {
    format!("{PREFIX}/{}/{run:08x}/", TABLETS[side])
}

fn anchor(side: usize, run: u32) -> Vec<u8> {
    format!("{}anchor", keyspace(side, run)).into_bytes()
}

#[derive(Clone)]
struct Phase {
    client: Client,
    number: usize,
    start: Instant,
    stop: bool,
}

fn control(path: &Path) -> io::Result<(String, SocketAddr)> {
    let contents = std::fs::read_to_string(path)?;
    let fields: Vec<_> = contents.split_whitespace().collect();
    let [name, address] = fields.as_slice() else {
        return Err(io::Error::other(
            "expected PHASE ENDPOINT in the control file",
        ));
    };
    Ok((name.to_string(), address.parse().map_err(io::Error::other)?))
}

async fn run(path: PathBuf, run_id: u32, clients: u32, seconds: u64) -> io::Result<()> {
    let (name, mut address) = control(&path)?;
    ensure(name != "stop", "initial phase cannot be stop")?;
    let mut client = Client::connect_lazy(address).map_err(io::Error::other)?;
    for side in 0..TABLETS.len() {
        let id = (u64::from(run_id) << 32) | side as u64;
        let key = anchor(side, run_id);
        let result = retry(|| client.put(id, key.clone(), key.clone())).await?;
        ensure(
            result.succeeded && result.changed == 1,
            "anchor write failed",
        )?;
        check_anchor(&client, key).await?;
    }
    let start = Instant::now();
    let mut phases = vec![(name, start)];
    let (send, phase) = watch::channel(Phase {
        client: client.clone(),
        number: 0,
        start,
        stop: false,
    });
    let mut workers = JoinSet::new();
    for worker in 0..clients {
        workers.spawn(work(phase.clone(), run_id, worker, clients));
    }
    println!("ready clients={clients} run_id={run_id}");
    io::stdout().flush()?;
    let mut poll = tokio::time::interval(CONTROL_POLL);
    let end = loop {
        tokio::select! {
            result = workers.join_next() => {
                result.expect("workers running").map_err(io::Error::other)??;
                return Err(io::Error::other("worker exited before stop"));
            }
            _ = poll.tick() => {
                let (name, target) = control(&path)?;
                let now = Instant::now();
                let switched = target != address;
                if switched {
                    client = Client::connect_lazy(target).map_err(io::Error::other)?;
                    address = target;
                }
                if name == "stop" || now.duration_since(start) >= Duration::from_secs(seconds) {
                    send.send_modify(|phase| phase.stop = true);
                    break now;
                }
                let (previous, _) = phases.last().unwrap();
                if *previous != name || switched {
                    ensure(!phases.iter().any(|(phase, _)| *phase == name), "phase names must be unique")?;
                    println!("phase {name} endpoint={address}");
                    io::stdout().flush()?;
                    send.send_replace(Phase { client: client.clone(), number: phases.len(), start: now, stop: false });
                    phases.push((name, now));
                }
            }
        }
    };
    let mut stats: BTreeMap<usize, Stats> = BTreeMap::new();
    let mut writes = Vec::new();
    while let Some(worker) = workers.join_next().await {
        let worker = worker.map_err(io::Error::other)??;
        for (phase, result) in worker.stats {
            stats.entry(phase).or_default().merge(result);
        }
        writes.extend(worker.writes);
    }
    for (number, (name, start)) in phases.iter().enumerate() {
        let finish = phases.get(number + 1).map_or(end, |(_, time)| *time);
        stats
            .remove(&number)
            .unwrap_or_default()
            .report(name, finish.duration_since(*start));
    }
    for side in 0..TABLETS.len() {
        check_anchor(&client, anchor(side, run_id)).await?;
    }
    verify(&client, &writes).await
}

#[derive(Clone, Copy)]
enum Op {
    Get,
    Range,
    Txn,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Failure {
    Overloaded,
    Unavailable,
    StaleEpoch,
    OutcomeUnknown,
    Rpc,
    Timeout,
}

impl Failure {
    const NAMES: [&str; 6] = [
        "overloaded",
        "unavailable",
        "stale_epoch",
        "outcome_unknown",
        "rpc",
        "timeout",
    ];

    fn is_ambiguous(self) -> bool {
        matches!(self, Self::OutcomeUnknown | Self::Rpc | Self::Timeout)
    }
}

async fn attempt<T>(
    future: impl Future<Output = Result<T, CallError>>,
) -> io::Result<Result<T, Failure>> {
    match tokio::time::timeout(ATTEMPT, future).await {
        Ok(Ok(value)) => Ok(Ok(value)),
        Ok(Err(CallError::Kv(Error::Overloaded))) => Ok(Err(Failure::Overloaded)),
        Ok(Err(CallError::Kv(Error::Unavailable))) => Ok(Err(Failure::Unavailable)),
        Ok(Err(CallError::Kv(Error::StaleEpoch { .. }))) => Ok(Err(Failure::StaleEpoch)),
        Ok(Err(CallError::Kv(Error::OutcomeUnknown))) => Ok(Err(Failure::OutcomeUnknown)),
        Ok(Err(CallError::Rpc(status)))
            if matches!(
                status.code(),
                Code::Unavailable | Code::Cancelled | Code::Unknown | Code::DeadlineExceeded
            ) =>
        {
            Ok(Err(Failure::Rpc))
        }
        Ok(Err(error)) => Err(io::Error::other(error)),
        Err(_) => Ok(Err(Failure::Timeout)),
    }
}

async fn retry<T, F: Future<Output = Result<T, CallError>>>(
    mut call: impl FnMut() -> F,
) -> io::Result<T> {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut delay = BACKOFF;
        loop {
            if let Ok(value) = attempt(call()).await? {
                return Ok(value);
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_millis(500));
        }
    })
    .await
    .map_err(io::Error::other)?
}

struct WriteRecord {
    id: u64,
    side: usize,
    keys: [Vec<u8>; 2],
    result: Result<TxnResult, Failure>,
}

impl WriteRecord {
    fn new(id: u64, side: usize, prefix: &str) -> Self {
        Self {
            id,
            side,
            keys: (*b"ab")
                .map(|part| format!("{prefix}{id:016x}/{}", char::from(part)).into_bytes()),
            result: Err(Failure::OutcomeUnknown),
        }
    }

    fn txn(&self) -> Txn {
        Txn {
            compares: self
                .keys
                .iter()
                .map(|key| Compare {
                    key: key.clone(),
                    mod_revision: 0,
                })
                .collect(),
            success: self
                .keys
                .iter()
                .map(|key| Mutation::Put {
                    key: key.clone(),
                    value: payload(key),
                })
                .collect(),
            failure: Vec::new(),
        }
    }
}

fn payload(key: &[u8]) -> Vec<u8> {
    let mut value = vec![0; 1024];
    value[..key.len()].copy_from_slice(key);
    value
}

#[derive(Default)]
struct Worker {
    stats: BTreeMap<usize, Stats>,
    writes: Vec<WriteRecord>,
}

async fn work(
    phase: watch::Receiver<Phase>,
    run_id: u32,
    worker: u32,
    clients: u32,
) -> io::Result<Worker> {
    let mut result = Worker::default();
    let mut step = 0_u32;
    let prefixes = [keyspace(0, run_id), keyspace(1, run_id)];
    loop {
        let phase = phase.borrow().clone();
        if phase.stop {
            return Ok(result);
        }
        // Eight operations visit both tablets with a 2:1:1 mix.
        let position = step.wrapping_add(worker) % 8;
        let side = position as usize / 4;
        let started = Instant::now();
        let (op, outcome) = match position % 4 {
            0 | 2 => {
                let key = anchor(side, run_id);
                let read = attempt(phase.client.get(key.clone())).await?;
                if let Ok(reply) = &read {
                    ensure(
                        reply
                            .entry
                            .as_ref()
                            .is_some_and(|entry| entry.key == key && entry.value == key),
                        "missing or incorrect anchor",
                    )?;
                }
                (Op::Get, read.map(|_| ()))
            }
            1 => {
                let prefix = prefixes[side].as_bytes();
                let read = attempt(phase.client.range(prefix.to_vec(), None, 8)).await?;
                if let Ok(page) = &read {
                    ensure(
                        page.revision.is_none(),
                        "configure two tablets with split key kvbench/m",
                    )?;
                    ensure(
                        !page.entries.is_empty()
                            && page.entries.len() <= 8
                            && page
                                .entries
                                .iter()
                                .all(|entry| entry.key.starts_with(prefix))
                            && page
                                .entries
                                .windows(2)
                                .all(|pair| pair[0].key < pair[1].key)
                            && page.next.as_ref().is_none_or(|cursor| {
                                page.entries
                                    .last()
                                    .is_some_and(|entry| &entry.key == cursor)
                            }),
                        "invalid range page",
                    )?;
                }
                (Op::Range, read.map(|_| ()))
            }
            _ => {
                let sequence = step
                    .checked_mul(clients)
                    .and_then(|n| n.checked_add(worker + 2))
                    .ok_or_else(|| io::Error::other("request IDs exhausted"))?;
                let mut write = WriteRecord::new(
                    (u64::from(run_id) << 32) | u64::from(sequence),
                    side,
                    &prefixes[side],
                );
                write.result = attempt(phase.client.txn(write.id, write.txn())).await?;
                if let Ok(reply) = write.result {
                    check_result(reply)?;
                }
                let outcome = write.result.map(|_| ());
                result.writes.push(write);
                (Op::Txn, outcome)
            }
        };
        result.stats.entry(phase.number).or_default().record(
            op,
            outcome,
            started.elapsed(),
            phase.start.elapsed(),
        );
        if outcome.is_err() {
            tokio::time::sleep(BACKOFF).await;
        }
        step = step
            .checked_add(1)
            .ok_or_else(|| io::Error::other("operation counter exhausted"))?;
    }
}

fn check_result(result: TxnResult) -> io::Result<()> {
    ensure(
        result.succeeded && result.changed == 2 && result.revision != 0,
        "conditional pair write did not change both keys",
    )
}

async fn check_anchor(client: &Client, key: Vec<u8>) -> io::Result<()> {
    let result = retry(|| client.get(key.clone())).await?;
    ensure(
        result
            .entry
            .is_some_and(|entry| entry.key == key && entry.value == key),
        "anchor data lost",
    )
}

async fn pair_revision(client: &Client, write: &WriteRecord) -> io::Result<Option<u64>> {
    let after =
        retry(|| client.range(write.keys[0][..write.keys[0].len() - 1].to_vec(), None, 2)).await?;
    let [left, right] = after.entries.as_slice() else {
        return if after.entries.is_empty() {
            Ok(None)
        } else {
            Err(io::Error::other(format!(
                "partial transaction {}",
                write.id
            )))
        };
    };
    ensure(
        after.next.is_none()
            && [left, right]
                .iter()
                .zip(&write.keys)
                .all(|(entry, key)| &entry.key == key && entry.value == payload(key))
            && left.mod_revision == right.mod_revision,
        "incorrect transaction contents or revision",
    )?;
    Ok(Some(left.mod_revision))
}

async fn verify(client: &Client, writes: &[WriteRecord]) -> io::Result<()> {
    // Verify acknowledged writes before replaying anything so a missing ACKed
    // transaction cannot be accidentally healed by the retry pass.
    let (left, right) = tokio::try_join!(
        verify_acknowledged(client, writes, 0),
        verify_acknowledged(client, writes, 1),
    )?;
    let acknowledged = left + right;
    println!("checked acknowledged={acknowledged}, replaying failed attempts");
    let (left, right) = tokio::try_join!(
        verify_replays(client, writes, 0),
        verify_replays(client, writes, 1),
    )?;
    println!(
        "verified acknowledged={acknowledged} retried={} ambiguous={} already_committed={} acknowledged_replays=2",
        left.retried + right.retried,
        left.ambiguous + right.ambiguous,
        left.already_committed + right.already_committed,
    );
    Ok(())
}

async fn verify_acknowledged(
    client: &Client,
    writes: &[WriteRecord],
    side: usize,
) -> io::Result<usize> {
    let mut acknowledged = 0;
    for write in writes.iter().filter(|write| write.side == side) {
        if let Ok(ack) = write.result {
            if pair_revision(client, write).await? != Some(ack.revision) {
                return Err(io::Error::other(format!(
                    "acknowledged transaction {} lost or changed",
                    write.id
                )));
            }
            acknowledged += 1;
        }
    }
    ensure(acknowledged != 0, "no acknowledged write on one tablet")?;
    Ok(acknowledged)
}

#[derive(Default)]
struct Replays {
    retried: usize,
    ambiguous: usize,
    already_committed: usize,
}

async fn verify_replays(
    client: &Client,
    writes: &[WriteRecord],
    side: usize,
) -> io::Result<Replays> {
    let mut counts = Replays::default();
    let mut sampled = false;
    for write in writes.iter().filter(|write| write.side == side) {
        let before = match write.result {
            Ok(ack) if !sampled => {
                sampled = true;
                Some(ack.revision)
            }
            Ok(_) => continue,
            Err(failure) => {
                counts.retried += 1;
                counts.ambiguous += usize::from(failure.is_ambiguous());
                let observed = pair_revision(client, write).await?;
                counts.already_committed += usize::from(observed.is_some());
                observed
            }
        };
        let reply = retry(|| client.txn(write.id, write.txn())).await?;
        check_result(reply)?;
        if before.is_some_and(|rev| rev != reply.revision)
            || pair_revision(client, write).await? != Some(reply.revision)
        {
            return Err(io::Error::other(format!(
                "retry did not preserve transaction {} result",
                write.id
            )));
        }
    }
    Ok(counts)
}

#[derive(Default)]
struct OpStats {
    latency: Vec<Duration>,
    errors: [u64; Failure::NAMES.len()],
    first_ok: Option<Duration>,
}

#[derive(Default)]
struct Stats([OpStats; 3]);

impl Stats {
    fn record(
        &mut self,
        op: Op,
        outcome: Result<(), Failure>,
        latency: Duration,
        offset: Duration,
    ) {
        let stat = &mut self.0[op as usize];
        match outcome {
            Ok(()) => {
                stat.latency.push(latency);
                stat.first_ok = Some(stat.first_ok.map_or(offset, |current| current.min(offset)));
            }
            Err(error) => stat.errors[error as usize] += 1,
        }
    }

    fn merge(&mut self, other: Self) {
        for (into, incoming) in self.0.iter_mut().zip(other.0) {
            into.latency.extend(incoming.latency);
            for (total, count) in into.errors.iter_mut().zip(incoming.errors) {
                *total += count;
            }
            if let Some(first) = incoming.first_ok {
                into.first_ok = Some(into.first_ok.map_or(first, |current| current.min(first)));
            }
        }
    }

    fn report(mut self, phase: &str, duration: Duration) {
        let total = self.0.iter().map(|stat| stat.latency.len()).sum::<usize>();
        println!(
            "summary phase={phase} duration_s={:.2} ok={total} ok_per_s={:.1}",
            duration.as_secs_f64(),
            total as f64 / duration.as_secs_f64()
        );
        for (name, stat) in ["get", "range", "txn"].into_iter().zip(&mut self.0) {
            stat.latency.sort_unstable();
            let n = stat.latency.len();
            let percentile = |pct| {
                ms(n.checked_mul(pct)
                    .and_then(|rank| rank.div_ceil(100).checked_sub(1))
                    .map(|idx| stat.latency[idx]))
            };
            let errors = Failure::NAMES
                .into_iter()
                .zip(stat.errors)
                .map(|(kind, count)| format!("{kind}={count}"))
                .collect::<Vec<_>>()
                .join(" ");
            println!(
                "op phase={phase} op={name} ok={n} p50_ms={} p99_ms={} first_ok_ms={} {errors}",
                percentile(50),
                percentile(99),
                ms(stat.first_ok)
            );
        }
    }
}

fn ms(value: Option<Duration>) -> String {
    value.map_or_else(
        || "-".into(),
        |time| format!("{:.2}", time.as_secs_f64() * 1000.0),
    )
}

fn ensure(condition: bool, message: &str) -> io::Result<()> {
    if condition {
        Ok(())
    } else {
        Err(io::Error::other(message))
    }
}

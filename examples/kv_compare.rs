//! A closed-loop workload shared by the native FuseDB and etcd gRPC APIs.
#[path = "kv_compare/etcd.rs"]
mod kv_compare_etcd;

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use fusedb::kv::grpc::{CallError, Client};
use fusedb::kv::{Compare, Mutation, Txn};
use tokio::task::JoinSet;

const BUCKETS: usize = 12;
const GROUP: usize = 16;
const VALUE: usize = 1024;
const CAP_VALUE: usize = 64 * 1024;
const DEADLINE: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
enum Fault {
    Leader {
        dead: usize,
    },
    Owner {
        dead: usize,
        replacement: [usize; BUCKETS],
        replica_only: [bool; BUCKETS],
    },
}

fn fuse_error(error: CallError) -> String {
    match error {
        CallError::Kv(error) => format!("{error:?}"),
        CallError::Rpc(status) => format!("{:?}", status.code()),
    }
}

#[derive(Clone)]
enum Kv {
    Fuse(Client),
    Etcd(kv_compare_etcd::Client),
}

impl Kv {
    async fn connect(
        engine: &str,
        address: SocketAddr,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(match engine {
            "fuse" => Self::Fuse(Client::connect(address).await?),
            "etcd" => Self::Etcd(kv_compare_etcd::Client::connect(address).await?),
            _ => return Err(io::Error::other("engine must be fuse or etcd").into()),
        })
    }

    async fn read(&self, key: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        tokio::time::timeout(DEADLINE, async {
            match self {
                Self::Fuse(client) => {
                    let entries = if limit == 1 {
                        client
                            .get(key.to_vec())
                            .await
                            .map(|reply| reply.entry.into_iter().collect())
                    } else {
                        client
                            .range(key.to_vec(), None, limit as u32)
                            .await
                            .map(|reply| reply.entries)
                    };
                    Ok(entries
                        .map_err(fuse_error)?
                        .into_iter()
                        .map(|entry| (entry.key, entry.value))
                        .collect())
                }
                Self::Etcd(client) => client
                    .read(key, limit)
                    .await
                    .map_err(|code| format!("{code:?}")),
            }
        })
        .await
        .map_err(|_| "DeadlineExceeded".to_string())?
    }

    async fn write(
        &self,
        id: u64,
        compare: Option<Vec<u8>>,
        puts: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), String> {
        tokio::time::timeout(DEADLINE, async {
            match self {
                Self::Fuse(client) => {
                    let count = puts.len();
                    let reply = client
                        .txn(
                            id,
                            Txn {
                                compares: compare
                                    .into_iter()
                                    .map(|key| Compare {
                                        key,
                                        mod_revision: 0,
                                    })
                                    .collect(),
                                success: puts
                                    .into_iter()
                                    .map(|(key, value)| Mutation::Put { key, value })
                                    .collect(),
                                failure: vec![],
                            },
                        )
                        .await
                        .map_err(fuse_error)?;
                    (reply.succeeded && reply.changed == count)
                        .then_some(())
                        .ok_or_else(|| "DataLoss".into())
                }
                Self::Etcd(client) => client
                    .write(compare, puts)
                    .await
                    .map_err(|code| format!("{code:?}")),
            }
        })
        .await
        .map_err(|_| "DeadlineExceeded".to_string())?
    }
}

// With several FuseDB endpoints, each endpoint owns a disjoint, contiguous
// set of buckets. For etcd the caller chooses a member per virtual client.
fn route(clients: &[Kv], bucket: usize, worker: usize) -> &Kv {
    let index = match clients[0] {
        Kv::Fuse(_) => bucket * clients.len() / BUCKETS,
        Kv::Etcd(_) => worker % clients.len(),
    };
    &clients[index]
}

fn prefix(bucket: usize, group: usize) -> String {
    format!("ab/{bucket:02}/{group:06}/")
}

fn key(prefix: &str, item: usize) -> Vec<u8> {
    format!("{prefix}{item:02}").into_bytes()
}

fn random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn value(seed: u64, size: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e3779b97f4a7c15);
    (0..size / 8)
        .flat_map(|_| random(&mut state).to_le_bytes())
        .collect()
}

// The range and txn remain inside one bucket even in the 12-tablet case.
async fn load(
    clients: Vec<Kv>,
    first: usize,
    end: usize,
    id_base: u64,
    size: usize,
    verify: bool,
    workers: usize,
) -> io::Result<()> {
    let begin = Instant::now();
    let mut jobs = JoinSet::new();
    for worker in 0..workers {
        let clients = clients.clone();
        jobs.spawn(async move {
            let mut retries = 0;
            for index in (first * BUCKETS + worker..end * BUCKETS).step_by(workers) {
                let bucket = index % BUCKETS;
                let group = index / BUCKETS;
                let prefix = prefix(bucket, group);
                let client = route(&clients, bucket, worker);
                let expected: Vec<_> = (0..GROUP)
                    .map(|item| {
                        let seed = (index * GROUP + item + 1) as u64;
                        (key(&prefix, item), value(seed, size))
                    })
                    .collect();
                let id = id_base + index as u64;
                let deadline = Instant::now() + Duration::from_secs(30);
                loop {
                    let result = if verify {
                        client
                            .read(prefix.as_bytes(), GROUP)
                            .await
                            .and_then(|actual| {
                                (actual == expected)
                                    .then_some(())
                                    .ok_or_else(|| "DataLoss".into())
                            })
                    } else {
                        client.write(id, None, expected.clone()).await
                    };
                    if Instant::now() >= deadline
                        || !matches!(
                            result.as_ref().err().map(String::as_str),
                            Some(
                                "Overloaded"
                                    | "Unavailable"
                                    | "OutcomeUnknown"
                                    | "DeadlineExceeded"
                                    | "Cancelled"
                            )
                        )
                    {
                        result.map_err(|code| io::Error::other(format!("{prefix} {code:?}")))?;
                        break;
                    }
                    // FuseDB writes reuse the same ID and payload. An ambiguous
                    // etcd write can create another revision of the same values.
                    retries += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            Ok::<_, io::Error>(retries)
        });
    }
    let mut retries = 0;
    while let Some(result) = jobs.join_next().await {
        retries += result??;
    }
    println!(
        "{} groups={first}..{end} keys={} live_bytes={} seconds={:.3} retries={retries}",
        if verify { "verified" } else { "seeded" },
        (end - first) * BUCKETS * GROUP,
        end * BUCKETS * GROUP * size,
        begin.elapsed().as_secs_f64()
    );
    Ok(())
}

#[derive(Default)]
struct Stats {
    latency: [Vec<u64>; 3],
    errors: BTreeMap<(usize, String), usize>,
    first_ok: [Option<u64>; 3],
}

impl Stats {
    fn merge(&mut self, worker: Self) {
        for (index, samples) in worker.latency.into_iter().enumerate() {
            self.latency[index].extend(samples);
            if let Some(first_ok) = worker.first_ok[index] {
                self.first_ok[index] = Some(self.first_ok[index].unwrap_or(first_ok).min(first_ok));
            }
        }
        for (error, count) in worker.errors {
            *self.errors.entry(error).or_default() += count;
        }
    }
}

#[derive(Clone, Copy)]
enum Workload {
    Mix,
    HotMix,
    Get,
    Range,
    Txn,
}

impl Workload {
    fn name(self) -> &'static str {
        match self {
            Self::Mix => "mix",
            Self::HotMix => "hot-mix",
            Self::Get => "get",
            Self::Range => "range",
            Self::Txn => "txn",
        }
    }

    fn operation(self, rng: &mut u64) -> u64 {
        match self {
            Self::Mix | Self::HotMix => random(rng) % 10,
            Self::Get => 0,
            Self::Range => 6,
            Self::Txn => 8,
        }
    }

    fn bucket(self, rng: &mut u64) -> usize {
        let uniform = (random(rng) % BUCKETS as u64) as usize;
        if matches!(self, Self::HotMix) && random(rng) % 10 < 8 {
            0
        } else {
            uniform
        }
    }
}

async fn mix(
    clients: Vec<Kv>,
    workload: Workload,
    groups: usize,
    workers: usize,
    warm: Duration,
    measured: Duration,
    id_base: u64,
    fault: Option<Fault>,
) -> io::Result<()> {
    let start = Instant::now() + Duration::from_millis(100);
    let sample = start + warm;
    let boundary = sample + measured;
    let (signal, post_fault) = tokio::sync::watch::channel(None::<(Instant, Instant)>);
    let mut jobs = JoinSet::new();
    for worker in 0..workers {
        let clients = clients.clone();
        let post_fault = post_fault.clone();
        jobs.spawn(async move {
            let mut stats: [Stats; 5] = std::array::from_fn(|_| Stats::default());
            let mut rng = (worker as u64 + 1).wrapping_mul(0x9e3779b97f4a7c15);
            let mut sequence = 0;
            tokio::time::sleep_until(start.into()).await;
            loop {
                let sent = Instant::now();
                let post = *post_fault.borrow();
                let stop = match (fault, post) {
                    (_, Some((_, stop))) => stop,
                    (Some(_), None) => boundary + measured,
                    (None, _) => boundary,
                };
                if sent >= stop {
                    break;
                }
                let after = post.filter(|(killed, _)| sent >= *killed);
                let measured = (sent >= sample && sent < boundary) || after.is_some();
                let bucket = workload.bucket(&mut rng);
                let group = (random(&mut rng) % groups as u64) as usize;
                let prefix = prefix(bucket, group);
                let (client, scope) = match (fault, after) {
                    (
                        Some(Fault::Owner {
                            dead,
                            replacement,
                            replica_only,
                        }),
                        Some(_),
                    ) => {
                        let owner = bucket * clients.len() / BUCKETS;
                        let scope = if owner == dead {
                            2
                        } else if replica_only[bucket] {
                            3
                        } else {
                            4
                        };
                        (&clients[replacement[bucket]], Some(scope))
                    }
                    (Some(Fault::Leader { dead }), Some(_))
                        if dead > 0 && worker % clients.len() == dead - 1 =>
                    {
                        (&clients[dead % clients.len()], None)
                    }
                    _ => (route(&clients, bucket, worker), None),
                };
                let op = workload.operation(&mut rng);
                let (op, result) = match op {
                    0..=5 => (
                        0,
                        client
                            .read(&key(&prefix, (random(&mut rng) % GROUP as u64) as usize), 1)
                            .await
                            .map(|entries| entries.len() == 1 && entries[0].1.len() == VALUE),
                    ),
                    6..=7 => (
                        1,
                        client.read(prefix.as_bytes(), 8).await.map(|entries| {
                            entries.len() == 8
                                && entries.iter().enumerate().all(|(i, (actual, value))| {
                                    *actual == key(&prefix, i) && value.len() == VALUE
                                })
                        }),
                    ),
                    _ => {
                        let id = id_base + (sequence * workers + worker) as u64;
                        sequence += 1;
                        let puts = (0..4)
                            .map(|item| (key(&prefix, item), value(id * 4 + item as u64, VALUE)))
                            .collect();
                        (
                            2,
                            client
                                .write(id, Some(format!("{prefix}absent").into_bytes()), puts)
                                .await
                                .map(|()| true),
                        )
                    }
                };
                if measured {
                    let finished = Instant::now();
                    for index in std::iter::once(usize::from(after.is_some())).chain(scope) {
                        let stats = &mut stats[index];
                        match &result {
                            Ok(true) => {
                                stats.latency[op].push((finished - sent).as_micros() as u64);
                                if let Some((killed, _)) = after
                                    && stats.first_ok[op].is_none()
                                {
                                    stats.first_ok[op] =
                                        Some((finished - killed).as_micros() as u64);
                                }
                            }
                            Ok(false) => {
                                *stats
                                    .errors
                                    .entry((op, "invalid_reply".into()))
                                    .or_default() += 1
                            }
                            Err(code) => *stats.errors.entry((op, code.clone())).or_default() += 1,
                        }
                    }
                }
                // FuseDB's immediate overloads should not turn a closed-loop
                // run into a tight retry loop. Never retry an individual call.
                if result != Ok(true) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
            stats
        });
    }
    if fault.is_some() {
        tokio::time::sleep_until(boundary.into()).await;
        println!("stop-leader");
        let killed = tokio::task::spawn_blocking(|| {
            let mut confirmation = String::new();
            io::stdin().read_line(&mut confirmation)?;
            if confirmation.trim() != "leader-stopped" {
                return Err(io::Error::other("expected leader-stopped confirmation"));
            }
            Ok::<_, io::Error>(Instant::now())
        })
        .await??;
        if killed >= boundary + measured {
            return Err(io::Error::other(
                "leader kill confirmation arrived too late",
            ));
        }
        signal.send_replace(Some((killed, killed + measured)));
        println!("confirmation_delay_us={}", (killed - boundary).as_micros());
    }
    let mut merged: [Stats; 5] = std::array::from_fn(|_| Stats::default());
    while let Some(result) = jobs.join_next().await {
        for (phase, worker) in merged.iter_mut().zip(result?) {
            phase.merge(worker);
        }
    }
    let [healthy, after, affected, replica_only, unaffected] = merged;
    report(workload.name(), workers, measured, healthy)?;
    if fault.is_some() {
        let recovered = after.first_ok.iter().all(Option::is_some);
        let owner_loss = matches!(fault, Some(Fault::Owner { .. }));
        report(
            if owner_loss {
                "owner-loss"
            } else {
                "leader-loss"
            },
            workers,
            measured,
            after,
        )?;
        if owner_loss {
            let mut recovered = recovered;
            for (label, stats) in [
                ("affected", affected),
                ("replica-only", replica_only),
                ("unaffected", unaffected),
            ] {
                recovered &= stats.first_ok.iter().all(Option::is_some);
                report(label, workers, measured, stats)?;
            }
            if !recovered {
                return Err(io::Error::other(
                    "not all tablet groups recovered after owner loss",
                ));
            }
        }
        if !recovered {
            return Err(io::Error::other(
                "not all operations recovered after leader loss",
            ));
        }
    }
    Ok(())
}

fn report(label: &str, workers: usize, measured: Duration, mut stats: Stats) -> io::Result<()> {
    let ok: usize = stats.latency.iter().map(Vec::len).sum();
    let errors: usize = stats.errors.values().sum();
    let invalid = stats
        .errors
        .iter()
        .any(|((_, kind), _)| kind == "invalid_reply" || kind == "DataLoss");
    println!(
        "{label} clients={workers} seconds={} ok={ok} errors={errors} goodput={:.2}",
        measured.as_secs(),
        ok as f64 / measured.as_secs_f64()
    );
    for (i, (op, latency)) in ["get", "range", "txn"]
        .into_iter()
        .zip(&mut stats.latency)
        .enumerate()
    {
        latency.sort_unstable();
        let quantile = |pct: usize| {
            latency
                .get((latency.len() * pct).div_ceil(100).saturating_sub(1))
                .copied()
                .unwrap_or(0)
        };
        println!(
            "op={op} ok={} p50_us={} p95_us={} p99_us={}",
            latency.len(),
            quantile(50),
            quantile(95),
            quantile(99)
        );
        if let Some(first_ok) = stats.first_ok[i] {
            println!("op={op} first_ok_us={first_ok}");
        }
        for ((kind, error), count) in &stats.errors {
            if *kind == i {
                println!("op={op} error={error} count={count}");
            }
        }
    }
    if invalid {
        return Err(io::Error::other("invalid KV reply"));
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [engine, endpoints, rest @ ..] = args.as_slice() else {
        return Err(usage().into());
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let mut clients = vec![];
            for address in endpoints.split(',') {
                clients.push(Kv::connect(engine, address.parse()?).await?);
            }
            if !matches!(clients.len(), 1 | 3 | 4) {
                return Err(usage().into());
            }
            match rest {
                [mode, a, b, c, d, e, tail @ ..]
                    if matches!(
                        mode.as_str(),
                        "mix" | "hot-mix" | "get" | "range" | "txn" | "fault" | "owner-fault"
                    ) =>
                {
                    let workload = match mode.as_str() {
                        "mix" | "fault" | "owner-fault" => Workload::Mix,
                        "hot-mix" => Workload::HotMix,
                        "get" => Workload::Get,
                        "range" => Workload::Range,
                        "txn" => Workload::Txn,
                        _ => unreachable!(),
                    };
                    let (groups, workers, measured): (usize, usize, u64) =
                        (a.parse()?, b.parse()?, d.parse()?);
                    if groups == 0 || workers == 0 || measured == 0 {
                        return Err(usage().into());
                    }
                    let fault = match (mode.as_str(), tail) {
                        ("fault", [dead]) => {
                            match (engine.as_str(), clients.len(), dead.parse()?) {
                                ("fuse", 1, 0) => Some(Fault::Leader { dead: 0 }),
                                ("etcd", len, dead) if len > 1 && (1..=len).contains(&dead) => {
                                    Some(Fault::Leader { dead })
                                }
                                _ => return Err(usage().into()),
                            }
                        }
                        ("owner-fault", [dead, replacements, replica_only])
                            if engine == "fuse" && clients.len() == 4 =>
                        {
                            let dead: usize = dead.parse()?;
                            let parse = |text: &str| -> Result<[usize; BUCKETS], io::Error> {
                                text.split(',')
                                    .map(str::parse)
                                    .collect::<Result<Vec<_>, _>>()
                                    .map_err(|_| usage())?
                                    .try_into()
                                    .map_err(|_| usage())
                            };
                            let replacement = parse(replacements)?;
                            let replica_only = parse(replica_only)?;
                            if dead >= clients.len()
                                || (0..BUCKETS).any(|bucket| {
                                    let owner = bucket * clients.len() / BUCKETS;
                                    replacement[bucket] >= clients.len()
                                        || replacement[bucket] == dead
                                        || (owner != dead && replacement[bucket] != owner)
                                        || replica_only[bucket] > 1
                                        || (owner == dead && replica_only[bucket] != 0)
                                })
                            {
                                return Err(usage().into());
                            }
                            Some(Fault::Owner {
                                dead,
                                replacement,
                                replica_only: replica_only.map(|value| value == 1),
                            })
                        }
                        ("fault" | "owner-fault", _) => return Err(usage().into()),
                        (_, []) => None,
                        _ => return Err(usage().into()),
                    };
                    mix(
                        clients,
                        workload,
                        groups,
                        workers,
                        Duration::from_secs(c.parse()?),
                        Duration::from_secs(measured),
                        e.parse()?,
                        fault,
                    )
                    .await?;
                }
                [mode, first, end, id, workers]
                    if matches!(mode.as_str(), "seed" | "fill" | "verify") =>
                {
                    let (first, end, workers): (usize, usize, usize) =
                        (first.parse()?, end.parse()?, workers.parse()?);
                    if first >= end || workers == 0 {
                        return Err(usage().into());
                    }
                    load(
                        clients,
                        first,
                        end,
                        id.parse()?,
                        if mode == "seed" { VALUE } else { CAP_VALUE },
                        mode == "verify",
                        workers,
                    )
                    .await?;
                }
                [mode] if mode == "ready" => {
                    for client in clients {
                        client
                            .read(b"ready", 1)
                            .await
                            .map_err(|code| io::Error::other(format!("{code:?}")))?;
                    }
                }
                [mode] if mode == "ready-fuse-buckets" && engine == "fuse" => {
                    for bucket in 0..BUCKETS {
                        route(&clients, bucket, 0)
                            .read(prefix(bucket, 0).as_bytes(), 1)
                            .await
                            .map_err(io::Error::other)?;
                    }
                }
                [mode, tablet, target, after]
                    if matches!(mode.as_str(), "journal-repair" | "journal-audit") =>
                {
                    let [Kv::Fuse(client)] = clients.as_slice() else {
                        return Err(usage().into());
                    };
                    let after = if after == "-" {
                        None
                    } else {
                        Some(after.parse()?)
                    };
                    let page = client
                        .repair_journal(
                            tablet.parse()?,
                            target.parse()?,
                            after,
                            mode == "journal-audit",
                        )
                        .await?;
                    println!(
                        "head={} checkpoint={} missing={} copied={} next={}",
                        page.head,
                        page.checkpoint,
                        page.missing,
                        page.copied,
                        page.next
                            .map_or_else(|| "-".to_owned(), |next| next.to_string())
                    );
                }
                _ => return Err(usage().into()),
            }
            Ok(())
        })
}

fn usage() -> io::Error {
    io::Error::other(
        "usage: kv_compare {fuse|etcd} ADDR[,ADDR...] {ready | ready-fuse-buckets | {mix|hot-mix|get|range|txn} GROUPS CLIENTS WARM_SECONDS SECONDS FIRST_ID | fault GROUPS CLIENTS WARM_SECONDS SECONDS FIRST_ID DEAD_ENDPOINT_OR_ZERO | owner-fault GROUPS CLIENTS WARM_SECONDS SECONDS FIRST_ID DEAD_INDEX BUCKET_ENDPOINT_INDICES REPLICA_ONLY_FLAGS | {seed|fill|verify} FIRST_GROUP END_GROUP FIRST_ID WORKERS | {journal-repair|journal-audit} TABLET TARGET AFTER_STEP_OR_DASH}",
    )
}

use std::env;
use std::io;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread;
use std::time::{Duration, Instant};

use fusedb::blobstorage::group::Group;
use fusedb::blobstorage::{BlobKey, Member};

const BLOB_BYTES: usize = 4096;
const BATCH_WAIT: Duration = Duration::from_micros(250);
const LEADER: Member = Member::One;
const COORDINATOR: Member = Member::Two;

struct Request {
    key: BlobKey,
    reply: SyncSender<()>,
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    if args.len() > 3 {
        return Err(io::Error::other(
            "usage: blobstorage_bench [clients] [records_per_client] [batch_records]",
        ));
    }
    let clients = positive(&args, 0, 32, 256)?;
    let records = positive(&args, 1, 128, 10_000)?;
    let batch_records = positive(&args, 2, 32, 256)?;
    let dir = tempfile::Builder::new().prefix("fusedb-group-").tempdir()?;
    let mut group = Group::create(dir.path())?;
    group.elect(LEADER).map_err(group_error)?;
    for tablet in 1..=clients as u64 {
        group.fence(LEADER, tablet, 0, 1).map_err(group_error)?;
    }

    let started = Instant::now();
    let (mut latencies, batches) = thread::scope(|scope| {
        let (tx, rx) = mpsc::sync_channel(clients);
        let workers: Vec<_> = (1..=clients as u64)
            .map(|tablet| {
                let tx = tx.clone();
                scope.spawn(move || run_client(tx, tablet, records))
            })
            .collect();
        drop(tx);
        let batches = run_group(&mut group, rx, batch_records)?;
        let mut latencies = Vec::with_capacity(clients * records);
        for worker in workers {
            let samples = worker
                .join()
                .map_err(|_| io::Error::other("client panicked"))??;
            latencies.extend(samples);
        }
        Ok::<_, io::Error>((latencies, batches))
    })?;
    let elapsed = started.elapsed();
    latencies.sort_unstable();
    let percentile_ms = |p: usize| {
        let index = (latencies.len() * p).div_ceil(100) - 1;
        latencies[index].as_secs_f64() * 1000.0
    };
    let count = latencies.len();
    println!(
        "clients={clients} records={count} blob_bytes={BLOB_BYTES} max_batch={batch_records} \
         mean_batch={:.2} puts/s={:.1} put_p50_ms={:.2} put_p99_ms={:.2}",
        count as f64 / batches as f64,
        count as f64 / elapsed.as_secs_f64(),
        percentile_ms(50),
        percentile_ms(99),
    );
    Ok(())
}

fn run_client(tx: SyncSender<Request>, tablet: u64, records: usize) -> io::Result<Vec<Duration>> {
    let mut samples = Vec::with_capacity(records);
    for key in 1..=records as u64 {
        let (reply, done) = mpsc::sync_channel(1);
        let started = Instant::now();
        tx.send(Request {
            key: BlobKey { tablet, key },
            reply,
        })
        .map_err(|_| io::Error::other("group stopped accepting writes"))?;
        done.recv()
            .map_err(|_| io::Error::other("group did not confirm write"))?;
        samples.push(started.elapsed());
    }
    Ok(samples)
}

fn run_group(group: &mut Group, rx: Receiver<Request>, batch_records: usize) -> io::Result<usize> {
    let bytes = [0x5a; BLOB_BYTES];
    let mut requests = Vec::with_capacity(batch_records);
    let mut writes = Vec::with_capacity(batch_records);
    let mut batches = 0;
    while let Ok(first) = rx.recv() {
        let deadline = Instant::now() + BATCH_WAIT;
        requests.push(first);
        while requests.len() < batch_records {
            match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(request) => requests.push(request),
                Err(_) => break,
            }
        }
        writes.extend(
            requests
                .iter()
                .map(|request| (request.key, 1, bytes.as_slice())),
        );
        let results = group
            .put_batch_from(COORDINATOR, LEADER, &writes)
            .map_err(group_error)?;
        for (request, result) in requests.drain(..).zip(results) {
            result.map_err(group_error)?;
            request
                .reply
                .send(())
                .map_err(|_| io::Error::other("client disconnected"))?;
        }
        writes.clear();
        batches += 1;
    }
    Ok(batches)
}

fn positive(args: &[String], index: usize, default: usize, max: usize) -> io::Result<usize> {
    let Some(arg) = args.get(index) else {
        return Ok(default);
    };
    arg.parse()
        .ok()
        .filter(|n| (1..=max).contains(n))
        .ok_or_else(|| io::Error::other(format!("argument {} must be in 1..={max}", index + 1)))
}

fn group_error(error: fusedb::blobstorage::group::GroupError) -> io::Error {
    io::Error::other(format!("BlobStorage: {error:?}"))
}

//! Load or verify a fixed number of 64 KiB values over KV gRPC.
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use fusedb::blobstorage::{Member, local};
use fusedb::kv::grpc::{CallError, Client};
use fusedb::kv::{Error, Mutation, Txn, TxnResult};
use tonic::Code;

const VALUE_BYTES: usize = 64 * 1024;
const BATCH: usize = 16;

fn key(index: usize) -> Vec<u8> {
    format!("capacity/{index:08}").into_bytes()
}

fn value(index: usize) -> Vec<u8> {
    let mut state = index as u64 + 1;
    let mut value = Vec::with_capacity(VALUE_BYTES);
    for _ in 0..VALUE_BYTES / 8 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        value.extend_from_slice(&state.to_le_bytes());
    }
    value
}

async fn retry<T>(mut call: impl AsyncFnMut() -> Result<T, CallError>) -> io::Result<T> {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        match tokio::time::timeout(Duration::from_secs(10), call()).await {
            Ok(Ok(result)) => return Ok(result),
            Ok(Err(CallError::Kv(
                Error::Unavailable | Error::OutcomeUnknown | Error::Overloaded,
            ))) => (),
            Ok(Err(CallError::Rpc(status)))
                if matches!(
                    status.code(),
                    Code::Unavailable | Code::Cancelled | Code::DeadlineExceeded
                ) => {}
            Ok(Err(error)) => return Err(io::Error::other(error)),
            Err(_) => (),
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "KV retry deadline"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn write_batch(client: &Client, index: usize) -> io::Result<TxnResult> {
    let txn = Txn {
        success: (index..index + BATCH)
            .map(|index| Mutation::Put {
                key: key(index),
                value: value(index),
            })
            .collect(),
        ..Txn::default()
    };
    retry(async || client.txn(index as u64 + 1, txn.clone()).await).await
}

fn churn_mutation(round: usize, index: usize, keys: usize) -> Option<Mutation> {
    match (round, index % BATCH) {
        (0, _) => Some(Mutation::Put {
            key: key(index),
            value: value(index),
        }),
        (_, 0) => None,
        (_, slot) if slot >= 9 && !round.is_multiple_of(2) => {
            Some(Mutation::Delete { key: key(index) })
        }
        _ => Some(Mutation::Put {
            key: key(index),
            value: value(round * keys + index),
        }),
    }
}

async fn churn_batch(client: &Client, round: usize, index: usize, keys: usize) -> io::Result<()> {
    let txn = Txn {
        success: (index..index + BATCH)
            .filter_map(|i| churn_mutation(round, i, keys))
            .collect(),
        ..Txn::default()
    };
    let id = (round * keys + index + 1) as u64;
    let result = retry(async || client.txn(id, txn.clone()).await).await?;
    if !result.succeeded
        || result.changed != txn.success.len()
        || result.revision != (id - 1) / BATCH as u64 + 1
    {
        return Err(io::Error::other(format!("churn request {id}: {result:?}")));
    }
    Ok(())
}

async fn churn(mode: &str, address: SocketAddr, keys: usize, round: usize) -> io::Result<()> {
    let client = Client::connect_lazy(address).map_err(io::Error::other)?;
    let begin = Instant::now();
    let deleted = !round.is_multiple_of(2);
    let live = keys / BATCH * if deleted { 9 } else { BATCH };
    let head = ((round + 1) * keys / BATCH) as u64;
    if mode == "churn" {
        for index in (0..keys).step_by(BATCH) {
            churn_batch(&client, round, index, keys).await?;
        }
    } else {
        let first = retry(async || client.get(key(0)).await).await?;
        check(
            0,
            1,
            &first
                .entry
                .ok_or_else(|| io::Error::other("missing first key"))?,
        )?;
        println!("ready_seconds={:.3}", begin.elapsed().as_secs_f64());
        let mut expected = (0..keys).filter(|index| !deleted || index % BATCH < 9);
        let mut after = None;
        let mut checked = 0;
        loop {
            let page = retry(async || client.range(b"capacity/".to_vec(), after.clone(), 16).await)
                .await?;
            if page.revision != Some(head) {
                return Err(io::Error::other(format!(
                    "scan at revision {:?}, expected {head}",
                    page.revision
                )));
            }
            for entry in &page.entries {
                let index = expected
                    .next()
                    .ok_or_else(|| io::Error::other("unexpected extra key"))?;
                let generation = if index % BATCH == 0 { 0 } else { round };
                let revision = ((generation * keys + index) / BATCH + 1) as u64;
                if entry.key != key(index)
                    || entry.value != value(generation * keys + index)
                    || entry.mod_revision != revision
                {
                    return Err(io::Error::other(format!(
                        "value or revision mismatch at {index}"
                    )));
                }
                checked += 1;
            }
            match page.next {
                Some(cursor) if !page.entries.is_empty() && Some(&cursor) != after.as_ref() => {
                    after = Some(cursor)
                }
                Some(_) => return Err(io::Error::other("range cursor did not advance")),
                None => break,
            }
        }
        if checked != live || expected.next().is_some() {
            return Err(io::Error::other(format!(
                "verified {checked} of {live} keys"
            )));
        }
        for generation in 0..=round {
            for index in (0..keys).step_by(BATCH) {
                churn_batch(&client, generation, index, keys).await?;
            }
        }
        let last = retry(async || client.get(key(keys - 1)).await).await?;
        if last.revision != head || last.entry.is_none() != deleted {
            return Err(io::Error::other(
                "replaying a transaction modified the shard",
            ));
        }
        println!("verified_keys={checked} replayed_acknowledged={head}");
    }
    println!(
        "mode={mode} round={round} head={head} live_keys={live} value_bytes={} seconds={:.3}",
        live * VALUE_BYTES,
        begin.elapsed().as_secs_f64()
    );
    Ok(())
}

async fn run(
    mode: &str,
    address: SocketAddr,
    start: usize,
    end: usize,
    keys_per_tablet: usize,
) -> io::Result<()> {
    let client = Client::connect_lazy(address).map_err(io::Error::other)?;
    let revision = |index| ((index % keys_per_tablet) / BATCH + 1) as u64;
    let begin = Instant::now();
    match mode {
        "write" => {
            for index in (start..end).step_by(BATCH) {
                let result = write_batch(&client, index).await?;
                if !result.succeeded
                    || result.changed != BATCH
                    || result.revision != revision(index)
                {
                    return Err(io::Error::other(format!("write at {index}: {result:?}")));
                }
            }
        }
        "verify" => {
            let first = retry(async || client.get(key(start)).await).await?;
            let first = first
                .entry
                .ok_or_else(|| io::Error::other("missing first key"))?;
            check(start, revision(start), &first)?;
            println!("ready_seconds={:.3}", begin.elapsed().as_secs_f64());
            let mut after = None;
            let mut index = start;
            loop {
                let page =
                    retry(async || client.range(b"capacity/".to_vec(), after.clone(), 16).await)
                        .await?;
                for entry in &page.entries {
                    if index >= end {
                        return Err(io::Error::other("unexpected extra key"));
                    }
                    check(index, revision(index), entry)?;
                    index += 1;
                }
                after = match page.next {
                    Some(cursor) if !page.entries.is_empty() && Some(&cursor) != after.as_ref() => {
                        Some(cursor)
                    }
                    Some(_) => return Err(io::Error::other("range cursor did not advance")),
                    None => break,
                };
            }
            if index != end {
                return Err(io::Error::other(format!("verified {index} of {end} keys")));
            }
            for index in (start..end).step_by(keys_per_tablet) {
                let result = write_batch(&client, index).await?;
                if !result.succeeded
                    || result.changed != BATCH
                    || result.revision != revision(index)
                {
                    return Err(io::Error::other(format!("replay at {index}: {result:?}")));
                }
            }
        }
        _ => return Err(io::Error::other("expected write or verify")),
    }
    println!(
        "mode={mode} keys={} value_bytes={} seconds={:.3}",
        end - start,
        (end - start) * VALUE_BYTES,
        begin.elapsed().as_secs_f64()
    );
    Ok(())
}

fn check(index: usize, revision: u64, entry: &fusedb::kv::Entry) -> io::Result<()> {
    if entry.key != key(index) || entry.value != value(index) || entry.mod_revision != revision {
        return Err(io::Error::other(format!("entry mismatch at index {index}")));
    }
    Ok(())
}

fn inspect(root: &Path, tablet: u64) -> io::Result<()> {
    let mut member = Member::One;
    for _ in 0..3 {
        match local::call(root, member, &local::Request::RecoverSst { tablet })? {
            local::Response::SstRecovery {
                last_key,
                snapshot_key,
                checkpoint,
                ..
            } => {
                let cutoff = checkpoint.map(|c| c.through).or(snapshot_key);
                let retired_key = checkpoint
                    .map(|c| c.through)
                    .or(snapshot_key.map(|key| key - 1));
                let retired = if let Some(key) = retired_key {
                    match local::call(
                        root,
                        member,
                        &local::Request::Get {
                            key: fusedb::blobstorage::BlobKey { tablet, key },
                        },
                    )? {
                        local::Response::Data(data) => data.is_none(),
                        response => {
                            return Err(io::Error::other(format!("journal probe: {response:?}")));
                        }
                    }
                } else {
                    false
                };
                println!(
                    "head={} snapshot={} retired={retired} format={}",
                    last_key.unwrap_or(0),
                    cutoff.unwrap_or(0),
                    if checkpoint.is_some() {
                        "disk"
                    } else {
                        "legacy"
                    },
                );
                return Ok(());
            }
            local::Response::NotLeader {
                leader: Some(other),
            } if other != member => member = other,
            response => return Err(io::Error::other(format!("tablet recovery: {response:?}"))),
        }
    }
    Err(io::Error::other("no stable leader"))
}

fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [mode, root, tablet] = args.as_slice()
        && mode == "inspect"
    {
        return inspect(Path::new(root), tablet.parse().map_err(io::Error::other)?);
    }
    if let [mode, address, keys, round] = args.as_slice()
        && matches!(mode.as_str(), "churn" | "churn-verify")
    {
        let address = address.parse().map_err(io::Error::other)?;
        let keys: usize = keys.parse().map_err(io::Error::other)?;
        let round: usize = round.parse().map_err(io::Error::other)?;
        if keys == 0 || !keys.is_multiple_of(BATCH) || keys > 100_000_000 || round > 1000 {
            return Err(io::Error::other("invalid churn size or round"));
        }
        return tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(churn(mode, address, keys, round));
    }
    let [mode, address, start, end, keys_per_tablet] = args.as_slice() else {
        return Err(io::Error::other(
            "usage: kv_capacity MODE ENDPOINT START END KEYS_PER_TABLET",
        ));
    };
    let address = address.parse().map_err(io::Error::other)?;
    let parse = |text: &str| text.parse::<usize>().map_err(io::Error::other);
    let (start, end, keys_per_tablet) = (parse(start)?, parse(end)?, parse(keys_per_tablet)?);
    if start >= end
        || end > 100_000_000
        || keys_per_tablet == 0
        || ![start, end, keys_per_tablet]
            .iter()
            .all(|number| number.is_multiple_of(BATCH))
        || (mode == "verify" && start != 0)
    {
        return Err(io::Error::other("invalid key counts or alignment"));
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(run(mode, address, start, end, keys_per_tablet))
}

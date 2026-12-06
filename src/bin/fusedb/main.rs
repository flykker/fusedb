use std::io::Write;
use std::path::Path;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{env, io};

use fusedb::blobstorage::local::{self, Request, Response};
use fusedb::blobstorage::{BlobKey, Member};
use fusedb::kv::{grpc, local::Split};
use fusedb::node;

mod datashard;
mod kv;

const USAGE: &str = "usage: fusedb COMMAND ROOT ...\n\
    init ROOT [MEMBER]\n\
    migrate-kv-journal TARGET SOURCE_1 SOURCE_2 SOURCE_3\n\
    serve ROOT MEMBER [--pg ADDR:PORT] [--datashard-diagnostics] [--no-auto-gc] [--rpc-workers N]\n\
        [--snapshot-entries N] [--cache-mib N] [--compaction-mib-per-sec N]\n\
        [--no-replica-batch] [--no-read-batch] [--auto-split-mib N] [--cross-shard-writes]\n\
        [--kv ADDR:PORT FIRST_TABLET [--kv-split KEY TABLET]... [--kv-snapshot-entries N] [--kv-cache-blocks N] [--kv-quorum-journal [--kv-standby-tablet TABLET]...]]\n\
    datashard split ROOT REQUEST_ID TABLE KEY\n\
    kv COMMAND ROOT INSTANCE ...\n\
    status|metrics|raft-checkpoint ROOT MEMBER\n\
    head ROOT MEMBER TABLET\n\
    fence ROOT MEMBER TABLET EXPECTED_EPOCH REQUEST_ID\n\
    put ROOT MEMBER TABLET KEY EPOCH TEXT\n\
    get ROOT MEMBER TABLET KEY\n\
    repair ROOT MEMBER TARGET [AFTER_TABLET AFTER_KEY]\n\
    gc ROOT MEMBER TARGET [AFTER_PHYSICAL_ID]";

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [command, rest @ ..] if command == "kv" => return kv::run(rest),
        [command, rest @ ..] if command == "datashard" => return datashard::run(rest),
        [flag] if matches!(flag.as_str(), "--help" | "-h") => {
            println!("{USAGE}");
            return Ok(());
        }
        _ => (),
    }
    let [command, root, rest @ ..] = &args[..] else {
        return Err(input(USAGE));
    };
    let root = Path::new(root);
    if command == "init" {
        return match rest {
            [] => local::init(root),
            [id] => local::init_member(root, parse_member(id)?),
            _ => Err(input(USAGE)),
        };
    }
    if command == "migrate-kv-journal" {
        let [one, two, three] = rest else {
            return Err(input(USAGE));
        };
        return local::migrate_kv_journal(root, [Path::new(one), Path::new(two), Path::new(three)]);
    }
    let [id, args @ ..] = rest else {
        return Err(input(USAGE));
    };
    let member = parse_member(id)?;
    let request = match (command.as_str(), args) {
        ("serve", mut options) => {
            let mut config = node::Options::default();
            let mut kv_splits = Vec::new();
            let mut kv_snapshot_entries = None;
            let mut kv_cache_blocks = None;
            let mut kv_quorum_journal = false;
            let mut kv_standby_tablets = Vec::new();
            while !options.is_empty() {
                options = match options {
                    [flag, rest @ ..] if flag == "--no-auto-gc" => {
                        config.automatic_gc = false;
                        rest
                    }
                    [flag, count, rest @ ..] if flag == "--rpc-workers" => {
                        config.rpc_workers = count.parse().map_err(|_| input(USAGE))?;
                        rest
                    }
                    [flag, rest @ ..] if flag == "--no-replica-batch" => {
                        config.replica_batch = false;
                        rest
                    }
                    [flag, addr, rest @ ..] if flag == "--pg" => {
                        config.postgres = Some(addr.parse().map_err(|_| input(USAGE))?);
                        rest
                    }
                    [flag, addr, tablet, rest @ ..] if flag == "--kv" && config.kv.is_none() => {
                        config.kv = Some(grpc::Options::new(
                            addr.parse().map_err(|_| input(USAGE))?,
                            number(tablet)?,
                        ));
                        rest
                    }
                    [flag, key, tablet, rest @ ..] if flag == "--kv-split" => {
                        kv_splits.push(Split {
                            start: key.as_bytes().to_vec(),
                            tablet: number(tablet)?,
                        });
                        rest
                    }
                    [flag, count, rest @ ..] if flag == "--kv-snapshot-entries" => {
                        kv_snapshot_entries = Some(number(count)?);
                        rest
                    }
                    [flag, count, rest @ ..] if flag == "--kv-cache-blocks" => {
                        kv_cache_blocks = Some(count.parse().map_err(|_| input(USAGE))?);
                        rest
                    }
                    [flag, rest @ ..] if flag == "--kv-quorum-journal" => {
                        kv_quorum_journal = true;
                        rest
                    }
                    [flag, tablet, rest @ ..] if flag == "--kv-standby-tablet" => {
                        kv_standby_tablets.push(number(tablet)?);
                        rest
                    }
                    [flag, rest @ ..] if flag == "--datashard-diagnostics" => {
                        config.datashard_diagnostics = true;
                        rest
                    }
                    [flag, count, rest @ ..] if flag == "--snapshot-entries" => {
                        config.datashard.snapshot_entries = number(count)?;
                        rest
                    }
                    [flag, count, rest @ ..] if flag == "--cache-mib" => {
                        config.datashard.cache_bytes =
                            usize::try_from(mib(count)?).map_err(|_| input(USAGE))?;
                        rest
                    }
                    [flag, count, rest @ ..] if flag == "--compaction-mib-per-sec" => {
                        config.datashard.compaction_bytes_per_sec = mib(count)?;
                        rest
                    }
                    [flag, rest @ ..] if flag == "--no-read-batch" => {
                        config.datashard.batch_read_index = false;
                        rest
                    }
                    [flag, count, rest @ ..] if flag == "--auto-split-mib" => {
                        config.datashard.auto_split_bytes = mib(count)?;
                        rest
                    }
                    [flag, rest @ ..] if flag == "--cross-shard-writes" => {
                        config.datashard.cross_shard_writes = true;
                        rest
                    }
                    _ => return Err(input(USAGE)),
                };
            }
            if let Some(kv) = &mut config.kv {
                kv.splits = kv_splits;
                if let Some(entries) = kv_snapshot_entries {
                    kv.snapshot_entries = entries;
                }
                if let Some(blocks) = kv_cache_blocks {
                    kv.cache_blocks = blocks;
                }
                kv.quorum_journal = kv_quorum_journal;
                kv.standby_tablets = kv_standby_tablets;
                if kv_quorum_journal && kv_snapshot_entries.is_none() {
                    kv.snapshot_entries = 0;
                }
            } else if !kv_splits.is_empty()
                || kv_snapshot_entries.is_some()
                || kv_cache_blocks.is_some()
                || kv_quorum_journal
                || !kv_standby_tablets.is_empty()
            {
                return Err(input(USAGE));
            }
            install_shutdown_handlers()?;
            return node::serve_until(root, member, config, &SHUTDOWN);
        }
        ("status", []) => Request::Status,
        ("metrics", []) => Request::Metrics,
        ("raft-checkpoint", []) => Request::CheckpointRaft,
        ("head", [tablet]) => Request::TabletHead {
            tablet: number(tablet)?,
        },
        ("fence", [tablet, epoch, request]) => Request::Fence {
            tablet: number(tablet)?,
            expected_epoch: number(epoch)?,
            request_id: number(request)?,
        },
        ("put", [tablet, key, epoch, text]) => Request::Put {
            key: blob_key(tablet, key)?,
            epoch: number(epoch)?,
            bytes: text.as_bytes().to_vec(),
        },
        ("get", [tablet, key]) => Request::Get {
            key: blob_key(tablet, key)?,
        },
        ("repair", [target]) => Request::Repair {
            target: parse_member(target)?,
            after: None,
        },
        ("repair", [target, tablet, key]) => Request::Repair {
            target: parse_member(target)?,
            after: Some(blob_key(tablet, key)?),
        },
        ("gc", [target, rest @ ..]) if rest.len() <= 1 => Request::CollectGarbage {
            target: parse_member(target)?,
            after: rest.first().map(|id| number(id)).transpose()?,
        },
        _ => return Err(input(USAGE)),
    };
    let response = local::call(root, member, &request)?;
    match response {
        Response::Data(Some(bytes)) => return io::stdout().lock().write_all(&bytes),
        Response::Data(None) => {
            return Err(io::Error::new(io::ErrorKind::NotFound, "blob not found"));
        }
        Response::NotLeader { leader } => {
            return Err(io::Error::other(format!(
                "not leader; known leader: {leader:?}"
            )));
        }
        Response::Rejected(_)
        | Response::Unavailable
        | Response::OutcomeUnknown
        | Response::RaftSnapshotTooLarge
        | Response::InvalidInput => {
            return Err(io::Error::other(format!("{response:?}")));
        }
        _ => println!("{response:?}"),
    }
    Ok(())
}

static SHUTDOWN: AtomicBool = AtomicBool::new(false);

extern "C" fn request_shutdown(_: libc::c_int) {
    SHUTDOWN.store(true, Ordering::Relaxed);
}

fn install_shutdown_handlers() -> io::Result<()> {
    // SAFETY: the handler touches only a lock-free atomic flag. The sigaction
    // is initialized below before it is passed to libc.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = request_shutdown as *const () as libc::sighandler_t;
        action.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&mut action.sa_mask);
        for signal in [libc::SIGINT, libc::SIGTERM] {
            if libc::sigaction(signal, &action, std::ptr::null_mut()) != 0 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    Ok(())
}

fn blob_key(tablet: &str, key: &str) -> io::Result<BlobKey> {
    Ok(BlobKey {
        tablet: number(tablet)?,
        key: number(key)?,
    })
}

fn number(value: &str) -> io::Result<u64> {
    value
        .parse()
        .map_err(|_| input(format!("expected an unsigned integer: {value}")))
}

fn mib(value: &str) -> io::Result<u64> {
    number(value)?
        .checked_mul(1024 * 1024)
        .ok_or_else(|| input("size overflow"))
}

fn parse_member(value: &str) -> io::Result<Member> {
    Member::from_id(number(value)?).ok_or_else(|| input("member must be between 1 and 4"))
}

fn input(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

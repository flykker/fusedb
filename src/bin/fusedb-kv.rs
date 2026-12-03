use std::path::Path;
use std::process::ExitCode;
use std::{env, io};

use fusedb::kv::{Compare, MAX_RANGE, Mutation, Reply, Request, Txn, local};

const USAGE: &str = "usage: fusedb-kv COMMAND ROOT INSTANCE ...\n\
    serve ROOT INSTANCE TABLET [SNAPSHOT_ENTRIES]\n\
    serve-shard ROOT TABLET [SNAPSHOT_ENTRIES]\n\
    serve-router ROOT INSTANCE FIRST_TABLET [SPLIT_KEY TABLET]...\n\
    get ROOT INSTANCE KEY\n\
    range ROOT INSTANCE PREFIX [LIMIT [AFTER]]\n\
    put ROOT INSTANCE REQUEST_ID KEY VALUE\n\
    delete ROOT INSTANCE REQUEST_ID KEY\n\
    snapshot ROOT INSTANCE [ROUTING_KEY]\n\
    compact ROOT INSTANCE [ROUTING_KEY]\n\
    txn ROOT INSTANCE REQUEST_ID [cmp KEY MOD_REVISION]... [put KEY VALUE | del KEY]...\n\
        [else [put KEY VALUE | del KEY]...]";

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
    let [command, root, instance, args @ ..] = &args[..] else {
        return Err(input(USAGE));
    };
    let root = Path::new(root);
    let request = match (command.as_str(), args) {
        ("serve", [tablet]) => return local::serve(root, instance, number(tablet)?),
        ("serve", [tablet, entries]) => {
            return local::serve_with_snapshot_interval(
                root,
                instance,
                number(tablet)?,
                number(entries)?,
            );
        }
        ("serve-shard", []) => {
            return local::serve_shard(root, number(instance)?, local::DEFAULT_SNAPSHOT_ENTRIES);
        }
        ("serve-shard", [entries]) => {
            return local::serve_shard(root, number(instance)?, number(entries)?);
        }
        ("serve-router", [first_tablet, splits @ ..]) => {
            let (pairs, remainder) = splits.as_chunks::<2>();
            if !remainder.is_empty() {
                return Err(input(USAGE));
            }
            let splits = pairs
                .iter()
                .map(|[key, tablet]| {
                    Ok(local::Split {
                        start: bytes(key),
                        tablet: number(tablet)?,
                    })
                })
                .collect::<io::Result<Vec<_>>>()?;
            return local::serve_router(root, instance, number(first_tablet)?, splits);
        }
        ("snapshot", []) => Request::Snapshot,
        ("snapshot", [key]) => Request::SnapshotShard { key: bytes(key) },
        ("compact", []) => Request::Compact,
        ("compact", [key]) => Request::CompactShard { key: bytes(key) },
        ("get", [key]) => Request::Get { key: bytes(key) },
        ("range", [prefix, rest @ ..]) if rest.len() <= 2 => Request::Range {
            prefix: bytes(prefix),
            limit: rest
                .first()
                .map(|limit| number(limit))
                .transpose()?
                .unwrap_or(MAX_RANGE),
            after: rest.get(1).map(|key| bytes(key)),
        },
        ("put", [id, key, value]) => Request::Put {
            request_id: number(id)?,
            key: bytes(key),
            value: bytes(value),
        },
        ("delete", [id, key]) => Request::Delete {
            request_id: number(id)?,
            key: bytes(key),
        },
        ("txn", [id, ops @ ..]) => Request::Txn {
            request_id: number(id)?,
            txn: transaction(ops)?,
        },
        _ => return Err(input(USAGE)),
    };
    match local::call(root, instance, &request)? {
        Ok(Reply::Get { revision, entry }) => {
            println!("revision={revision}");
            if let Some(entry) = entry {
                print_entry(&entry);
            } else {
                println!("not found");
            }
        }
        Ok(Reply::Range {
            revision,
            entries,
            next,
        }) => {
            println!("revision={revision}");
            print_range(&entries, next.as_deref());
        }
        Ok(Reply::ShardedRange { entries, next }) => print_range(&entries, next.as_deref()),
        Ok(Reply::Txn(result)) => println!("{result:?}"),
        Ok(Reply::Snapshot { key, revision }) => println!("snapshot={key} revision={revision}"),
        Ok(Reply::Compacted { before }) => println!("compacted_before={before}"),
        Err(err) => return Err(io::Error::other(format!("{err:?}"))),
    }
    Ok(())
}

fn transaction(mut args: &[String]) -> io::Result<Txn> {
    let mut txn = Txn::default();
    while let [op, key, revision, rest @ ..] = args {
        if op != "cmp" {
            break;
        }
        txn.compares.push(Compare {
            key: bytes(key),
            mod_revision: number(revision)?,
        });
        args = rest;
    }
    let mut branch = &mut txn.success;
    let mut in_failure = false;
    while let [op, rest @ ..] = args {
        match (op.as_str(), rest) {
            ("put", [key, value, tail @ ..]) => {
                branch.push(Mutation::Put {
                    key: bytes(key),
                    value: bytes(value),
                });
                args = tail;
            }
            ("del", [key, tail @ ..]) => {
                branch.push(Mutation::Delete { key: bytes(key) });
                args = tail;
            }
            ("else", _) if !in_failure => {
                branch = &mut txn.failure;
                in_failure = true;
                args = rest;
            }
            _ => return Err(input(USAGE)),
        }
    }
    Ok(txn)
}

fn print_range(entries: &[fusedb::kv::Entry], next: Option<&[u8]>) {
    for entry in entries {
        print_entry(entry);
    }
    if let Some(next) = next {
        println!("next={:?}", String::from_utf8_lossy(next));
    }
}

fn print_entry(entry: &fusedb::kv::Entry) {
    println!(
        "{:?} = {:?} (mod_revision={})",
        String::from_utf8_lossy(&entry.key),
        String::from_utf8_lossy(&entry.value),
        entry.mod_revision
    );
}

fn bytes(value: &str) -> Vec<u8> {
    value.as_bytes().to_vec()
}

fn number<T: std::str::FromStr>(value: &str) -> io::Result<T> {
    value
        .parse()
        .map_err(|_| input(format!("expected an unsigned integer: {value}")))
}

fn input(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

use std::io::Write;
use std::path::Path;
use std::process::ExitCode;
use std::{env, io};

use fusedb::blobstorage::local::{self, Request, Response};
use fusedb::blobstorage::{BlobKey, Member};

const USAGE: &str = "usage: fusedb-local <init|serve|status|raft-checkpoint|head|fence|put|get|repair|gc> ROOT ...\n\
    init ROOT\n\
    serve ROOT MEMBER [--no-auto-gc] [--rpc-workers N]\n\
    status|raft-checkpoint ROOT MEMBER\n\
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
    let [command, root, rest @ ..] = &args[..] else {
        return Err(input(USAGE));
    };
    let root = Path::new(root);
    if command == "init" && rest.is_empty() {
        return local::init(root);
    }
    let [id, args @ ..] = rest else {
        return Err(input(USAGE));
    };
    let member = parse_member(id)?;
    let request = match (command.as_str(), args) {
        ("serve", mut options) => {
            let mut automatic_gc = true;
            let mut workers = local::DEFAULT_RPC_WORKERS;
            while !options.is_empty() {
                options = match options {
                    [flag, rest @ ..] if flag == "--no-auto-gc" => {
                        automatic_gc = false;
                        rest
                    }
                    [flag, count, rest @ ..] if flag == "--rpc-workers" => {
                        workers = count.parse().map_err(|_| input(USAGE))?;
                        rest
                    }
                    _ => return Err(input(USAGE)),
                };
            }
            return local::serve_with_workers(root, member, automatic_gc, workers);
        }
        ("status", []) => Request::Status,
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

fn parse_member(value: &str) -> io::Result<Member> {
    Member::from_id(number(value)?).ok_or_else(|| input("member must be 1, 2, or 3"))
}

fn input(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

use std::{env, io};

use fusedb::datashard::{self, ServeOptions};

fn main() -> std::process::ExitCode {
    if let Err(error) = run() {
        eprintln!("{error}");
        return std::process::ExitCode::FAILURE;
    }
    std::process::ExitCode::SUCCESS
}

fn run() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: fusedb-datashard serve ROOT [SNAPSHOT_ENTRIES [CACHE_MIB [COMPACTION_MIB_PER_SEC]]] | pg ROOT [PORT] | split ROOT REQUEST_ID TABLE KEY",
        )
    };
    match args.as_slice() {
        [command, root, options @ ..] if command == "serve" && options.len() <= 3 => {
            let mut config = ServeOptions::default();
            if let Some(entries) = options.first() {
                config.snapshot_entries = entries.parse().map_err(|_| invalid())?;
            }
            if let Some(cache) = options.get(1) {
                config.cache_bytes = cache
                    .parse::<usize>()
                    .ok()
                    .and_then(|mib| mib.checked_mul(1024 * 1024))
                    .ok_or_else(invalid)?;
            }
            if let Some(rate) = options.get(2) {
                config.compaction_bytes_per_sec = rate
                    .parse::<u64>()
                    .ok()
                    .and_then(|mib| mib.checked_mul(1024 * 1024))
                    .ok_or_else(invalid)?;
            }
            datashard::serve_with_options(root, config)
        }
        [command, root] if command == "pg" => datashard::pg::serve(root, 5432),
        [command, root, port] if command == "pg" => {
            datashard::pg::serve(root, port.parse().map_err(|_| invalid())?)
        }
        [command, root, id, table, key] if command == "split" => {
            let request = datashard::Request::Split {
                request_id: id.parse().map_err(|_| invalid())?,
                table: table.clone(),
                key: key.parse().map_err(|_| invalid())?,
            };
            match datashard::call(root, &request)? {
                Ok(datashard::Reply::SplitPending { source }) => {
                    println!("split {id} pending on tablet {source}");
                }
                Ok(datashard::Reply::Table(table)) => {
                    println!(
                        "split {id} complete, partition version {}",
                        table.partition_version
                    );
                    for partition in table.partitions {
                        println!("{}\t{}", partition.start, partition.tablet);
                    }
                }
                Ok(reply) => {
                    return Err(io::Error::other(format!(
                        "unexpected split reply: {reply:?}"
                    )));
                }
                Err(error) => return Err(io::Error::other(format!("split {id}: {error:?}"))),
            }
            Ok(())
        }
        _ => Err(invalid()),
    }
}

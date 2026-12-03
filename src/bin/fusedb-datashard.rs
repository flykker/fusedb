use std::{env, io};

use fusedb::{datashard, kv};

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
            "usage: fusedb-datashard serve ROOT [SNAPSHOT_ENTRIES] | pg ROOT [PORT]",
        )
    };
    match args.as_slice() {
        [command, root] if command == "serve" => {
            datashard::serve(root, kv::local::DEFAULT_SNAPSHOT_ENTRIES)
        }
        [command, root, entries] if command == "serve" => {
            datashard::serve(root, entries.parse().map_err(|_| invalid())?)
        }
        [command, root] if command == "pg" => datashard::pg::serve(root, 5432),
        [command, root, port] if command == "pg" => {
            datashard::pg::serve(root, port.parse().map_err(|_| invalid())?)
        }
        _ => Err(invalid()),
    }
}

use std::io;

use fusedb::datashard;

pub(super) fn run(args: &[String]) -> io::Result<()> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: fusedb datashard split ROOT REQUEST_ID TABLE KEY",
        )
    };
    match args {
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

//! Compose BlobStorage and its optional SQL and KV services in one process.

use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use crate::blobstorage::{Member, local};
use crate::datashard::{self, ServeOptions};
use crate::kv::grpc;

pub struct Options {
    pub automatic_gc: bool,
    pub rpc_workers: usize,
    pub replica_batch: bool,
    pub postgres: Option<SocketAddr>,
    pub datashard: ServeOptions,
    pub datashard_diagnostics: bool,
    pub kv: Option<grpc::Options>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            automatic_gc: true,
            rpc_workers: local::DEFAULT_RPC_WORKERS,
            replica_batch: true,
            postgres: None,
            datashard: ServeOptions::default(),
            datashard_diagnostics: false,
            kv: None,
        }
    }
}

pub fn serve(root: impl AsRef<Path>, member: Member, options: Options) -> io::Result<()> {
    serve_until(root, member, options, &AtomicBool::new(false))
}

/// Run the node until `shutdown` is set or a service reports a fatal error.
pub fn serve_until(
    root: impl AsRef<Path>,
    member: Member,
    options: Options,
    shutdown: &AtomicBool,
) -> io::Result<()> {
    let root = local::private_root(root.as_ref())?;
    if member == Member::Four
        && (options.postgres.is_some()
            || options.datashard_diagnostics
            || options.kv.as_ref().is_some_and(|kv| !kv.quorum_journal))
    {
        return Err(crate::invalid_input(
            "member 4 serves direct KV journals only",
        ));
    }
    let pg = options.postgres.map(datashard::pg::bind).transpose()?;
    let kv = options.kv.map(grpc::Bound::bind).transpose()?;
    let sql = pg.is_some() || options.datashard_diagnostics;
    let companion = (sql || kv.is_some()).then(|| {
        let root = &root;
        move |storage: local::Client, shutdown: &AtomicBool| {
            thread::scope(|scope| {
                let kv = kv.map(|kv| {
                    let storage = storage.clone();
                    scope.spawn(move || run_service(shutdown, || kv.serve(storage, shutdown)))
                });
                let sql = if sql {
                    run_service(shutdown, || {
                        datashard::serve_on(
                            root,
                            storage,
                            options.datashard,
                            pg,
                            options.datashard_diagnostics,
                            shutdown,
                        )
                    })
                } else {
                    Ok(())
                };
                let kv = kv.map_or(Ok(()), |worker| worker.join().unwrap());
                sql.and(kv)
            })
        }
    });
    local::serve_with_local(
        &root,
        member,
        local::ServeOptions {
            automatic_gc: options.automatic_gc,
            workers: options.rpc_workers,
            replica_batch: options.replica_batch,
        },
        shutdown,
        companion,
    )
}

fn run_service(shutdown: &AtomicBool, serve: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    // Signal the other frontend even if the service unwinds.
    struct Stop<'a>(&'a AtomicBool);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let _stop = Stop(shutdown);
    serve()
}

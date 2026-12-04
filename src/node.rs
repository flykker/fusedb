//! Compose a BlobStorage member and its optional SQL service in one process.

use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use crate::blobstorage::{Member, local};
use crate::datashard::{self, ServeOptions};

pub struct Options {
    pub automatic_gc: bool,
    pub rpc_workers: usize,
    pub postgres: Option<SocketAddr>,
    pub datashard: ServeOptions,
    pub datashard_diagnostics: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            automatic_gc: true,
            rpc_workers: local::DEFAULT_RPC_WORKERS,
            postgres: None,
            datashard: ServeOptions::default(),
            datashard_diagnostics: false,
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
    let pg = options.postgres.map(datashard::pg::bind).transpose()?;
    let companion = (pg.is_some() || options.datashard_diagnostics).then(|| {
        let root = &root;
        move |storage, shutdown: &AtomicBool| {
            datashard::serve_on(
                root,
                storage,
                options.datashard,
                pg,
                options.datashard_diagnostics,
                shutdown,
            )
        }
    });
    local::serve_with_local(
        &root,
        member,
        options.automatic_gc,
        options.rpc_workers,
        shutdown,
        companion,
    )
}

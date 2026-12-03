use std::collections::BTreeSet;
use std::io;
use std::os::unix::net::UnixStream;
use std::path::Path;

use super::{ResponseBody, TIMEOUT, bind_locked, shard_socket, socket, storage};
use crate::kv::{Error, Mutation, Reply, Request, Txn, prefix_end, valid_key, validate_range};

/// Inclusive lower bound of the next shard, in bytewise key order.
pub struct Split {
    pub start: Vec<u8>,
    pub tablet: u64,
}

/// Serve a logical KV namespace with a static map of ranges to tablet IDs.
/// `first_tablet` serves keys below the first split (or all keys if there are no splits).
pub fn serve_router(
    root: impl AsRef<Path>,
    instance: &str,
    first_tablet: u64,
    splits: Vec<Split>,
) -> io::Result<()> {
    let root = storage::private_root(root.as_ref())?;
    let router = Router::new(&root, first_tablet, splits)?;
    let (_lock, listener) = bind_locked(&socket(&root, instance)?)?;
    listener.set_nonblocking(false)?;
    for connection in listener.incoming() {
        let mut stream = match connection {
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        let _ = storage::set_timeouts(&stream, TIMEOUT).and_then(|()| {
            let request = storage::receive(&mut stream)?;
            storage::send(&mut stream, &router.handle(request))
        });
    }
    Ok(())
}

struct Router<'a> {
    root: &'a Path,
    first_tablet: u64,
    splits: Vec<Split>,
}

impl<'a> Router<'a> {
    fn new(root: &'a Path, first_tablet: u64, splits: Vec<Split>) -> io::Result<Self> {
        let mut tablets = BTreeSet::from([first_tablet]);
        let mut previous = &[][..];
        for split in &splits {
            if !valid_key(&split.start) || split.start.as_slice() <= previous {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "KV split keys must be nonempty, valid and strictly increasing",
                ));
            }
            if !tablets.insert(split.tablet) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "a KV tablet must serve only one range in the map",
                ));
            }
            previous = &split.start;
        }
        Ok(Self {
            root,
            first_tablet,
            splits,
        })
    }

    fn index(&self, key: &[u8]) -> usize {
        self.splits
            .partition_point(|split| split.start.as_slice() <= key)
    }

    fn tablet(&self, index: usize) -> u64 {
        if index == 0 {
            self.first_tablet
        } else {
            self.splits[index - 1].tablet
        }
    }

    fn txn_index(&self, txn: &Txn) -> Result<usize, Error> {
        txn.validate()?;
        let mut indexes = txn
            .compares
            .iter()
            .map(|compare| compare.key.as_slice())
            .chain(txn.success.iter().chain(&txn.failure).map(Mutation::key))
            .map(|key| self.index(key));
        let index = indexes.next().unwrap_or(0);
        if indexes.any(|other| other != index) {
            return Err(Error::CrossShardTransaction);
        }
        Ok(index)
    }

    fn handle(&self, request: Request) -> ResponseBody {
        let index = match &request {
            Request::Get { key }
            | Request::Put { key, .. }
            | Request::Delete { key, .. }
            | Request::SnapshotShard { key }
            | Request::CompactShard { key } => {
                if !valid_key(key) {
                    return Err(Error::InvalidInput);
                }
                self.index(key)
            }
            Request::Txn { txn, .. } => self.txn_index(txn)?,
            Request::Range {
                prefix,
                after,
                limit,
            } => {
                return self.range(prefix, after.as_deref(), *limit);
            }
            Request::Snapshot | Request::Compact | Request::Scan { .. } => {
                return Err(Error::InvalidInput);
            }
        };
        let request = match request {
            Request::SnapshotShard { .. } => Request::Snapshot,
            Request::CompactShard { .. } => Request::Compact,
            request => request,
        };
        self.forward(index, &request)
    }

    fn forward(&self, index: usize, request: &Request) -> ResponseBody {
        let path = shard_socket(self.root, self.tablet(index));
        let mut stream = UnixStream::connect(path).map_err(|_| Error::Unavailable)?;
        storage::set_timeouts(&stream, TIMEOUT).map_err(|_| Error::Unavailable)?;
        let lost = match request {
            Request::Put { .. }
            | Request::Delete { .. }
            | Request::Txn { .. }
            | Request::Snapshot
            | Request::Compact => Error::OutcomeUnknown,
            _ => Error::Unavailable,
        };
        storage::send(&mut stream, request).map_err(|_| lost)?;
        storage::receive(&mut stream).map_err(|_| lost)?
    }

    fn range(&self, prefix: &[u8], after: Option<&[u8]>, limit: usize) -> ResponseBody {
        validate_range(prefix, after, limit)?;
        let end = prefix_end(prefix);
        let mut start = after.unwrap_or(prefix);
        let mut exclusive = after.is_some();
        let mut entries = Vec::new();
        let mut more = false;
        for index in self.index(start)..=self.splits.len() {
            let next_start = self.splits.get(index).map(|split| split.start.as_slice());
            let stop = match (end.as_deref(), next_start) {
                (Some(end), Some(split)) => Some(end.min(split)),
                (None, stop) | (stop, None) => stop,
            };
            let remaining = limit - entries.len();
            let Reply::Range {
                entries: batch,
                next,
                ..
            } = self.forward(
                index,
                &Request::Scan {
                    start: start.to_vec(),
                    exclusive,
                    end: stop.map(<[u8]>::to_vec),
                    limit: remaining.max(1),
                },
            )?
            else {
                return Err(Error::Unavailable);
            };
            // If the page is full, look for one more key to confirm a cursor.
            if remaining == 0 && !batch.is_empty() {
                more = true;
                break;
            }
            entries.extend(batch);
            if next.is_some() {
                more = true;
                break;
            }
            match next_start {
                Some(next) if end.as_deref().is_none_or(|end| next < end) => start = next,
                _ => break,
            }
            exclusive = false;
        }
        let next = if more {
            entries.last().map(|entry| entry.key.clone())
        } else {
            None
        };
        Ok(Reply::ShardedRange { entries, next })
    }
}

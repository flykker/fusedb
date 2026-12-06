use std::collections::BTreeMap;

use super::*;
use crate::datashard::StorageStats;

// Keep some RPC workers available even when one shard's queue is full.
const SHARD_QUEUE: usize = 3;

pub(super) type Response = mpsc::Receiver<Result<Reply, Error>>;
type OwnerQueue = (Target, mpsc::SyncSender<Command>);
pub(super) type Prepared = (
    kv::local::PreparedResult,
    crate::datashard::Maintenance,
    u64,
);

pub(super) enum Operation {
    Get {
        key: u64,
        profiled: bool,
    },
    Transact {
        request_id: u64,
        txn: kv::Txn,
        profiled: bool,
        retry_only: bool,
    },
    Raw(kv::Request),
    Stats,
    Prepare {
        attempt: u64,
        request_id: u64,
        txn: kv::Txn,
        reply: mpsc::SyncSender<Prepared>,
    },
    Finish {
        attempt: u64,
        request_id: u64,
        decision: Option<kv::local::PreparedResult>,
    },
    FindSplit {
        bytes: u64,
        reply: mpsc::SyncSender<Option<u64>>,
    },
    Copy {
        left: Target,
        right: Target,
    },
}

struct Command {
    operation: Operation,
    enqueued: Instant,
    timing: RoutingTiming,
    reply: mpsc::SyncSender<Result<Reply, Error>>,
}

pub(super) struct Shards {
    storage: rpc::Client,
    owners: Mutex<BTreeMap<u64, OwnerQueue>>,
    cache: Arc<Mutex<BlockCache>>,
    background: Arc<Mutex<()>>,
    options: ServeOptions,
}

impl Shards {
    pub(super) fn new(storage: rpc::Client, options: ServeOptions) -> Self {
        Self {
            storage,
            owners: Mutex::new(BTreeMap::new()),
            cache: Arc::new(Mutex::new(BlockCache::new(options.cache_bytes))),
            background: Arc::new(Mutex::new(())),
            options,
        }
    }

    pub(super) fn submit(
        &self,
        target: &Target,
        operation: Operation,
        timing: RoutingTiming,
    ) -> Result<Response, Error> {
        let mut owners = self.owners.lock().map_err(|_| UNAVAILABLE)?;
        let sender = match owners.entry(target.id) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let (sender, receiver) = mpsc::sync_channel(SHARD_QUEUE);
                let owner = Owner {
                    storage: self.storage.clone(),
                    target: target.clone(),
                    cache: Arc::clone(&self.cache),
                    background: Arc::clone(&self.background),
                    options: self.options,
                };
                thread::Builder::new()
                    .name(format!("datashard-{}", target.id))
                    .spawn(move || owner.run(receiver))
                    .map_err(|_| UNAVAILABLE)?;
                entry.insert((target.clone(), sender))
            }
        };
        let (reply, response) = mpsc::sync_channel(1);
        let command = Command {
            operation,
            enqueued: Instant::now(),
            timing,
            reply,
        };
        match sender.1.try_send(command) {
            Ok(()) => Ok(response),
            Err(mpsc::TrySendError::Full(_)) => Err(OVERLOADED),
            Err(mpsc::TrySendError::Disconnected(_)) => {
                owners.remove(&target.id);
                Err(UNAVAILABLE)
            }
        }
    }

    pub(super) fn probe(&self, after: u64, bytes: u64) -> Result<Option<SplitProbe>, Error> {
        use std::ops::Bound::{Excluded, Unbounded};
        let owners = self.owners.lock().map_err(|_| UNAVAILABLE)?;
        let Some((&id, (target, sender))) = owners
            .range((Excluded(after), Unbounded))
            .chain(owners.iter())
            .find(|(_, (target, _))| {
                !target.name.is_empty() && target.table.partitions.len() < MAX_PAGE
            })
        else {
            return Ok(None);
        };
        let (reply, result) = mpsc::sync_channel(1);
        let (done, status) = mpsc::sync_channel(1);
        let accepted = sender
            .try_send(Command {
                operation: Operation::FindSplit { bytes, reply },
                enqueued: Instant::now(),
                timing: RoutingTiming::default(),
                reply: done,
            })
            .is_ok();
        Ok(Some(SplitProbe {
            id,
            table: target.name.clone(),
            response: accepted.then_some((result, status)),
        }))
    }

    pub(super) fn retire(&self, id: u64) {
        if let Ok(mut owners) = self.owners.lock() {
            owners.remove(&id);
        }
    }
}

pub(super) struct SplitProbe {
    pub(super) id: u64,
    pub(super) table: String,
    response: Option<(mpsc::Receiver<Option<u64>>, Response)>,
}

impl SplitProbe {
    pub(super) fn try_key(&self) -> Option<Result<Option<u64>, Error>> {
        let Some((result, status)) = &self.response else {
            return Some(Ok(None));
        };
        match status.try_recv() {
            Ok(Ok(_)) => Some(result.try_recv().map_err(|_| UNAVAILABLE)),
            Ok(Err(error)) => Some(Err(error)),
            Err(mpsc::TryRecvError::Empty) => None,
            Err(mpsc::TryRecvError::Disconnected) => Some(Ok(None)),
        }
    }
}

struct Owner {
    storage: rpc::Client,
    target: Target,
    cache: Arc<Mutex<BlockCache>>,
    background: Arc<Mutex<()>>,
    options: ServeOptions,
}

impl Owner {
    fn open(&self, target: &Target) -> Result<SstTablet, Error> {
        let mut tablet = SstTablet::open(
            self.storage.clone(),
            target.id,
            Arc::clone(&self.cache),
            SstOptions {
                automatic: self.options.snapshot_entries != 0,
                io_bytes_per_sec: self.options.compaction_bytes_per_sec,
            },
        )?;
        let (revision, stored) = tablet.open_schema(SHARD_SCHEMA)?;
        match stored {
            Some(stored) if target.matches(decode(&stored.value)?) => (),
            None if revision == 0 => {
                let txn = kv::Txn {
                    compares: vec![compare(SHARD_SCHEMA.to_vec(), 0)],
                    success: vec![store(SHARD_SCHEMA.to_vec(), encode(&target.schema())?)],
                    failure: vec![],
                };
                if !write(tablet.handle(kv::Request::Txn { request_id: 0, txn }))?.succeeded {
                    return Err(Error::CorruptMetadata);
                }
            }
            _ => return Err(Error::CorruptMetadata),
        }
        Ok(tablet)
    }

    fn run(&self, receiver: mpsc::Receiver<Command>) {
        let mut tablet = None;
        let mut next_maintenance = Instant::now();
        let mut permit = None;
        let entries = self.options.snapshot_entries;
        loop {
            let due = tablet
                .as_ref()
                .is_some_and(|shard: &SstTablet| shard.busy() || shard.due(entries));
            let command = if due {
                receiver.recv_timeout(next_maintenance.saturating_duration_since(Instant::now()))
            } else {
                receiver
                    .recv()
                    .map_err(|_| mpsc::RecvTimeoutError::Disconnected)
            };
            match command {
                Ok(command) => {
                    let timing = RoutingTiming {
                        shard_queue_micros: micros(command.enqueued.elapsed()),
                        ..command.timing
                    };
                    let shard = match &mut tablet {
                        Some(shard) => shard,
                        slot => match self.open(&self.target) {
                            Ok(shard) => slot.insert(shard),
                            Err(error) => {
                                let _ = command.reply.send(Err(error));
                                continue;
                            }
                        },
                    };
                    let is_split = matches!(command.operation, Operation::Copy { .. });
                    let result = self.handle(shard, command.operation, timing);
                    let copied = is_split && result.is_ok();
                    let _ = command.reply.send(result);
                    if copied {
                        break;
                    }
                    if is_split {
                        continue;
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => (),
            }
            if let Some(shard) = &mut tablet {
                if !shard.busy() {
                    permit = None;
                }
                if Instant::now() >= next_maintenance && (shard.busy() || shard.due(entries)) {
                    if permit.is_none() {
                        permit = self.background.try_lock().ok();
                    }
                    if permit.is_some()
                        && let Err(error) = shard.maintenance()
                        && !matches!(error, kv::Error::Unavailable | kv::Error::OutcomeUnknown)
                    {
                        eprintln!("DataShard {} SST maintenance: {error:?}", self.target.id);
                    }
                    if !shard.busy() {
                        permit = None;
                    }
                    next_maintenance = Instant::now()
                        + if shard.busy() {
                            FLUSH_POLL
                        } else {
                            MAINTENANCE_INTERVAL
                        };
                }
            }
        }
    }

    fn handle(
        &self,
        shard: &mut SstTablet,
        operation: Operation,
        timing: RoutingTiming,
    ) -> Result<Reply, Error> {
        let table = &self.target.table;
        let maintenance = shard.maintenance_kind();
        match operation {
            Operation::Get { key, profiled } => {
                let (entry, path) = shard.profiled_get(&row_key(key))?;
                let row = entry.map(|entry| decode_row(table, &entry)).transpose()?;
                Ok(if profiled {
                    Reply::ProfiledRow {
                        row,
                        path,
                        maintenance,
                        timing,
                    }
                } else {
                    Reply::Row(row)
                })
            }
            Operation::Transact {
                request_id,
                txn,
                profiled,
                retry_only,
            } => {
                let result = if retry_only {
                    shard
                        .retry(request_id, &txn)?
                        .ok_or(Error::CrossShardTransaction)?
                } else {
                    write(shard.handle(kv::Request::Txn { request_id, txn }))?
                };
                if !result.succeeded {
                    return Err(Error::DuplicateKey);
                }
                Ok(if profiled {
                    Reply::ProfiledTransaction {
                        result,
                        maintenance,
                        timing,
                    }
                } else {
                    Reply::Transaction(result)
                })
            }
            Operation::Prepare {
                attempt,
                request_id,
                txn,
                reply,
            } => {
                let prepared = shard.prepare_txn(attempt, request_id, txn)?;
                let _ = reply.send((prepared, maintenance, timing.shard_queue_micros));
                Ok(Reply::Transaction(prepared.result))
            }
            Operation::Finish {
                attempt,
                request_id,
                decision,
            } => {
                shard.finish_txn(attempt, request_id, decision)?;
                Ok(Reply::Table(table.clone()))
            }
            Operation::Stats => {
                let (checkpoint_through, runs, row_blocks, memtable_bytes, flushing) =
                    shard.stats();
                Ok(Reply::StorageStats(StorageStats {
                    checkpoint_through,
                    runs,
                    row_blocks,
                    memtable_bytes,
                    flushing,
                    maintenance,
                    cache_bytes: self.cache.lock().map_err(|_| UNAVAILABLE)?.bytes(),
                }))
            }
            Operation::FindSplit { bytes, reply } => {
                let start = row_key(self.target.start);
                let end = self.target.end.map_or_else(|| ROW_END.to_vec(), row_key);
                let key = shard
                    .find_split_key(&start, &end, bytes)?
                    .map(|key| {
                        let bytes = key.get(1..).ok_or(Error::CorruptMetadata)?;
                        Ok::<_, Error>(u64::from_be_bytes(
                            bytes.try_into().map_err(|_| Error::CorruptMetadata)?,
                        ))
                    })
                    .transpose()?;
                let _ = reply.send(key);
                Ok(Reply::Table(table.clone()))
            }
            Operation::Copy { left, right } => {
                shard.finish_flush()?;
                // An earlier caller may have lost its append reply. Fence
                // the old generation before capture so recovery resolves
                // any pending direct journal append before copying rows.
                *shard = self.open(&self.target)?;
                for child in [left, right] {
                    let start = row_key(child.start);
                    let end = child.end.map_or_else(|| ROW_END.to_vec(), row_key);
                    shard.copy_range_to(&mut self.open(&child)?, &start, &end)?;
                }
                Ok(Reply::Table(table.clone()))
            }
            Operation::Raw(request) => match shard.handle(request)? {
                kv::Reply::Range { entries, next, .. } => {
                    let rows = entries
                        .iter()
                        .map(|entry| decode_row(table, entry))
                        .collect::<Result<Vec<_>, _>>()?;
                    let next = if next.is_some() {
                        rows.last()
                            .map(|row| table.key(row))
                            .transpose()?
                            .and_then(|key| key.checked_add(1))
                    } else {
                        None
                    };
                    Ok(Reply::Range { rows, next })
                }
                kv::Reply::Snapshot { key, .. } => Ok(Reply::Snapshot { key }),
                kv::Reply::Compacted { before } => Ok(Reply::Compacted { before }),
                _ => Err(Error::CorruptMetadata),
            },
        }
    }
}

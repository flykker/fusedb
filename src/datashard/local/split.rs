use super::*;
use crate::datashard::Partition;

const PENDING: &[u8] = b"split/pending";
// A published split is also durable cleanup work until all replicas retire.
const RETIRING: &[u8] = b"split/done/";
const RETIRED: &[u8] = b"split/retired/";

#[derive(Serialize, Deserialize)]
pub(super) struct Intent {
    request_id: u64,
    name: String,
    key: u64,
    pub(super) source: u64,
    children: [u64; 2],
    base_version: u64,
}

#[derive(Serialize, Deserialize)]
struct Completed {
    name: String,
    key: u64,
    retired_source: u64,
}

fn finished_key(prefix: &[u8], id: u64) -> Vec<u8> {
    [prefix, &id.to_be_bytes()].concat()
}

pub(super) fn initial_key(id: u64) -> Vec<u8> {
    [b"split/initial/".as_slice(), &id.to_be_bytes()].concat()
}

impl Catalog {
    pub(super) fn pending(&self) -> Result<Option<Intent>, Error> {
        self.catalog
            .get_current(PENDING)?
            .map(|entry| decode(&entry.value))
            .transpose()
    }

    pub(super) fn start_split(
        &mut self,
        request_id: u64,
        name: &str,
        key: u64,
    ) -> Result<Reply, Error> {
        if request_id == 0 || key == 0 {
            return Err(Error::InvalidInput);
        }
        self.catalog.read_barrier()?;
        let table = self.table(name)?;
        if let Some(entry) = self
            .catalog
            .get_current(&finished_key(RETIRED, request_id))?
            .or(self
                .catalog
                .get_current(&finished_key(RETIRING, request_id))?)
        {
            let completed: Completed = decode(&entry.value)?;
            return if completed.name == name && completed.key == key {
                Ok(Reply::Table(table))
            } else {
                Err(kv::Error::RequestConflict.into())
            };
        }
        if let Some(intent) = self.pending()? {
            return if intent.request_id == request_id {
                if intent.name == name && intent.key == key {
                    Ok(Reply::SplitPending {
                        source: intent.source,
                    })
                } else {
                    Err(kv::Error::RequestConflict.into())
                }
            } else {
                Err(Error::SplitInProgress)
            };
        }
        let partition = &table.partitions[table.partition(key)];
        if partition.start == key || table.partitions.len() >= MAX_PAGE {
            return Err(Error::InvalidInput);
        }
        table
            .partition_version
            .checked_add(1)
            .ok_or(kv::Error::Exhausted)?;
        let next = self
            .catalog
            .get_current(NEXT)?
            .ok_or(Error::CorruptMetadata)?;
        let first: u64 = decode(&next.value)?;
        let after = first.checked_add(2).ok_or(kv::Error::Exhausted)?;
        let intent = Intent {
            request_id,
            name: name.to_owned(),
            key,
            source: partition.tablet,
            children: [first, first + 1],
            base_version: table.partition_version,
        };
        let txn = kv::Txn {
            compares: vec![
                compare(PENDING.to_vec(), 0),
                compare(NEXT.to_vec(), next.mod_revision),
            ],
            success: vec![
                store(PENDING.to_vec(), encode(&intent)?),
                store(NEXT.to_vec(), encode(&after)?),
            ],
            failure: vec![],
        };
        self.batch.invalidate();
        if !write(self.catalog.internal_txn(txn))?.succeeded {
            return Err(Error::CorruptMetadata);
        }
        Ok(Reply::SplitPending {
            source: intent.source,
        })
    }

    fn publish(&mut self, intent: &Intent, updated: Table) -> Result<(), Error> {
        self.catalog.read_barrier()?;
        let key = table_key(&intent.name)?;
        let current = self
            .catalog
            .get_current(&key)?
            .ok_or(Error::CorruptMetadata)?;
        let pending = self
            .catalog
            .get_current(PENDING)?
            .ok_or(Error::CorruptMetadata)?;
        let persisted: Intent = decode(&pending.value)?;
        let CatalogEntry::V1(original) = decode(&current.value)?;
        if persisted.request_id != intent.request_id
            || original.partition_version != intent.base_version
        {
            return Err(Error::CorruptMetadata);
        }
        let mut success = vec![
            store(key.clone(), encode(&CatalogEntry::V1(updated))?),
            store(
                finished_key(RETIRING, intent.request_id),
                encode(&Completed {
                    name: intent.name.clone(),
                    key: intent.key,
                    retired_source: intent.source,
                })?,
            ),
            kv::Mutation::Delete {
                key: PENDING.to_vec(),
            },
        ];
        if original.partition_version == 1 {
            success.push(store(initial_key(original.id), encode(&original)?));
        }
        let txn = kv::Txn {
            compares: vec![
                compare(key, current.mod_revision),
                compare(PENDING.to_vec(), pending.mod_revision),
            ],
            success,
            failure: vec![],
        };
        self.batch.invalidate();
        if !write(self.catalog.internal_txn(txn))?.succeeded {
            return Err(Error::CorruptMetadata);
        }
        Ok(())
    }

    fn finish_retirement(&mut self, entry: kv::Entry) -> Result<(), Error> {
        let id = entry
            .key
            .strip_prefix(RETIRING)
            .ok_or(Error::CorruptMetadata)?;
        if id.len() != size_of::<u64>() {
            return Err(Error::CorruptMetadata);
        }
        let txn = kv::Txn {
            compares: vec![compare(entry.key.clone(), entry.mod_revision)],
            success: vec![
                store([RETIRED, id].concat(), entry.value),
                kv::Mutation::Delete { key: entry.key },
            ],
            failure: vec![],
        };
        self.batch.invalidate();
        write(self.catalog.internal_txn(txn))?;
        Ok(())
    }

    fn maintain(&mut self) {
        if self.snapshot_entries != 0
            && self.catalog.maintenance_due(self.snapshot_entries)
            && Instant::now() >= self.next_maintenance
        {
            self.batch.invalidate();
            let _ = self.catalog.maintain(self.snapshot_entries);
            self.next_maintenance = Instant::now() + MAINTENANCE_INTERVAL;
        }
    }
}

impl Service {
    pub(super) fn coordinate(
        &self,
        storage: rpc::Client,
        wake: mpsc::Receiver<()>,
        running: mpsc::Receiver<()>,
        auto_split_bytes: u64,
    ) {
        let mut refresh = true;
        let mut probe = None;
        let mut after = 0;
        loop {
            if running.try_recv() == Err(mpsc::TryRecvError::Disconnected) {
                break;
            }
            refresh = match self.coordinate_once(&storage, refresh) {
                Ok(idle) => {
                    if idle
                        && auto_split_bytes != 0
                        && let Err(error) =
                            self.auto_split(&mut probe, &mut after, auto_split_bytes)
                    {
                        eprintln!("DataShard automatic split: {error:?}");
                        true
                    } else {
                        false
                    }
                }
                Err(Error::Storage(kv::Error::Overloaded | kv::Error::Unavailable)) => true,
                Err(error) => {
                    eprintln!("DataShard split coordinator: {error:?}");
                    true
                }
            };
            refresh |= wake.recv_timeout(MAINTENANCE_INTERVAL).is_ok();
        }
    }

    fn auto_split(
        &self,
        probe: &mut Option<worker::SplitProbe>,
        after: &mut u64,
        bytes: u64,
    ) -> Result<(), Error> {
        if let Some(pending) = probe.as_ref() {
            let Some(result) = pending.try_key() else {
                return Ok(());
            };
            let pending = probe.take().unwrap();
            if let Some(key) = result? {
                let mut catalog = self.lock_catalog()?;
                let table = catalog.table(&pending.table)?;
                // A concurrent manual split may have replaced the probed range.
                if catalog.pending()?.is_none()
                    && table.partitions.len() < MAX_PAGE
                    && table.partitions[table.partition(key)].tablet == pending.id
                {
                    use std::io::Read as _;
                    let mut random = [0; 8];
                    std::fs::File::open("/dev/urandom")
                        .and_then(|mut file| file.read_exact(&mut random))
                        .map_err(|_| UNAVAILABLE)?;
                    let id = u64::from_le_bytes(random);
                    if id != 0 {
                        catalog.start_split(id, &pending.table, key)?;
                    }
                    return Ok(());
                }
            }
        }
        *probe = self.shards.probe(*after, bytes)?;
        if let Some(next) = probe {
            *after = next.id;
        }
        Ok(())
    }

    fn coordinate_once(&self, storage: &rpc::Client, refresh: bool) -> Result<bool, Error> {
        let mut catalog = self.lock_catalog()?;
        if refresh {
            catalog.catalog.read_barrier()?;
        }
        let Some(intent) = catalog.pending()? else {
            if let Some(entry) = catalog.catalog.first_current(RETIRING)? {
                let completed: Completed = decode(&entry.value)?;
                // A committed map update created the entry. The source
                // tombstone can be installed again after a crash.
                drop(catalog);
                SstTablet::retire(storage.clone(), completed.retired_source)?;
                return self
                    .lock_catalog()?
                    .finish_retirement(entry)
                    .map(|()| false);
            }
            catalog.maintain();
            return Ok(true);
        };
        let mut updated = catalog.table(&intent.name)?;
        let index = updated.partition(intent.key);
        let source = Target::new(&updated, index);
        if updated.partition_version != intent.base_version
            || source.id != intent.source
            || source.start == intent.key
        {
            return Err(Error::CorruptMetadata);
        }
        updated.partition_version += 1;
        updated.partitions.splice(
            index..=index,
            [
                Partition {
                    start: source.start,
                    tablet: intent.children[0],
                },
                Partition {
                    start: intent.key,
                    tablet: intent.children[1],
                },
            ],
        );
        let left = Target::new(&updated, index);
        let right = Target::new(&updated, index + 1);
        let reply = self.shards.submit(
            &source,
            worker::Operation::Copy { left, right },
            RoutingTiming::default(),
        )?;
        drop(catalog);
        reply.recv().map_err(|_| UNAVAILABLE)??;
        let mut catalog = self.lock_catalog()?;
        let result = catalog.publish(&intent, updated);
        // On an ambiguous catalog commit the next barrier decides whether the
        // source remains frozen or the new ranges are current.
        self.shards.retire(source.id);
        result.map(|()| false)
    }
}

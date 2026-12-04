use std::collections::BTreeMap;
use std::io::Read;

use super::*;
use crate::blobstorage::Content;
use crate::datashard::Maintenance;

#[derive(Serialize, Deserialize)]
enum Record {
    V1 {
        content: Content,
        result: kv::TxnResult,
    },
}

pub(super) struct Write {
    pub(super) request_id: u64,
    pub(super) profiled: bool,
    pub(super) timing: RoutingTiming,
}

impl Catalog {
    pub(super) fn distributed_retry(
        &self,
        table: u64,
        id: u64,
        txn: &kv::Txn,
    ) -> Result<Option<kv::TxnResult>, Error> {
        let Some(entry) = self.catalog.get_current(&record_key(table, id))? else {
            return Ok(None);
        };
        let Record::V1 { content, result } = decode(&entry.value)?;
        if Content::of(&encode(txn)?) != content {
            return Err(kv::Error::RequestConflict.into());
        }
        Ok(Some(result))
    }
}

impl Service {
    pub(super) fn distributed_write(
        &self,
        catalog: &mut Catalog,
        name: &str,
        table: &Table,
        txn: kv::Txn,
        context: Write,
    ) -> Result<Reply, Error> {
        let Write {
            request_id,
            profiled,
            mut timing,
        } = context;
        let content = Content::of(&encode(&txn)?);
        let mut plans = BTreeMap::<usize, kv::Txn>::new();
        for condition in txn.compares {
            plans
                .entry(partition(table, &condition.key)?)
                .or_default()
                .compares
                .push(condition);
        }
        for mutation in txn.success {
            let key = match &mutation {
                kv::Mutation::Put { key, .. } | kv::Mutation::Delete { key } => key,
            };
            plans
                .entry(partition(table, key)?)
                .or_default()
                .success
                .push(mutation);
        }
        let pending = catalog.pending()?;
        let mut prepared = Vec::with_capacity(plans.len());
        for (index, txn) in plans {
            let (send, receive) = mpsc::sync_channel(1);
            let target = Target::named(name, table, index);
            let reply = self.route(
                &target,
                pending.as_ref(),
                worker::Operation::PrepareAppend {
                    request_id,
                    txn,
                    reply: send,
                },
                timing,
            )?;
            prepared.push((reply, receive));
        }
        let mut appends = Vec::with_capacity(prepared.len());
        let mut result = kv::TxnResult {
            succeeded: true,
            revision: 0,
            changed: 0,
        };
        let mut maintenance = Maintenance::Idle;
        for (reply, append) in prepared {
            reply.recv().map_err(|_| UNAVAILABLE)??;
            let (append, local, phase, queue_micros) = append.recv().map_err(|_| UNAVAILABLE)?;
            result.succeeded &= local.succeeded;
            result.revision = result.revision.max(local.revision);
            result.changed += local.changed;
            maintenance = maintenance.max(phase);
            timing.shard_queue_micros = timing.shard_queue_micros.max(queue_micros);
            appends.push(append);
        }
        if !result.succeeded {
            result.changed = 0;
        }
        let mut fence_id = [0; 8];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut file| file.read_exact(&mut fence_id))
            .map_err(|_| UNAVAILABLE)?;
        let record = Record::V1 { content, result };
        let update = kv::Txn {
            success: vec![store(record_key(table.id, request_id), encode(&record)?)],
            ..kv::Txn::default()
        };
        // The catalog epoch fences the entire group append. A lost reply must
        // be resolved before allowing the next read or split to route.
        catalog.batch.invalidate();
        catalog.uncertain_append = Some((catalog.catalog.epoch(), u64::from_le_bytes(fence_id)));
        if result.succeeded {
            catalog.catalog.commit_appends(update, appends)?;
        } else {
            write(catalog.catalog.internal_txn(update))?;
        }
        catalog.uncertain_append = None;
        reply(result, profiled, timing, maintenance)
    }
}

fn record_key(table: u64, id: u64) -> Vec<u8> {
    [b"txn/".as_slice(), &table.to_be_bytes(), &id.to_be_bytes()].concat()
}

fn partition(table: &Table, key: &[u8]) -> Result<usize, Error> {
    let Some((ROW_PREFIX, bytes)) = key.split_first().map(|(prefix, bytes)| (*prefix, bytes))
    else {
        return Err(Error::CorruptMetadata);
    };
    let key = u64::from_be_bytes(bytes.try_into().map_err(|_| Error::CorruptMetadata)?);
    Ok(table.partition(key))
}

pub(super) fn reply(
    result: kv::TxnResult,
    profiled: bool,
    timing: RoutingTiming,
    maintenance: Maintenance,
) -> Result<Reply, Error> {
    if !result.succeeded {
        return Err(Error::DuplicateKey);
    }
    Ok(if profiled {
        Reply::ProfiledTransaction {
            result,
            timing,
            maintenance,
        }
    } else {
        Reply::Transaction(result)
    })
}

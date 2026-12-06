use std::collections::BTreeMap;

use super::*;
use crate::blobstorage::Content;
use crate::datashard::Maintenance;
use crate::kv::local::PreparedResult;

const ACTIVE: &[u8] = b"cross-shard/active";

#[derive(Serialize, Deserialize)]
struct Intent {
    attempt: u64,
    request_id: u64,
    fingerprint: Content,
    name: String,
    table: u64,
    partition_version: u64,
    participants: Vec<u64>,
    decision: Option<Decision>,
}

#[derive(Serialize, Deserialize)]
struct Decision {
    result: kv::TxnResult,
    prepared: Vec<PreparedResult>,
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
        let intent: Intent = decode(&entry.value)?;
        if intent.table != table || intent.request_id != id {
            return Err(Error::CorruptMetadata);
        }
        if Content::of(&encode(txn)?) != intent.fingerprint {
            return Err(kv::Error::RequestConflict.into());
        }
        Ok(Some(intent.decision.ok_or(Error::CorruptMetadata)?.result))
    }

    fn coordinate_write(&mut self, txn: kv::Txn) -> Result<(), Error> {
        self.batch.invalidate();
        self.uncertain_coordination = true;
        if !write(self.catalog.internal_txn(txn))?.succeeded {
            return Err(Error::CorruptMetadata);
        }
        self.uncertain_coordination = false;
        Ok(())
    }
}

impl Service {
    pub(super) fn recover_distributed(&self, catalog: &mut Catalog) -> Result<(), Error> {
        if catalog.uncertain_coordination {
            catalog.catalog.read_barrier()?;
            catalog.uncertain_coordination = false;
        }
        let Some(entry) = catalog.catalog.get_current(ACTIVE)? else {
            return Ok(());
        };
        catalog.catalog.read_barrier()?;
        let intent = decode(&entry.value)?;
        self.finish_distributed(catalog, &intent, entry.mod_revision)
    }

    fn finish_distributed(
        &self,
        catalog: &mut Catalog,
        intent: &Intent,
        revision: u64,
    ) -> Result<(), Error> {
        let table = catalog.table(&intent.name)?;
        if table.id != intent.table
            || table.partition_version != intent.partition_version
            || !(2..=MAX_MUTATIONS).contains(&intent.participants.len())
            || intent
                .decision
                .as_ref()
                .is_some_and(|d| d.prepared.len() != intent.participants.len())
        {
            return Err(Error::CorruptMetadata);
        }
        let pending = catalog.pending()?;
        let mut replies = Vec::with_capacity(intent.participants.len());
        for (slot, &tablet) in intent.participants.iter().enumerate() {
            let index = table
                .partitions
                .iter()
                .position(|p| p.tablet == tablet)
                .ok_or(Error::CorruptMetadata)?;
            let decision = intent
                .decision
                .as_ref()
                .filter(|d| d.result.succeeded)
                .map(|d| d.prepared[slot]);
            replies.push(self.route(
                &Target::named(&intent.name, &table, index),
                pending.as_ref(),
                worker::Operation::Finish {
                    attempt: intent.attempt,
                    request_id: intent.request_id,
                    decision,
                },
                RoutingTiming::default(),
            )?);
        }
        for reply in replies {
            reply.recv().map_err(|_| UNAVAILABLE)??;
        }
        let mut success = vec![kv::Mutation::Delete {
            key: ACTIVE.to_vec(),
        }];
        if intent.decision.is_some() {
            success.push(store(
                record_key(intent.table, intent.request_id),
                encode(intent)?,
            ));
        }
        catalog.coordinate_write(kv::Txn {
            compares: vec![compare(ACTIVE.to_vec(), revision)],
            success,
            ..kv::Txn::default()
        })
    }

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
        let participants: Vec<_> = plans
            .keys()
            .map(|&index| table.partitions[index].tablet)
            .collect();
        if pending
            .as_ref()
            .is_some_and(|intent| participants.contains(&intent.source))
        {
            return Err(Error::SplitInProgress);
        }
        // Install the recovery entry before asking any participant to prepare.
        let attempt = loop {
            let id = kv::local::Storage::fence_id()?;
            if id != 0 {
                break id;
            }
        };
        let mut intent = Intent {
            attempt,
            request_id,
            fingerprint: content,
            name: name.to_owned(),
            table: table.id,
            partition_version: table.partition_version,
            participants,
            decision: None,
        };
        catalog.coordinate_write(kv::Txn {
            compares: vec![
                compare(ACTIVE.to_vec(), 0),
                compare(record_key(table.id, request_id), 0),
            ],
            success: vec![store(ACTIVE.to_vec(), encode(&intent)?)],
            ..kv::Txn::default()
        })?;
        let mut prepared = Vec::with_capacity(plans.len());
        for (index, txn) in plans {
            let (send, receive) = mpsc::sync_channel(1);
            let target = Target::named(name, table, index);
            let reply = self.route(
                &target,
                pending.as_ref(),
                worker::Operation::Prepare {
                    attempt,
                    request_id,
                    txn,
                    reply: send,
                },
                timing,
            )?;
            prepared.push((reply, receive));
        }
        let mut results = Vec::with_capacity(prepared.len());
        let mut result = kv::TxnResult {
            succeeded: true,
            revision: 0,
            changed: 0,
        };
        let mut maintenance = Maintenance::Idle;
        for (reply, append) in prepared {
            reply.recv().map_err(|_| UNAVAILABLE)??;
            let (prepared, phase, queue_micros) = append.recv().map_err(|_| UNAVAILABLE)?;
            let local = prepared.result;
            result.succeeded &= local.succeeded;
            result.revision = result.revision.max(local.revision);
            result.changed += local.changed;
            maintenance = maintenance.max(phase);
            timing.shard_queue_micros = timing.shard_queue_micros.max(queue_micros);
            results.push(prepared);
        }
        if !result.succeeded {
            result.changed = 0;
        }
        let active = catalog
            .catalog
            .get_current(ACTIVE)?
            .ok_or(Error::CorruptMetadata)?;
        intent.decision = Some(Decision {
            result,
            prepared: results,
        });
        catalog.coordinate_write(kv::Txn {
            compares: vec![compare(ACTIVE.to_vec(), active.mod_revision)],
            success: vec![store(ACTIVE.to_vec(), encode(&intent)?)],
            ..kv::Txn::default()
        })?;
        self.recover_distributed(catalog)
            .map_err(|error| match error {
                Error::Storage(kv::Error::Unavailable | kv::Error::Overloaded) => {
                    kv::Error::OutcomeUnknown.into()
                }
                error => error,
            })?;
        reply(result, profiled, timing, maintenance)
    }
}

fn record_key(table: u64, id: u64) -> Vec<u8> {
    [
        b"cross-shard/result/".as_slice(),
        &table.to_be_bytes(),
        &id.to_be_bytes(),
    ]
    .concat()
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

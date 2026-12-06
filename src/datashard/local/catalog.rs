use super::*;
use kv::journal::Owner;

pub(super) struct CatalogTablet(Owner);

impl CatalogTablet {
    pub(super) fn open(client: rpc::Client) -> Result<Self, kv::Error> {
        let mut observed = 0;
        loop {
            match Owner::open(client.clone(), CATALOG, observed) {
                Ok(owner) => return Ok(Self(owner)),
                Err(kv::Error::StaleEpoch { current }) if current > observed => observed = current,
                Err(error) => return Err(error),
            }
        }
    }

    pub(super) fn read_barrier(&mut self) -> Result<(), kv::Error> {
        self.0.catalog_barrier()
    }

    pub(super) fn timed_read_barrier(&mut self) -> Result<Duration, kv::Error> {
        let started = Instant::now();
        self.read_barrier()?;
        Ok(started.elapsed())
    }

    pub(super) fn get_current(&self, key: &[u8]) -> Result<Option<kv::Entry>, kv::Error> {
        self.0.catalog_get(key)
    }

    pub(super) fn first_current(&self, prefix: &[u8]) -> Result<Option<kv::Entry>, kv::Error> {
        self.0.catalog_first(prefix)
    }

    pub(super) fn internal_txn(&mut self, txn: kv::Txn) -> Result<kv::Reply, kv::Error> {
        self.0.catalog_txn(txn)
    }

    pub(super) fn maintenance_due(&self, entries: u64) -> bool {
        self.0.catalog_due(entries)
    }

    pub(super) fn maintain(&mut self, entries: u64) -> Result<(), kv::Error> {
        self.0.maintain(entries)
    }
}

//! Versioned KV service and asynchronous Rust client.

mod server;

use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use prost::Message;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};

use super::{Compare, Entry, Error, Mutation, Txn, TxnResult};

pub(crate) use server::Bound;

pub mod wire {
    tonic::include_proto!("fusedb.kv.v1");
}

use wire::error_detail::Kind;

// A full 64-entry page or transaction with two full branches exceeds 4 MiB.
const MAX_MESSAGE: usize = 5 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(30);
const ERROR_TRAILER: &str = "fusedb-kv-error-bin";

pub struct Options {
    pub address: SocketAddr,
    pub first_tablet: u64,
    pub splits: Vec<super::local::Split>,
    pub snapshot_entries: u64,
}

impl Options {
    pub fn new(address: SocketAddr, first_tablet: u64) -> Self {
        Self {
            address,
            first_tablet,
            splits: Vec::new(),
            snapshot_entries: super::local::DEFAULT_SNAPSHOT_ENTRIES,
        }
    }
}

#[derive(Debug)]
pub enum CallError {
    /// The server supplied a KV error. An ambiguous write returns `OutcomeUnknown`.
    Kv(Error),
    /// The call returned no KV result. A write may have committed.
    Rpc(Box<Status>),
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Kv(error) => write!(f, "KV: {error:?}"),
            Self::Rpc(status) => status.fmt(f),
        }
    }
}

impl std::error::Error for CallError {}

impl From<Status> for CallError {
    fn from(status: Status) -> Self {
        if let Some(encoded) = status.metadata().get_bin(ERROR_TRAILER)
            && let Ok(bytes) = encoded.to_bytes()
            && let Ok(detail) = wire::ErrorDetail::decode(bytes)
            && let Some(error) = match detail.kind() {
                Kind::InvalidInput => Some(Error::InvalidInput),
                Kind::RequestConflict => Some(Error::RequestConflict),
                Kind::StaleEpoch => Some(Error::StaleEpoch {
                    current: detail.current_epoch,
                }),
                Kind::Unavailable => Some(Error::Unavailable),
                Kind::OutcomeUnknown => Some(Error::OutcomeUnknown),
                Kind::CorruptJournal => Some(Error::CorruptJournal),
                Kind::Exhausted => Some(Error::Exhausted),
                Kind::CrossShardTransaction => Some(Error::CrossShardTransaction),
                Kind::Overloaded => Some(Error::Overloaded),
                Kind::Unspecified => None,
            }
        {
            return Self::Kv(error);
        }
        Self::Rpc(Box::new(status))
    }
}

fn status(error: Error) -> Status {
    let (code, kind) = match error {
        Error::InvalidInput => (Code::InvalidArgument, Kind::InvalidInput),
        Error::RequestConflict => (Code::AlreadyExists, Kind::RequestConflict),
        Error::StaleEpoch { .. } => (Code::FailedPrecondition, Kind::StaleEpoch),
        Error::Unavailable => (Code::Unavailable, Kind::Unavailable),
        Error::OutcomeUnknown => (Code::Aborted, Kind::OutcomeUnknown),
        Error::CorruptJournal => (Code::DataLoss, Kind::CorruptJournal),
        Error::Exhausted => (Code::ResourceExhausted, Kind::Exhausted),
        Error::CrossShardTransaction => (Code::InvalidArgument, Kind::CrossShardTransaction),
        Error::Overloaded => (Code::ResourceExhausted, Kind::Overloaded),
        Error::SnapshotTooLarge | Error::SnapshotRequired => {
            return Status::internal("unexpected KV maintenance error");
        }
    };
    let current_epoch = match error {
        Error::StaleEpoch { current } => current,
        _ => 0,
    };
    let detail = wire::ErrorDetail {
        kind: kind.into(),
        current_epoch,
    };
    let mut status = Status::new(code, format!("{error:?}"));
    status.metadata_mut().insert_bin(
        ERROR_TRAILER,
        tonic::metadata::MetadataValue::from_bytes(&detail.encode_to_vec()),
    );
    status
}

#[derive(Debug)]
pub struct Get {
    pub revision: u64,
    pub entry: Option<Entry>,
}

#[derive(Debug)]
pub struct Page {
    /// Present only when the namespace uses a single tablet.
    pub revision: Option<u64>,
    pub entries: Vec<Entry>,
    pub next: Option<Vec<u8>>,
}

/// Cloneable client. Each mutation attempt uses the caller's ID as supplied.
/// Retry an ambiguous write with the same ID and payload against the current owner.
#[derive(Clone)]
pub struct Client(wire::key_value_client::KeyValueClient<Channel>);

impl Client {
    pub async fn connect(address: SocketAddr) -> Result<Self, tonic::transport::Error> {
        Ok(Self::with_channel(
            Self::endpoint(address)?.connect().await?,
        ))
    }

    /// Establish the connection on the first request. Requires a Tokio runtime.
    pub fn connect_lazy(address: SocketAddr) -> Result<Self, tonic::transport::Error> {
        Ok(Self::with_channel(Self::endpoint(address)?.connect_lazy()))
    }

    fn endpoint(address: SocketAddr) -> Result<Endpoint, tonic::transport::Error> {
        Ok(Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(Duration::from_secs(3))
            .timeout(TIMEOUT))
    }

    fn with_channel(channel: Channel) -> Self {
        Self(
            wire::key_value_client::KeyValueClient::new(channel)
                .max_encoding_message_size(MAX_MESSAGE)
                .max_decoding_message_size(MAX_MESSAGE),
        )
    }

    pub async fn get(&self, key: Vec<u8>) -> Result<Get, CallError> {
        let reply = self
            .0
            .clone()
            .get(timed(wire::GetRequest { key }))
            .await?
            .into_inner();
        Ok(Get {
            revision: reply.revision,
            entry: reply.entry.map(Entry::from),
        })
    }

    pub async fn range(
        &self,
        prefix: Vec<u8>,
        after: Option<Vec<u8>>,
        limit: u32,
    ) -> Result<Page, CallError> {
        let reply = self
            .0
            .clone()
            .range(timed(wire::RangeRequest {
                prefix,
                after,
                limit,
            }))
            .await?
            .into_inner();
        Ok(Page {
            revision: reply.revision,
            entries: reply.entries.into_iter().map(Entry::from).collect(),
            next: reply.next,
        })
    }

    pub async fn put(
        &self,
        request_id: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<TxnResult, CallError> {
        let reply = self
            .0
            .clone()
            .put(timed(wire::PutRequest {
                request_id: Some(request_id),
                key,
                value,
            }))
            .await?;
        Ok(reply.into_inner().into())
    }

    pub async fn delete(&self, request_id: u64, key: Vec<u8>) -> Result<TxnResult, CallError> {
        let reply = self
            .0
            .clone()
            .delete(timed(wire::DeleteRequest {
                request_id: Some(request_id),
                key,
            }))
            .await?;
        Ok(reply.into_inner().into())
    }

    pub async fn txn(&self, request_id: u64, txn: Txn) -> Result<TxnResult, CallError> {
        let reply = self
            .0
            .clone()
            .txn(timed(wire::TxnRequest {
                request_id: Some(request_id),
                compares: txn.compares.into_iter().map(wire::Compare::from).collect(),
                success: encode_branch(txn.success),
                failure: encode_branch(txn.failure),
            }))
            .await?;
        Ok(reply.into_inner().into())
    }
}

fn timed<T>(body: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(body);
    request.set_timeout(TIMEOUT);
    request
}

fn encode_branch(branch: Vec<Mutation>) -> Vec<wire::Mutation> {
    use wire::mutation::Operation;
    branch
        .into_iter()
        .map(|mutation| wire::Mutation {
            operation: Some(match mutation {
                Mutation::Put { key, value } => Operation::Put(wire::Put { key, value }),
                Mutation::Delete { key } => Operation::Delete(wire::Delete { key }),
            }),
        })
        .collect()
}

impl From<Compare> for wire::Compare {
    fn from(value: Compare) -> Self {
        Self {
            key: value.key,
            mod_revision: value.mod_revision,
        }
    }
}

impl From<wire::Entry> for Entry {
    fn from(value: wire::Entry) -> Self {
        Self {
            key: value.key,
            value: value.value,
            mod_revision: value.mod_revision,
        }
    }
}

impl From<wire::TxnReply> for TxnResult {
    fn from(value: wire::TxnReply) -> Self {
        Self {
            succeeded: value.succeeded,
            revision: value.revision,
            changed: value.changed as usize,
        }
    }
}

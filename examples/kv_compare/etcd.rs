//! Minimal etcd v3.6 KV wire subset for this benchmark, not a general client.
//! Field numbers: api/etcdserverpb/rpc.proto and api/mvccpb/kv.proto at v3.6.7.
use std::net::SocketAddr;
use std::time::Duration;

use prost::Message;
use tonic::client::Grpc;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request};

#[derive(Clone)]
pub struct Client(Channel);

impl Client {
    pub async fn connect(address: SocketAddr) -> Result<Self, tonic::transport::Error> {
        Ok(Self(
            Endpoint::from_shared(format!("http://{address}"))?
                .connect_timeout(Duration::from_secs(3))
                .timeout(super::DEADLINE)
                .connect()
                .await?,
        ))
    }

    async fn call<I, O>(&self, method: &'static str, message: I) -> Result<O, Code>
    where
        I: Message + Send + 'static,
        O: Message + Default + Send + 'static,
    {
        let mut grpc = Grpc::new(self.0.clone());
        grpc.ready().await.map_err(|_| Code::Unavailable)?;
        let mut request = Request::new(message);
        request.set_timeout(super::DEADLINE);
        grpc.unary(
            request,
            PathAndQuery::from_static(method),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .map(|reply| reply.into_inner())
        .map_err(|err| err.code())
    }

    pub async fn read(&self, key: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Code> {
        let mut end = Vec::new();
        if limit != 1 {
            // Benchmark range prefixes always end in ASCII '/'.
            end.extend_from_slice(key);
            *end.last_mut().expect("nonempty range prefix") += 1;
        }
        let reply: RangeReply = self
            .call(
                "/etcdserverpb.KV/Range",
                Range {
                    key: key.to_vec(),
                    end,
                    limit: limit as i64,
                },
            )
            .await?;
        Ok(reply
            .entries
            .into_iter()
            .map(|entry| (entry.key, entry.value))
            .collect())
    }

    pub async fn write(
        &self,
        compare: Option<Vec<u8>>,
        puts: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), Code> {
        let count = puts.len();
        let reply: TxnReply = self
            .call(
                "/etcdserverpb.KV/Txn",
                Txn {
                    compares: compare
                        .into_iter()
                        .map(|key| Compare {
                            target: 2,
                            key,
                            mod_revision: Some(0),
                        })
                        .collect(),
                    success: puts
                        .into_iter()
                        .map(|(key, value)| RequestOp {
                            put: Some(Put { key, value }),
                        })
                        .collect(),
                },
            )
            .await?;
        (reply.succeeded
            && reply.responses.len() == count
            && reply.responses.iter().all(|r| r.put.is_some()))
        .then_some(())
        .ok_or(Code::DataLoss)
    }
}

#[derive(Clone, Message)]
struct Range {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(bytes, tag = "2")]
    end: Vec<u8>,
    #[prost(int64, tag = "3")]
    limit: i64,
}

#[derive(Clone, Message)]
struct RangeReply {
    #[prost(message, repeated, tag = "2")]
    entries: Vec<Entry>,
}

#[derive(Clone, Message)]
struct Entry {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(bytes, tag = "5")]
    value: Vec<u8>,
}

#[derive(Clone, Message)]
struct Compare {
    #[prost(int32, tag = "2")]
    target: i32,
    #[prost(bytes, tag = "3")]
    key: Vec<u8>,
    #[prost(int64, optional, tag = "6")]
    mod_revision: Option<i64>,
}

#[derive(Clone, Message)]
struct Put {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(bytes, tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, Message)]
struct RequestOp {
    #[prost(message, optional, tag = "2")]
    put: Option<Put>,
}

#[derive(Clone, Message)]
struct Txn {
    #[prost(message, repeated, tag = "1")]
    compares: Vec<Compare>,
    #[prost(message, repeated, tag = "2")]
    success: Vec<RequestOp>,
}

#[derive(Clone, Message)]
struct TxnReply {
    #[prost(bool, tag = "2")]
    succeeded: bool,
    #[prost(message, repeated, tag = "3")]
    responses: Vec<ResponseOp>,
}

#[derive(Clone, Message)]
struct ResponseOp {
    #[prost(message, optional, tag = "2")]
    put: Option<PutReply>,
}

#[derive(Clone, Message)]
struct PutReply {}

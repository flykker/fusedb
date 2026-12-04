# FuseDB node

One `fusedb serve` process hosts a BlobStorage member and its optional frontends.
`--pg` enables PostgreSQL and DataShard. `--kv` enables the KVTablet gRPC
service. For a local cluster, run three instances
with distinct member IDs and TCP endpoints. Each member opens its own VDisk.

## Design from YDB

YDB's `TKikimrRunner` assembles services from configuration and starts them in
one actor system. The gRPC frontend uses that same actor system. The actor
system delivers events locally through its mailboxes and sends events addressed
to another node through an Interconnect proxy.
[Node startup and frontend wiring](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/core/driver_lib/run/run.cpp#L2716)
and [event routing](https://github.com/ydb-platform/ydb/blob/bc7bc2943d8fd853a94684e01e334e94daf5aabc/ydb/library/actors/core/actorsystem.cpp#L336).

FuseDB uses typed in-process requests and bounded shard mailboxes. PostgreSQL
calls DataShard directly. Calls to a colocated BlobStorage member enter its
existing request and Raft handlers in-process. Remote calls use the existing
gRPC channels, with separate admission for Raft control and snapshots.
The catalog and tablet owners still fence and replay before serving requests.

Use `fusedb init ROOT` for three local members with loopback addresses, or
`fusedb init ROOT MEMBER` on each host with a shared `members.conf`.
Start the SQL node with `fusedb serve ROOT MEMBER --pg 127.0.0.1:5432` and
start the other members with `fusedb serve ROOT MEMBER`. Enable DataShard on
one node per group. Moving it to another node requires stopping its current
owner first. The new owner fences and replays the catalog before accepting SQL.
`SIGINT` and `SIGTERM` stop the node and its frontends.
[Local cluster](blobstorage-local.md) · [Three-host setup](networking.md#2-blobstorage-on-three-hosts)

Use `--datashard-diagnostics` on the SQL node to enable `fusedb datashard
split` and the diagnostic Rust API used by recovery tests and benchmarks.
The standalone `fusedb kv serve` workers are low-level KV diagnostic tools.
Use `fusedb serve ROOT MEMBER --kv ADDR:PORT FIRST_TABLET` for the client-facing
KV service. [KV setup and Rust client](kv-tablet.md#serve-kv-over-grpc)

# Raft replicated log in Rust

A small Raft node using Tokio, Axum, Hyper, and
`log`/`env_logger`. The cluster has fixed membership. Each node starts as a
follower, uses a randomized election timeout, votes once per term, and becomes
leader after receiving a strict majority of the configured members' votes.

Peers exchange `RequestVote` and `AppendEntries` as JSON over HTTP. Empty AppendEntries
requests serve as heartbeats; nonempty requests replicate JSON commands. Logs,
terms, and votes survive restarts by default. Committed commands are applied to
a pluggable state machine; the default is a JSON key-value store.
Snapshots, log compaction, membership changes, client deduplication, and
linearizable reads are not implemented. The entire log is retained in memory;
in disk-backed mode, the journal also grows on disk.

Run locally with Rust 1.88 or newer:
For the loopback example below, set each node's `http_bind` to `127.0.0.1`
with port `8001`, `8002`, or `8003` respectively. Use the corresponding
`http://127.0.0.1:<port>` addresses in all three membership lists.

```bash
cargo build --locked
# Run each command in a separate terminal.
RUST_LOG=info ./target/debug/raft --config config/node1.yaml
RUST_LOG=info ./target/debug/raft --config config/node2.yaml
RUST_LOG=info ./target/debug/raft --config config/node3.yaml
curl 'http://127.0.0.1:8001/query?key=example'
```

For a disposable, **in-memory** node:

```bash
./target/debug/raft --config config/node1.yaml --in-memory
```

The YAML configuration is still read from disk and validated. `--in-memory`
starts with term zero, no vote, and an empty log. It never reads, creates, locks,
or writes the state directory; `data_dir`/`--data-dir` is ignored, even if it
contains existing state. Term, vote, and log updates stay in memory without
blocking filesystem work. Elections, replication, quorum requirements, and REST
endpoints otherwise behave the same.

**Use this only for fresh, disposable clusters.** All state is lost on exit.
Restarting a volatile node as an existing member can violate Raft safety: it can
vote twice in a term or lose acknowledged entries. Do not use this mode as a
replacement for a durable member or rely on mixed clusters for durability.
There is no directory lock to prevent concurrent processes using the same ID.
Normal disk persistence remains the default when the flag is absent.

## Key-value HTTP API

The [OpenAPI document](openapi/client_openapi.json) describes all five routes.
For example, on a fresh cluster with node 2 as leader, the election no-op takes
index 1. The next two writes return their respective Raft log indices.

```bash
url=http://127.0.0.1:8002
curl -sS "$url/query" -H 'Content-Type: application/json' \
  -d '{"key":"example","value":{"count":1}}'
# {"leader_log_index":2}
curl -sS "$url/cas" -H 'Content-Type: application/json' \
  -d '{"key":"example","expected":{"count":1},"new":null}'
# {"leader_log_index":3}
curl -sS "$url/query?key=example"
# {"key":"example","value":null}
```

- `POST /query` replaces or creates a value. Both `key` and `value` are required.
  Values can be any JSON type, including booleans and null.
- `POST /cas` requires `key`, `expected`, and `new`. Replicas compare and replace
  atomically in committed log order. A missing key returns `404 not_found`.
  A failed comparison returns `412 mismatch` and leaves the value unchanged.
  Object field order is irrelevant, array order matters, and booleans are
  distinct from numbers.
- `GET /query?key=...` requires a nonempty key. A stored null returns 200.
  A missing key returns `404 not_found`. Reads use the leader's locally applied
  state and can be stale during partitions or recovery.
- `GET /log` returns the local node's unconditional `POST /query` writes in log
  order, including repeated writes. It works on followers without redirecting.
  The response is an unpaginated array of `key` and `value` pairs, or `[]` if
  there are no writes. CAS, lease and Raft no-op entries are excluded. Example:

```json
[
  {"key":"counter","value":1},
  {"key":"counter","value":2}
]
```

The local log can lag the leader and include uncommitted or unapplied writes.
An entry alone cannot confirm success. Restrict access to `/log` on every node:
it exposes historical values. The endpoint sends `Cache-Control: no-store`.

All POSTs return **200 only after quorum commitment and local application**.
The response contains the operation's `leader_log_index`. Failed comparisons
and lease preconditions can also consume log indices. With
`--asynchronous-commit` the leader starts replicating client entries in batches
on the heartbeat interval. The wait for application is unchanged.

For the other routes, a follower redirects with **307** when it knows the leader. Resend the same
method and body only to a trusted cluster address. The `Location` header uses
the leader's configured peer host and advertised HTTP port, preserving the
request path and query string. The host and port must be reachable by the
client. With Compose, these addresses are internal to the Compose network.
From the host, use the corresponding published loopback port.

Error responses contain an `error` code, e.g. `{"error":"entry_lost"}`.
`503 leader_unknown` and `503 leader_not_ready` mean the operation was not
accepted. The latter applies to leases while the leader applies its current
term's no-op. `409 entry_lost` means application could not be confirmed.
A client timeout or `503 apply_timeout` leaves the outcome unknown.
**Do not automatically retry POSTs after timeouts or 5xx responses.**
Invalid inputs return **422** with a JSON `detail` array. Oversized HTTP
bodies return `413 payload_too_large`.

Both the entire HTTP request body and the compact replicated command including
metadata must fit within 1 GiB (1,073,741,824 bytes). Commands are limited to
64 nesting levels. The commit wait is five seconds for ordinary writes and six
minutes for commands over 128 KiB. At most 128 client proposals can wait for
commitment on a node. Large commands are buffered in memory and retained in the
log, so allow memory and disk space on every replica.

### Exclusive leases

`POST /lock` takes a nonempty `key`, a nonempty random `owner_id` unique to
this acquisition, and a numeric `ttl` in seconds, greater than zero and at
most 86400. Fractional seconds are allowed. The same owner can renew with a
new TTL. Another owner receives `412 lease_held`. Lease names are independent
of KV keys, so a lease does not restrict writes to the KV store.

`POST /release` takes `key` and `owner_id`. An absent or different owner
receives `412 owner_retired`. A renewal that changes the observed lease version
before release applies causes `412 lease_changed`. Expired or released tokens
cannot reacquire the lease. Replicas retain retired tokens for each key.
Protect the journal and cluster traffic, which contain owner tokens.

Measure time with a monotonic clock starting **before the first send** of
each lock request, including redirects. Start work only after 200 and stop
before the send time plus TTL. A renewal must also succeed before the previous
deadline to continue uninterrupted. Stop work before release. Keep tokens
private, serialize requests for each token, and discard tokens after expiry,
release, or an uncertain result. Leases cannot prevent delayed external writes.
The log index is neither a lease deadline nor a fencing token.

The leader stamps lease requests with monotonic time since applying its
current-term no-op. Replicas evaluate expiry when applying requests for the
key, using only replicated timestamps. A new leader conservatively waits a
full inherited TTL from its own no-op before allowing expiry. Failover can
therefore delay acquisition. Explicit release and renewal remain available
to the owner after the no-op applies.

## Raft peer HTTP API

Both peer endpoints accept `POST` with `Content-Type: application/json` on
the same `http_bind` listener as the client API. **Restrict `/raft/` to cluster
members.** These requests can change terms, votes, and logs. The node does
not authenticate peers or provide TLS.

`POST /raft/request-vote` asks a peer for its vote:

```json
{"term":3,"candidate_id":2,"last_log_index":0,"last_log_term":0}
```

The reply is `{"term":3,"vote_granted":true}`. A denied vote also returns
HTTP 200, with `vote_granted:false` and the peer's current term.

`POST /raft/append-entries` replicates a batch or sends a heartbeat:

```json
{
  "term":3,"leader_id":2,"leader_http_port":8080,
  "prev_log_index":0,"prev_log_term":0,"leader_commit":1,
  "entries":[{"term":3},{"term":3,"command":{"op":"query","key":"k","value":42}}]
}
```

Use `entries:[]` for a heartbeat. Omitting `command` marks a no-op;
`"command":null` carries a JSON null command. A successful reply looks like
`{"term":3,"success":true,"conflict_index":0,"conflict_term":0}`.
Stale terms and log mismatches return HTTP 200 with `success:false`. For a
conflicting prefix, `conflict_index` is the first index of `conflict_term`;
if the prefix is missing, it is the next available index and `conflict_term` is zero.

HTTP errors include 400 for malformed JSON, 413 for oversized bodies, 415 for
unsupported content types, 422 for invalid RPC fields or membership, 503 if
the Raft task is unavailable, and 504 if it times out. Vote requests and RPC
responses are limited to 4 KiB. AppendEntries allows 1 GiB plus 1 KiB for
JSON metadata.

## State machines

`src/state_machine.rs` defines the object-safe `StateMachine: Send` trait:

```rust
// Optional hook for attaching leader metadata before replication
fn prepare(&self, command: &mut serde_json::Value, context: ProposalContext) -> Result<(), CommandError>;
fn validate(&self, command: &serde_json::Value) -> Result<(), CommandError>;
fn apply(&mut self, command: &serde_json::Value) -> Result<(), CommandError>;
fn state(&self) -> serde_json::Value;
// Optional, for a local point lookup:
fn get(&self, _key: &str) -> Option<&serde_json::Value> { None }
```

`Node::new(config)` and `Node::new_in_memory(config)` install a fresh
`KeyValueStore`. Applications can still inject another implementation, such as
`Counter` (which supports `{"op":"inc"}`, `{"op":"dec"}`, and `{"op":"reset"}`):

```rust
use raft::{node::Node, state_machine::{Counter, StateMachine}};

let machine: Box<dyn StateMachine> = Box::new(Counter::default());
let (node, sender, status) = Node::with_state_machine(config, machine).await?;
// For volatile storage: Node::in_memory_with_state_machine(config, machine).
```

Every member must use the **same initial state, implementation, and command
schema**. Validation must check syntax/schema independently of current state:
other accepted commands may still be awaiting commitment. Application must be
deterministic, fast, and free of external side effects. Application errors skip
the requested mutation and consume the committed entry. Lease expiration can
still retire a token as replicated time advances. The library proposal
interface can request a state snapshot from the exact entry it submitted.
HTTP writes acknowledge application without taking a full snapshot.

Leaders and followers apply committed entries in index order. `last_applied`
tracks local application progress and can briefly lag `commit_index` during
bounded replay. On durable restart the machine and `last_applied` start fresh;
the committed prefix is replayed **only as commitment is established by Raft**.
The entire stored tail is not assumed committed. No separate machine snapshot
or durable application index is maintained. In-memory mode also loses the log,
so it starts with an empty store.

**Compatibility:** existing counter journals still require `Counter`. To start
a key-value cluster, configure fresh data directories or migrate the application
history before switching state machines. An incompatible committed command
stops the node with an error; uncommitted incompatible suffixes can still be
repaired by a valid leader. Existing KV entries remain readable.
Upgrade the whole cluster before using CAS or leases.

## Configuration and durability

The filesystem guarantees below apply to the default, disk-backed mode.

YAML configuration contains all members, **including the local node**. Example:

```yaml
node_id: 1
http_bind: 0.0.0.0:8080
data_dir: data/node-1
heartbeat_interval_ms: 150
election_timeout_min_ms: 750
election_timeout_max_ms: 1500
rpc_timeout_ms: 300
nodes:
  - id: 1
    address: http://node1:8080
  - id: 2
    address: http://node2:8080
  - id: 3
    address: http://node3:8080
```

`http_bind` defaults to `0.0.0.0:8080`. **Upgrade all members together**:
the JSON peer protocol is incompatible with earlier gRPC nodes. Remove any
`grpc_bind` setting and point peer URLs or port forwards at each node's HTTP
port. Existing journal and voting state formats are unchanged.

The timing fields shown above are the defaults. IDs must be unique,
positive integers and peer addresses must be unique `http://host[:port]`
base URLs without a path or query. Unknown
YAML fields, invalid membership, and invalid timing are rejected at startup.
Choose timeouts well above expected network latency and storage sync latency;
the minimum election timeout must exceed three heartbeat intervals and the RPC
timeout. Timeouts affect availability, while durable voting protects election
safety. Membership and node IDs must match on every node.

CLI overrides: `--node-id` (`RAFT_NODE_ID`), `--data-dir` (`RAFT_DATA_DIR`), and
`--config` (`RAFT_CONFIG_PATH`, default `config.yaml`). Relative data paths are
relative to the process working directory. Each node needs its own durable
directory. `hard-state.json` stores its term, vote, node ID, and member IDs.
Writes sync a temporary file, rename it atomically, then sync the directory
before sending a vote or publishing a changed term. An OS file lock prevents
concurrent use. Corruption, mismatched identity/membership, and persistence
failure stop the node instead of resetting its voting history. Preserve this
directory across restarts, including container replacement.

`log.journal` stores checksummed, length-framed suffix mutations. Appending a
replacement suffix is one frame, so interrupted writes never expose only its
truncation. Each accepted batch is synced before acknowledging AppendEntries;
the leader also syncs its local entries before counting them toward a quorum.
Recovery discards only an incomplete trailing frame and rejects complete corrupt
frames. Existing election-only directories are accepted as empty logs while
preserving their terms and votes. Preserve **both** files; do not edit or remove
durable state. Storage errors stop the node rather than acknowledging unsafe
writes.

Replication batches up to 64 entries using a 128 KiB target. A command that
exceeds the batch budget is sent by itself. Each peer has at most one data
append outstanding. While an RPC is pending or waiting for retry, the leader
can send one independent heartbeat per peer at a time. These heartbeats do not
acknowledge entries. Conflict-term hints accelerate catch-up. Large appends allow at
least three minutes per RPC.

Start a Docker cluster with modern Docker Compose v2 or newer:

```bash
NODE_COUNT=3 docker compose up --build -d
docker compose logs -f raft
docker compose port --index 1 raft 8080
# Query the host port returned above, e.g.:
curl 'http://127.0.0.1:32768/query?key=example'
docker compose down
```

`NODE_COUNT` defaults to 3 and sets `deploy.replicas` as well as the generated
membership. Keep the same value for subsequent Compose commands, or set it in
`.env`. Odd cluster sizes are usually preferred; 3 nodes tolerate 1 failure,
5 tolerate 2. A single node works, too.

`SYNCHRONOUS_COMMIT` defaults to `true`. Set `SYNCHRONOUS_COMMIT=false` in your
environment or `.env` to start the Compose nodes with `--asynchronous-commit`.

The separate `config-generator` container runs
[generate-config.sh](docker/generate-config.sh), writes a shared YAML file, and
prepares data directories for the runtime UID. Nodes start only after it exits
successfully. Compose container names `<project>-raft-<index>` provide individual
peer addresses; each entrypoint matches its IP to these DNS names to determine
its stable node ID. The project name can be changed with `docker compose -p ...`
or `COMPOSE_PROJECT_NAME`.

Each node uses `/data/node-<id>` in the state volume. Compose publishes the
client and peer APIs on one automatically assigned loopback port per replica.
Health checks report whether the REST server responds,
including on a follower or a node without a quorum.

## Diagnostic logging

Logs go to stderr by default. Use `--log-file <name>` to create a file or
append to it across restarts. Relative paths start at the working directory.
The parent directory must exist. If the file cannot be opened, the node reports
the error on stderr and exits. Choose a separate file for each node, distinct
from the configuration and Raft state files.

```bash
RUST_LOG=raft=debug ./target/debug/raft --config config/node1.yaml --log-file node1.log
```

`RUST_LOG` controls verbosity for either destination:

- `info` (default): lifecycle, elections, leader changes, and client POST
  routes with HTTP status and elapsed time. Warnings include peer outages and
  recovery of an incomplete journal frame. Fatal errors are logged at `error`.
- `raft=debug`: also log reads, proposals, commit and application results,
  vote RPCs, replication batches, conflicts, and retries.
- `raft=trace`: also log routine heartbeats, command sizes, and journal syncs.

Request logs omit query strings and bodies, including keys, values, and lease tokens.

## Tests

```bash
cargo test --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
cargo fmt --all --check
```

Tests cover log matching, current-term majority commitment, stale responses,
single-node operation, interrupted writes/corruption, REST validation, follower
catch-up, leader replacement, divergent suffix repair, and cluster restarts.
CAS and lease tests exercise contention, partitions, redirects, stale releases,
fractional TTLs, token retirement, and durable replay.
In-memory tests cover RPCs, commitment, partition healing, fresh state on
recreation, and leaving missing, locked, or unusable state paths untouched.
State-machine tests cover counter validation, overflow, per-entry responses under
concurrency, follower application, replay, canceled clients, no-ops, and custom
trait implementations.

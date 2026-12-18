# Raft replicated log in Rust

A small Raft node using Tokio, tonic/prost gRPC, Axum, and
`log`/`env_logger`. The cluster has fixed membership. Each node starts as a
follower, uses a randomized election timeout, votes once per term, and becomes
leader after receiving a strict majority of the configured members' votes.

The gRPC service has `RequestVote` and `AppendEntries`. Empty AppendEntries
requests serve as heartbeats; nonempty requests replicate JSON commands. Logs,
terms, and votes survive restarts by default. Committed commands are applied to
a pluggable state machine; the default is a JSON key-value store.
Snapshots, log compaction, membership changes, client deduplication, and
linearizable reads are not implemented. The entire log is retained in memory;
in disk-backed mode, the journal also grows on disk.

Run locally with Rust 1.88 or newer (a vendored `protoc` is used automatically):

```bash
cargo build --locked
# Run each command in a separate terminal.
RUST_LOG=info ./target/debug/raft --config config/node1.yaml
RUST_LOG=info ./target/debug/raft --config config/node2.yaml
RUST_LOG=info ./target/debug/raft --config config/node3.yaml
curl 'http://127.0.0.1:8081/query?key=example'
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

The [OpenAPI document](openapi/client_openapi.json) describes the client API.
Set a key on the leader's HTTP port:

```bash
curl -i http://127.0.0.1:8082/query \
  -H 'Content-Type: application/json' \
  -d '{"key":"example","value":{"count":1}}'
# HTTP 200: {"key":"example","value":{"count":1}}
```

Both fields are required. A value can be any JSON value, including `true`,
`false`, and `null`. Writing the same key again replaces its value.

`POST /query` returns **200 only after the entry is replicated to a strict
majority, committed, and applied locally**. Replicas sync to disk in the default
mode; in-memory replicas acknowledge volatile storage instead. A follower
returns **409** with
`{"error":"not_leader","leader_id":2}` (or a null leader ID). There is no
automatic forwarding. If leadership is lost or the commit wait expires,
**504** with `error: "outcome_unknown"` means the entry **may still commit**.
Retrying can produce duplicate log entries. **503** indicates a busy or
unavailable node. Invalid requests return **422** with a JSON `detail` array;
oversized HTTP bodies return **413**.

By default, the leader starts replicating client entries as soon as they are
appended. With `--asynchronous-commit`, entries are released for replication in
batches at the regular Raft heartbeat interval. Client requests still wait for
quorum commitment and local application in either mode.

All state machines' commands are limited to 1 GiB of compact JSON and 64 nesting
levels. The entire HTTP request body, including `key`, `value`, and whitespace,
must fit within 1 GiB (1,073,741,824 bytes). The commit wait is five seconds for
ordinary writes and six minutes for commands over 128 KiB. At most 128 client
proposals can wait for commitment on a node. Large commands are buffered in
memory and retained in the log, so allow memory and disk space on every replica.

Read a key or inspect the log on any node, including followers:

```bash
curl 'http://127.0.0.1:8082/query?key=example'
# {"key":"example","value":{"count":1}}
curl http://127.0.0.1:8082/log
# [{"key":"example","value":{"count":1}}]
```

`GET /query` requires a nonempty `key` and reads the node's locally applied state.
A missing key returns `{"key":"example","value":null}`, the same response as a
stored null value. Reads are not linearizable: a follower can lag, and after a
restart the state is rebuilt as Raft reestablishes commitment.

`GET /log` returns every key-value command in the node's local log in index order,
including uncommitted writes. Uncommitted entries can later be replaced. Raft
no-ops are omitted from this response and never reach the state machine.

## State machines

`src/state_machine.rs` defines the object-safe `StateMachine: Send` trait:

```rust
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
deterministic, fast, and free of external side effects. An application error must
leave state unchanged; it consumes the committed entry and is reported to its
client with that entry's state. The library proposal interface can request a
state snapshot from the exact entry it submitted. HTTP writes acknowledge
application without taking a full snapshot on success.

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
repaired by a valid leader. The journal and wire log formats are unchanged.

## Configuration and durability

The filesystem guarantees below apply to the default, disk-backed mode.

YAML configuration contains all members, **including the local node**. Example:

```yaml
node_id: 1
grpc_bind: 0.0.0.0:50051
http_bind: 0.0.0.0:8080
data_dir: data/node-1
heartbeat_interval_ms: 150
election_timeout_min_ms: 750
election_timeout_max_ms: 1500
rpc_timeout_ms: 300
nodes:
  - id: 1
    address: http://node1:50051
  - id: 2
    address: http://node2:50051
  - id: 3
    address: http://node3:50051
```

The timing and bind fields shown above are the defaults. IDs must be unique,
positive integers and peer addresses must be unique HTTP gRPC URLs. Unknown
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
append outstanding; the leader can send separate heartbeats while a large append
is in progress. Conflict-term hints accelerate catch-up. Large appends allow at
least three minutes per RPC. The gRPC limit allows 1 GiB plus room for protobuf
metadata. Upgrade all replicas before sending commands that exceed the earlier
limits or use a boolean value. Membership is trusted;
there is no authentication or TLS, so use a private network. The RPC change
replaces Heartbeat rather than supporting rolling upgrades from election-only
nodes: upgrade all nodes together.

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

Each node uses `/data/node-<id>` in the state volume. HTTP is published on a
separate automatically assigned loopback port for every replica, and gRPC stays
on the Compose network. Health checks report whether the REST server responds,
including on a follower or a node without a quorum.

Logging uses `RUST_LOG`, for example `RUST_LOG=raft=debug` or
`RUST_LOG=raft=trace`. `info` reports lifecycle and role/term/leader transitions,
`warn` reports invalid requests and new peer outages, `debug` reports votes and
continued failures, `trace` reports heartbeats and local HTTP reads, and `error`
reports fatal failures.

## Tests

```bash
cargo test --locked --all-targets
cargo clippy --locked --all-targets -- -D warnings
cargo fmt --all --check
```

Tests cover log matching, current-term majority commitment, stale responses,
single-node operation, interrupted writes/corruption, REST validation, follower
catch-up, leader replacement, divergent suffix repair, and cluster restarts.
In-memory tests cover RPCs, commitment, partition healing, fresh state on
recreation, and leaving missing, locked, or unusable state paths untouched.
State-machine tests cover counter validation, overflow, per-entry responses under
concurrency, follower application, replay, canceled clients, no-ops, and custom
trait implementations.

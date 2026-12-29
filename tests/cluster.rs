//! Real HTTP transport with durable or volatile nodes and controllable partitions.
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{Request as HttpRequest, StatusCode},
    middleware::{Next, from_fn_with_state},
    response::{IntoResponse, Response},
};
use raft::{
    config::{Config, Peer},
    election::{Role, Status},
    node::{ClientError, Inbound, LogPage, Node, Proposal},
    replication::{MAX_BATCH_BYTES, MAX_RPC_BYTES},
    transport,
};
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

async fn request(
    app: Router,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let request = HttpRequest::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .body(body.map_or_else(Body::empty, |value| Body::from(value.to_string())))
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let json = serde_json::from_slice(
        &to_bytes(response.into_body(), 16 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    (status, json)
}

// Cut links between two groups while all nodes and their timers keep running.
#[derive(Clone)]
struct Network {
    id: u64,
    partition: Arc<AtomicU64>,
    append_delay_ms: Arc<AtomicU64>,
}

async fn simulate_network(State(network): State<Network>, request: Request, next: Next) -> Response {
    let group = network.partition.load(Ordering::SeqCst);
    let delay = network.append_delay_ms.load(Ordering::SeqCst);
    if group == 0 && delay == 0 {
        return next.run(request).await;
    }
    let (parts, body) = request.into_parts();
    let bytes = to_bytes(body, MAX_RPC_BYTES).await.unwrap();
    if group != 0 {
        let rpc: Value = serde_json::from_slice(&bytes).unwrap();
        let remote = rpc["candidate_id"].as_u64().or_else(|| rpc["leader_id"].as_u64()).unwrap();
        if ((group >> network.id) & 1) != ((group >> remote) & 1) {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    }
    // Delay data replication but let empty heartbeats travel normally.
    if delay != 0 && (bytes.len() > MAX_BATCH_BYTES
        || serde_json::from_slice::<Value>(&bytes).unwrap()["entries"]
            .as_array().is_some_and(|entries| !entries.is_empty())) {
        sleep(Duration::from_millis(delay)).await;
    }
    next.run(Request::from_parts(parts, Body::from(bytes))).await
}

struct Running {
    sender: mpsc::Sender<Inbound>,
    status: watch::Receiver<Status>,
    token: CancellationToken,
    tasks: JoinSet<Result<()>>,
}

struct Cluster {
    _dir: TempDir,
    configs: Vec<Config>,
    running: Vec<Option<Running>>,
    partition: Arc<AtomicU64>,
    append_delay_ms: Arc<AtomicU64>,
    in_memory: bool,
}

impl Cluster {
    async fn new(count: usize) -> Self {
        Self::with_memory(count, false).await
    }

    async fn with_memory(count: usize, in_memory: bool) -> Self {
        let dir = tempdir().unwrap();
        let mut listeners = Vec::new();
        for _ in 0..count {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let peers: Vec<_> = listeners
            .iter()
            .enumerate()
            .map(|(i, listener)| Peer {
                id: i as u64 + 1,
                address: format!("http://{}", listener.local_addr().unwrap()),
            })
            .collect();
        let configs = listeners
            .iter()
            .enumerate()
            .map(|(i, listener)| Config {
                node_id: Some(i as u64 + 1),
                http_bind: listener.local_addr().unwrap(),
                data_dir: dir.path().join(format!("node-{}", i + 1)),
                nodes: peers.clone(),
                heartbeat_interval_ms: 40,
                election_timeout_min_ms: 400,
                election_timeout_max_ms: 700,
                rpc_timeout_ms: 150,
                ..Config::default()
            })
            .collect();
        let mut cluster = Self {
            _dir: dir,
            configs,
            running: (0..count).map(|_| None).collect(),
            partition: Arc::new(AtomicU64::new(0)),
            append_delay_ms: Arc::new(AtomicU64::new(0)),
            in_memory,
        };
        for (i, listener) in listeners.into_iter().enumerate() {
            cluster.start_with(i, listener).await;
        }
        cluster
    }

    async fn start_with(&mut self, i: usize, listener: TcpListener) {
        let config = self.configs[i].clone();
        let (node, sender, status) = if self.in_memory {
            Node::new_in_memory(config).await
        } else {
            Node::new(config).await
        }
        .unwrap();
        let token = CancellationToken::new();
        let mut tasks = JoinSet::new();
        let child = token.clone();
        tasks.spawn(async move { node.run(child).await });
        let network = Network {
            id: i as u64 + 1,
            partition: self.partition.clone(),
            append_delay_ms: self.append_delay_ms.clone(),
        };
        let peers = transport::router(sender.clone(), self.configs[i].rpc_timeout())
            .layer(from_fn_with_state(network, simulate_network));
        let app = raft::api::router(status.clone(), sender.clone()).merge(peers);
        tasks.spawn(transport::serve(listener, app, token.clone()));
        self.running[i] = Some(Running {
            sender,
            status,
            token,
            tasks,
        });
    }

    async fn start(&mut self, i: usize) {
        assert!(self.running[i].is_none());
        let listener = TcpListener::bind(self.configs[i].http_bind).await.unwrap();
        self.start_with(i, listener).await;
    }

    async fn stop(&mut self, i: usize) {
        if let Some(mut running) = self.running[i].take() {
            running.token.cancel();
            timeout(Duration::from_secs(3), async {
                while let Some(result) = running.tasks.join_next().await {
                    result.unwrap().unwrap();
                }
            })
            .await
            .expect("node shutdown stalled");
        }
    }

    fn sender(&self, i: usize) -> mpsc::Sender<Inbound> {
        self.running[i].as_ref().unwrap().sender.clone()
    }

    fn api(&self, i: usize) -> Router {
        let running = self.running[i].as_ref().unwrap();
        raft::api::router(running.status.clone(), running.sender.clone())
    }

    async fn leader(&self) -> usize {
        self.leader_at_least(0).await
    }

    async fn leader_at_least(&self, min_term: u64) -> usize {
        timeout(Duration::from_secs(10), async {
            loop {
                let mut leaders: Vec<_> = self
                    .running
                    .iter()
                    .enumerate()
                    .filter_map(|(i, node)| {
                        let status = node.as_ref()?.status.borrow().clone();
                        (status.role == Role::Leader
                            && status.commit_index > 0
                            && status.current_term >= min_term)
                            .then_some((status.current_term, i))
                    })
                    .collect();
                leaders.sort_unstable();
                if let Some(&(_, i)) = leaders.last() {
                    return i;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("no leader elected")
    }

    async fn propose(&self, i: usize, command: Value) -> Proposal {
        let (reply, receiver) = oneshot::channel();
        self.sender(i)
            .send(Inbound::Propose(command, reply))
            .await
            .unwrap();
        timeout(Duration::from_secs(8), receiver)
            .await
            .expect("proposal did not commit")
            .unwrap()
            .unwrap()
    }

    // Inspect the full local history separately from the write-only HTTP log.
    async fn commands(&self, i: usize) -> Vec<Value> {
        let (reply, receiver) = oneshot::channel();
        self.sender(i)
            .send(Inbound::ReadCommands(reply))
            .await
            .unwrap();
        timeout(Duration::from_secs(3), receiver)
            .await
            .unwrap()
            .unwrap()
    }

    async fn logs(&self, i: usize) -> LogPage {
        let (reply, receiver) = oneshot::channel();
        self.sender(i)
            .send(Inbound::ReadLog {
                from: 1,
                limit: 100,
                reply,
            })
            .await
            .unwrap();
        timeout(Duration::from_secs(3), receiver)
            .await
            .unwrap()
            .unwrap()
    }

    async fn caught_up(&self, index: u64) {
        timeout(Duration::from_secs(10), async {
            loop {
                let mut all = true;
                for i in 0..self.running.len() {
                    if self.running[i].is_some() {
                        let page = self.logs(i).await;
                        all &= page.commit_index >= index
                            && self.running[i]
                                .as_ref()
                                .unwrap()
                                .status
                                .borrow()
                                .last_applied
                                >= index;
                    }
                }
                if all {
                    return;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("followers did not catch up");
    }

    async fn shutdown(&mut self) {
        for i in 0..self.running.len() {
            self.stop(i).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicates_batches_catches_up_offline_follower_and_recovers_cluster() {
    let mut cluster = Cluster::new(3).await;
    let leader = cluster.leader().await;
    let lagging = (leader + 1) % 3;
    cluster.stop(lagging).await;
    let mut last = 0;
    // More than a single count-bounded batch.
    for n in 1..=70 {
        let proposal = cluster
            .propose(leader, json!({"key":"count","value":n}))
            .await;
        assert_eq!(proposal.state, json!({"count":n}));
        last = proposal.index;
    }
    let expected = serde_json::to_value(cluster.logs(leader).await.entries).unwrap();
    cluster.start(lagging).await;
    cluster.caught_up(last).await;
    for i in 0..3 {
        assert_eq!(
            serde_json::to_value(cluster.logs(i).await.entries).unwrap(),
            expected
        );
    }

    cluster.shutdown().await;
    for i in 0..3 {
        cluster.start(i).await;
    }
    let new_leader = cluster.leader().await;
    let command = json!({"key":"after_restart","value":"ok"});
    let proposal = cluster.propose(new_leader, command.clone()).await;
    assert_eq!(proposal.state, json!({"count":70,"after_restart":"ok"}));
    cluster.caught_up(proposal.index).await;
    for i in 0..3 {
        let page = cluster.logs(i).await;
        assert_eq!(
            serde_json::to_value(&page.entries[..last as usize]).unwrap(),
            expected
        );
        assert_eq!(
            page.entries[(proposal.index - 1) as usize].command,
            Some(command.clone())
        );
    }
    assert_eq!(
        request(cluster.api(new_leader), "GET", "/query?key=count", None).await,
        (StatusCode::OK, json!({"key":"count","value":70}))
    );
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_rest_write_survives_slow_replication_follower_catchup_and_restart() {
    let mut cluster = Cluster::new(3).await;
    let leader = cluster.leader().await;
    let follower = (leader + 1) % 3;
    let lagging = (leader + 2) % 3;
    let term = cluster.logs(leader).await.current_term;
    cluster.stop(lagging).await;
    // Longer than both the normal RPC timeout and election timeout.
    cluster.append_delay_ms.store(950, Ordering::SeqCst);
    let pair =
        json!({"key":"large","value":{"payload":"x".repeat(5 * 1024 * 1024),"enabled":true}});
    let index = timeout(
        Duration::from_secs(10),
        write(cluster.api(leader), "/query", pair.clone()),
    )
    .await
    .unwrap();
    let page = cluster.logs(leader).await;
    assert_eq!(page.current_term, term);
    assert_eq!(page.last_log_index, index);
    cluster.caught_up(index).await;
    assert_eq!(
        request(cluster.api(leader), "GET", "/query?key=large", None).await,
        (StatusCode::OK, pair.clone())
    );
    assert_eq!(
        request(cluster.api(follower), "GET", "/log", None).await,
        (StatusCode::OK, json!([pair]))
    );

    cluster.append_delay_ms.store(0, Ordering::SeqCst);
    cluster.start(lagging).await;
    cluster.caught_up(index).await;
    assert_eq!(
        request(cluster.api(lagging), "GET", "/log", None).await,
        (StatusCode::OK, json!([pair]))
    );
    let replacement = json!({"nested":[false,{"payload":"y".repeat(3 * 1024 * 1024)}]});
    let cas_index = timeout(
        Duration::from_secs(15),
        write(
            cluster.api(leader),
            "/cas",
            json!({
                "key":"large", "expected":pair["value"], "new":replacement
            }),
        ),
    )
    .await
    .unwrap();
    cluster.caught_up(cas_index).await;
    cluster.shutdown().await;
    for i in 0..3 {
        cluster.start(i).await;
    }
    let new_leader = cluster.leader_at_least(term + 1).await;
    cluster.caught_up(cas_index + 1).await;
    assert_eq!(
        request(cluster.api(new_leader), "GET", "/query?key=large", None).await,
        (StatusCode::OK, json!({"key":"large","value":replacement}))
    );
    assert_eq!(
        request(cluster.api(new_leader), "GET", "/log", None).await,
        (StatusCode::OK, json!([pair]))
    );
    assert_eq!(
        cluster.commands(new_leader).await,
        vec![
            pair.clone(),
            json!({"op":"cas","key":"large","expected":pair["value"],"new":replacement})
        ]
    );
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_quorum_never_succeeds_and_new_leader_repairs_divergent_suffix() {
    check_partition_recovery(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_memory_cluster_replicates_and_heals_partitions_without_state_files() {
    check_partition_recovery(true).await;
}

async fn check_partition_recovery(in_memory: bool) {
    let mut cluster = Cluster::with_memory(3, in_memory).await;
    let old = cluster.leader().await;
    let base_command = json!({"key":"value","value":1});
    let base = cluster.propose(old, base_command.clone()).await;
    assert_eq!(base.state, json!({"value":1}));
    cluster.caught_up(base.index).await;
    let old_term = cluster.running[old]
        .as_ref()
        .unwrap()
        .status
        .borrow()
        .current_term;
    cluster.partition.store(1 << (old + 1), Ordering::SeqCst);
    let (reply, mut receiver) = oneshot::channel();
    let uncommitted = json!({"key":"discarded","value":7});
    cluster
        .sender(old)
        .send(Inbound::Propose(uncommitted.clone(), reply))
        .await
        .unwrap();
    let page = cluster.logs(old).await;
    assert_eq!(page.last_log_index, base.index + 1);
    assert_eq!(page.commit_index, base.index);
    assert!(matches!(
        receiver.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert_eq!(
        page.entries.last().unwrap().command.as_ref(),
        Some(&uncommitted)
    );
    assert_eq!(
        request(cluster.api(old), "GET", "/query?key=discarded", None).await,
        (StatusCode::NOT_FOUND, json!({"error":"not_found"}))
    );
    // A CAS that matches the isolated leader's state must still wait for quorum.
    let cas = tokio::spawn(request(
        cluster.api(old),
        "POST",
        "/cas",
        Some(json!({"key":"value","expected":1,"new":99})),
    ));
    timeout(Duration::from_secs(2), async {
        while cluster.logs(old).await.last_log_index < base.index + 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!cas.is_finished());
    assert_eq!(
        request(cluster.api(old), "GET", "/log", None).await,
        (StatusCode::OK, json!([base_command, uncommitted]))
    );
    assert_eq!(
        cluster.commands(old).await.last(),
        Some(&json!({"op":"cas","key":"value","expected":1,"new":99}))
    );
    let leader = cluster.leader_at_least(old_term + 1).await;
    let inherited = cluster
        .propose(leader, json!({"key":"value","value":2}))
        .await;
    assert_eq!(inherited.state, json!({"value":2}));
    let committed = cluster
        .propose(leader, json!({"key":"value","value":0}))
        .await;
    assert_eq!(committed.state, json!({"value":0}));
    assert!(matches!(
        receiver.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    cluster.partition.store(0, Ordering::SeqCst);
    assert_eq!(
        cas.await.unwrap(),
        (StatusCode::CONFLICT, json!({"error":"entry_lost"}))
    );
    assert!(matches!(
        timeout(Duration::from_secs(5), receiver)
            .await
            .unwrap()
            .unwrap(),
        Err(ClientError::OutcomeUnknown)
    ));
    cluster.caught_up(committed.index).await;
    let expected = serde_json::to_value(cluster.logs(leader).await.entries).unwrap();
    for i in 0..3 {
        let page = cluster.logs(i).await;
        assert_eq!(serde_json::to_value(&page.entries).unwrap(), expected);
        assert_eq!(
            page.entries[(base.index - 1) as usize].command,
            Some(base_command.clone())
        );
        assert!(
            !page
                .entries
                .iter()
                .any(|entry| entry.command.as_ref() == Some(&uncommitted))
        );
    }
    cluster.shutdown().await;
    if in_memory {
        assert_eq!(std::fs::read_dir(cluster._dir.path()).unwrap().count(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn followers_redirect_all_routes_to_the_leader_without_appending() {
    let mut cluster = Cluster::new(3).await;
    let leader = cluster.leader().await;
    let index = cluster.logs(leader).await.last_log_index;
    cluster.caught_up(index).await;
    for i in (0..3).filter(|&i| i != leader) {
        for (method, path, body) in [
            ("GET", "/query?key=a%2Bb%20c", Value::Null),
            ("POST", "/query", json!({"key":"test","value":false})),
            (
                "POST",
                "/cas",
                json!({"key":"test","expected":false,"new":1}),
            ),
            (
                "POST",
                "/lock",
                json!({"key":"test","owner_id":"a","ttl":1}),
            ),
            ("POST", "/release", json!({"key":"test","owner_id":"a"})),
        ] {
            let response = cluster
                .api(i)
                .oneshot(
                    HttpRequest::builder()
                        .method(method)
                        .uri(path)
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
            assert_eq!(
                response.headers()["location"],
                format!("http://{}{path}", cluster.configs[leader].http_bind)
            );
        }
        assert_eq!(cluster.logs(i).await.last_log_index, index);
    }
    cluster.shutdown().await;
}

async fn write(app: Router, path: &str, body: Value) -> u64 {
    let (status, response) = request(app, "POST", path, Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    let index = response["leader_log_index"].as_u64().unwrap();
    assert_eq!(response, json!({"leader_log_index":index}));
    index
}

async fn rejected(app: Router, path: &str, body: Value, code: &str) {
    assert_eq!(
        request(app, "POST", path, Some(body)).await,
        (StatusCode::PRECONDITION_FAILED, json!({"error":code}))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_acknowledge_the_exact_applied_entry() {
    let mut cluster = Cluster::with_memory(3, true).await;
    let leader = cluster.leader().await;
    let mut requests = JoinSet::new();
    let count = 105;
    for n in 0..count {
        let app = cluster.api(leader);
        requests.spawn(async move {
            let index = write(app, "/query", json!({"key":"test","value":n})).await;
            (index, n)
        });
    }
    let mut applied = std::collections::BTreeMap::new();
    while let Some(result) = requests.join_next().await {
        let (index, n) = result.unwrap();
        assert!(applied.insert(index, n).is_none());
    }
    let (&last, &value) = applied.last_key_value().unwrap();
    cluster.caught_up(last).await;
    let expected: Vec<_> = applied
        .values()
        .map(|n| json!({"key":"test","value":n}))
        .collect();
    for i in 0..3 {
        let (status, log) = request(cluster.api(i), "GET", "/log", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(log.as_array().unwrap(), &expected);
    }
    assert_eq!(
        request(cluster.api(leader), "GET", "/query?key=test", None).await,
        (StatusCode::OK, json!({"key":"test","value":value}))
    );
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn diagnostic_log_keeps_only_plain_writes_across_mixed_history_and_failover() {
    let mut cluster = Cluster::with_memory(3, true).await;
    let leader = cluster.leader().await;
    let app = cluster.api(leader);
    let cas = json!({"key":"k","expected":null,"new":1});
    assert_eq!(
        request(app.clone(), "POST", "/cas", Some(cas.clone()))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    write(app.clone(), "/query", json!({"key":"k","value":null})).await;
    write(app.clone(), "/cas", cas.clone()).await;
    rejected(app.clone(), "/cas", cas, "mismatch").await;
    let lease = json!({"key":"k","owner_id":"token","ttl":60});
    write(app.clone(), "/lock", lease.clone()).await;
    let last = write(app, "/release", lease).await;
    cluster.caught_up(last).await;

    let term = cluster.logs(leader).await.current_term;
    cluster.partition.store(1 << (leader + 1), Ordering::SeqCst);
    let next = cluster.leader_at_least(term + 1).await;
    let last = write(
        cluster.api(next),
        "/query",
        json!({"key":"k","value":false}),
    )
    .await;
    cluster.partition.store(0, Ordering::SeqCst);
    cluster.caught_up(last).await;

    for i in 0..3 {
        assert_eq!(
            request(cluster.api(i), "GET", "/log", None).await,
            (
                StatusCode::OK,
                json!([
                    {"key":"k","value":null},
                    {"key":"k","value":false}
                ])
            )
        );
    }
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cas_counter_keeps_progress_when_data_appends_stall() {
    let mut cluster = Cluster::with_memory(3, true).await;
    let leader = cluster.leader().await;
    let app = cluster.api(leader);
    let initial = write(app.clone(), "/query", json!({"key":"count","value":0})).await;
    cluster.caught_up(initial).await;
    let term = cluster.logs(leader).await.current_term;

    // Hold back ordinary data RPCs longer than the maximum election timeout.
    // Heartbeats must maintain leadership without acknowledging those entries.
    cluster.append_delay_ms.store(1500, Ordering::SeqCst);
    let mut clients = JoinSet::new();
    for _ in 0..10 {
        let app = app.clone();
        clients.spawn(async move {
            let mut successes = 0;
            while successes < 20 {
                let (status, body) = request(app.clone(), "GET", "/query?key=count", None).await;
                assert_eq!(status, StatusCode::OK, "{body}");
                let n = body["value"].as_u64().unwrap();
                let cas = json!({"key":"count","expected":n,"new":n+1});
                let (status, body) = request(app.clone(), "POST", "/cas", Some(cas)).await;
                match status {
                    StatusCode::OK => successes += 1,
                    StatusCode::PRECONDITION_FAILED => assert_eq!(body, json!({"error":"mismatch"})),
                    _ => panic!("CAS {n} failed with {status}: {body}"),
                }
            }
        });
    }
    sleep(Duration::from_millis(950)).await;
    cluster.append_delay_ms.store(0, Ordering::SeqCst);
    let stalled = cluster.logs(leader).await;
    assert_eq!(stalled.commit_index, initial);
    assert!(stalled.last_log_index > initial);
    assert_eq!(stalled.current_term, term);
    timeout(Duration::from_secs(15), async {
        while let Some(result) = clients.join_next().await {
            result.unwrap();
        }
    }).await.unwrap();
    assert_eq!(
        request(app, "GET", "/query?key=count", None).await,
        (StatusCode::OK, json!({"key":"count","value":200}))
    );
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cas_checks_the_committed_value_and_replays_the_only_winner() {
    let mut cluster = Cluster::new(3).await;
    let leader = cluster.leader().await;
    let app = cluster.api(leader);
    let absent = (StatusCode::NOT_FOUND, json!({"error":"not_found"}));
    assert_eq!(
        request(
            app.clone(),
            "POST",
            "/cas",
            Some(json!({"key":"k","expected":null,"new":1}))
        )
        .await,
        absent
    );
    assert_eq!(
        request(app.clone(), "GET", "/query?key=k", None).await,
        absent
    );
    let pair = json!({"key":"k","value":null});
    let put = write(app.clone(), "/query", pair.clone()).await;
    assert_eq!(
        request(app.clone(), "GET", "/query?key=k", None).await,
        (StatusCode::OK, pair)
    );
    let cas = write(
        app.clone(),
        "/cas",
        json!({"key":"k","expected":null,"new":false}),
    )
    .await;
    assert!(cas > put);
    rejected(
        app.clone(),
        "/cas",
        json!({"key":"k","expected":0,"new":null}),
        "mismatch",
    )
    .await;

    let mut tasks = JoinSet::new();
    for n in 1..=24 {
        let app = app.clone();
        tasks.spawn(async move {
            let result = request(
                app,
                "POST",
                "/cas",
                Some(json!({"key":"k","expected":false,"new":n})),
            )
            .await;
            (n, result)
        });
    }
    let mut winner = None;
    while let Some(result) = tasks.join_next().await {
        let (n, (status, response)) = result.unwrap();
        if status == StatusCode::OK {
            assert!(winner.replace(n).is_none());
            let index = response["leader_log_index"].as_u64().unwrap();
            let log = cluster.logs(leader).await;
            assert_eq!(
                log.entries[index as usize - 1].command.as_ref().unwrap()["new"],
                n
            );
        } else {
            assert_eq!(
                (status, response),
                (StatusCode::PRECONDITION_FAILED, json!({"error":"mismatch"}))
            );
        }
    }
    let winner = winner.unwrap();
    cluster
        .caught_up(cluster.logs(leader).await.last_log_index)
        .await;
    cluster.shutdown().await;
    for i in 0..3 {
        cluster.start(i).await;
    }
    let new_leader = cluster.leader().await;
    let app = cluster.api(new_leader);
    assert_eq!(
        request(app.clone(), "GET", "/query?key=k", None).await,
        (StatusCode::OK, json!({"key":"k","value":winner}))
    );
    write(app, "/cas", json!({"key":"k","expected":winner,"new":null})).await;
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leases_survive_leader_changes_and_do_not_block_kv() {
    let mut cluster = Cluster::new(3).await;
    let old = cluster.leader().await;
    let app = cluster.api(old);
    let owner = json!({"key":"k","owner_id":"a","ttl":86400});
    let other = json!({"key":"k","owner_id":"b","ttl":10});
    let index = write(app.clone(), "/lock", owner.clone()).await;
    assert!(write(app.clone(), "/lock", owner.clone()).await > index);
    write(app.clone(), "/query", json!({"key":"k","value":true})).await;
    write(
        app.clone(),
        "/cas",
        json!({"key":"k","expected":true,"new":"ok"}),
    )
    .await;
    rejected(app, "/release", other.clone(), "owner_retired").await;
    cluster.stop(old).await;
    let new_leader = cluster.leader().await;
    let app = cluster.api(new_leader);
    // Wait for this term to commit before issuing lease requests.
    write(
        app.clone(),
        "/cas",
        json!({"key":"k","expected":"ok","new":null}),
    )
    .await;
    rejected(app.clone(), "/lock", other.clone(), "lease_held").await;
    write(app.clone(), "/release", owner.clone()).await;
    rejected(app.clone(), "/release", owner.clone(), "owner_retired").await;
    rejected(app.clone(), "/lock", owner.clone(), "owner_retired").await;
    let last = write(app.clone(), "/lock", other.clone()).await;
    cluster.start(old).await;
    cluster.caught_up(last).await;
    cluster.shutdown().await;
    for i in 0..3 {
        cluster.start(i).await;
    }
    let app = cluster.api(cluster.leader().await);
    rejected(app.clone(), "/lock", owner, "owner_retired").await;
    write(app, "/release", other).await;
    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn renewal_replaces_fractional_ttl_and_expiry_retires_the_token() {
    let mut cluster = Cluster::with_memory(1, true).await;
    let app = cluster.api(cluster.leader().await);
    let mut owner = json!({"key":"k","owner_id":"a","ttl":0.1});
    let next = json!({"key":"k","owner_id":"b","ttl":1});
    write(app.clone(), "/lock", owner.clone()).await;
    tokio::time::advance(Duration::from_millis(80)).await;
    owner["ttl"] = json!(0.25);
    write(app.clone(), "/lock", owner.clone()).await;
    tokio::time::advance(Duration::from_millis(249)).await;
    rejected(app.clone(), "/lock", next.clone(), "lease_held").await;
    tokio::time::advance(Duration::from_millis(1)).await;
    rejected(app.clone(), "/lock", owner.clone(), "owner_retired").await;
    write(app.clone(), "/lock", next).await;
    rejected(app, "/release", owner, "owner_retired").await;
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_locks_replicate_all_tokens_but_expose_none_in_the_write_log() {
    let mut cluster = Cluster::with_memory(3, true).await;
    let app = cluster.api(cluster.leader().await);
    let mut requests = JoinSet::new();
    for n in 0..16 {
        let app = app.clone();
        let body = json!({"key":"k","owner_id":format!("token-{n}"),"ttl":60});
        requests.spawn(async move {
            let response = request(app, "POST", "/lock", Some(body.clone())).await;
            (body, response)
        });
    }
    let mut winner = None;
    while let Some(result) = requests.join_next().await {
        let (body, (status, response)) = result.unwrap();
        if status == StatusCode::OK {
            assert!(winner.replace(body).is_none());
        } else {
            assert_eq!(
                (status, response),
                (
                    StatusCode::PRECONDITION_FAILED,
                    json!({"error":"lease_held"})
                )
            );
        }
    }
    assert_eq!(
        request(app.clone(), "GET", "/query?key=k", None).await,
        (StatusCode::NOT_FOUND, json!({"error":"not_found"}))
    );
    let winner = winner.unwrap();
    let last = write(app, "/release", winner.clone()).await;
    cluster.caught_up(last).await;
    let entries = cluster.commands(0).await;
    assert_eq!(entries.len(), 17);
    for n in 0..16 {
        let token = format!("token-{n}");
        assert!(entries[..16].iter().any(|entry| {
            entry["op"] == "lock"
                && entry["key"] == "k"
                && entry["owner_id"] == token
                && entry["ttl"] == 60
        }));
    }
    assert_eq!(entries[0]["owner_id"], winner["owner_id"]);
    assert_eq!(entries[16]["op"], "release");
    assert_eq!(entries[16]["key"], "k");
    assert_eq!(entries[16]["owner_id"], winner["owner_id"]);
    for i in 0..3 {
        assert_eq!(cluster.commands(i).await, entries);
        assert_eq!(
            request(cluster.api(i), "GET", "/log", None).await,
            (StatusCode::OK, json!([]))
        );
    }
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn booleans_round_trip_in_values_objects_and_the_local_log() {
    let mut cluster = Cluster::new(3).await;
    let leader = cluster.leader().await;
    let app = cluster.api(leader);
    let mut history = vec![];
    for value in [
        json!(true),
        json!(false),
        json!({"enabled":true,"nested":[false,null]}),
    ] {
        let pair = json!({"key":"flag","value":value});
        let index = write(app.clone(), "/query", pair.clone()).await;
        assert_eq!(
            request(app.clone(), "GET", "/query?key=flag", None).await,
            (StatusCode::OK, pair.clone())
        );
        history.push(pair);
        cluster.caught_up(index).await;
    }
    rejected(
        app.clone(),
        "/cas",
        json!({"key":"flag",
        "expected":{"enabled":1,"nested":[false,null]},"new":true}),
        "mismatch",
    )
    .await;
    let index = write(
        app.clone(),
        "/cas",
        json!({"key":"flag",
        "expected":{"enabled":true,"nested":[false,null]},"new":false}),
    )
    .await;
    cluster.caught_up(index).await;
    assert_eq!(
        request(app, "GET", "/query?key=flag", None).await,
        (StatusCode::OK, json!({"key":"flag","value":false}))
    );
    let writes = json!(history);
    history.push(json!({"op":"cas","key":"flag",
        "expected":{"enabled":1,"nested":[false,null]},"new":true}));
    history.push(json!({"op":"cas","key":"flag",
        "expected":{"enabled":true,"nested":[false,null]},"new":false}));
    for i in 0..3 {
        assert_eq!(cluster.commands(i).await, history);
        assert_eq!(
            request(cluster.api(i), "GET", "/log", None).await,
            (StatusCode::OK, writes.clone())
        );
    }
    cluster.shutdown().await;
}

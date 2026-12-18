//! Real tonic transport with durable or volatile nodes and controllable partitions.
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
    http::{Request as HttpRequest, StatusCode},
};
use raft::{
    config::{Config, Peer},
    election::{Role, Status},
    node::{ClientError, Inbound, LogPage, Node, Proposal},
    proto::{
        AppendEntriesRequest, AppendEntriesResponse, VoteRequest, VoteResponse,
        election_server::{Election, ElectionServer},
    },
    replication::{MAX_BATCH_BYTES, MAX_RPC_BYTES},
    transport::ElectionService,
};
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status as RpcStatus};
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
        &to_bytes(response.into_body(), 8 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    (status, json)
}

// Cut links between two groups while all nodes and their timers keep running.
struct PartitionableService {
    id: u64,
    partition: Arc<AtomicU64>,
    slow_large_append_ms: Arc<AtomicU64>,
    inner: ElectionService,
}

impl PartitionableService {
    fn check_link(&self, remote: u64) -> Result<(), RpcStatus> {
        let group = self.partition.load(Ordering::SeqCst);
        if ((group >> self.id) & 1) != ((group >> remote) & 1) {
            Err(RpcStatus::unavailable("test network partition"))
        } else {
            Ok(())
        }
    }
}

#[tonic::async_trait]
impl Election for PartitionableService {
    async fn request_vote(
        &self,
        request: Request<VoteRequest>,
    ) -> Result<Response<VoteResponse>, RpcStatus> {
        self.check_link(request.get_ref().candidate_id)?;
        self.inner.request_vote(request).await
    }

    async fn append_entries(
        &self,
        request: Request<AppendEntriesRequest>,
    ) -> Result<Response<AppendEntriesResponse>, RpcStatus> {
        self.check_link(request.get_ref().leader_id)?;
        let delay = self.slow_large_append_ms.load(Ordering::SeqCst);
        if delay != 0
            && request.get_ref().entries.iter().any(|entry| {
                entry
                    .command_json
                    .as_ref()
                    .is_some_and(|json| json.len() > MAX_BATCH_BYTES)
            })
        {
            sleep(Duration::from_millis(delay)).await;
        }
        self.inner.append_entries(request).await
    }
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
    slow_large_append_ms: Arc<AtomicU64>,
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
                grpc_bind: listener.local_addr().unwrap(),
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
            slow_large_append_ms: Arc::new(AtomicU64::new(0)),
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
        let service = ElectionServer::new(PartitionableService {
            id: i as u64 + 1,
            partition: self.partition.clone(),
            slow_large_append_ms: self.slow_large_append_ms.clone(),
            inner: ElectionService::new(sender.clone(), self.configs[i].rpc_timeout()),
        })
        .max_decoding_message_size(MAX_RPC_BYTES)
        .max_encoding_message_size(MAX_RPC_BYTES);
        let child = token.clone();
        tasks.spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(listener),
                    child.cancelled_owned(),
                )
                .await?;
            Ok(())
        });
        self.running[i] = Some(Running {
            sender,
            status,
            token,
            tasks,
        });
    }

    async fn start(&mut self, i: usize) {
        assert!(self.running[i].is_none());
        let listener = TcpListener::bind(self.configs[i].grpc_bind).await.unwrap();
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
        assert_eq!(
            request(cluster.api(i), "GET", "/query?key=count", None).await,
            (StatusCode::OK, json!({"key":"count","value":70}))
        );
    }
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
    cluster.slow_large_append_ms.store(950, Ordering::SeqCst);
    let pair = json!({"key":"large","value":"x".repeat(5 * 1024 * 1024)});
    assert_eq!(
        timeout(
            Duration::from_secs(10),
            request(cluster.api(leader), "POST", "/query", Some(pair.clone())),
        )
        .await
        .unwrap(),
        (StatusCode::OK, pair.clone())
    );
    let page = cluster.logs(leader).await;
    assert_eq!(page.current_term, term);
    cluster.caught_up(page.last_log_index).await;
    assert_eq!(
        request(cluster.api(follower), "GET", "/query?key=large", None).await,
        (StatusCode::OK, pair.clone())
    );

    cluster.slow_large_append_ms.store(0, Ordering::SeqCst);
    cluster.start(lagging).await;
    cluster.caught_up(page.last_log_index).await;
    assert_eq!(
        request(cluster.api(lagging), "GET", "/log", None).await,
        (StatusCode::OK, json!([pair]))
    );

    cluster.shutdown().await;
    for i in 0..3 {
        cluster.start(i).await;
    }
    let new_leader = cluster.leader_at_least(term + 1).await;
    cluster.caught_up(page.last_log_index + 1).await;
    assert_eq!(
        request(
            cluster.api((new_leader + 1) % 3),
            "GET",
            "/query?key=large",
            None
        )
        .await,
        (StatusCode::OK, pair)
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
        request(cluster.api(old), "GET", "/log", None).await,
        (StatusCode::OK, json!([base_command, uncommitted]))
    );
    assert_eq!(
        request(cluster.api(old), "GET", "/query?key=discarded", None).await,
        (StatusCode::OK, json!({"key":"discarded","value":null}))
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
async fn rest_writes_and_local_reads_on_every_node() {
    let mut cluster = Cluster::new(3).await;
    let leader = cluster.leader().await;
    let first = json!({"key":"test","value":[1,true]});
    let second = json!({"key":"test","value":true});
    let third = json!({"key":"test","value":false});
    for pair in [&first, &second, &third] {
        assert_eq!(
            request(cluster.api(leader), "POST", "/query", Some(pair.clone())).await,
            (StatusCode::OK, pair.clone())
        );
    }
    let index = cluster.logs(leader).await.last_log_index;
    let (status, _) = request(
        cluster.api(leader),
        "POST",
        "/query",
        Some(json!({"key":"test"})),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    cluster.caught_up(index).await;

    for i in 0..3 {
        assert_eq!(
            request(cluster.api(i), "GET", "/log", None).await,
            (StatusCode::OK, json!([first, second, third]))
        );
        assert_eq!(
            request(cluster.api(i), "GET", "/query?key=test", None).await,
            (StatusCode::OK, third.clone())
        );
        if i != leader {
            assert_eq!(
                request(cluster.api(i), "POST", "/query", Some(first.clone())).await,
                (
                    StatusCode::CONFLICT,
                    json!({"error":"not_leader","leader_id":leader + 1})
                )
            );
        }
    }
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_rest_writes_are_all_visible_in_the_unpaginated_log() {
    let mut cluster = Cluster::with_memory(3, true).await;
    let leader = cluster.leader().await;
    let mut requests = JoinSet::new();
    let count = 105;
    for n in 0..count {
        let app = cluster.api(leader);
        requests.spawn(async move {
            let pair = json!({"key":"test","value":n});
            assert_eq!(
                request(app, "POST", "/query", Some(pair.clone())).await,
                (StatusCode::OK, pair)
            );
        });
    }
    while let Some(result) = requests.join_next().await {
        result.unwrap();
    }
    let index = cluster.logs(leader).await.last_log_index;
    cluster.caught_up(index).await;
    let (status, entries) = request(cluster.api(leader), "GET", "/log", None).await;
    assert_eq!(status, StatusCode::OK);
    let entries = entries.as_array().unwrap();
    let mut values: Vec<_> = entries
        .iter()
        .map(|pair| pair["value"].as_u64().unwrap())
        .collect();
    values.sort_unstable();
    assert_eq!(values, (0..count).collect::<Vec<_>>());
    let follower = (leader + 1) % 3;
    assert_eq!(
        request(cluster.api(follower), "GET", "/query?key=test", None).await,
        (StatusCode::OK, entries.last().unwrap().clone())
    );
    cluster.shutdown().await;
}

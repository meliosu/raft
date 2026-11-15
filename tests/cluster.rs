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
    replication::MAX_RPC_BYTES,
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

// Cut links between two groups while all nodes and their timers keep running.
struct PartitionableService {
    id: u64,
    partition: Arc<AtomicU64>,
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
    for n in 0..70 {
        let proposal = cluster.propose(leader, json!({"op":"inc"})).await;
        assert_eq!(proposal.state, json!({"value":n + 1}));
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
    let proposal = cluster.propose(new_leader, json!({"op":"inc"})).await;
    assert_eq!(proposal.state, json!({"value":71}));
    cluster.caught_up(proposal.index).await;
    for i in 0..3 {
        let page = cluster.logs(i).await;
        assert_eq!(
            serde_json::to_value(&page.entries[..last as usize]).unwrap(),
            expected
        );
        assert_eq!(
            page.entries[(proposal.index - 1) as usize].command,
            Some(json!({"op":"inc"}))
        );
    }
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
    let base = cluster.propose(old, json!({"op":"inc"})).await;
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
    cluster
        .sender(old)
        .send(Inbound::Propose(json!({"op":"dec"}), reply))
        .await
        .unwrap();
    let page = cluster.logs(old).await;
    assert_eq!(page.last_log_index, base.index + 1);
    assert_eq!(page.commit_index, base.index);
    assert!(matches!(
        receiver.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    let leader = cluster.leader_at_least(old_term + 1).await;
    let inherited = cluster.propose(leader, json!({"op":"inc"})).await;
    assert_eq!(inherited.state, json!({"value":2}));
    let committed = cluster.propose(leader, json!({"op":"reset"})).await;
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
            Some(json!({"op":"inc"}))
        );
        assert!(
            !page
                .entries
                .iter()
                .any(|entry| entry.command == Some(json!({"op":"dec"})))
        );
    }
    cluster.shutdown().await;
    if in_memory {
        assert_eq!(std::fs::read_dir(cluster._dir.path()).unwrap().count(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rest_proposals_and_paginated_inspection_on_every_node() {
    let mut cluster = Cluster::new(3).await;
    let leader = cluster.leader().await;
    let running = cluster.running[leader].as_ref().unwrap();
    let app = raft::api::router(running.status.clone(), running.sender.clone());
    let response = app
        .clone()
        .oneshot(
            HttpRequest::builder()
                .method("POST")
                .uri("/api/logs")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"command":{"op":"inc"}}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let proposal: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
    let index = proposal["index"].as_u64().unwrap();
    assert_eq!(proposal["state"], json!({"value":1}));
    cluster.caught_up(index).await;

    for command in [
        Value::Null,
        json!({"op":"other"}),
        json!({"op":"inc","amount":2}),
    ] {
        let response = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .method("POST")
                    .uri("/api/logs")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({"command":command}).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    assert_eq!(cluster.logs(leader).await.last_log_index, index);

    for i in 0..3 {
        let running = cluster.running[i].as_ref().unwrap();
        let app = raft::api::router(running.status.clone(), running.sender.clone());
        let response = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri(format!("/api/logs?from={index}&limit=1"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let page: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(page["node_id"], i as u64 + 1);
        assert_eq!(page["entries"][0]["index"], index);
        assert_eq!(page["entries"][0]["command"], json!({"op": "inc"}));
        assert_eq!(page["entries"][0]["committed"], true);
        if i != leader {
            let response = app
                .oneshot(
                    HttpRequest::builder()
                        .method("POST")
                        .uri("/api/logs")
                        .header("content-type", "application/json")
                        .body(Body::from(r#"{"command":null}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CONFLICT);
        }
    }
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_rest_requests_return_state_at_their_own_log_positions() {
    let mut cluster = Cluster::with_memory(3, true).await;
    let leader = cluster.leader().await;
    let running = cluster.running[leader].as_ref().unwrap();
    let app = raft::api::router(running.status.clone(), running.sender.clone());
    let mut requests = JoinSet::new();
    for _ in 0..40 {
        let app = app.clone();
        requests.spawn(async move {
            let response = app
                .oneshot(
                    HttpRequest::builder()
                        .method("POST")
                        .uri("/api/logs")
                        .header("content-type", "application/json")
                        .body(Body::from(r#"{"command":{"op":"inc"}}"#))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
            serde_json::from_slice::<Value>(&to_bytes(response.into_body(), 4096).await.unwrap())
                .unwrap()
        });
    }
    let mut results = Vec::new();
    while let Some(result) = requests.join_next().await {
        results.push(result.unwrap());
    }
    results.sort_by_key(|result| result["index"].as_u64().unwrap());
    for (offset, result) in results.iter().enumerate() {
        assert_eq!(result["state"], json!({"value":offset + 1}));
    }
    cluster
        .caught_up(results.last().unwrap()["index"].as_u64().unwrap())
        .await;
    cluster.shutdown().await;
}

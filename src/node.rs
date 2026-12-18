//! One task owns Raft and application state. Network I/O is bounded per peer;
//! When enabled, durable mutations run on the blocking pool before acknowledgement.
use std::{
    borrow::Borrow,
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use log::{debug, info, trace, warn};
use prost::Message;
use serde::Serialize;
use serde_json::Value;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
    time::{Instant, MissedTickBehavior, interval_at, sleep_until, timeout},
};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Status as RpcStatus, transport::Endpoint};

use crate::{
    config::Config,
    election::{Election, Role, Status},
    proto::{
        AppendEntriesRequest, AppendEntriesResponse, VoteRequest, VoteResponse,
        election_client::ElectionClient,
    },
    replication::{
        Entry, LARGE_RPC_TIMEOUT, MAX_BATCH_BYTES, MAX_PAGE_ENTRIES, MAX_RPC_BYTES, PreparedEntry,
        ReplicatedLog,
    },
    state_machine::{CommandError, KeyValueStore, ProposalContext, StateMachine},
    storage::{HardState, Storage},
};

const MAX_PENDING: usize = 128;
const MAX_APPLY_BATCH: u64 = 64;

#[derive(Debug)]
pub enum ClientError {
    NotLeader {
        leader_id: Option<u64>,
        leader_url: Option<String>,
    },
    Busy,
    InvalidCommand,
    Rejected(CommandError),
    Application {
        index: u64,
        term: u64,
        error: CommandError,
        state: Value,
    },
    OutcomeUnknown,
    Unavailable,
}

#[derive(Debug, Serialize)]
pub struct Proposal {
    pub index: u64,
    pub term: u64,
    pub state: Value,
}

#[derive(Debug, Serialize)]
pub struct LogView {
    pub index: u64,
    pub term: u64,
    pub kind: &'static str,
    pub command: Option<Value>,
    pub committed: bool,
}

#[derive(Debug, Serialize)]
pub struct LogPage {
    pub node_id: u64,
    pub current_term: u64,
    pub commit_index: u64,
    pub last_log_index: u64,
    pub entries: Vec<LogView>,
    pub next_index: Option<u64>,
}

pub enum Inbound {
    Vote(
        VoteRequest,
        oneshot::Sender<Result<VoteResponse, RpcStatus>>,
    ),
    Append(
        AppendEntriesRequest,
        oneshot::Sender<Result<AppendEntriesResponse, RpcStatus>>,
    ),
    Propose(Value, oneshot::Sender<Result<Proposal, ClientError>>),
    /// Wait for application without taking a full state snapshot on success.
    ProposeWrite(Value, oneshot::Sender<Result<u64, ClientError>>),
    ReadKey {
        key: String,
        reply: oneshot::Sender<Result<Option<Value>, ClientError>>,
    },
    ReadCommands(oneshot::Sender<Vec<Value>>),
    ReadLog {
        from: u64,
        limit: usize,
        reply: oneshot::Sender<LogPage>,
    },
}

enum Outbound {
    Vote(VoteRequest),
    Append(AppendEntriesRequest, Option<PreparedEntry>),
}

type PeerClient = ElectionClient<tonic::transport::Channel>;

enum Reply {
    Vote(VoteResponse),
    Append(AppendEntriesResponse),
}

struct Completion {
    peer: u64,
    sent_term: u64,
    // Exact request metadata, not the leader's mutable current progress.
    prev_index: u64,
    last_index: u64,
    leader_commit: u64,
    reply: Result<Reply, RpcStatus>,
}

struct Progress {
    next_index: u64,
    match_index: u64,
    ack_commit: u64,
    retry_at: Instant,
}

struct Pending {
    term: u64,
    reply: ProposalReply,
}

enum ProposalReply {
    Snapshot(oneshot::Sender<Result<Proposal, ClientError>>),
    Acknowledgment(oneshot::Sender<Result<u64, ClientError>>),
}

impl ProposalReply {
    fn is_closed(&self) -> bool {
        match self {
            Self::Snapshot(reply) => reply.is_closed(),
            Self::Acknowledgment(reply) => reply.is_closed(),
        }
    }

    fn fail(self, error: ClientError) {
        match self {
            Self::Snapshot(reply) => {
                let _ = reply.send(Err(error));
            }
            Self::Acknowledgment(reply) => {
                let _ = reply.send(Err(error));
            }
        }
    }
}

pub struct Node {
    config: Config,
    election: Election,
    log: ReplicatedLog,
    state_machine: Box<dyn StateMachine>,
    last_applied: u64,
    // The live term/vote/log always belong to this task. None disables only
    // disk persistence, without introducing a second in-memory copy of state.
    storage: Option<Arc<Storage>>,
    inbound: mpsc::Receiver<Inbound>,
    status: watch::Sender<Status>,
    clients: HashMap<u64, PeerClient>,
    in_flight: HashSet<u64>,
    unreachable: HashSet<u64>,
    calls: JoinSet<Completion>,
    next_heartbeat: Instant,
    // The local log can extend past the last entry released for replication.
    replication_index: u64,
    leader_term: Option<u64>,
    leader_since: Option<Instant>,
    leader_http_port: Option<u16>,
    progress: HashMap<u64, Progress>,
    pending: BTreeMap<u64, Pending>,
}

impl Node {
    pub async fn new(
        config: Config,
    ) -> Result<(Self, mpsc::Sender<Inbound>, watch::Receiver<Status>)> {
        Self::with_state_machine(config, Box::<KeyValueStore>::default()).await
    }

    /// Start with empty, volatile state and never access the data directory.
    /// Losing terms/votes on restart violates Raft's crash-recovery assumptions;
    /// use this only for disposable clusters, not durable membership.
    pub async fn new_in_memory(
        config: Config,
    ) -> Result<(Self, mpsc::Sender<Inbound>, watch::Receiver<Status>)> {
        Self::in_memory_with_state_machine(config, Box::<KeyValueStore>::default()).await
    }

    /// Start a durable node with a fresh, application-provided state machine.
    /// Its initial state and schema must match every other cluster member.
    pub async fn with_state_machine(
        config: Config,
        state_machine: Box<dyn StateMachine>,
    ) -> Result<(Self, mpsc::Sender<Inbound>, watch::Receiver<Status>)> {
        Self::initialize(config, false, state_machine).await
    }

    /// As above, but without accessing durable storage.
    pub async fn in_memory_with_state_machine(
        config: Config,
        state_machine: Box<dyn StateMachine>,
    ) -> Result<(Self, mpsc::Sender<Inbound>, watch::Receiver<Status>)> {
        Self::initialize(config, true, state_machine).await
    }

    async fn initialize(
        config: Config,
        in_memory: bool,
        state_machine: Box<dyn StateMachine>,
    ) -> Result<(Self, mpsc::Sender<Inbound>, watch::Receiver<Status>)> {
        config.validate()?;
        let id = config.id();
        let members: Vec<_> = config.nodes.iter().map(|node| node.id).collect();
        let (storage, hard, log) = if in_memory {
            warn!(
                "node={id} running in memory: state is lost on exit; restarting an existing member is unsafe"
            );
            (None, HardState::default(), ReplicatedLog::default())
        } else {
            let dir = config.data_dir.clone();
            let persisted_members = members.clone();
            let (storage, hard, log) =
                tokio::task::spawn_blocking(move || Storage::open(dir, id, persisted_members))
                    .await??;
            (Some(Arc::new(storage)), hard, log)
        };
        let mut election = Election::new(id, members, hard, Self::deadline(&config));
        election.set_log_tail(log.last_index(), log.term(log.last_index()).unwrap());
        info!(
            "node={id} loaded term={} vote={:?} last_log_index={}",
            election.hard.current_term,
            election.hard.voted_for,
            log.last_index()
        );
        let snapshot = Self::snapshot(&election, &log, 0);
        let (sender, inbound) = mpsc::channel(128);
        let (status, receiver) = watch::channel(snapshot);
        let mut clients = HashMap::new();
        for peer in config.nodes.iter().filter(|peer| peer.id != id) {
            let channel = Endpoint::from_shared(peer.address.clone())?
                .connect_timeout(config.rpc_timeout())
                .tcp_nodelay(true)
                .connect_lazy();
            clients.insert(
                peer.id,
                ElectionClient::new(channel)
                    .max_decoding_message_size(MAX_RPC_BYTES)
                    .max_encoding_message_size(MAX_RPC_BYTES),
            );
        }
        Ok((
            Self {
                config,
                election,
                log,
                state_machine,
                last_applied: 0,
                storage,
                inbound,
                status,
                clients,
                in_flight: HashSet::new(),
                unreachable: HashSet::new(),
                calls: JoinSet::new(),
                next_heartbeat: Instant::now(),
                replication_index: 0,
                leader_term: None,
                leader_since: None,
                leader_http_port: None,
                progress: HashMap::new(),
                pending: BTreeMap::new(),
            },
            sender,
            receiver,
        ))
    }

    fn snapshot(election: &Election, log: &ReplicatedLog, last_applied: u64) -> Status {
        Status {
            node_id: election.id,
            role: election.role,
            current_term: election.hard.current_term,
            leader_id: election.leader_id,
            last_log_index: log.last_index(),
            commit_index: log.commit_index,
            last_applied,
        }
    }

    fn deadline(config: &Config) -> Instant {
        Instant::now()
            + Duration::from_millis(rand::random_range(
                config.election_timeout_min_ms..=config.election_timeout_max_ms,
            ))
    }

    async fn commit_election(&mut self, mut next: Election) -> Result<()> {
        let stepped_down = self.election.role == Role::Leader && next.role != Role::Leader;
        if stepped_down {
            next.deadline = Self::deadline(&self.config);
        }
        if next.hard != self.election.hard
            && let Some(storage) = &self.storage
        {
            let storage = Arc::clone(storage);
            let hard = next.hard.clone();
            tokio::task::spawn_blocking(move || storage.save(&hard))
                .await?
                .context("persisting term/vote; node must stop on storage failure")?;
        }
        if next.leader_id != self.election.leader_id {
            self.leader_http_port = None;
        }
        self.election = next;
        if stepped_down {
            // Obsolete transfers must not block a peer if this node wins a
            // later election before the large RPC deadline expires.
            self.calls = JoinSet::new();
            self.in_flight.clear();
        }
        Ok(())
    }

    /// Update the live suffix only after any configured disk write succeeds.
    async fn replace_log_suffix(&mut self, from: u64, entries: Vec<Entry>) -> Result<()> {
        let entries = entries
            .into_iter()
            .map(PreparedEntry::new)
            .collect::<Result<Vec<_>>>()?;
        self.replace_prepared_suffix(from, entries).await
    }

    async fn replace_prepared_suffix(
        &mut self,
        from: u64,
        mut entries: Vec<PreparedEntry>,
    ) -> Result<()> {
        if let Some(storage) = &self.storage {
            let storage = Arc::clone(storage);
            // Return the batch from the blocking job instead of cloning it.
            let job = tokio::task::spawn_blocking(move || {
                storage.append_prepared(from, &entries)?;
                Ok::<_, anyhow::Error>(entries)
            });
            entries = self
                .finish_with_heartbeats(job)
                .await?
                .context("persisting log; node must stop on storage failure")?;
        }
        self.log.replace_prepared(from, entries)?;
        self.election.set_log_tail(
            self.log.last_index(),
            self.log.term(self.log.last_index()).unwrap(),
        );
        Ok(())
    }

    // A liveness-only AppendEntries proves no log progress. It can run alongside
    // a large append without updating next_index, match_index, or ack_commit.
    async fn heartbeat(
        mut client: PeerClient,
        term: u64,
        leader_id: u64,
        leader_http_port: u32,
        limit: Duration,
    ) -> Result<AppendEntriesResponse, RpcStatus> {
        let mut request = Request::new(AppendEntriesRequest {
            term,
            leader_id,
            leader_http_port,
            ..Default::default()
        });
        request.set_timeout(limit);
        timeout(limit, client.append_entries(request))
            .await
            .map_err(|_| RpcStatus::deadline_exceeded("heartbeat timed out"))?
            .map(tonic::Response::into_inner)
    }

    async fn heartbeat_until_new_term(
        client: PeerClient,
        term: u64,
        leader_id: u64,
        leader_http_port: u32,
        limit: Duration,
        period: Duration,
    ) -> AppendEntriesResponse {
        let mut ticks = interval_at(Instant::now(), period);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            if let Ok(response) =
                Self::heartbeat(client.clone(), term, leader_id, leader_http_port, limit).await
                && response.term > term
            {
                return response;
            }
        }
    }

    async fn finish_with_heartbeats<T>(&mut self, mut job: JoinHandle<T>) -> Result<T> {
        if self.election.role != Role::Leader || self.clients.is_empty() {
            return Ok(job.await?);
        }

        let period = Duration::from_millis(self.config.heartbeat_interval_ms);
        tokio::select! {
            result = &mut job => return Ok(result?),
            _ = tokio::time::sleep(period) => {}
        }
        let leader_id = self.election.id;
        let term = self.election.hard.current_term;
        let limit = self.config.rpc_timeout();
        let mut heartbeats = JoinSet::new();
        for client in self.clients.values() {
            heartbeats.spawn(Self::heartbeat_until_new_term(
                client.clone(),
                term,
                leader_id,
                self.config.http_bind.port().into(),
                limit,
                period,
            ));
        }
        tokio::select! {
            result = &mut job => Ok(result?),
            result = heartbeats.join_next() => {
                let response = result.context("no heartbeat tasks")??;
                drop(heartbeats);
                let mut next = self.election.clone();
                next.observe_term(response.term);
                self.commit_election(next).await?;
                Ok(job.await?)
            }
        }
    }

    fn send(&mut self, peer: u64, outbound: Outbound) {
        if !self.in_flight.insert(peer) {
            return;
        }
        let mut client = self.clients[&peer].clone();
        let rpc_timeout = self.config.rpc_timeout();
        let period = Duration::from_millis(self.config.heartbeat_interval_ms);
        let leader_id = self.election.id;
        let leader_http_port = self.config.http_bind.port().into();
        self.calls.spawn(async move {
            let (sent_term, prev_index, last_index, leader_commit, large) = match &outbound {
                Outbound::Vote(r) => (r.term, 0, 0, 0, false),
                Outbound::Append(r, large_entry) => (
                    r.term,
                    r.prev_log_index,
                    r.prev_log_index + r.entries.len() as u64 + u64::from(large_entry.is_some()),
                    r.leader_commit,
                    large_entry.is_some(),
                ),
            };
            let limit = if large {
                rpc_timeout.max(LARGE_RPC_TIMEOUT)
            } else {
                rpc_timeout
            };
            let heartbeat_client = client.clone();
            let call = async {
                match outbound {
                    Outbound::Vote(body) => {
                        let mut request = Request::new(body);
                        request.set_timeout(limit);
                        client
                            .request_vote(request)
                            .await
                            .map(|r| Reply::Vote(r.into_inner()))
                    }
                    Outbound::Append(mut body, large_entry) => {
                        if let Some(entry) = large_entry {
                            let wire_entry = tokio::task::spawn_blocking(move || entry.wire())
                                .await
                                .map_err(|error| RpcStatus::internal(error.to_string()))?
                                .map_err(|error| RpcStatus::internal(error.to_string()))?;
                            body.entries.push(wire_entry);
                        }
                        let mut request = Request::new(body);
                        request.set_timeout(limit);
                        client
                            .append_entries(request)
                            .await
                            .map(|r| Reply::Append(r.into_inner()))
                    }
                }
            };
            let call = async {
                timeout(limit, call)
                    .await
                    .unwrap_or_else(|_| Err(RpcStatus::deadline_exceeded("peer RPC timed out")))
            };
            let reply = if large {
                let keep_alive = Self::heartbeat_until_new_term(
                    heartbeat_client,
                    sent_term,
                    leader_id,
                    leader_http_port,
                    rpc_timeout,
                    period,
                );
                tokio::select! {
                    reply = call => reply,
                    response = keep_alive => Ok(Reply::Append(response)),
                }
            } else {
                call.await
            };
            Completion {
                peer,
                sent_term,
                prev_index,
                last_index,
                leader_commit,
                reply,
            }
        });
    }

    async fn handle_inbound(&mut self, event: Inbound) -> Result<()> {
        match event {
            Inbound::Vote(request, reply) => {
                if !self.election.is_remote_member(request.candidate_id)
                    || request.term == 0
                    || (request.last_log_index == 0) != (request.last_log_term == 0)
                    || request.last_log_term > request.term
                {
                    warn!(
                        "node={} invalid vote candidate={} term={}",
                        self.election.id, request.candidate_id, request.term
                    );
                    let _ = reply.send(Err(RpcStatus::invalid_argument(
                        "invalid candidate, term, or log tail",
                    )));
                    return Ok(());
                }
                let mut next = self.election.clone();
                let response = next.request_vote(&request, Self::deadline(&self.config));
                debug!(
                    "node={} vote candidate={} term={} granted={}",
                    next.id, request.candidate_id, request.term, response.vote_granted
                );
                self.commit_election(next).await?;
                let _ = reply.send(Ok(response));
            }
            Inbound::Append(mut request, reply) => {
                if !self.election.is_remote_member(request.leader_id) || request.term == 0 {
                    warn!(
                        "node={} invalid AppendEntries leader={} term={}",
                        self.election.id, request.leader_id, request.term
                    );
                    let _ = reply.send(Err(RpcStatus::invalid_argument(
                        "leader must be another member and term must be positive",
                    )));
                    return Ok(());
                }
                let large = request.encoded_len() > MAX_BATCH_BYTES;
                let entry_count = request.entries.len();
                let decoded = if large {
                    // Release the wire JSON before allocating the journal frame.
                    let wire = request;
                    let (metadata, decoded) = tokio::task::spawn_blocking(move || {
                        let decoded = ReplicatedLog::decode_prepared(&wire);
                        let mut metadata = wire;
                        metadata.entries.clear();
                        (metadata, decoded)
                    })
                    .await?;
                    request = metadata;
                    decoded
                } else {
                    ReplicatedLog::decode_prepared(&request)
                };
                let entries = match decoded {
                    Ok(entries) => entries,
                    Err(error) => {
                        warn!("node={} invalid AppendEntries: {error}", self.election.id);
                        let _ = reply.send(Err(RpcStatus::invalid_argument(error.to_string())));
                        return Ok(());
                    }
                };
                let mut next = self.election.clone();
                // Even a rejected prefix check is contact with the current leader.
                let accepted = next.accept_leader(
                    request.term,
                    request.leader_id,
                    Self::deadline(&self.config),
                );
                self.commit_election(next).await?;
                if !accepted {
                    let _ = reply.send(Ok(AppendEntriesResponse {
                        term: self.election.hard.current_term,
                        success: false,
                        conflict_index: 0,
                        conflict_term: 0,
                    }));
                    return Ok(());
                }
                self.leader_http_port = u16::try_from(request.leader_http_port)
                    .ok()
                    .filter(|port| *port != 0);
                let plan = self.log.plan_prepared_append(&request, entries)?;
                trace!(
                    "node={} AppendEntries leader={} term={} prev={} entries={} success={}",
                    self.election.id,
                    request.leader_id,
                    request.term,
                    request.prev_log_index,
                    entry_count,
                    plan.response.success
                );
                if let Some((from, entries)) = plan.mutation {
                    self.replace_prepared_suffix(from, entries).await?;
                    if large {
                        // The actor did not run its election timer during disk
                        // I/O; give queued heartbeats a chance to be processed.
                        self.election.deadline = Self::deadline(&self.config);
                    }
                }
                self.log.commit_index = plan.commit_index;
                let _ = reply.send(Ok(plan.response));
            }
            Inbound::Propose(command, reply) => {
                self.propose(command, ProposalReply::Snapshot(reply))
                    .await?;
            }
            Inbound::ProposeWrite(command, reply) => {
                self.propose(command, ProposalReply::Acknowledgment(reply))
                    .await?;
            }
            Inbound::ReadKey { key, reply } => {
                if !reply.is_closed() {
                    let result = if self.election.role == Role::Leader {
                        Ok(self.state_machine.get(&key).cloned())
                    } else {
                        Err(self.not_leader())
                    };
                    let _ = reply.send(result);
                }
            }
            Inbound::ReadCommands(reply) => {
                if !reply.is_closed() {
                    let _ = reply.send(self.log.commands().cloned().collect());
                }
            }
            Inbound::ReadLog { from, limit, reply } => {
                let from = from.max(1);
                let end = self.log.last_index().min(
                    from.saturating_add(limit.min(MAX_PAGE_ENTRIES) as u64)
                        .saturating_sub(1),
                );
                let entries = (from..=end)
                    .map(|index| {
                        let entry = self.log.entry(index).unwrap();
                        LogView {
                            index,
                            term: entry.term,
                            kind: if entry.command.is_some() {
                                "command"
                            } else {
                                "noop"
                            },
                            command: entry.command.clone(),
                            committed: index <= self.log.commit_index,
                        }
                    })
                    .collect();
                let _ = reply.send(LogPage {
                    node_id: self.election.id,
                    current_term: self.election.hard.current_term,
                    commit_index: self.log.commit_index,
                    last_log_index: self.log.last_index(),
                    entries,
                    next_index: (end < self.log.last_index()).then_some(end + 1),
                });
            }
        }
        Ok(())
    }

    fn not_leader(&self) -> ClientError {
        let leader_id = self.election.leader_id;
        let leader_url = leader_id.and_then(|id| {
            let port = self.leader_http_port?;
            let peer = self.config.nodes.iter().find(|peer| peer.id == id)?;
            let uri = peer.address.parse::<axum::http::Uri>().ok()?;
            Some(format!("http://{}:{port}", uri.host()?))
        });
        ClientError::NotLeader {
            leader_id,
            leader_url,
        }
    }

    async fn propose(&mut self, mut command: Value, reply: ProposalReply) -> Result<()> {
        if reply.is_closed() {
            return Ok(());
        }
        if self.election.role != Role::Leader {
            reply.fail(self.not_leader());
            return Ok(());
        }
        if self.pending.len() >= MAX_PENDING {
            reply.fail(ClientError::Busy);
            return Ok(());
        }
        let index = self
            .log
            .last_index()
            .checked_add(1)
            .filter(|i| *i < u64::MAX)
            .context("log index exhausted")?;
        let term = self.election.hard.current_term;
        let context = ProposalContext {
            term,
            index,
            leader_elapsed: self.leader_since.map(|start| start.elapsed()),
        };
        if let Err(error) = self.state_machine.prepare(&mut command, context) {
            reply.fail(ClientError::Rejected(error));
            return Ok(());
        }
        let job = tokio::task::spawn_blocking(move || {
            PreparedEntry::new(Entry {
                term,
                command: Some(command),
            })
        });
        let entry = match self.finish_with_heartbeats(job).await? {
            Ok(entry) => entry,
            Err(_) => {
                reply.fail(ClientError::InvalidCommand);
                return Ok(());
            }
        };
        if self.election.role != Role::Leader {
            reply.fail(self.not_leader());
            return Ok(());
        }
        if reply.is_closed() {
            return Ok(());
        }
        let proposed: &Entry = entry.borrow();
        if let Err(error) = self
            .state_machine
            .validate(proposed.command.as_ref().unwrap())
        {
            reply.fail(ClientError::Rejected(error));
            return Ok(());
        }
        self.replace_prepared_suffix(index, vec![entry]).await?;
        self.pending.insert(index, Pending { term, reply });
        Ok(())
    }

    async fn handle_completion(&mut self, completion: Completion) -> Result<()> {
        self.in_flight.remove(&completion.peer);
        let reply = match completion.reply {
            Ok(reply) => {
                if self.unreachable.remove(&completion.peer) {
                    info!(
                        "node={} peer={} reachable again",
                        self.config.id(),
                        completion.peer
                    );
                }
                reply
            }
            Err(error) => {
                if self.unreachable.insert(completion.peer) {
                    warn!(
                        "node={} peer={} RPC failed: {error}",
                        self.config.id(),
                        completion.peer
                    );
                } else {
                    debug!(
                        "node={} peer={} RPC still failing: {error}",
                        self.config.id(),
                        completion.peer
                    );
                }
                if let Some(progress) = self.progress.get_mut(&completion.peer) {
                    progress.retry_at =
                        Instant::now() + Duration::from_millis(self.config.heartbeat_interval_ms);
                }
                return Ok(());
            }
        };
        let mut next = self.election.clone();
        match &reply {
            Reply::Vote(response) => {
                next.vote_response(completion.peer, completion.sent_term, response)
            }
            Reply::Append(response) => next.observe_term(response.term),
        }
        // A higher response term is authoritative even for an obsolete RPC.
        self.commit_election(next).await?;
        if let Reply::Append(response) = reply {
            if self.election.role != Role::Leader
                || completion.sent_term != self.election.hard.current_term
                || response.term != completion.sent_term
            {
                return Ok(());
            }
            let Some(progress) = self.progress.get_mut(&completion.peer) else {
                return Ok(());
            };
            if response.success {
                progress.match_index = progress.match_index.max(completion.last_index);
                progress.next_index = progress.match_index + 1;
                progress.ack_commit = progress
                    .ack_commit
                    .max(completion.leader_commit.min(completion.last_index));
            } else {
                let hint = if response.conflict_term != 0 {
                    self.log
                        .last_index_of_term(response.conflict_term)
                        .map(|i| i + 1)
                        .unwrap_or(response.conflict_index)
                } else {
                    response.conflict_index
                };
                // Never move forward on a rejection or undo acknowledged progress.
                progress.next_index = hint
                    .max(1)
                    .min(completion.prev_index)
                    .max(progress.match_index + 1);
            }
        }
        Ok(())
    }

    /// Keep state transitions, client replies, status, and replication in order.
    async fn maintain(&mut self) -> Result<()> {
        let heartbeat = if self.election.role == Role::Leader {
            self.initialize_leader().await?;
            let now = Instant::now();
            let heartbeat = now >= self.next_heartbeat;
            if heartbeat {
                self.next_heartbeat =
                    now + Duration::from_millis(self.config.heartbeat_interval_ms);
            }
            if heartbeat || !self.config.asynchronous_commit {
                self.replication_index = self.log.last_index();
            }
            self.advance_commit();
            heartbeat
        } else {
            self.leader_term = None;
            self.leader_since = None;
            self.progress.clear();
            false
        };
        self.apply_committed()?;
        self.resolve_proposals();
        self.publish_status();
        if self.election.role == Role::Leader {
            self.replicate(heartbeat)?;
        }
        Ok(())
    }

    async fn initialize_leader(&mut self) -> Result<()> {
        let term = self.election.hard.current_term;
        if self.leader_term == Some(term) {
            return Ok(());
        }
        self.leader_term = Some(term);
        self.leader_since = None;
        self.progress = self
            .clients
            .keys()
            .map(|&id| {
                (
                    id,
                    Progress {
                        next_index: self.log.last_index() + 1,
                        match_index: 0,
                        ack_commit: 0,
                        retry_at: Instant::now(),
                    },
                )
            })
            .collect();
        let index = self
            .log
            .last_index()
            .checked_add(1)
            .filter(|i| *i < u64::MAX)
            .context("log index exhausted")?;
        // A current-term no-op lets the new leader commit inherited entries.
        self.replace_log_suffix(
            index,
            vec![Entry {
                term,
                command: None,
            }],
        )
        .await?;
        self.next_heartbeat = Instant::now();
        Ok(())
    }

    fn advance_commit(&mut self) {
        let mut matched: Vec<_> = self.progress.values().map(|p| p.match_index).collect();
        matched.push(self.replication_index);
        matched.sort_unstable();
        let majority = matched.len() / 2 + 1;
        let candidate = matched[matched.len() - majority];
        // Raft only directly commits entries from the leader's current term.
        if candidate > self.log.commit_index
            && self.log.term(candidate) == Some(self.election.hard.current_term)
        {
            self.log.commit_index = candidate;
        }
    }

    fn apply_committed(&mut self) -> Result<()> {
        // Bound replay work so heartbeats, RPCs, and shutdown can run even when
        // rebuilding a large committed prefix after a restart.
        let end = self
            .log
            .commit_index
            .min(self.last_applied.saturating_add(MAX_APPLY_BATCH));
        while self.last_applied < end {
            let index = self.last_applied + 1;
            let entry = self
                .log
                .entry(index)
                .context("committed entry is missing")?;
            let result = if let Some(command) = &entry.command {
                // Incompatible historical commands are not silently dropped.
                self.state_machine.validate(command).with_context(|| {
                    format!("committed entry {index} is incompatible with the state machine")
                })?;
                self.state_machine.apply(command)
            } else {
                if self.leader_term == Some(entry.term) {
                    self.leader_since = Some(Instant::now());
                }
                Ok(())
            };
            self.last_applied = index;

            if let Some(pending) = self.pending.remove(&index) {
                if pending.reply.is_closed() {
                    continue;
                }
                if pending.term != entry.term || entry.command.is_none() {
                    pending.reply.fail(ClientError::OutcomeUnknown);
                    continue;
                }
                // Capture requested snapshots before applying later entries in this batch.
                match (pending.reply, result) {
                    (ProposalReply::Acknowledgment(reply), Ok(())) => {
                        let _ = reply.send(Ok(index));
                    }
                    (ProposalReply::Snapshot(reply), Ok(())) => {
                        let _ = reply.send(Ok(Proposal {
                            index,
                            term: entry.term,
                            state: self.state_machine.state(),
                        }));
                    }
                    (ProposalReply::Acknowledgment(reply), Err(error)) => {
                        let _ = reply.send(Err(ClientError::Rejected(error)));
                    }
                    (reply, Err(error)) => reply.fail(ClientError::Application {
                        index,
                        term: entry.term,
                        error,
                        state: self.state_machine.state(),
                    }),
                }
            }
        }
        Ok(())
    }

    fn resolve_proposals(&mut self) {
        for (index, pending) in std::mem::take(&mut self.pending) {
            if pending.reply.is_closed() {
                continue;
            }
            let committed =
                index <= self.log.commit_index && self.log.term(index) == Some(pending.term);
            if !committed
                && (self.election.role != Role::Leader
                    || pending.term != self.election.hard.current_term)
            {
                pending.reply.fail(ClientError::OutcomeUnknown);
            } else {
                self.pending.insert(index, pending);
            }
        }
    }

    fn publish_status(&self) {
        let snapshot = Self::snapshot(&self.election, &self.log, self.last_applied);
        let before = self.status.borrow().clone();
        if before != snapshot {
            if (before.role, before.current_term, before.leader_id)
                != (snapshot.role, snapshot.current_term, snapshot.leader_id)
            {
                info!(
                    "node={} role={:?}->{:?} term={}->{} leader={:?}",
                    snapshot.node_id,
                    before.role,
                    snapshot.role,
                    before.current_term,
                    snapshot.current_term,
                    snapshot.leader_id
                );
            }
            self.status.send_replace(snapshot);
        }
    }

    /// Empty RPC successes must not cause an empty-RPC loop. Send only for
    /// released entries, new commit knowledge, or a heartbeat timer expiration.
    fn replicate(&mut self, heartbeat: bool) -> Result<()> {
        let now = Instant::now();
        let peers: Vec<_> = self.progress.keys().copied().collect();
        for peer in peers {
            let progress = &self.progress[&peer];
            if self.in_flight.contains(&peer) || now < progress.retry_at {
                continue;
            }
            if !heartbeat
                && progress.next_index > self.replication_index
                && progress.ack_commit >= self.log.commit_index
            {
                continue;
            }
            let prev_log_index = progress.next_index - 1;
            ensure!(
                prev_log_index <= self.replication_index,
                "replication progress exceeds released log tail"
            );
            let large_entry = (progress.next_index <= self.replication_index)
                .then(|| self.log.large_entry(progress.next_index))
                .flatten();
            let entries = if large_entry.is_some() {
                Vec::new()
            } else {
                self.log
                    .batch_through(progress.next_index, self.replication_index)
            };
            let request = AppendEntriesRequest {
                term: self.election.hard.current_term,
                leader_id: self.election.id,
                leader_http_port: self.config.http_bind.port().into(),
                prev_log_index,
                prev_log_term: self.log.term(prev_log_index).unwrap(),
                entries,
                leader_commit: self.log.commit_index,
            };
            self.send(peer, Outbound::Append(request, large_entry));
        }
        Ok(())
    }

    pub async fn run(mut self, shutdown: CancellationToken) -> Result<()> {
        loop {
            let deadline = if self.election.role == Role::Leader {
                self.next_heartbeat
            } else {
                self.election.deadline
            };
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tokio::task::yield_now(), if self.last_applied < self.log.commit_index => {},
                event = self.inbound.recv() => {
                    let Some(event) = event else { break; };
                    self.handle_inbound(event).await?;
                }
                result = self.calls.join_next(), if !self.calls.is_empty() => {
                    self.handle_completion(result.context("RPC task disappeared")?.context("RPC task panicked")?).await?;
                }
                _ = sleep_until(deadline) => {
                    if self.election.role != Role::Leader {
                        let mut next = self.election.clone();
                        let request = next.start_election(Self::deadline(&self.config))?;
                        info!("node={} starting election term={}", next.id, request.term);
                        self.commit_election(next).await?;
                        let peers: Vec<_> = self.clients.keys().copied().collect();
                        for peer in peers { self.send(peer, Outbound::Vote(request)); }
                    }
                }
            }
            self.maintain().await?;
        }
        self.calls.abort_all();
        for (_, pending) in self.pending {
            pending.reply.fail(ClientError::OutcomeUnknown);
        }
        info!("node={} Raft task stopped", self.config.id());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::Peer, state_machine::Counter};
    use serde_json::json;
    use tempfile::{TempDir, tempdir};

    // Protocol tests can still use arbitrary JSON without coupling Raft to the
    // example counter's schema. Also exercises constructor injection.
    #[derive(Default)]
    struct Echo(Value);

    impl StateMachine for Echo {
        fn validate(&self, _: &Value) -> Result<(), CommandError> {
            Ok(())
        }
        fn apply(&mut self, command: &Value) -> Result<(), CommandError> {
            self.0 = command.clone();
            Ok(())
        }
        fn state(&self) -> Value {
            self.0.clone()
        }
    }

    fn config(count: u64, data_dir: std::path::PathBuf) -> Config {
        Config {
            node_id: Some(1),
            data_dir,
            nodes: (1..=count)
                .map(|id| Peer {
                    id,
                    address: format!("http://127.0.0.1:{}", 60000 + id),
                })
                .collect(),
            ..Config::default()
        }
    }

    async fn node(count: u64) -> (TempDir, Node, watch::Receiver<Status>) {
        let dir = tempdir().unwrap();
        let (node, _, status) =
            Node::with_state_machine(config(count, dir.path().into()), Box::<Echo>::default())
                .await
                .unwrap();
        (dir, node, status)
    }

    async fn counter_node(count: u64) -> (TempDir, Node, watch::Receiver<Status>) {
        let dir = tempdir().unwrap();
        let (node, _, status) = Node::in_memory_with_state_machine(
            config(count, dir.path().into()),
            Box::<Counter>::default(),
        )
        .await
        .unwrap();
        (dir, node, status)
    }

    async fn append(node: &mut Node, request: AppendEntriesRequest) {
        let (tx, rx) = oneshot::channel();
        node.handle_inbound(Inbound::Append(request, tx))
            .await
            .unwrap();
        assert!(rx.await.unwrap().unwrap().success);
        node.maintain().await.unwrap();
    }

    async fn become_leader(node: &mut Node) {
        let mut next = node.election.clone();
        let request = next.start_election(Instant::now()).unwrap();
        for peer in 2..=node.config.nodes.len() as u64 {
            next.vote_response(
                peer,
                request.term,
                &VoteResponse {
                    term: request.term,
                    vote_granted: true,
                },
            );
        }
        node.commit_election(next).await.unwrap();
        node.maintain().await.unwrap();
        node.calls.abort_all();
        node.in_flight.clear();
    }

    fn completion(
        peer: u64,
        term: u64,
        last: u64,
        response_term: u64,
        success: bool,
    ) -> Completion {
        Completion {
            peer,
            sent_term: term,
            prev_index: last.saturating_sub(1),
            last_index: last,
            leader_commit: 0,
            reply: Ok(Reply::Append(AppendEntriesResponse {
                term: response_term,
                success,
                conflict_index: 1,
                conflict_term: 0,
            })),
        }
    }

    #[tokio::test]
    async fn commits_only_current_term_entries_with_strict_majority() {
        let (_dir, mut node, _) = node(4).await;
        let mut next = node.election.clone();
        next.observe_term(1);
        node.commit_election(next).await.unwrap();
        node.replace_log_suffix(
            1,
            vec![Entry {
                term: 1,
                command: Some(json!("old")),
            }],
        )
        .await
        .unwrap();
        become_leader(&mut node).await; // term 2, appends no-op at index 2
        assert_eq!(node.log.last_index(), 2);
        node.progress.get_mut(&2).unwrap().match_index = 1;
        node.progress.get_mut(&3).unwrap().match_index = 1;
        node.maintain().await.unwrap();
        assert_eq!(node.log.commit_index, 0); // old-term majority is insufficient
        node.progress.get_mut(&2).unwrap().match_index = 2;
        node.maintain().await.unwrap();
        assert_eq!(node.log.commit_index, 0); // two of four is not a majority
        node.progress.get_mut(&3).unwrap().match_index = 2;
        node.maintain().await.unwrap();
        assert_eq!(node.log.commit_index, 2);
    }

    #[tokio::test]
    async fn ignores_stale_progress_but_always_observes_higher_response_terms() {
        let (_dir, mut node, _) = node(3).await;
        become_leader(&mut node).await;
        let term = node.election.hard.current_term;
        node.handle_completion(completion(2, term - 1, 1, term - 1, true))
            .await
            .unwrap();
        assert_eq!(node.progress[&2].match_index, 0);
        node.handle_completion(completion(2, term, 1, term, true))
            .await
            .unwrap();
        assert_eq!(node.progress[&2].match_index, 1);
        node.handle_completion(completion(3, term - 1, 1, term + 1, false))
            .await
            .unwrap();
        assert_eq!(node.election.role, Role::Follower);
        assert_eq!(node.election.hard.current_term, term + 1);
        node.maintain().await.unwrap();
        assert!(node.progress.is_empty());
    }

    #[tokio::test]
    async fn successful_response_acknowledges_only_entries_in_its_request() {
        let (_dir, mut node, _) = node(3).await;
        become_leader(&mut node).await;
        let term = node.election.hard.current_term;
        node.replace_log_suffix(
            2,
            vec![Entry {
                term,
                command: Some(json!("later")),
            }],
        )
        .await
        .unwrap();
        node.handle_completion(completion(2, term, 1, term, true))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert_eq!(node.progress[&2].match_index, 1);
        assert_eq!(node.progress[&2].next_index, 2);
        assert_eq!(node.log.commit_index, 1);
    }

    #[tokio::test]
    async fn rejected_prefix_resets_follower_timer_but_stale_request_does_not() {
        let (_dir, mut node, _) = node(3).await;
        let mut next = node.election.clone();
        next.start_election(Instant::now()).unwrap();
        node.commit_election(next).await.unwrap();
        let before = node.election.deadline;
        let request = AppendEntriesRequest {
            term: 1,
            leader_id: 2,
            leader_http_port: 8082,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: vec![],
            leader_commit: 0,
        };
        let (tx, rx) = oneshot::channel();
        node.handle_inbound(Inbound::Append(request.clone(), tx))
            .await
            .unwrap();
        assert!(!rx.await.unwrap().unwrap().success);
        assert_eq!(node.election.role, Role::Follower);
        assert!(node.election.deadline > before);
        let deadline = node.election.deadline;
        let mut next = node.election.clone();
        next.observe_term(2);
        node.commit_election(next).await.unwrap();
        let (tx, rx) = oneshot::channel();
        node.handle_inbound(Inbound::Append(request, tx))
            .await
            .unwrap();
        let response = rx.await.unwrap().unwrap();
        assert!(!response.success);
        assert_eq!(response.term, 2);
        assert_eq!(node.election.deadline, deadline);
    }

    #[tokio::test(start_paused = true)]
    async fn lease_requests_wait_for_current_term_noop_application() {
        let dir = tempdir().unwrap();
        let (mut node, _, _) = Node::new_in_memory(config(3, dir.path().into()))
            .await
            .unwrap();
        become_leader(&mut node).await;
        assert_eq!(node.last_applied, 0);
        for command in [
            json!({"op":"lock","key":"k","owner_id":"a","ttl":1}),
            json!({"op":"release","key":"k","owner_id":"a"}),
        ] {
            let (tx, rx) = oneshot::channel();
            node.handle_inbound(Inbound::ProposeWrite(command, tx))
                .await
                .unwrap();
            let Err(ClientError::Rejected(error)) = rx.await.unwrap() else {
                panic!("lease should be rejected until the no-op applies")
            };
            assert_eq!(error.code, "leader_not_ready");
            assert_eq!(node.log.last_index(), 1);
        }
        tokio::time::advance(Duration::from_secs(10)).await;
        node.handle_completion(completion(2, 1, 1, 1, true))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert_eq!(node.leader_since, Some(Instant::now()));
    }

    #[tokio::test]
    async fn single_node_commits_noop_and_proposals_and_handles_null() {
        let (_dir, mut node, status) = node(1).await;
        become_leader(&mut node).await;
        assert_eq!(node.log.commit_index, 1);
        let (tx, rx) = oneshot::channel();
        node.handle_inbound(Inbound::Propose(Value::Null, tx))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        let result = rx.await.unwrap().unwrap();
        assert_eq!(result.index, 2);
        assert_eq!(result.state, Value::Null); // injected Echo, not Counter
        assert_eq!(node.log.entry(2).unwrap().command, Some(Value::Null));
        assert_eq!(status.borrow().commit_index, 2);
    }

    #[tokio::test]
    async fn stepdown_resolves_uncommitted_proposal_as_unknown_not_success() {
        let (_dir, mut node, _) = node(3).await;
        become_leader(&mut node).await;
        let (tx, mut rx) = oneshot::channel();
        node.handle_inbound(Inbound::Propose(json!("isolated"), tx))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        let mut next = node.election.clone();
        next.observe_term(2);
        node.commit_election(next).await.unwrap();
        node.maintain().await.unwrap();
        assert!(matches!(
            rx.await.unwrap(),
            Err(ClientError::OutcomeUnknown)
        ));
    }

    #[tokio::test]
    async fn persistence_failure_prevents_vote_reply_and_publication() {
        let (dir, mut node, status) = node(3).await;
        std::fs::create_dir(dir.path().join("hard-state.tmp")).unwrap();
        let (tx, rx) = oneshot::channel();
        let result = node
            .handle_inbound(Inbound::Vote(
                VoteRequest {
                    term: 1,
                    candidate_id: 2,
                    last_log_index: 0,
                    last_log_term: 0,
                },
                tx,
            ))
            .await;
        assert!(result.is_err());
        assert!(rx.await.is_err());
        assert_eq!(node.election.hard.current_term, 0);
        assert_eq!(status.borrow().current_term, 0);
    }

    #[tokio::test]
    async fn follower_success_is_durable_and_restored_log_is_used_for_voting() {
        let (dir, mut node, _) = node(3).await;
        let (tx, rx) = oneshot::channel();
        node.handle_inbound(Inbound::Append(
            AppendEntriesRequest {
                term: 3,
                leader_id: 2,
                leader_http_port: 8082,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![
                    Entry {
                        term: 2,
                        command: Some(json!("durable")),
                    }
                    .wire(),
                ],
                leader_commit: 1,
            },
            tx,
        ))
        .await
        .unwrap();
        assert!(rx.await.unwrap().unwrap().success);
        let config = node.config.clone();
        drop(node);
        let (mut node, _sender, _) = Node::with_state_machine(config, Box::<Echo>::default())
            .await
            .unwrap();
        assert_eq!(node.log.entry(1).unwrap().command, Some(json!("durable")));
        assert_eq!(node.election.hard.current_term, 3);
        let (tx, rx) = oneshot::channel();
        node.handle_inbound(Inbound::Vote(
            VoteRequest {
                term: 4,
                candidate_id: 3,
                last_log_index: 0,
                last_log_term: 0,
            },
            tx,
        ))
        .await
        .unwrap();
        assert!(!rx.await.unwrap().unwrap().vote_granted);
        drop(node);
        let (_, hard, log) = Storage::open(dir.path().into(), 1, vec![1, 2, 3]).unwrap();
        assert_eq!(hard.current_term, 4);
        assert_eq!(log.last_index(), 1);
    }

    #[tokio::test]
    async fn conflict_response_uses_term_hint_without_changing_match_index() {
        let (_dir, mut node, _) = node(3).await;
        let mut next = node.election.clone();
        next.observe_term(3);
        node.commit_election(next).await.unwrap();
        node.replace_log_suffix(
            1,
            [1, 2, 2, 3]
                .into_iter()
                .map(|term| Entry {
                    term,
                    command: None,
                })
                .collect(),
        )
        .await
        .unwrap();
        become_leader(&mut node).await;
        assert_eq!(node.progress[&2].next_index, 5);
        node.handle_completion(Completion {
            peer: 2,
            sent_term: 4,
            prev_index: 4,
            last_index: 5,
            leader_commit: 0,
            reply: Ok(Reply::Append(AppendEntriesResponse {
                term: 4,
                success: false,
                conflict_term: 2,
                conflict_index: 1,
            })),
        })
        .await
        .unwrap();
        assert_eq!(node.progress[&2].next_index, 4);
        assert_eq!(node.progress[&2].match_index, 0);
    }

    #[tokio::test]
    async fn in_memory_votes_replication_and_proposals_never_create_state_files() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("unused/nested/state");
        let config = config(3, path.clone());
        let (mut node, _sender, status) =
            Node::in_memory_with_state_machine(config.clone(), Box::<Echo>::default())
                .await
                .unwrap();
        assert!(node.storage.is_none());
        for (candidate_id, granted) in [(2, true), (3, false)] {
            let (tx, rx) = oneshot::channel();
            node.handle_inbound(Inbound::Vote(
                VoteRequest {
                    term: 2,
                    candidate_id,
                    last_log_index: 0,
                    last_log_term: 0,
                },
                tx,
            ))
            .await
            .unwrap();
            assert_eq!(rx.await.unwrap().unwrap().vote_granted, granted);
        }
        let (tx, rx) = oneshot::channel();
        node.handle_inbound(Inbound::Append(
            AppendEntriesRequest {
                term: 3,
                leader_id: 2,
                leader_http_port: 8082,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![
                    Entry {
                        term: 3,
                        command: Some(Value::Null),
                    }
                    .wire(),
                ],
                leader_commit: 1,
            },
            tx,
        ))
        .await
        .unwrap();
        assert!(rx.await.unwrap().unwrap().success);
        assert_eq!(node.log.entry(1).unwrap().command, Some(Value::Null));
        become_leader(&mut node).await;
        let (tx, mut rx) = oneshot::channel();
        node.handle_inbound(Inbound::Propose(json!("memory proposal"), tx))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        node.handle_completion(completion(2, 4, 3, 4, true))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert_eq!(rx.await.unwrap().unwrap().index, 3);
        assert_eq!(status.borrow().commit_index, 3);
        assert!(!dir.path().join("unused").exists());

        drop(node);
        let (fresh, _, status) = Node::new_in_memory(config).await.unwrap();
        assert_eq!(fresh.election.hard, HardState::default());
        assert_eq!(status.borrow().last_log_index, 0);
        assert_eq!(status.borrow().commit_index, 0);
        assert!(!dir.path().join("unused").exists());
    }

    #[tokio::test]
    async fn in_memory_ignores_locked_existing_state_without_modifying_it() {
        let (dir, mut disk, _) = node(3).await;
        let mut next = disk.election.clone();
        next.observe_term(7);
        disk.commit_election(next).await.unwrap();
        disk.replace_log_suffix(
            1,
            vec![Entry {
                term: 7,
                command: Some(json!("on disk")),
            }],
        )
        .await
        .unwrap();
        let hard = std::fs::read(dir.path().join("hard-state.json")).unwrap();
        let log = std::fs::read(dir.path().join("log.journal")).unwrap();

        // The durable node still holds its directory lock. A volatile node must
        // neither try to acquire that lock nor load its term or log.
        let (mut memory, _, status) = Node::new_in_memory(disk.config.clone()).await.unwrap();
        assert_eq!(status.borrow().current_term, 0);
        assert_eq!(status.borrow().last_log_index, 0);
        become_leader(&mut memory).await;
        assert_eq!(memory.election.hard.current_term, 1);
        assert_eq!(
            std::fs::read(dir.path().join("hard-state.json")).unwrap(),
            hard
        );
        assert_eq!(std::fs::read(dir.path().join("log.journal")).unwrap(), log);
    }

    #[tokio::test]
    async fn in_memory_accepts_a_data_path_that_is_not_a_directory() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("not-a-directory");
        std::fs::write(&path, b"untouched").unwrap();
        let (mut node, _, _) = Node::new_in_memory(config(1, path.clone())).await.unwrap();
        become_leader(&mut node).await;
        let (tx, rx) = oneshot::channel();
        node.handle_inbound(Inbound::Propose(json!({"key":"test","value":1}), tx))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert_eq!(rx.await.unwrap().unwrap().index, 2);
        assert_eq!(std::fs::read(path).unwrap(), b"untouched");
    }

    #[tokio::test]
    async fn each_proposal_returns_its_own_state_when_a_batch_commits() {
        let (_dir, mut node, status) = counter_node(3).await;
        become_leader(&mut node).await;
        let mut replies = Vec::new();
        for op in ["inc", "inc", "dec", "reset", "dec"] {
            let (tx, rx) = oneshot::channel();
            node.handle_inbound(Inbound::Propose(json!({"op":op}), tx))
                .await
                .unwrap();
            replies.push(rx);
        }
        assert_eq!(node.state_machine.state(), json!({"value":0}));
        for rx in &mut replies {
            assert!(matches!(
                rx.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        node.handle_completion(completion(2, 1, 6, 1, true))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        for (offset, (rx, expected)) in replies.into_iter().zip([1, 2, 1, 0, -1]).enumerate() {
            let result = rx.await.unwrap().unwrap();
            assert_eq!(result.index, offset as u64 + 2);
            assert_eq!(result.state, json!({"value":expected}));
        }
        assert_eq!(status.borrow().last_applied, 6);
        assert_eq!(node.state_machine.state(), json!({"value":-1}));
    }

    #[tokio::test(start_paused = true)]
    async fn asynchronous_proposals_wait_for_the_heartbeat_and_a_quorum() {
        let (_dir, mut node, _) = counter_node(3).await;
        node.config.asynchronous_commit = true;
        become_leader(&mut node).await;
        assert_eq!(node.replication_index, 1); // The leader's no-op is released immediately.

        // Start with the no-op replicated and its commit acknowledged by both peers.
        for progress in node.progress.values_mut() {
            progress.match_index = 1;
            progress.next_index = 2;
            progress.ack_commit = 1;
        }
        node.maintain().await.unwrap();
        assert_eq!(node.log.commit_index, 1);

        let deadline = node.next_heartbeat;
        let half_interval = (deadline - Instant::now()) / 2;
        let mut replies = Vec::new();
        for _ in 0..2 {
            let (tx, rx) = oneshot::channel();
            node.handle_inbound(Inbound::Propose(json!({"op":"inc"}), tx))
                .await
                .unwrap();
            node.maintain().await.unwrap();
            assert_eq!(node.next_heartbeat, deadline);
            assert!(node.in_flight.is_empty());
            replies.push(rx);
            tokio::time::advance(half_interval).await;
        }
        assert_eq!(node.log.last_index(), 3);
        assert_eq!(node.replication_index, 1);

        node.maintain().await.unwrap();
        assert_eq!(node.replication_index, 3);
        assert_eq!(node.in_flight.len(), 2);
        assert_eq!(node.log.commit_index, 1);
        for reply in &mut replies {
            assert!(matches!(
                reply.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }

        let term = node.election.hard.current_term;
        node.handle_completion(completion(2, term, 3, term, true))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert_eq!(node.log.commit_index, 3);
        for (mut reply, (index, value)) in replies.into_iter().zip([(2, 1), (3, 2)]) {
            let result = reply.try_recv().unwrap().unwrap();
            assert_eq!(result.index, index);
            assert_eq!(result.state, json!({"value":value}));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn asynchronous_single_node_proposals_also_wait_for_the_heartbeat() {
        let (_dir, mut node, _) = counter_node(1).await;
        node.config.asynchronous_commit = true;
        become_leader(&mut node).await;
        assert_eq!(node.log.commit_index, 1);

        let (tx, mut rx) = oneshot::channel();
        node.handle_inbound(Inbound::Propose(json!({"op":"inc"}), tx))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        tokio::time::advance(node.next_heartbeat - Instant::now()).await;
        node.maintain().await.unwrap();
        assert_eq!(rx.try_recv().unwrap().unwrap().index, 2);
        assert_eq!(node.log.commit_index, 2);
    }

    #[tokio::test]
    async fn invalid_counter_commands_never_enter_the_log() {
        let (_dir, mut node, _) = counter_node(1).await;
        become_leader(&mut node).await;
        for command in [
            Value::Null,
            json!("inc"),
            json!({"op":"other"}),
            json!({"op":"inc","extra":1}),
        ] {
            let (tx, rx) = oneshot::channel();
            node.handle_inbound(Inbound::Propose(command, tx))
                .await
                .unwrap();
            assert!(matches!(rx.await.unwrap(), Err(ClientError::Rejected(_))));
            assert_eq!(node.log.last_index(), 1);
            assert_eq!(node.state_machine.state(), json!({"value":0}));
        }
    }

    #[tokio::test]
    async fn followers_apply_only_committed_entries_and_duplicates_do_not_apply_twice() {
        let (_dir, mut node, _) = counter_node(3).await;
        let mut request = AppendEntriesRequest {
            term: 1,
            leader_id: 2,
            leader_http_port: 8082,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![
                Entry {
                    term: 1,
                    command: Some(json!({"op":"inc"})),
                }
                .wire(),
                Entry {
                    term: 1,
                    command: Some(json!({"op":"reset"})),
                }
                .wire(),
            ],
            leader_commit: 0,
        };
        append(&mut node, request.clone()).await;
        assert_eq!(node.last_applied, 0);
        assert_eq!(node.state_machine.state(), json!({"value":0}));
        request.leader_commit = 1;
        for _ in 0..3 {
            append(&mut node, request.clone()).await;
        }
        assert_eq!(node.last_applied, 1);
        assert_eq!(node.state_machine.state(), json!({"value":1}));
        let replacement = AppendEntriesRequest {
            term: 2,
            leader_id: 3,
            leader_http_port: 8083,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: vec![
                Entry {
                    term: 2,
                    command: Some(json!({"op":"inc"})),
                }
                .wire(),
            ],
            leader_commit: 2,
        };
        for _ in 0..3 {
            append(&mut node, replacement.clone()).await;
        }
        assert_eq!(node.last_applied, 2);
        assert_eq!(node.state_machine.state(), json!({"value":2}));
    }

    #[tokio::test]
    async fn durable_restart_replays_only_the_prefix_proven_committed() {
        let dir = tempdir().unwrap();
        let config = config(3, dir.path().into());
        let (mut node, _, _) = Node::with_state_machine(config.clone(), Box::<Counter>::default())
            .await
            .unwrap();
        append(
            &mut node,
            AppendEntriesRequest {
                term: 1,
                leader_id: 2,
                leader_http_port: 8082,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: ["inc", "inc", "reset"]
                    .into_iter()
                    .map(|op| {
                        Entry {
                            term: 1,
                            command: Some(json!({"op":op})),
                        }
                        .wire()
                    })
                    .collect(),
                leader_commit: 2,
            },
        )
        .await;
        assert_eq!(node.state_machine.state(), json!({"value":2}));
        drop(node);
        let (mut node, _, _) = Node::with_state_machine(config, Box::<Counter>::default())
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert_eq!(node.last_applied, 0);
        assert_eq!(node.state_machine.state(), json!({"value":0}));
        // This heartbeat proves only the first entry, not the trailing suffix.
        append(
            &mut node,
            AppendEntriesRequest {
                term: 2,
                leader_id: 2,
                leader_http_port: 8082,
                prev_log_index: 1,
                prev_log_term: 1,
                entries: vec![],
                leader_commit: 1,
            },
        )
        .await;
        assert_eq!(node.state_machine.state(), json!({"value":1}));
        append(
            &mut node,
            AppendEntriesRequest {
                term: 2,
                leader_id: 2,
                leader_http_port: 8082,
                prev_log_index: 2,
                prev_log_term: 1,
                entries: vec![
                    Entry {
                        term: 2,
                        command: Some(json!({"op":"dec"})),
                    }
                    .wire(),
                ],
                leader_commit: 3,
            },
        )
        .await;
        assert_eq!(node.last_applied, 3);
        assert_eq!(node.state_machine.state(), json!({"value":1}));
    }

    #[tokio::test]
    async fn bounded_replay_preserves_committed_replies_across_stepdown() {
        let (_dir, mut node, status) = counter_node(3).await;
        become_leader(&mut node).await;
        let mut replies = Vec::new();
        for _ in 0..MAX_PENDING {
            let (tx, rx) = oneshot::channel();
            node.handle_inbound(Inbound::Propose(json!({"op":"inc"}), tx))
                .await
                .unwrap();
            replies.push(rx);
        }
        let mut last = replies.pop().unwrap();
        node.handle_completion(completion(2, 1, MAX_PENDING as u64 + 1, 1, true))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert_eq!(status.borrow().last_applied, MAX_APPLY_BATCH);
        let mut next = node.election.clone();
        next.observe_term(2);
        node.commit_election(next).await.unwrap();
        node.maintain().await.unwrap();
        assert_eq!(node.last_applied, 2 * MAX_APPLY_BATCH);
        assert!(matches!(
            last.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        node.maintain().await.unwrap();
        assert_eq!(
            last.await.unwrap().unwrap().state,
            json!({"value":MAX_PENDING})
        );
    }

    #[tokio::test]
    async fn timed_out_or_disconnected_proposals_still_apply_if_committed() {
        let (_dir, mut node, _) = counter_node(3).await;
        become_leader(&mut node).await;
        let (tx, rx) = oneshot::channel();
        node.handle_inbound(Inbound::Propose(json!({"op":"inc"}), tx))
            .await
            .unwrap();
        drop(rx);
        node.maintain().await.unwrap(); // cleans up the canceled client, not its log entry
        assert!(node.pending.is_empty());
        node.handle_completion(completion(2, 1, 2, 1, true))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert_eq!(node.state_machine.state(), json!({"value":1}));
        assert_eq!(node.last_applied, 2);
    }

    #[tokio::test]
    async fn application_rejection_consumes_the_entry_and_later_commands_continue() {
        struct RejectInc(Counter);
        impl StateMachine for RejectInc {
            fn validate(&self, command: &Value) -> Result<(), CommandError> {
                self.0.validate(command)
            }
            fn apply(&mut self, command: &Value) -> Result<(), CommandError> {
                if command["op"] == "inc" {
                    Err(CommandError::new("example_rejection", "rejected"))
                } else {
                    self.0.apply(command)
                }
            }
            fn state(&self) -> Value {
                self.0.state()
            }
        }
        let dir = tempdir().unwrap();
        let (mut node, _, _) = Node::in_memory_with_state_machine(
            config(1, dir.path().into()),
            Box::new(RejectInc(Counter::default())),
        )
        .await
        .unwrap();
        become_leader(&mut node).await;
        let (tx, rx) = oneshot::channel();
        node.handle_inbound(Inbound::Propose(json!({"op":"inc"}), tx))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        let Err(ClientError::Application {
            index,
            error,
            state,
            ..
        }) = rx.await.unwrap()
        else {
            panic!("expected application rejection")
        };
        assert_eq!(index, 2);
        assert_eq!(error.code, "example_rejection");
        assert_eq!(state, json!({"value":0}));
        assert_eq!(node.last_applied, 2);
        let (tx, rx) = oneshot::channel();
        node.handle_inbound(Inbound::Propose(json!({"op":"dec"}), tx))
            .await
            .unwrap();
        node.maintain().await.unwrap();
        assert_eq!(rx.await.unwrap().unwrap().state, json!({"value":-1}));
    }

    #[tokio::test]
    async fn incompatible_historical_commands_are_not_silently_skipped() {
        let (_dir, mut node, _) = counter_node(3).await;
        append(
            &mut node,
            AppendEntriesRequest {
                term: 1,
                leader_id: 2,
                leader_http_port: 8082,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![
                    Entry {
                        term: 1,
                        command: Some(Value::Null),
                    }
                    .wire(),
                ],
                leader_commit: 0,
            },
        )
        .await;
        node.log.commit_index = 1;
        assert!(
            node.maintain()
                .await
                .unwrap_err()
                .to_string()
                .contains("incompatible")
        );
        assert_eq!(node.last_applied, 0);
    }

    #[tokio::test]
    async fn new_leader_noop_can_commit_and_replay_an_inherited_uncommitted_command() {
        let dir = tempdir().unwrap();
        let config = config(1, dir.path().into());
        let (mut node, _, _) = Node::new(config.clone()).await.unwrap();
        let mut next = node.election.clone();
        next.observe_term(1);
        node.commit_election(next).await.unwrap();
        // Crash after local persistence, before advancing commitment/application.
        node.replace_log_suffix(
            1,
            vec![Entry {
                term: 1,
                command: Some(json!({"key":"inherited","value":null})),
            }],
        )
        .await
        .unwrap();
        drop(node);
        let (mut node, _, status) = Node::new(config).await.unwrap();
        assert_eq!(node.last_applied, 0);
        assert_eq!(node.state_machine.get("inherited"), None);
        become_leader(&mut node).await;
        assert_eq!(node.election.hard.current_term, 2);
        assert_eq!(status.borrow().last_applied, 2);
        assert_eq!(node.state_machine.get("inherited"), Some(&Value::Null));
    }
}

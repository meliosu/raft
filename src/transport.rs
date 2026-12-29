//! HTTP/JSON transport for Raft peers.
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{DefaultBodyLimit, Request, State, rejection::JsonRejection},
    http::{StatusCode, Uri, header},
    routing::post,
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use crate::{
    api::json_bytes,
    node::Inbound,
    replication::{LARGE_RPC_TIMEOUT, MAX_BATCH_BYTES, MAX_RPC_BYTES},
    rpc::{AppendEntriesRequest, AppendEntriesResponse, VoteRequest, VoteResponse},
};

const REQUEST_VOTE: &str = "/raft/request-vote";
const APPEND_ENTRIES: &str = "/raft/append-entries";
// Votes and both kinds of response contain only a few integers and booleans.
const SMALL_RPC_BYTES: usize = 4096;

pub async fn serve(listener: TcpListener, app: Router, shutdown: CancellationToken) -> Result<()> {
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await
        .context("HTTP server")
}

#[derive(Clone)]
struct RpcState {
    sender: mpsc::Sender<Inbound>,
    timeout: Duration,
}

pub fn router(sender: mpsc::Sender<Inbound>, timeout: Duration) -> Router {
    Router::new()
        .route(REQUEST_VOTE, post(request_vote).layer(DefaultBodyLimit::max(SMALL_RPC_BYTES)))
        .route(APPEND_ENTRIES, post(append_entries).layer(DefaultBodyLimit::max(MAX_RPC_BYTES)))
        .with_state(RpcState { sender, timeout })
}

type RpcError = (StatusCode, Json<Value>);

fn invalid_json(error: JsonRejection) -> RpcError {
    (error.status(), Json(json!({"error": error.body_text()})))
}

fn unavailable() -> RpcError {
    (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"error":"raft_unavailable"})))
}

async fn dispatch<T>(
    state: RpcState,
    event: Inbound,
    receiver: oneshot::Receiver<Result<T, String>>,
) -> Result<Json<T>, RpcError> {
    timeout(state.timeout, async {
        state.sender.send(event).await.map_err(|_| unavailable())?;
        receiver.await.map_err(|_| unavailable())?
            .map(Json)
            .map_err(|message| (StatusCode::UNPROCESSABLE_ENTITY, Json(json!({"error":message}))))
    })
    .await
    .map_err(|_| (StatusCode::GATEWAY_TIMEOUT, Json(json!({"error":"raft_timeout"}))))?
}

async fn request_vote(
    State(state): State<RpcState>,
    body: Result<Json<VoteRequest>, JsonRejection>,
) -> Result<Json<VoteResponse>, RpcError> {
    let Json(request) = body.map_err(invalid_json)?;
    let (reply, receiver) = oneshot::channel();
    dispatch(state, Inbound::Vote(request, reply), receiver).await
}

async fn append_entries(
    State(mut state): State<RpcState>,
    request: Request,
) -> Result<Json<AppendEntriesResponse>, RpcError> {
    let bytes = json_bytes(request).await.map_err(invalid_json)?;
    let Json(request) = if bytes.len() > MAX_BATCH_BYTES {
        state.timeout = state.timeout.max(LARGE_RPC_TIMEOUT);
        tokio::task::spawn_blocking(move || Json::from_bytes(&bytes))
            .await
            .map_err(|_| unavailable())?
    } else {
        Json::from_bytes(&bytes)
    }.map_err(invalid_json)?;
    let (reply, receiver) = oneshot::channel();
    dispatch(state, Inbound::Append(request, reply), receiver).await
}

#[derive(Clone)]
pub(crate) struct PeerClient {
    http: Client<HttpConnector, Body>,
    vote_uri: Uri,
    append_uri: Uri,
}

impl PeerClient {
    pub(crate) fn new(address: &str, connect_timeout: Duration) -> Result<Self> {
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(connect_timeout));
        connector.set_nodelay(true);
        let base = address.trim_end_matches('/');
        Ok(Self {
            http: Client::builder(TokioExecutor::new()).build(connector),
            vote_uri: format!("{base}{REQUEST_VOTE}").parse()?,
            append_uri: format!("{base}{APPEND_ENTRIES}").parse()?,
        })
    }

    async fn post<T: DeserializeOwned>(&self, uri: &Uri, bytes: Vec<u8>) -> Result<T> {
        ensure!(bytes.len() <= MAX_RPC_BYTES, "RPC too large");
        let request = axum::http::Request::post(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(bytes))?;
        let response = self.http.request(request).await?;
        // Only a Raft reply from this peer counts; never follow redirects.
        ensure!(response.status() == StatusCode::OK, "peer returned HTTP {}", response.status());
        let body = to_bytes(Body::new(response.into_body()), SMALL_RPC_BYTES).await?;
        serde_json::from_slice(&body).context("invalid Raft response")
    }

    pub(crate) async fn request_vote(&self, request: VoteRequest) -> Result<VoteResponse> {
        self.post(&self.vote_uri, serde_json::to_vec(&request)?).await
    }

    pub(crate) async fn append_entries(
        &self,
        request: AppendEntriesRequest,
        batch_bytes: usize,
    ) -> Result<AppendEntriesResponse> {
        let bytes = if batch_bytes > MAX_BATCH_BYTES {
            tokio::task::spawn_blocking(move || {
                let mut bytes = Vec::with_capacity(batch_bytes + 512);
                serde_json::to_writer(&mut bytes, &request)?;
                Ok::<_, serde_json::Error>(bytes)
            }).await??
        } else {
            serde_json::to_vec(&request)?
        };
        self.post(&self.append_uri, bytes).await
    }
}

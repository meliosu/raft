use std::time::Duration;

use prost::Message;
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};
use tonic::{Request, Response, Status};

use crate::{
    node::Inbound,
    proto::{
        AppendEntriesRequest, AppendEntriesResponse, VoteRequest, VoteResponse,
        election_server::Election,
    },
    replication::{LARGE_RPC_TIMEOUT, MAX_BATCH_BYTES},
};

#[derive(Clone)]
pub struct ElectionService {
    sender: mpsc::Sender<Inbound>,
    timeout: Duration,
}

impl ElectionService {
    pub fn new(sender: mpsc::Sender<Inbound>, timeout: Duration) -> Self {
        Self { sender, timeout }
    }

    async fn dispatch<T>(
        &self,
        event: Inbound,
        receiver: oneshot::Receiver<Result<T, Status>>,
        limit: Duration,
    ) -> Result<Response<T>, Status> {
        timeout(limit, async {
            self.sender
                .send(event)
                .await
                .map_err(|_| Status::unavailable("Raft task stopped"))?;
            receiver
                .await
                .map_err(|_| Status::unavailable("Raft task stopped"))?
                .map(Response::new)
        })
        .await
        .map_err(|_| Status::deadline_exceeded("Raft task busy"))?
    }
}

#[tonic::async_trait]
impl Election for ElectionService {
    async fn request_vote(
        &self,
        request: Request<VoteRequest>,
    ) -> Result<Response<VoteResponse>, Status> {
        let (reply, receiver) = oneshot::channel();
        self.dispatch(
            Inbound::Vote(request.into_inner(), reply),
            receiver,
            self.timeout,
        )
        .await
    }

    async fn append_entries(
        &self,
        request: Request<AppendEntriesRequest>,
    ) -> Result<Response<AppendEntriesResponse>, Status> {
        let (reply, receiver) = oneshot::channel();
        let limit = if request.get_ref().encoded_len() > MAX_BATCH_BYTES {
            self.timeout.max(LARGE_RPC_TIMEOUT)
        } else {
            self.timeout
        };
        self.dispatch(
            Inbound::Append(request.into_inner(), reply),
            receiver,
            limit,
        )
        .await
    }
}

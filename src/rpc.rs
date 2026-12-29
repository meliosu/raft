//! JSON messages exchanged between members of the Raft cluster.
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::replication::Entry;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VoteRequest {
    pub term: u64,
    pub candidate_id: u64,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct VoteResponse {
    pub term: u64,
    pub vote_granted: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppendEntriesRequest {
    pub term: u64,
    pub leader_id: u64,
    /// Followers combine this port with the configured host for client redirects.
    pub leader_http_port: u16,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    // Share the leader's retained entries across parallel sends to followers.
    pub entries: Vec<Arc<Entry>>,
    pub leader_commit: u64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct AppendEntriesResponse {
    pub term: u64,
    pub success: bool,
    /// First index of the conflicting term, or last index + 1 if missing.
    pub conflict_index: u64,
    pub conflict_term: u64,
}

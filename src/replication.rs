//! Log matching and bounded wire batches, independent of networking and storage.
use std::{borrow::Borrow, io, sync::Arc, time::Duration};

use anyhow::{Result, ensure};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::proto::{AppendEntriesRequest, AppendEntriesResponse, LogEntry};

pub const MAX_COMMAND_BYTES: usize = 1024 * 1024 * 1024;
pub const MAX_COMMAND_DEPTH: usize = 64;
pub const MAX_BATCH_BYTES: usize = 128 * 1024;
pub const MAX_BATCH_ENTRIES: usize = 64;
// AppendEntries metadata and the entry's protobuf envelope are extra to the
// command itself. Both tonic and the journal use 32-bit length fields.
pub const MAX_RPC_BYTES: usize = MAX_COMMAND_BYTES + 1024;
pub const MAX_PAGE_ENTRIES: usize = 100;
pub(crate) const LARGE_RPC_TIMEOUT: Duration = Duration::from_secs(180);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub term: u64,
    // Outer Option distinguishes a no-op from the JSON command `null`.
    pub command: Option<Value>,
}

pub fn validate_command(command: &Value) -> Result<()> {
    command_size(command).map(|_| ())
}

pub(crate) fn command_size(command: &Value) -> Result<usize> {
    fn check_depth(value: &Value, depth: usize) -> Result<()> {
        ensure!(depth <= MAX_COMMAND_DEPTH, "command nesting too deep");
        match value {
            Value::Array(values) => {
                for value in values {
                    check_depth(value, depth + 1)?;
                }
            }
            Value::Object(values) => {
                for value in values.values() {
                    check_depth(value, depth + 1)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    check_depth(command, 0)?;
    // Measure the exact compact JSON size without allocating another copy.
    struct Size(usize);

    impl io::Write for Size {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut size = Size(0);
    serde_json::to_writer(&mut size, command)?;
    ensure!(size.0 <= MAX_COMMAND_BYTES, "command too large");
    Ok(size.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn entry(term: u64) -> Entry {
        Entry {
            term,
            command: Some(json!({"term": term})),
        }
    }
    fn log(terms: &[u64]) -> ReplicatedLog {
        let mut log = ReplicatedLog::default();
        if !terms.is_empty() {
            log.replace(1, terms.iter().map(|&term| entry(term)).collect())
                .unwrap();
        }
        log
    }
    fn request(prev: u64, term: u64, terms: &[u64], commit: u64) -> AppendEntriesRequest {
        AppendEntriesRequest {
            term: 10,
            leader_id: 2,
            leader_http_port: 8082,
            prev_log_index: prev,
            prev_log_term: term,
            entries: terms.iter().map(|&term| entry(term).wire()).collect(),
            leader_commit: commit,
        }
    }
    fn append(log: &mut ReplicatedLog, request: &AppendEntriesRequest) -> AppendEntriesResponse {
        let plan = log
            .plan_append(request, ReplicatedLog::decode(request).unwrap())
            .unwrap();
        if let Some((from, entries)) = plan.mutation {
            log.replace(from, entries).unwrap();
        }
        log.commit_index = plan.commit_index;
        plan.response
    }

    #[test]
    fn rejects_missing_and_conflicting_prefix_with_hints() {
        let mut log = log(&[1, 2, 2, 3]);
        let missing = append(&mut log, &request(6, 3, &[], 6));
        assert!(!missing.success);
        assert_eq!((missing.conflict_index, missing.conflict_term), (5, 0));
        let conflict = append(&mut log, &request(3, 1, &[], 3));
        assert!(!conflict.success);
        assert_eq!((conflict.conflict_index, conflict.conflict_term), (2, 2));
        assert_eq!(log.commit_index, 0);
        assert_eq!(log.last_index(), 4);
    }

    #[test]
    fn empty_and_short_requests_preserve_unmentioned_suffix_and_bound_commit() {
        let mut log = log(&[1, 2, 3, 3]);
        assert!(append(&mut log, &request(1, 1, &[], 100)).success);
        assert_eq!(log.last_index(), 4);
        assert_eq!(log.commit_index, 1);
        assert!(append(&mut log, &request(1, 1, &[2], 100)).success);
        assert_eq!(log.last_index(), 4);
        assert_eq!(log.commit_index, 2);
        // An older duplicate does not decrease commitIndex.
        append(&mut log, &request(0, 0, &[1], 0));
        assert_eq!(log.commit_index, 2);
    }

    #[test]
    fn repairs_only_conflicting_suffix_and_duplicate_is_idempotent() {
        let mut log = log(&[1, 2, 2, 4, 4]);
        log.commit_index = 2;
        let req = request(2, 2, &[3, 3], 4);
        assert!(append(&mut log, &req).success);
        assert_eq!(
            (1..=4).map(|i| log.term(i).unwrap()).collect::<Vec<_>>(),
            vec![1, 2, 3, 3]
        );
        assert_eq!((log.last_index(), log.commit_index), (4, 4));
        let plan = log
            .plan_append(&req, ReplicatedLog::decode(&req).unwrap())
            .unwrap();
        assert!(plan.response.success);
        assert!(plan.mutation.is_none());
    }

    #[test]
    fn never_overwrites_committed_entries_or_changes_same_term_payload() {
        let mut log = log(&[1, 2]);
        log.commit_index = 2;
        let req = request(1, 1, &[3], 2);
        assert!(
            log.plan_append(&req, ReplicatedLog::decode(&req).unwrap())
                .is_err()
        );
        let mut req = request(1, 1, &[2], 2);
        req.entries[0].command_json = Some("\"different\"".into());
        assert!(
            log.plan_append(&req, ReplicatedLog::decode(&req).unwrap())
                .is_err()
        );
    }

    #[test]
    fn batches_are_bounded_by_count_and_bytes() {
        let mut log = log(&vec![1; MAX_BATCH_ENTRIES + 10]);
        assert_eq!(log.batch(1).len(), MAX_BATCH_ENTRIES);
        assert!(log.batch(log.last_index() + 1).is_empty());
        assert_eq!(log.batch_through(2, 3).len(), 2);
        assert!(log.batch_through(4, 3).is_empty());
        let command = json!("x".repeat(MAX_BATCH_BYTES / 4));
        log.replace(
            1,
            vec![
                Entry {
                    term: 1,
                    command: Some(command)
                };
                20
            ],
        )
        .unwrap();
        let batch = log.batch(1);
        assert!(batch.len() < 20 && !batch.is_empty());
        assert!(
            batch
                .iter()
                .map(|e| prost::Message::encoded_len(e) + 8)
                .sum::<usize>()
                <= MAX_BATCH_BYTES
        );
        log.replace(
            2,
            vec![
                Entry {
                    term: 1,
                    command: Some(json!("x".repeat(MAX_BATCH_BYTES))),
                },
                entry(1),
            ],
        )
        .unwrap();
        assert_eq!(log.batch(1).len(), 1);
        assert_eq!(log.batch(2).len(), 1);
        assert!(log.large_entry(2).is_some());
        assert_eq!(log.batch(3).len(), 1);
    }

    #[test]
    fn validates_wire_entries_and_index_arithmetic() {
        for req in [
            request(0, 1, &[], 0),
            request(1, 0, &[], 0),
            request(0, 0, &[2, 1], 0),
            request(0, 0, &[0], 0),
            request(u64::MAX, 1, &[1], 0),
            request(0, 0, &vec![1; MAX_BATCH_ENTRIES + 1], 0),
        ] {
            assert!(ReplicatedLog::decode(&req).is_err());
        }
        let mut req = request(0, 0, &[1], 0);
        req.entries[0].command_json = Some("invalid json".into());
        assert!(ReplicatedLog::decode(&req).is_err());
        req.entries[0].command_json = Some(format!(
            "{}null{}",
            "[".repeat(MAX_COMMAND_DEPTH + 1),
            "]".repeat(MAX_COMMAND_DEPTH + 1)
        ));
        assert!(ReplicatedLog::decode(&req).is_err());
    }

    #[test]
    fn maximum_command_fits_in_a_single_rpc() {
        let entry = LogEntry {
            term: u64::MAX,
            command_json: Some(String::new()),
        };
        let request = AppendEntriesRequest {
            term: u64::MAX,
            leader_id: u64::MAX,
            leader_http_port: u32::MAX,
            prev_log_index: u64::MAX - 2,
            prev_log_term: u64::MAX,
            entries: vec![entry],
            leader_commit: u64::MAX,
        };
        // Enlarging the command affects two protobuf length prefixes, each
        // growing by at most four bytes. No GiB-sized test allocation needed.
        assert!(request.encoded_len() + MAX_COMMAND_BYTES + 8 <= MAX_RPC_BYTES);
    }

    #[test]
    fn json_null_is_a_command_not_a_noop() {
        let entry = Entry {
            term: 1,
            command: Some(Value::Null),
        };
        let stored = serde_json::to_vec(&StoredEntry::from(&entry)).unwrap();
        assert_eq!(
            serde_json::from_slice::<StoredEntry>(&stored)
                .unwrap()
                .into_entry()
                .unwrap(),
            entry
        );
        assert_eq!(entry.wire().command_json.as_deref(), Some("null"));
    }

    #[test]
    fn command_depth_is_bounded_below_journal_json_recursion_limit() {
        let mut command = Value::Null;
        for _ in 0..MAX_COMMAND_DEPTH {
            command = Value::Array(vec![command]);
        }
        assert!(validate_command(&command).is_ok());
        let entry = Entry {
            term: 1,
            command: Some(command.clone()),
        };
        let bytes = serde_json::to_vec(&StoredEntry::from(&entry)).unwrap();
        assert_eq!(
            serde_json::from_slice::<StoredEntry>(&bytes)
                .unwrap()
                .into_entry()
                .unwrap(),
            entry
        );
        command = Value::Array(vec![command]);
        assert!(validate_command(&command).is_err());
    }

    #[test]
    fn floating_point_commands_roundtrip_without_changing_log_identity() {
        for number in [
            0.8455124082255701,
            f64::MIN_POSITIVE,
            f64::MAX,
            -0.0,
            1.2345678901234567,
        ] {
            let entry = Entry {
                term: 1,
                command: Some(json!(number)),
            };
            let req = AppendEntriesRequest {
                term: 1,
                leader_id: 2,
                leader_http_port: 8082,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![entry.wire()],
                leader_commit: 0,
            };
            assert_eq!(ReplicatedLog::decode(&req).unwrap(), vec![entry.clone()]);
            let bytes = serde_json::to_vec(&StoredEntry::from(&entry)).unwrap();
            assert_eq!(
                serde_json::from_slice::<StoredEntry>(&bytes)
                    .unwrap()
                    .into_entry()
                    .unwrap(),
                entry
            );
        }
    }
}

// Serde normally decodes Some(Value::Null) as None. Store the entry kind
// explicitly in the journal so a client null command survives a restart.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredEntry<T = Value> {
    pub term: u64,
    pub noop: bool,
    pub command: T,
}

impl<'a> From<&'a Entry> for StoredEntry<&'a Value> {
    fn from(entry: &'a Entry) -> Self {
        Self {
            term: entry.term,
            noop: entry.command.is_none(),
            command: entry.command.as_ref().unwrap_or(&Value::Null),
        }
    }
}

impl StoredEntry {
    pub fn into_entry(self) -> Result<Entry> {
        ensure!(!self.noop || self.command.is_null(), "invalid stored no-op");
        Ok(Entry {
            term: self.term,
            command: (!self.noop).then_some(self.command),
        })
    }
}

impl Entry {
    pub fn wire(&self) -> LogEntry {
        LogEntry {
            term: self.term,
            command_json: self.command.as_ref().map(Value::to_string),
        }
    }
}

#[derive(Clone)]
pub(crate) struct PreparedEntry {
    entry: Arc<Entry>,
    pub(crate) command_bytes: usize,
}

impl PreparedEntry {
    pub(crate) fn new(entry: Entry) -> Result<Self> {
        let command_bytes = entry.command.as_ref().map(command_size).transpose()?;
        Ok(Self {
            entry: Arc::new(entry),
            command_bytes: command_bytes.unwrap_or(0),
        })
    }

    fn batch_bytes(&self) -> usize {
        // Two protobuf envelopes and the term take at most 25 bytes.
        self.command_bytes + 32
    }

    pub(crate) fn wire(&self) -> Result<LogEntry> {
        let mut bytes = Vec::with_capacity(self.command_bytes);
        let command_json = if let Some(command) = &self.entry.command {
            serde_json::to_writer(&mut bytes, command)?;
            Some(String::from_utf8(bytes)?)
        } else {
            None
        };
        Ok(LogEntry {
            term: self.entry.term,
            command_json,
        })
    }
}

impl Borrow<Entry> for PreparedEntry {
    fn borrow(&self) -> &Entry {
        &self.entry
    }
}

#[derive(Default)]
pub struct ReplicatedLog {
    entries: Vec<PreparedEntry>,
    pub commit_index: u64,
}

pub struct AppendPlan<T = Entry> {
    pub response: AppendEntriesResponse,
    pub mutation: Option<(u64, Vec<T>)>,
    pub commit_index: u64,
}

impl ReplicatedLog {
    pub fn last_index(&self) -> u64 {
        self.entries.len() as u64
    }

    pub fn term(&self, index: u64) -> Option<u64> {
        if index == 0 {
            Some(0)
        } else {
            self.entry(index).map(|entry| entry.term)
        }
    }

    pub fn entry(&self, index: u64) -> Option<&Entry> {
        self.prepared_entry(index).map(Borrow::borrow)
    }

    fn prepared_entry(&self, index: u64) -> Option<&PreparedEntry> {
        usize::try_from(index.checked_sub(1)?)
            .ok()
            .and_then(|i| self.entries.get(i))
    }

    pub(crate) fn large_entry(&self, index: u64) -> Option<PreparedEntry> {
        self.prepared_entry(index)
            .filter(|entry| entry.batch_bytes() > MAX_BATCH_BYTES)
            .cloned()
    }

    pub(crate) fn commands(&self) -> impl Iterator<Item = &Value> {
        self.entries
            .iter()
            .filter_map(|entry| entry.entry.command.as_ref())
    }

    pub fn last_index_of_term(&self, term: u64) -> Option<u64> {
        // Terms are nondecreasing, so even a very long conflicting term takes
        // logarithmic work rather than scanning the entire retained log.
        let end = self
            .entries
            .partition_point(|entry| entry.entry.term <= term);
        (end > 0 && self.entries[end - 1].entry.term == term).then_some(end as u64)
    }

    /// Also used during journal replay. Never replace an already committed entry.
    pub fn replace(&mut self, from: u64, entries: Vec<Entry>) -> Result<()> {
        let entries = entries
            .into_iter()
            .map(PreparedEntry::new)
            .collect::<Result<Vec<_>>>()?;
        self.replace_prepared(from, entries)
    }

    pub(crate) fn replace_prepared(
        &mut self,
        from: u64,
        entries: Vec<PreparedEntry>,
    ) -> Result<()> {
        ensure!(
            from > self.commit_index && from <= self.last_index() + 1,
            "invalid log suffix replacement or overwrite of committed entry"
        );
        ensure!(!entries.is_empty(), "empty log mutation");
        let mut previous = self.term(from - 1).unwrap();
        for entry in &entries {
            ensure!(
                entry.entry.term > 0 && entry.entry.term >= previous,
                "invalid log terms"
            );
            previous = entry.entry.term;
        }
        self.entries.truncate((from - 1) as usize);
        self.entries.extend(entries);
        Ok(())
    }

    pub fn batch(&self, from: u64) -> Vec<LogEntry> {
        self.batch_through(from, self.last_index())
    }

    pub(crate) fn batch_through(&self, from: u64, through: u64) -> Vec<LogEntry> {
        let mut bytes = 0;
        let mut batch = Vec::new();
        for index in from..=through.min(self.last_index()) {
            let entry = self.prepared_entry(index).unwrap();
            let size = entry.batch_bytes();
            if batch.len() == MAX_BATCH_ENTRIES
                || (!batch.is_empty() && bytes + size > MAX_BATCH_BYTES)
            {
                break;
            }
            bytes += size;
            batch.push(entry.entry.wire());
        }
        batch
    }

    pub fn decode(request: &AppendEntriesRequest) -> Result<Vec<Entry>> {
        Ok(Self::decode_prepared(request)?
            .into_iter()
            .map(|entry| Arc::unwrap_or_clone(entry.entry))
            .collect())
    }

    pub(crate) fn decode_prepared(request: &AppendEntriesRequest) -> Result<Vec<PreparedEntry>> {
        ensure!(
            request.entries.len() <= MAX_BATCH_ENTRIES,
            "too many entries"
        );
        ensure!(request.encoded_len() <= MAX_RPC_BYTES, "RPC too large");
        ensure!(
            (request.prev_log_index == 0) == (request.prev_log_term == 0),
            "invalid previous entry"
        );
        ensure!(
            request.prev_log_term <= request.term,
            "previous term exceeds leader term"
        );
        request
            .prev_log_index
            .checked_add(request.entries.len() as u64)
            .filter(|last| *last < u64::MAX)
            .ok_or_else(|| anyhow::anyhow!("log index overflow"))?;
        let mut previous = request.prev_log_term;
        let mut command_bytes = 0;
        request
            .entries
            .iter()
            .map(|entry| {
                ensure!(
                    entry.term > 0 && entry.term >= previous && entry.term <= request.term,
                    "invalid entry term"
                );
                previous = entry.term;
                let command = entry
                    .command_json
                    .as_ref()
                    .map(|json| {
                        ensure!(json.len() <= MAX_COMMAND_BYTES, "command too large");
                        serde_json::from_str::<Value>(json).map_err(Into::into)
                    })
                    .transpose()?;
                let entry = PreparedEntry::new(Entry {
                    term: entry.term,
                    command,
                })?;
                command_bytes += entry.command_bytes;
                ensure!(
                    command_bytes <= MAX_COMMAND_BYTES,
                    "command batch too large"
                );
                Ok(entry)
            })
            .collect()
    }

    pub fn plan_append(
        &self,
        request: &AppendEntriesRequest,
        entries: Vec<Entry>,
    ) -> Result<AppendPlan> {
        self.plan(request, entries)
    }

    pub(crate) fn plan_prepared_append(
        &self,
        request: &AppendEntriesRequest,
        entries: Vec<PreparedEntry>,
    ) -> Result<AppendPlan<PreparedEntry>> {
        self.plan(request, entries)
    }

    fn plan<T: Borrow<Entry>>(
        &self,
        request: &AppendEntriesRequest,
        mut entries: Vec<T>,
    ) -> Result<AppendPlan<T>> {
        let mut response = AppendEntriesResponse {
            term: request.term,
            success: false,
            conflict_index: 0,
            conflict_term: 0,
        };
        if request.prev_log_index > self.last_index() {
            response.conflict_index = self.last_index() + 1;
        } else if self.term(request.prev_log_index) != Some(request.prev_log_term) {
            let term = self.term(request.prev_log_index).unwrap();
            let first = self
                .entries
                .partition_point(|entry| entry.entry.term < term) as u64
                + 1;
            response.conflict_term = term;
            response.conflict_index = first;
        } else {
            let mut conflict = None;
            for (offset, entry) in entries.iter().enumerate() {
                let entry = entry.borrow();
                let index = request.prev_log_index + offset as u64 + 1;
                match self.entry(index) {
                    Some(existing) if existing.term == entry.term => {
                        ensure!(existing == entry, "same index/term has different command");
                    }
                    _ => {
                        ensure!(
                            index > self.commit_index,
                            "leader attempted to overwrite committed log"
                        );
                        conflict = Some((index, offset));
                        break;
                    }
                }
            }
            response.success = true;
            // A short or empty RPC does not prove the follower's trailing suffix matches.
            let covered = request.prev_log_index + entries.len() as u64;
            let mutation = conflict.map(|(index, offset)| (index, entries.split_off(offset)));
            return Ok(AppendPlan {
                response,
                mutation,
                commit_index: self.commit_index.max(request.leader_commit.min(covered)),
            });
        }
        Ok(AppendPlan {
            response,
            mutation: None,
            commit_index: self.commit_index,
        })
    }
}

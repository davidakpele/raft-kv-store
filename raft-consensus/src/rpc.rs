//! Raft RPC message definitions

use serde::{Deserialize, Serialize};

/// RequestVote RPC arguments
/// Invoked by candidates to gather votes
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RequestVoteRequest {
    /// Candidate's term
    pub term: u64,

    /// Candidate requesting vote
    pub candidate_id: u64,

    /// Index of candidate's last log entry
    pub last_log_index: u64,

    /// Term of candidate's last log entry
    pub last_log_term: u64,
}

impl RequestVoteRequest {
    /// Create a new RequestVote request
    pub fn new(term: u64, candidate_id: u64, last_log_index: u64, last_log_term: u64) -> Self {
        Self {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        }
    }
}

/// RequestVote RPC response
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RequestVoteResponse {
    /// Current term, for candidate to update itself
    pub term: u64,

    /// True means candidate received vote
    pub vote_granted: bool,
}

impl RequestVoteResponse {
    /// Create a new RequestVote response
    pub fn new(term: u64, vote_granted: bool) -> Self {
        Self { term, vote_granted }
    }

    /// Create a response granting the vote
    pub fn grant(term: u64) -> Self {
        Self::new(term, true)
    }

    /// Create a response denying the vote
    pub fn deny(term: u64) -> Self {
        Self::new(term, false)
    }
}

/// AppendEntries RPC arguments
/// Invoked by leader to replicate log entries; also used as heartbeat
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AppendEntriesRequest {
    /// Leader's term
    pub term: u64,

    /// So follower can redirect clients
    pub leader_id: u64,

    /// Index of log entry immediately preceding new ones
    pub prev_log_index: u64,

    /// Term of prev_log_index entry
    pub prev_log_term: u64,

    /// Log entries to store (empty for heartbeat; may send more than one for efficiency)
    pub entries: Vec<LogEntry>,

    /// Leader's commit_index
    pub leader_commit: u64,
}

impl AppendEntriesRequest {
    /// Create a new AppendEntries request
    pub fn new(
        term: u64,
        leader_id: u64,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
    ) -> Self {
        Self {
            term,
            leader_id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
        }
    }

    /// Create a heartbeat message (empty entries)
    pub fn heartbeat(term: u64, leader_id: u64, prev_log_index: u64, prev_log_term: u64, leader_commit: u64) -> Self {
        Self::new(term, leader_id, prev_log_index, prev_log_term, vec![], leader_commit)
    }

    /// Check if this is a heartbeat (no entries)
    pub fn is_heartbeat(&self) -> bool {
        self.entries.is_empty()
    }
}

/// AppendEntries RPC response
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AppendEntriesResponse {
    /// Current term, for leader to update itself
    pub term: u64,

    /// True if follower contained entry matching prev_log_index and prev_log_term
    pub success: bool,

    /// For optimization: the index of the last log entry that was successfully appended
    pub match_index: Option<u64>,

    /// For optimization: hint for the next index to try on failure
    pub conflict_index: Option<u64>,
}

impl AppendEntriesResponse {
    /// Create a new AppendEntries response
    pub fn new(term: u64, success: bool) -> Self {
        Self {
            term,
            success,
            match_index: None,
            conflict_index: None,
        }
    }

    /// Create a successful response
    pub fn success(term: u64, match_index: u64) -> Self {
        Self {
            term,
            success: true,
            match_index: Some(match_index),
            conflict_index: None,
        }
    }

    /// Create a failure response with conflict hint
    pub fn failure(term: u64, conflict_index: Option<u64>) -> Self {
        Self {
            term,
            success: false,
            match_index: None,
            conflict_index,
        }
    }
}

/// A log entry in the replicated log
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LogEntry {
    /// The term when entry was received by leader
    pub term: u64,

    /// The index of this entry in the log
    pub index: u64,

    /// The command to be applied to the state machine
    pub command: Vec<u8>,
}

impl LogEntry {
    /// Create a new log entry
    pub fn new(term: u64, index: u64, command: Vec<u8>) -> Self {
        Self {
            term,
            index,
            command,
        }
    }
}

/// InstallSnapshot RPC arguments
/// Invoked by leader to send chunks of a snapshot to a follower
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct InstallSnapshotRequest {
    /// Leader's term
    pub term: u64,

    /// So follower can redirect clients
    pub leader_id: u64,

    /// The snapshot replaces all entries up through and including this index
    pub last_included_index: u64,

    /// Term of last_included_index
    pub last_included_term: u64,

    /// Byte offset where chunk is positioned in the snapshot file
    pub offset: u64,

    /// Raw bytes of the snapshot chunk, starting at offset
    pub data: Vec<u8>,

    /// True if this is the last chunk
    pub done: bool,
}

/// InstallSnapshot RPC response
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct InstallSnapshotResponse {
    /// Current term, for leader to update itself
    pub term: u64,
}

impl InstallSnapshotResponse {
    /// Create a new InstallSnapshot response
    pub fn new(term: u64) -> Self {
        Self { term }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_request_vote() {
        let req = RequestVoteRequest::new(1, 2, 10, 1);
        assert_eq!(req.term, 1);
        assert_eq!(req.candidate_id, 2);

        let resp = RequestVoteResponse::grant(1);
        assert!(resp.vote_granted);

        let resp = RequestVoteResponse::deny(1);
        assert!(!resp.vote_granted);
    }

    #[test]
    fn test_append_entries() {
        let req = AppendEntriesRequest::heartbeat(1, 2, 0, 0, 0);
        assert!(req.is_heartbeat());

        let entries = vec![LogEntry::new(1, 1, vec![1, 2, 3])];
        let req = AppendEntriesRequest::new(1, 2, 0, 0, entries, 0);
        assert!(!req.is_heartbeat());
    }

    #[test]
    fn test_append_entries_response() {
        let resp = AppendEntriesResponse::success(1, 5);
        assert!(resp.success);
        assert_eq!(resp.match_index, Some(5));

        let resp = AppendEntriesResponse::failure(1, Some(3));
        assert!(!resp.success);
        assert_eq!(resp.conflict_index, Some(3));
    }

    #[test]
    fn test_log_entry() {
        let entry = LogEntry::new(1, 1, vec![1, 2, 3]);
        assert_eq!(entry.term, 1);
        assert_eq!(entry.index, 1);
        assert_eq!(entry.command, vec![1, 2, 3]);
    }
}
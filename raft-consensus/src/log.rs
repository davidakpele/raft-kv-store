//! Log management for Raft

use crate::errors::{RaftError, Result};
use crate::rpc::LogEntry;
use crate::storage::Storage;
use std::sync::Arc;

/// The Raft log
///
/// Manages the replicated log, which contains commands to be applied
/// to the state machine. The log is persistent and replicated across
/// all nodes in the cluster.
pub struct Log {
    /// The underlying storage
    storage: Arc<dyn Storage>,
}

impl Log {
    /// Create a new log with the given storage backend
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Self { storage }
    }

    /// Get the index of the last entry in the log
    pub fn last_index(&self) -> Result<u64> {
        self.storage.last_index()
    }

    /// Get the term of the last entry in the log
    pub fn last_term(&self) -> Result<u64> {
        let last_idx = self.last_index()?;
        if last_idx == 0 {
            return Ok(0);
        }
        self.storage.term(last_idx)
    }

    /// Get the term at the specified index
    pub fn term(&self, index: u64) -> Result<u64> {
        if index == 0 {
            return Ok(0);
        }
        self.storage.term(index)
    }

    /// Append entries to the log
    ///
    /// Returns the index of the last appended entry.
    pub fn append(&self, entries: &[LogEntry]) -> Result<u64> {
        if entries.is_empty() {
            return self.last_index();
        }

        self.storage.append(entries)?;
        Ok(entries.last().unwrap().index)
    }

    /// Get entries in the range [low, high)
    pub fn entries(&self, low: u64, high: u64) -> Result<Vec<LogEntry>> {
        if low >= high {
            return Ok(Vec::new());
        }
        self.storage.entries(low, high, 0)
    }

    /// Get all entries starting from the given index
    pub fn entries_from(&self, from: u64) -> Result<Vec<LogEntry>> {
        let last = self.last_index()?;
        if from > last {
            return Ok(Vec::new());
        }
        self.entries(from, last + 1)
    }

    /// Check if the log contains an entry at the given index with the given term
    pub fn matches(&self, index: u64, term: u64) -> Result<bool> {
        if index == 0 {
            return Ok(true);
        }

        match self.term(index) {
            Ok(t) => Ok(t == term),
            Err(RaftError::LogEntryNotFound { .. }) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Delete entries from the given index onwards
    ///
    /// Used when a follower's log conflicts with the leader's.
    pub fn delete_from(&self, from: u64) -> Result<()> {
        self.storage.delete_range(from)
    }

    /// Get the first index in the log
    pub fn first_index(&self) -> Result<u64> {
        self.storage.first_index()
    }
}

/// Re-export LogEntry for convenience
pub use crate::rpc::LogEntry as Entry;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::MemoryStorage;

    #[test]
    fn test_log_operations() {
        let storage = Arc::new(MemoryStorage::new());
        let log = Log::new(storage);

        // Initially empty
        assert_eq!(log.last_index().unwrap(), 0);
        assert_eq!(log.last_term().unwrap(), 0);

        // Append entries
        let entries = vec![
            LogEntry::new(1, 1, vec![1]),
            LogEntry::new(1, 2, vec![2]),
            LogEntry::new(2, 3, vec![3]),
        ];

        let last = log.append(&entries).unwrap();
        assert_eq!(last, 3);
        assert_eq!(log.last_index().unwrap(), 3);
        assert_eq!(log.last_term().unwrap(), 2);

        // Check term
        assert_eq!(log.term(1).unwrap(), 1);
        assert_eq!(log.term(3).unwrap(), 2);

        // Check matches
        assert!(log.matches(2, 1).unwrap());
        assert!(!log.matches(2, 2).unwrap());

        // Get entries
        let got = log.entries(1, 3).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].index, 1);
        assert_eq!(got[1].index, 2);
    }

    #[test]
    fn test_log_delete() {
        let storage = Arc::new(MemoryStorage::new());
        let log = Log::new(storage);

        let entries = vec![
            LogEntry::new(1, 1, vec![1]),
            LogEntry::new(1, 2, vec![2]),
            LogEntry::new(2, 3, vec![3]),
        ];

        log.append(&entries).unwrap();
        log.delete_from(2).unwrap();

        assert_eq!(log.last_index().unwrap(), 1);
        assert_eq!(log.term(1).unwrap(), 1);
        assert!(log.term(2).is_err());
    }
}
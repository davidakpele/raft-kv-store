//! Storage abstraction for Raft persistent state

use crate::errors::Result;
use crate::raft_state::HardState;
use crate::rpc::LogEntry;

/// Trait for persistent storage of Raft state
///
/// This abstraction allows different storage backends (memory, disk, database)
/// to be used with the Raft implementation.
///
/// # Safety Requirements
///
/// Implementations MUST ensure that:
/// 1. All writes are durable (survive crashes)
/// 2. Writes are atomic (all or nothing)
/// 3. Operations are thread-safe
pub trait Storage: Send + Sync {
    /// Get the initial hard state
    ///
    /// Returns the persisted hard state when the node starts up.
    /// If no state exists, returns an empty HardState.
    fn initial_state(&self) -> Result<HardState>;

    /// Save the hard state to persistent storage
    ///
    /// This MUST be durable before returning. The hard state includes:
    /// - current_term
    /// - voted_for
    /// - commit_index
    fn save_hard_state(&self, state: &HardState) -> Result<()>;

    /// Get log entries in the range [low, high)
    ///
    /// # Arguments
    ///
    /// * `low` - The starting index (inclusive)
    /// * `high` - The ending index (exclusive)
    /// * `max_size` - Maximum size in bytes (0 means no limit)
    ///
    /// # Returns
    ///
    /// The log entries in the specified range
    fn entries(&self, low: u64, high: u64, max_size: u64) -> Result<Vec<LogEntry>>;

    /// Get the term of the log entry at the specified index
    ///
    /// Returns an error if the entry doesn't exist.
    fn term(&self, index: u64) -> Result<u64>;

    /// Get the index of the first log entry
    ///
    /// Returns 0 if the log is empty or only contains snapshots.
    fn first_index(&self) -> Result<u64>;

    /// Get the index of the last log entry
    ///
    /// Returns 0 if the log is empty.
    fn last_index(&self) -> Result<u64>;

    /// Append log entries to the log
    ///
    /// This MUST be durable before returning.
    fn append(&self, entries: &[LogEntry]) -> Result<()>;

    /// Delete log entries in the range [from, to_end]
    ///
    /// Used when a follower's log conflicts with the leader's.
    fn delete_range(&self, from: u64) -> Result<()>;

    /// Save a snapshot
    ///
    /// # Arguments
    ///
    /// * `snapshot` - The snapshot data
    /// * `last_included_index` - The index of the last entry in the snapshot
    /// * `last_included_term` - The term of the last entry in the snapshot
    fn save_snapshot(&self, snapshot: &[u8], last_included_index: u64, last_included_term: u64) -> Result<()>;

    /// Load the latest snapshot
    ///
    /// Returns None if no snapshot exists.
    fn load_snapshot(&self) -> Result<Option<Snapshot>>;

    /// Compact the log by discarding entries up to and including the given index
    ///
    /// Called after a snapshot is taken to reclaim space.
    fn compact(&self, through_index: u64) -> Result<()>;
}

/// A snapshot of the state machine
#[derive(Debug, Clone)]
pub struct Snapshot {
    /// The snapshot data
    pub data: Vec<u8>,

    /// The index of the last entry in the snapshot
    pub last_included_index: u64,

    /// The term of the last entry in the snapshot
    pub last_included_term: u64,
}

impl Snapshot {
    /// Create a new snapshot
    pub fn new(data: Vec<u8>, last_included_index: u64, last_included_term: u64) -> Self {
        Self {
            data,
            last_included_index,
            last_included_term,
        }
    }
}

/// In-memory storage implementation for testing
#[derive(Debug)]
pub struct MemoryStorage {
    hard_state: std::sync::RwLock<HardState>,
    entries: std::sync::RwLock<Vec<LogEntry>>,
    snapshot: std::sync::RwLock<Option<Snapshot>>,
}

impl MemoryStorage {
    /// Create a new memory storage
    pub fn new() -> Self {
        Self {
            hard_state: std::sync::RwLock::new(HardState::new()),
            entries: std::sync::RwLock::new(Vec::new()),
            snapshot: std::sync::RwLock::new(None),
        }
    }
}

impl Default for MemoryStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl Storage for MemoryStorage {
    fn initial_state(&self) -> Result<HardState> {
        Ok(self.hard_state.read().unwrap().clone())
    }

    fn save_hard_state(&self, state: &HardState) -> Result<()> {
        *self.hard_state.write().unwrap() = state.clone();
        Ok(())
    }

    fn entries(&self, low: u64, high: u64, max_size: u64) -> Result<Vec<LogEntry>> {
        let entries = self.entries.read().unwrap();
        let mut result = Vec::new();
        let mut total_size = 0u64;

        for entry in entries.iter() {
            if entry.index >= low && entry.index < high {
                let entry_size = bincode::serialized_size(entry)
                    .map_err(|e| crate::errors::RaftError::serialization(e.to_string()))?;

                if max_size > 0 && total_size + entry_size > max_size {
                    break;
                }

                result.push(entry.clone());
                total_size += entry_size;
            }
        }

        Ok(result)
    }

    fn term(&self, index: u64) -> Result<u64> {
        let entries = self.entries.read().unwrap();
        entries
            .iter()
            .find(|e| e.index == index)
            .map(|e| e.term)
            .ok_or_else(|| crate::errors::RaftError::LogEntryNotFound { index })
    }

    fn first_index(&self) -> Result<u64> {
        let entries = self.entries.read().unwrap();
        Ok(entries.first().map(|e| e.index).unwrap_or(0))
    }

    fn last_index(&self) -> Result<u64> {
        let entries = self.entries.read().unwrap();
        Ok(entries.last().map(|e| e.index).unwrap_or(0))
    }

    fn append(&self, new_entries: &[LogEntry]) -> Result<()> {
        let mut entries = self.entries.write().unwrap();
        entries.extend_from_slice(new_entries);
        Ok(())
    }

    fn delete_range(&self, from: u64) -> Result<()> {
        let mut entries = self.entries.write().unwrap();
        entries.retain(|e| e.index < from);
        Ok(())
    }

    fn save_snapshot(&self, snapshot: &[u8], last_included_index: u64, last_included_term: u64) -> Result<()> {
        let snap = Snapshot::new(snapshot.to_vec(), last_included_index, last_included_term);
        *self.snapshot.write().unwrap() = Some(snap);
        Ok(())
    }

    fn load_snapshot(&self) -> Result<Option<Snapshot>> {
        Ok(self.snapshot.read().unwrap().clone())
    }

    fn compact(&self, through_index: u64) -> Result<()> {
        let mut entries = self.entries.write().unwrap();
        entries.retain(|e| e.index > through_index);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_memory_storage() {
        let storage = MemoryStorage::new();

        // Test hard state
        let state = HardState {
            current_term: 1,
            voted_for: Some(2),
            commit_index: 10,
        };
        storage.save_hard_state(&state).unwrap();
        let loaded = storage.initial_state().unwrap();
        assert_eq!(loaded, state);

        // Test log entries
        let entries = vec![
            LogEntry::new(1, 1, vec![1]),
            LogEntry::new(1, 2, vec![2]),
            LogEntry::new(2, 3, vec![3]),
        ];
        storage.append(&entries).unwrap();

        assert_eq!(storage.first_index().unwrap(), 1);
        assert_eq!(storage.last_index().unwrap(), 3);
        assert_eq!(storage.term(2).unwrap(), 1);

        let loaded = storage.entries(1, 4, 0).unwrap();
        assert_eq!(loaded.len(), 3);
    }
}
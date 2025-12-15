//! State machine abstraction for user-defined applications

use crate::errors::Result;

/// Trait that user applications must implement to define their state machine
///
/// The Raft algorithm ensures that all nodes apply the same sequence of commands
/// to their state machines, maintaining consistency across the cluster.
///
/// # Example
///
/// ```
/// use raft_consensus::{StateMachine, Result};
///
/// struct KeyValueStore {
///     data: std::collections::HashMap<String, String>,
/// }
///
/// impl StateMachine for KeyValueStore {
///     fn apply(&mut self, command: &[u8]) -> Result<Vec<u8>> {
///         // Deserialize command, execute it, return result
///         Ok(vec![])
///     }
///
///     fn snapshot(&self) -> Result<Vec<u8>> {
///         // Serialize entire state
///         Ok(vec![])
///     }
///
///     fn restore(&mut self, snapshot: &[u8]) -> Result<()> {
///         // Deserialize and restore state
///         Ok(())
///     }
/// }
/// ```
pub trait StateMachine: Send + Sync {
    /// Apply a command to the state machine
    ///
    /// This method is called when a log entry is committed and ready to be applied.
    /// The command is guaranteed to be applied in the same order on all nodes.
    ///
    /// # Arguments
    ///
    /// * `command` - The command bytes to apply
    ///
    /// # Returns
    ///
    /// The result of applying the command (can be returned to the client)
    fn apply(&mut self, command: &[u8]) -> Result<Vec<u8>>;

    /// Create a snapshot of the current state
    ///
    /// This is used for log compaction. The snapshot should contain enough
    /// information to restore the state machine to its current state.
    ///
    /// # Returns
    ///
    /// Serialized snapshot data
    fn snapshot(&self) -> Result<Vec<u8>>;

    /// Restore the state machine from a snapshot
    ///
    /// This is called when installing a snapshot from the leader or when
    /// recovering from disk.
    ///
    /// # Arguments
    ///
    /// * `snapshot` - The serialized snapshot data
    fn restore(&mut self, snapshot: &[u8]) -> Result<()>;

    /// Get a read-only view of the state (optional)
    ///
    /// This can be used for read-only queries that don't need to go through
    /// the Raft log. The default implementation returns an error.
    fn read(&self, _query: &[u8]) -> Result<Vec<u8>> {
        Err(crate::errors::RaftError::NotSupported {
            message: "read operation not supported".to_string(),
        })
    }
}

/// A no-op state machine for testing
#[derive(Debug, Default)]
pub struct NoOpStateMachine;

impl StateMachine for NoOpStateMachine {
    fn apply(&mut self, _command: &[u8]) -> Result<Vec<u8>> {
        Ok(vec![])
    }

    fn snapshot(&self) -> Result<Vec<u8>> {
        Ok(vec![])
    }

    fn restore(&mut self, _snapshot: &[u8]) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_noop_state_machine() {
        let mut sm = NoOpStateMachine;
        assert!(sm.apply(&[1, 2, 3]).is_ok());
        assert!(sm.snapshot().is_ok());
        assert!(sm.restore(&[]).is_ok());
        assert!(sm.read(&[]).is_err());
    }
}
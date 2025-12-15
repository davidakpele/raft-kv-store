//! Error types for the Raft consensus library

use thiserror::Error;

/// Result type for Raft operations
pub type Result<T> = std::result::Result<T, RaftError>;

/// Errors that can occur in the Raft consensus protocol
#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum RaftError {
    /// The node is not the leader and cannot process the request
    #[error("not leader: current leader is {leader_id:?}")]
    NotLeader {
        /// The ID of the current leader, if known
        leader_id: Option<u64>,
    },

    /// The log entry was not found at the specified index
    #[error("log entry not found at index {index}")]
    LogEntryNotFound { index: u64 },

    /// The storage operation failed
    #[error("storage error: {message}")]
    StorageError { message: String },

    /// The configuration is invalid
    #[error("invalid configuration: {message}")]
    InvalidConfig { message: String },

    /// A network error occurred
    #[error("network error: {message}")]
    NetworkError { message: String },

    /// The requested operation is not supported
    #[error("operation not supported: {message}")]
    NotSupported { message: String },

    /// The node is in an invalid state for the requested operation
    #[error("invalid state: {message}")]
    InvalidState { message: String },

    /// Serialization/deserialization error
    #[error("serialization error: {message}")]
    SerializationError { message: String },

    /// The quorum could not be reached
    #[error("quorum not reached")]
    QuorumNotReached,

    /// The operation timed out
    #[error("operation timed out")]
    Timeout,

    /// A generic internal error occurred
    #[error("internal error: {message}")]
    InternalError { message: String },
}

impl RaftError {
    /// Create a storage error
    pub fn storage<S: Into<String>>(message: S) -> Self {
        RaftError::StorageError {
            message: message.into(),
        }
    }

    /// Create an invalid configuration error
    pub fn invalid_config<S: Into<String>>(message: S) -> Self {
        RaftError::InvalidConfig {
            message: message.into(),
        }
    }

    /// Create a network error
    pub fn network<S: Into<String>>(message: S) -> Self {
        RaftError::NetworkError {
            message: message.into(),
        }
    }

    /// Create a serialization error
    pub fn serialization<S: Into<String>>(message: S) -> Self {
        RaftError::SerializationError {
            message: message.into(),
        }
    }

    /// Create an internal error
    pub fn internal<S: Into<String>>(message: S) -> Self {
        RaftError::InternalError {
            message: message.into(),
        }
    }
}

// Implement conversions from common error types
impl From<bincode::Error> for RaftError {
    fn from(err: bincode::Error) -> Self {
        RaftError::serialization(err.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_creation() {
        let err = RaftError::storage("test error");
        assert!(matches!(err, RaftError::StorageError { .. }));

        let err = RaftError::NotLeader { leader_id: Some(1) };
        assert_eq!(
            err.to_string(),
            "not leader: current leader is Some(1)"
        );
    }
}
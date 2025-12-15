//! # Raft Consensus Library
//!
//! This library implements the Raft consensus algorithm as described in the paper:
//! "In Search of an Understandable Consensus Algorithm" by Diego Ongaro and John Ousterhout.
//!
//! ## Core Components
//!
//! - **Node**: The main Raft state machine that handles all protocol logic
//! - **Log**: Persistent replicated log storage
//! - **Storage**: Abstraction for persistent state storage
//! - **StateMachine**: User-defined application state machine
//! - **Network**: Abstract network communication layer
//! - **RPC**: Protocol message definitions

pub mod config;
pub mod errors;
pub mod log;
pub mod network;
pub mod node;
pub mod progress;
pub mod raft_state;
pub mod rpc;
pub mod state_machine;
pub mod storage;

// Re-export commonly used types
pub use config::Config;
pub use errors::{RaftError, Result};
pub use log::{Entry, Log};
pub use node::Node;
pub use raft_state::{HardState, RaftState, Role, SoftState};
pub use rpc::{AppendEntriesRequest, AppendEntriesResponse, RequestVoteRequest, RequestVoteResponse};
pub use state_machine::StateMachine;
pub use storage::Storage;

/// The Raft library version
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_version() {
        assert!(!VERSION.is_empty());
    }
}
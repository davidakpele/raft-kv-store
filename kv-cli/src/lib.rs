//! Key-Value Store Server
//!
//! This is the application layer that implements a distributed key-value store
//! using the Raft consensus algorithm.
//!
//! This will be implemented after the core Raft algorithm is complete.

pub mod config;
// Placeholder for now
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
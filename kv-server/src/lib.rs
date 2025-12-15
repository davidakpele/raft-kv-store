//! Key-Value Store Server
//!
//! This is the application layer that implements a distributed key-value store
//! using the Raft consensus algorithm.

pub mod config;
pub mod store;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
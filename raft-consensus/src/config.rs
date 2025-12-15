//! Configuration for Raft nodes

use crate::errors::{RaftError, Result};
use std::time::Duration;

/// Configuration for a Raft node
#[derive(Debug, Clone)]
pub struct Config {
    /// The unique identifier for this node
    pub node_id: u64,

    /// List of all peer node IDs in the cluster (excluding this node)
    pub peers: Vec<u64>,

    /// Minimum election timeout in milliseconds (randomized between min and max)
    pub election_timeout_min: Duration,

    /// Maximum election timeout in milliseconds
    pub election_timeout_max: Duration,

    /// Heartbeat interval in milliseconds (should be << election timeout)
    pub heartbeat_interval: Duration,

    /// Maximum number of log entries to send in a single AppendEntries RPC
    pub max_append_entries: usize,

    /// Whether to enable pre-vote protocol (prevents disruption from partitioned nodes)
    pub enable_pre_vote: bool,

    /// Maximum size of the log before triggering a snapshot
    pub snapshot_threshold: u64,

    /// Whether to persist state to disk
    pub enable_persistence: bool,
}

impl Config {
    /// Create a new configuration with the given node ID and peers
    pub fn new(node_id: u64, peers: Vec<u64>) -> Self {
        Self {
            node_id,
            peers,
            election_timeout_min: Duration::from_millis(150),
            election_timeout_max: Duration::from_millis(300),
            heartbeat_interval: Duration::from_millis(50),
            max_append_entries: 100,
            enable_pre_vote: false,
            snapshot_threshold: 10_000,
            enable_persistence: true,
        }
    }

    /// Validate the configuration
    pub fn validate(&self) -> Result<()> {
        // Election timeout must be greater than heartbeat interval
        if self.election_timeout_min <= self.heartbeat_interval {
            return Err(RaftError::invalid_config(
                "election_timeout_min must be greater than heartbeat_interval",
            ));
        }

        // Max must be greater than min
        if self.election_timeout_max <= self.election_timeout_min {
            return Err(RaftError::invalid_config(
                "election_timeout_max must be greater than election_timeout_min",
            ));
        }

        // Heartbeat should be significantly smaller than election timeout
        // Rule of thumb: heartbeat <= election_timeout / 10
        if self.heartbeat_interval.as_millis() * 10 > self.election_timeout_min.as_millis() {
            tracing::warn!(
                "heartbeat_interval should be <= election_timeout_min / 10 for stability"
            );
        }

        // Must have at least one other node for consensus
        if self.peers.is_empty() {
            return Err(RaftError::invalid_config(
                "cluster must have at least 2 nodes (this node + 1 peer)",
            ));
        }

        // Node ID should not appear in peers list
        if self.peers.contains(&self.node_id) {
            return Err(RaftError::invalid_config(
                "node_id should not appear in peers list",
            ));
        }

        Ok(())
    }

    /// Get the total number of nodes in the cluster
    pub fn cluster_size(&self) -> usize {
        self.peers.len() + 1 // peers + this node
    }

    /// Calculate the quorum size (majority)
    pub fn quorum_size(&self) -> usize {
        self.cluster_size() / 2 + 1
    }

    /// Get a random election timeout duration
    pub fn random_election_timeout(&self) -> Duration {
        let min = self.election_timeout_min.as_millis() as u64;
        let max = self.election_timeout_max.as_millis() as u64;
        let random_ms = min + rand::random::<u64>() % (max - min);
        Duration::from_millis(random_ms)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new(1, vec![2, 3]) // 3-node cluster by default
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_valid_config() {
        let config = Config::new(1, vec![2, 3]);
        assert!(config.validate().is_ok());
        assert_eq!(config.cluster_size(), 3);
        assert_eq!(config.quorum_size(), 2);
    }

    #[test]
    fn test_invalid_config_no_peers() {
        let config = Config::new(1, vec![]);
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_invalid_config_self_in_peers() {
        let config = Config::new(1, vec![1, 2]);
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_invalid_config_timeouts() {
        let mut config = Config::new(1, vec![2, 3]);
        config.election_timeout_min = Duration::from_millis(10);
        config.heartbeat_interval = Duration::from_millis(20);
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_random_election_timeout() {
        let config = Config::new(1, vec![2, 3]);
        let timeout = config.random_election_timeout();
        assert!(timeout >= config.election_timeout_min);
        assert!(timeout <= config.election_timeout_max);
    }
}
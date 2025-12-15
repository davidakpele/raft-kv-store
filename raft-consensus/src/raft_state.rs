//! Raft state management (hard state and soft state)

use serde::{Deserialize, Serialize};

/// Persistent state that must be saved to stable storage before responding to RPCs
/// This is the "hard state" that survives crashes
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HardState {
    /// Latest term server has seen (initialized to 0, increases monotonically)
    pub current_term: u64,

    /// Candidate ID that received vote in current term (None if none)
    pub voted_for: Option<u64>,

    /// Index of highest log entry known to be committed
    pub commit_index: u64,
}

impl HardState {
    /// Create a new hard state with default values
    pub fn new() -> Self {
        Self {
            current_term: 0,
            voted_for: None,
            commit_index: 0,
        }
    }

    /// Check if this state is empty (initial state)
    pub fn is_empty(&self) -> bool {
        self.current_term == 0 && self.voted_for.is_none() && self.commit_index == 0
    }
}

impl Default for HardState {
    fn default() -> Self {
        Self::new()
    }
}

/// Volatile state that does not need to be persisted
/// This is the "soft state" that can be reconstructed after a crash
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SoftState {
    /// ID of the current leader (None if unknown)
    pub leader_id: Option<u64>,

    /// Current role of this node
    pub role: Role,
}

impl SoftState {
    /// Create a new soft state
    pub fn new() -> Self {
        Self {
            leader_id: None,
            role: Role::Follower,
        }
    }
}

impl Default for SoftState {
    fn default() -> Self {
        Self::new()
    }
}

/// The role of a Raft node
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    /// Follower: responds to RPCs from candidates and leaders
    Follower,
    /// Candidate: trying to become leader
    Candidate,
    /// Leader: handles all client requests and replicates log
    Leader,
}

impl Role {
    /// Check if this node is a leader
    pub fn is_leader(&self) -> bool {
        matches!(self, Role::Leader)
    }

    /// Check if this node is a follower
    pub fn is_follower(&self) -> bool {
        matches!(self, Role::Follower)
    }

    /// Check if this node is a candidate
    pub fn is_candidate(&self) -> bool {
        matches!(self, Role::Candidate)
    }
}

impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Role::Follower => write!(f, "Follower"),
            Role::Candidate => write!(f, "Candidate"),
            Role::Leader => write!(f, "Leader"),
        }
    }
}

/// Complete Raft state (both hard and soft state)
#[derive(Debug, Clone)]
pub struct RaftState {
    /// Persistent state
    pub hard_state: HardState,

    /// Volatile state
    pub soft_state: SoftState,

    /// Index of highest log entry applied to state machine
    pub last_applied: u64,
}

impl RaftState {
    /// Create a new Raft state
    pub fn new() -> Self {
        Self {
            hard_state: HardState::new(),
            soft_state: SoftState::new(),
            last_applied: 0,
        }
    }

    /// Get the current term
    pub fn current_term(&self) -> u64 {
        self.hard_state.current_term
    }

    /// Get the current role
    pub fn role(&self) -> Role {
        self.soft_state.role
    }

    /// Check if this node is the leader
    pub fn is_leader(&self) -> bool {
        self.soft_state.role.is_leader()
    }

    /// Get the commit index
    pub fn commit_index(&self) -> u64 {
        self.hard_state.commit_index
    }
}

impl Default for RaftState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hard_state_default() {
        let state = HardState::new();
        assert_eq!(state.current_term, 0);
        assert_eq!(state.voted_for, None);
        assert_eq!(state.commit_index, 0);
        assert!(state.is_empty());
    }

    #[test]
    fn test_hard_state_not_empty() {
        let mut state = HardState::new();
        state.current_term = 1;
        assert!(!state.is_empty());
    }

    #[test]
    fn test_role_checks() {
        assert!(Role::Leader.is_leader());
        assert!(Role::Follower.is_follower());
        assert!(Role::Candidate.is_candidate());
        assert!(!Role::Leader.is_follower());
    }

    #[test]
    fn test_raft_state() {
        let state = RaftState::new();
        assert_eq!(state.current_term(), 0);
        assert_eq!(state.role(), Role::Follower);
        assert!(!state.is_leader());
        assert_eq!(state.commit_index(), 0);
    }
}
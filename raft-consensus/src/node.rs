//! The Raft node implementation

use crate::config::Config;
use crate::errors::{RaftError, Result};
use crate::log::Log;
use crate::network::Network;
use crate::progress::ProgressTracker;
use crate::raft_state::{RaftState, Role};
use crate::rpc::{AppendEntriesRequest, AppendEntriesResponse, RequestVoteRequest, RequestVoteResponse};
use crate::state_machine::StateMachine;
use crate::storage::Storage;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{Instant};

/// The Raft node
pub struct Node<N: Network + 'static, SM: StateMachine + 'static> {
    /// Configuration
    config: Config,
    
    /// Current state
    state: Arc<RwLock<RaftState>>,
    
    /// The replicated log
    log: Log,
    
    /// The storage backend
    storage: Arc<dyn Storage>,
    
    /// The network layer
    network: Arc<N>,
    
    /// The state machine
    state_machine: Arc<tokio::sync::Mutex<SM>>,
    
    /// Progress tracker (only used when leader)
    progress: Arc<RwLock<Option<ProgressTracker>>>,
    
    /// Last time we heard from leader
    last_heartbeat: Arc<RwLock<Instant>>,
    
    /// Votes received in current election
    votes_received: Arc<RwLock<Vec<u64>>>,
}

impl<N: Network, SM: StateMachine> Node<N, SM> {
    /// Create a new Raft node
    pub fn new(
        config: Config,
        storage: Arc<dyn Storage>,
        network: Arc<N>,
        state_machine: Arc<tokio::sync::Mutex<SM>>,
    ) -> Result<Self> {
        config.validate()?;
        
        let log = Log::new(storage.clone());
        let hard_state = storage.initial_state()?;
        
        let mut state = RaftState::new();
        state.hard_state = hard_state;
        
        Ok(Self {
            config,
            state: Arc::new(RwLock::new(state)),
            log,
            storage,
            network,
            state_machine,
            progress: Arc::new(RwLock::new(None)),
            last_heartbeat: Arc::new(RwLock::new(Instant::now())),
            votes_received: Arc::new(RwLock::new(Vec::new())),
        })
    }
    
    /// Start the node
    pub async fn run(self: Arc<Self>) {
        // Start election timer
        let node = self.clone();
        tokio::spawn(async move {
            node.election_timer_loop().await;
        });
        
        tracing::info!(node_id = self.config.node_id, "Raft node started");
    }
    
    /// Election timer loop
    async fn election_timer_loop(self: Arc<Self>) {
        loop {
            let timeout = self.config.random_election_timeout();
            tokio::time::sleep(timeout).await;
            
            let elapsed = self.last_heartbeat.read().await.elapsed();
            if elapsed >= timeout {
                // Timeout elapsed, start election
                let state = self.state.read().await;
                if !state.is_leader() {
                    drop(state);
                    self.start_election().await;
                }
            }
        }
    }
    
    /// Start a new election
    async fn start_election(self: &Arc<Self>) {
        let mut state = self.state.write().await;
        
        // Increment term and vote for self
        state.hard_state.current_term += 1;
        state.hard_state.voted_for = Some(self.config.node_id);
        state.soft_state.role = Role::Candidate;
        
        let current_term = state.hard_state.current_term;
        
        // Save state
        if let Err(e) = self.storage.save_hard_state(&state.hard_state) {
            tracing::error!("Failed to save hard state: {}", e);
            return;
        }
        
        drop(state);
        
        tracing::info!(
            node_id = self.config.node_id,
            term = current_term,
            "Starting election"
        );
        
        // Reset votes
        let mut votes = self.votes_received.write().await;
        votes.clear();
        votes.push(self.config.node_id); // Vote for self
        drop(votes);
        
        // Get last log info
        let last_log_index = self.log.last_index().unwrap_or(0);
        let last_log_term = self.log.last_term().unwrap_or(0);
        
        // Send RequestVote to all peers
        let node = self.clone();
        for peer_id in self.config.peers.iter().copied() {
            let node = node.clone();
            tokio::spawn(async move {
                let request = RequestVoteRequest::new(
                    current_term,
                    node.config.node_id,
                    last_log_index,
                    last_log_term,
                );
                
                match node.network.request_vote(peer_id, request).await {
                    Ok(response) => {
                        node.handle_vote_response(peer_id, response).await;
                    }
                    Err(e) => {
                        tracing::warn!("Failed to request vote from {}: {}", peer_id, e);
                    }
                }
            });
        }
    }
    
    /// Handle RequestVote RPC
    pub async fn handle_request_vote(&self, request: RequestVoteRequest) -> RequestVoteResponse {
        let mut state = self.state.write().await;
        
        // Rule 1: Reply false if term < currentTerm
        if request.term < state.hard_state.current_term {
            return RequestVoteResponse::deny(state.hard_state.current_term);
        }
        
        // Rule 2: If RPC term > currentTerm, update term and become follower
        if request.term > state.hard_state.current_term {
            state.hard_state.current_term = request.term;
            state.hard_state.voted_for = None;
            state.soft_state.role = Role::Follower;
            state.soft_state.leader_id = None;
        }
        
        // Rule 3: Check if we can vote for this candidate
        let can_vote = match state.hard_state.voted_for {
            None => true,
            Some(voted_id) => voted_id == request.candidate_id,
        };
        
        if !can_vote {
            return RequestVoteResponse::deny(state.hard_state.current_term);
        }
        
        // Rule 4: Check if candidate's log is at least as up-to-date as ours
        let last_log_term = self.log.last_term().unwrap_or(0);
        let last_log_index = self.log.last_index().unwrap_or(0);
        
        let log_ok = request.last_log_term > last_log_term
            || (request.last_log_term == last_log_term && request.last_log_index >= last_log_index);
        
        if log_ok {
            state.hard_state.voted_for = Some(request.candidate_id);
            
            // Save vote
            if let Err(e) = self.storage.save_hard_state(&state.hard_state) {
                tracing::error!("Failed to save vote: {}", e);
                return RequestVoteResponse::deny(state.hard_state.current_term);
            }
            
            // Reset election timer since we voted
            *self.last_heartbeat.write().await = Instant::now();
            
            tracing::info!(
                node_id = self.config.node_id,
                term = state.hard_state.current_term,
                voted_for = request.candidate_id,
                "Granted vote"
            );
            
            RequestVoteResponse::grant(state.hard_state.current_term)
        } else {
            RequestVoteResponse::deny(state.hard_state.current_term)
        }
    }
    
    /// Handle vote response
    async fn handle_vote_response(self: &Arc<Self>, _peer_id: u64, response: RequestVoteResponse) {
        let mut state = self.state.write().await;
        
        // If we're not a candidate anymore, ignore
        if state.soft_state.role != Role::Candidate {
            return;
        }
        
        // If response term is higher, become follower
        if response.term > state.hard_state.current_term {
            state.hard_state.current_term = response.term;
            state.hard_state.voted_for = None;
            state.soft_state.role = Role::Follower;
            state.soft_state.leader_id = None;
            let _ = self.storage.save_hard_state(&state.hard_state);
            return;
        }
        
        // If vote granted
        if response.vote_granted && response.term == state.hard_state.current_term {
            let mut votes = self.votes_received.write().await;
            votes.push(_peer_id);
            let vote_count = votes.len();
            drop(votes);
            
            let quorum = self.config.quorum_size();
            
            tracing::debug!(
                node_id = self.config.node_id,
                votes = vote_count,
                quorum = quorum,
                "Received vote"
            );
            
            // Check if we have majority
            if vote_count >= quorum {
                drop(state);
                self.become_leader().await;
            }
        }
    }
    

    /// Start heartbeat loop for leader
    async fn heartbeat_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.config.heartbeat_interval).await;
            
            let is_leader = self.is_leader().await;
            if is_leader {
                self.send_heartbeats().await;
            } else {
                break; // Stop if no longer leader
            }
        }
    }

    /// Become leader
    async fn become_leader(self: &Arc<Self>) {
        let mut state = self.state.write().await;
        
        // Double-check we're still a candidate
        if state.soft_state.role != Role::Candidate {
            return;
        }
        
        state.soft_state.role = Role::Leader;
        state.soft_state.leader_id = Some(self.config.node_id);
        
        tracing::info!(
            node_id = self.config.node_id,
            term = state.hard_state.current_term,
            "Became leader"
        );
        
        // Initialize progress trackers
        let last_log_index = self.log.last_index().unwrap_or(0);
        let mut tracker = ProgressTracker::new(10);
        
        for peer_id in self.config.peers.iter().copied() {
            tracker.add_follower(peer_id, last_log_index + 1);
        }
        
        *self.progress.write().await = Some(tracker);
        
        drop(state);
        
        // Start heartbeat loop
        let node = self.clone();
        tokio::spawn(async move {
            node.heartbeat_loop().await;
        });
    }
    /// Send heartbeats to all followers
    async fn send_heartbeats(&self) {
        let state = self.state.read().await;
        if !state.is_leader() {
            return;
        }
        
        let term = state.hard_state.current_term;
        let leader_id = self.config.node_id;
        let commit_index = state.hard_state.commit_index;
        drop(state);
        
        for peer_id in self.config.peers.iter().copied() {
            let network = self.network.clone();
            tokio::spawn(async move {
                let request = AppendEntriesRequest::heartbeat(term, leader_id, 0, 0, commit_index);
                let _ = network.append_entries(peer_id, request).await;
            });
        }
    }
    
    /// Handle AppendEntries RPC
    pub async fn handle_append_entries(&self, request: AppendEntriesRequest) -> AppendEntriesResponse {
        let mut state = self.state.write().await;
        
        // Rule 1: Reply false if term < currentTerm
        if request.term < state.hard_state.current_term {
            return AppendEntriesResponse::new(state.hard_state.current_term, false);
        }
        
        // Rule 2: If RPC term >= currentTerm, update term and become follower
        if request.term >= state.hard_state.current_term {
            state.hard_state.current_term = request.term;
            state.soft_state.role = Role::Follower;
            state.soft_state.leader_id = Some(request.leader_id);
            
            if request.term > state.hard_state.current_term {
                state.hard_state.voted_for = None;
            }
        }
        
        // Reset election timer
        *self.last_heartbeat.write().await = Instant::now();
        
        AppendEntriesResponse::success(state.hard_state.current_term, 0)
    }
    
    /// Get the current role
    pub async fn role(&self) -> Role {
        self.state.read().await.role()
    }
    
    /// Get the current term
    pub async fn term(&self) -> u64 {
        self.state.read().await.current_term()
    }
    
    /// Check if this node is the leader
    pub async fn is_leader(&self) -> bool {
        self.state.read().await.is_leader()
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::state_machine::NoOpStateMachine;
    use crate::storage::MemoryStorage;
    use std::collections::HashMap;
    use tokio::sync::Mutex;

    // Test network that simulates communication
    struct TestNetwork {
        nodes: Arc<Mutex<HashMap<u64, Arc<Node<TestNetwork, NoOpStateMachine>>>>>,
    }

    impl TestNetwork {
        fn new() -> Self {
            Self {
                nodes: Arc::new(Mutex::new(HashMap::new())),
            }
        }
    }

    #[async_trait::async_trait]
    impl Network for TestNetwork {
        async fn request_vote(
            &self,
            target: u64,
            request: RequestVoteRequest,
        ) -> Result<RequestVoteResponse> {
            let nodes = self.nodes.lock().await;
            if let Some(node) = nodes.get(&target) {
                Ok(node.handle_request_vote(request).await)
            } else {
                Err(RaftError::network("node not found"))
            }
        }

        async fn append_entries(
            &self,
            target: u64,
            request: AppendEntriesRequest,
        ) -> Result<AppendEntriesResponse> {
            let nodes = self.nodes.lock().await;
            if let Some(node) = nodes.get(&target) {
                Ok(node.handle_append_entries(request).await)
            } else {
                Err(RaftError::network("node not found"))
            }
        }

        async fn install_snapshot(
            &self,
            _target: u64,
            _request: crate::rpc::InstallSnapshotRequest,
        ) -> Result<crate::rpc::InstallSnapshotResponse> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn test_three_node_election() {
        tracing_subscriber::fmt::init();
        
        let network = Arc::new(TestNetwork::new());
        let mut nodes = Vec::new();

        // Create 3 nodes
        for node_id in 1..=3 {
            let peers: Vec<u64> = (1..=3).filter(|&id| id != node_id).collect();
            let config = Config::new(node_id, peers);
            let storage = Arc::new(MemoryStorage::new());
            let state_machine = Arc::new(tokio::sync::Mutex::new(NoOpStateMachine));

            let node = Arc::new(
                Node::new(config, storage, network.clone(), state_machine).unwrap()
            );
            
            nodes.push(node.clone());
            network.nodes.lock().await.insert(node_id, node);
        }

        // Start all nodes
        for node in nodes.iter() {
            node.clone().run().await;
        }

        // Wait for election
        tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;

        // Check that exactly one leader was elected
        let mut leader_count = 0;
        let mut leader_id = None;

        for node in nodes.iter() {
            if node.is_leader().await {
                leader_count += 1;
                leader_id = Some(node.config.node_id);
            }
        }

        println!("\n=== ELECTION RESULTS ===");
        println!("Leaders elected: {}", leader_count);
        println!("Leader ID: {:?}", leader_id);
        
        for node in nodes.iter() {
            println!(
                "Node {}: {:?}, Term: {}",
                node.config.node_id,
                node.role().await,
                node.term().await
            );
        }

        assert_eq!(leader_count, 1, "Should have exactly one leader");
        assert!(leader_id.is_some(), "Should have a leader");
    }
}
//! Abstract network layer for Raft RPC communication

use crate::errors::Result;
use crate::rpc::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    RequestVoteRequest, RequestVoteResponse,
};
use async_trait::async_trait;

/// Trait for network communication between Raft nodes
///
/// This abstraction allows different network implementations (gRPC, HTTP, in-memory)
/// to be used with the Raft protocol.
#[async_trait]
pub trait Network: Send + Sync {
    /// Send a RequestVote RPC to a peer
    async fn request_vote(
        &self,
        target: u64,
        request: RequestVoteRequest,
    ) -> Result<RequestVoteResponse>;

    /// Send an AppendEntries RPC to a peer
    async fn append_entries(
        &self,
        target: u64,
        request: AppendEntriesRequest,
    ) -> Result<AppendEntriesResponse>;

    /// Send an InstallSnapshot RPC to a peer
    async fn install_snapshot(
        &self,
        target: u64,
        request: InstallSnapshotRequest,
    ) -> Result<InstallSnapshotResponse>;
}
//! Tracking replication progress for followers

use std::collections::HashMap;

/// Tracks the replication progress of a single follower
#[derive(Debug, Clone)]
pub struct Progress {
    /// The next log index to send to this follower
    pub next_index: u64,

    /// The highest log index known to be replicated on this follower
    pub match_index: u64,

    /// Whether this follower is currently receiving a snapshot
    pub is_snapshot_in_progress: bool,

    /// Number of in-flight messages to this follower
    pub inflight: usize,

    /// Maximum number of in-flight messages allowed
    pub max_inflight: usize,
}

impl Progress {
    /// Create a new Progress tracker
    pub fn new(next_index: u64, max_inflight: usize) -> Self {
        Self {
            next_index,
            match_index: 0,
            is_snapshot_in_progress: false,
            inflight: 0,
            max_inflight,
        }
    }

    /// Check if we can send more entries to this follower
    pub fn can_send(&self) -> bool {
        !self.is_snapshot_in_progress && self.inflight < self.max_inflight
    }

    /// Mark that we've sent entries up to the given index
    pub fn sent_entries(&mut self, up_to_index: u64) {
        self.inflight += 1;
        if up_to_index >= self.next_index {
            self.next_index = up_to_index + 1;
        }
    }

    /// Update progress after a successful AppendEntries response
    pub fn update_on_success(&mut self, match_index: u64) {
        if self.inflight > 0 {
            self.inflight -= 1;
        }

        if match_index > self.match_index {
            self.match_index = match_index;
            self.next_index = match_index + 1;
        }
    }

    /// Update progress after a failed AppendEntries response
    pub fn update_on_failure(&mut self, hint_index: Option<u64>) {
        if self.inflight > 0 {
            self.inflight -= 1;
        }

        // Decrement next_index to retry with earlier entries
        if let Some(hint) = hint_index {
            // Use the hint if provided
            self.next_index = hint;
        } else {
            // Otherwise, just decrement by 1
            if self.next_index > 1 {
                self.next_index -= 1;
            }
        }
    }

    /// Reset progress (e.g., when starting snapshot transfer)
    pub fn reset(&mut self, next_index: u64) {
        self.next_index = next_index;
        self.match_index = 0;
        self.inflight = 0;
        self.is_snapshot_in_progress = false;
    }

    /// Mark that a snapshot transfer is starting
    pub fn start_snapshot(&mut self) {
        self.is_snapshot_in_progress = true;
        self.inflight = 0;
    }

    /// Mark that a snapshot transfer completed successfully
    pub fn finish_snapshot(&mut self, last_included_index: u64) {
        self.is_snapshot_in_progress = false;
        self.match_index = last_included_index;
        self.next_index = last_included_index + 1;
    }
}

/// Tracks progress for all followers
#[derive(Debug)]
pub struct ProgressTracker {
    /// Progress for each follower, indexed by node ID
    progress: HashMap<u64, Progress>,

    /// The maximum inflight messages per follower
    max_inflight: usize,
}

impl ProgressTracker {
    /// Create a new progress tracker
    pub fn new(max_inflight: usize) -> Self {
        Self {
            progress: HashMap::new(),
            max_inflight,
        }
    }

    /// Add a follower to track
    pub fn add_follower(&mut self, node_id: u64, next_index: u64) {
        self.progress
            .insert(node_id, Progress::new(next_index, self.max_inflight));
    }

    /// Remove a follower
    pub fn remove_follower(&mut self, node_id: u64) {
        self.progress.remove(&node_id);
    }

    /// Get progress for a specific follower
    pub fn get(&self, node_id: u64) -> Option<&Progress> {
        self.progress.get(&node_id)
    }

    /// Get mutable progress for a specific follower
    pub fn get_mut(&mut self, node_id: u64) -> Option<&mut Progress> {
        self.progress.get_mut(&node_id)
    }

    /// Reset all followers to the given next_index
    pub fn reset_all(&mut self, next_index: u64) {
        for progress in self.progress.values_mut() {
            progress.reset(next_index);
        }
    }

    /// Calculate the committed index based on match indices
    ///
    /// Returns the highest index that has been replicated on a majority of nodes.
    pub fn committed_index(&self, current_index: u64) -> u64 {
        if self.progress.is_empty() {
            return current_index;
        }

        // Collect all match indices including the leader's current index
        let mut indices: Vec<u64> = self.progress.values().map(|p| p.match_index).collect();
        indices.push(current_index);
        indices.sort_unstable();

        // The committed index is the median (quorum)
        let quorum_idx = indices.len() / 2;
        indices[quorum_idx]
    }

    /// Get all follower IDs
    pub fn followers(&self) -> Vec<u64> {
        self.progress.keys().copied().collect()
    }

    /// Check if a follower needs a snapshot
    ///
    /// Returns true if the follower's next_index is less than the log's first index
    pub fn needs_snapshot(&self, node_id: u64, first_log_index: u64) -> bool {
        if let Some(progress) = self.get(node_id) {
            progress.next_index < first_log_index
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_progress() {
        let mut progress = Progress::new(10, 5);

        assert_eq!(progress.next_index, 10);
        assert_eq!(progress.match_index, 0);
        assert!(progress.can_send());

        // Send entries
        progress.sent_entries(12);
        assert_eq!(progress.next_index, 13);
        assert_eq!(progress.inflight, 1);

        // Success
        progress.update_on_success(12);
        assert_eq!(progress.match_index, 12);
        assert_eq!(progress.inflight, 0);

        // Failure
        progress.sent_entries(13);
        progress.update_on_failure(Some(11));
        assert_eq!(progress.next_index, 11);
    }

    #[test]
    fn test_progress_tracker() {
        let mut tracker = ProgressTracker::new(5);

        tracker.add_follower(2, 10);
        tracker.add_follower(3, 10);

        assert_eq!(tracker.followers().len(), 2);

        // Update progress
        tracker.get_mut(2).unwrap().update_on_success(15);
        tracker.get_mut(3).unwrap().update_on_success(12);

        // Calculate committed index (leader at 20)
        let committed = tracker.committed_index(20);
        assert_eq!(committed, 15); // Median of [12, 15, 20]
    }

    #[test]
    fn test_snapshot_progress() {
        let mut progress = Progress::new(10, 5);

        progress.start_snapshot();
        assert!(progress.is_snapshot_in_progress);
        assert!(!progress.can_send());

        progress.finish_snapshot(50);
        assert!(!progress.is_snapshot_in_progress);
        assert_eq!(progress.match_index, 50);
        assert_eq!(progress.next_index, 51);
    }
}
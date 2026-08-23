//! Cluster and timing configuration. All timing is in *logical ticks*: the
//! caller advances the clock via [`crate::RaftNode::tick_with`]; wall-clock time
//! is banned from correctness decisions (RULES.md — monotonic/logical clocks).

use crate::types::NodeId;

#[derive(Debug, Clone)]
pub struct RaftConfig {
    /// This node's id.
    pub node_id: NodeId,
    /// ALL voters, including self. Quorum is `peers.len() / 2 + 1`.
    pub peers: Vec<NodeId>,
    /// Election timeout lower bound (ticks, inclusive).
    pub election_tick_min: u64,
    /// Election timeout upper bound (ticks, inclusive).
    pub election_tick_max: u64,
    /// Leader heartbeat interval (ticks).
    pub heartbeat_tick: u64,
    /// Read-lease validity window after the last demonstrated quorum contact.
    pub lease_tick: u64,
    /// Upper bound on entries carried by one AppendEntries message.
    pub max_entries_per_append: usize,
    /// Client-response dedup cache capacity (cleared wholesale when full).
    pub client_cache_capacity: usize,
}

impl RaftConfig {
    pub fn new(node_id: NodeId, peers: Vec<NodeId>) -> Self {
        RaftConfig {
            node_id,
            peers,
            election_tick_min: 40,
            election_tick_max: 80,
            heartbeat_tick: 5,
            lease_tick: 20,
            max_entries_per_append: 256,
            client_cache_capacity: 4096,
        }
    }

    /// Majority quorum size.
    pub fn quorum(&self) -> usize {
        self.peers.len() / 2 + 1
    }

    /// Peers other than self.
    pub fn others(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.peers.iter().copied().filter(|&p| p != self.node_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::NodeId;

    #[test]
    fn quorum_sizes() {
        let peers: Vec<NodeId> = (1..=3).map(NodeId).collect();
        assert_eq!(RaftConfig::new(NodeId(1), peers.clone()).quorum(), 2);
        let five: Vec<NodeId> = (1..=5).map(NodeId).collect();
        assert_eq!(RaftConfig::new(NodeId(1), five).quorum(), 3);
    }

    #[test]
    fn others_excludes_self() {
        let peers: Vec<NodeId> = (1..=3).map(NodeId).collect();
        let cfg = RaftConfig::new(NodeId(2), peers);
        let others: Vec<NodeId> = cfg.others().collect();
        assert_eq!(others, vec![NodeId(1), NodeId(3)]);
    }
}

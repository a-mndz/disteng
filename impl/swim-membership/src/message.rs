//! SWIM protocol messages. Every message carries piggybacked gossip (up to
//! the fanout cap) — infection-style dissemination in O(log N) rounds.

use crate::member::{Gossip, NodeId};

#[derive(Debug, Clone)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub msg: Message,
}

impl Envelope {
    pub fn new(from: NodeId, to: NodeId, msg: Message) -> Self {
        Envelope { from, to, msg }
    }
}

#[derive(Debug, Clone)]
pub enum Message {
    /// Direct probe. `indirect_for` set when a relay forwards a probe on
    /// behalf of another member (the Ack then returns to that member).
    Ping {
        seq: u64,
        indirect_for: Option<NodeId>,
        gossip: Vec<Gossip>,
    },
    Ack {
        seq: u64,
        gossip: Vec<Gossip>,
    },
    /// Ask the receiver to indirectly ping `target` for us.
    PingReq {
        target: NodeId,
        seq: u64,
        gossip: Vec<Gossip>,
    },
    /// Pure gossip exchange (no probe semantics).
    Gossip {
        gossip: Vec<Gossip>,
    },
}

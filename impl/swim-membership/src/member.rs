//! Membership state, incarnation numbers, and the events a router consumes.

pub type NodeId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Alive,
    Suspect,
    /// Confirmed dead (was suspected, suspicion timed out).
    Confirmed,
    /// Gracefully left.
    Left,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Member {
    pub id: NodeId,
    pub state: State,
    /// Monotonic per-node generation; refutations bump it.
    pub incarnation: u64,
    /// Logical tick at which a Suspect becomes Confirmed.
    pub suspect_deadline: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberEvent {
    Alive(NodeId),
    Suspect(NodeId),
    Confirmed(NodeId),
    Left(NodeId),
}

/// A gossip-piggybacked membership delta (the dissemination currency).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gossip {
    Alive { id: NodeId, incarnation: u64 },
    Suspect { id: NodeId, incarnation: u64 },
    Confirm { id: NodeId, incarnation: u64 },
    Left { id: NodeId, incarnation: u64 },
}

impl Gossip {
    pub fn id(&self) -> NodeId {
        match self {
            Gossip::Alive { id, .. }
            | Gossip::Suspect { id, .. }
            | Gossip::Confirm { id, .. }
            | Gossip::Left { id, .. } => *id,
        }
    }
}

//! RPC and client-facing message types. All inter-node traffic travels as
//! [`Envelope`]s produced and consumed deterministically by the node/harness.

use crate::types::{LogEntry, LogIndex, NodeId, Term};

#[derive(Debug, Clone)]
pub enum Message {
    RequestVote {
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    RequestVoteResp {
        term: Term,
        vote_granted: bool,
    },
    AppendEntries {
        term: Term,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex,
    },
    AppendEntriesResp {
        term: Term,
        success: bool,
        match_index: LogIndex,
        conflict_index: Option<LogIndex>,
    },
    /// Leader -> follower probe of the ReadIndex protocol.
    ReadIndexProbe {
        term: Term,
        read_index: LogIndex,
    },
    ReadIndexProbeResp {
        term: Term,
        read_index: LogIndex,
    },
}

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

/// Result of a client proposal at the contacted node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProposeStatus {
    /// Appended locally as leader; durability follows replication.
    Ok { index: LogIndex },
    /// Not (or no longer) the leader; carries the best known leader hint.
    NotLeader { hint: Option<NodeId> },
    /// The exact client_request_id was already appended; returns that index.
    Duplicate { index: LogIndex },
}

/// Result of a linearizable read request.
#[derive(Debug, Clone)]
pub enum ReadOutcome {
    /// Served locally under a still-valid read lease.
    Local {
        index: LogIndex,
    },
    /// Lease expired/never established: envelopes for the quorum round were
    /// emitted; completion surfaces via [`crate::RaftNode::take_completed_reads`].
    QuorumRound(Vec<Envelope>),
    NotLeader {
        hint: Option<NodeId>,
    },
}

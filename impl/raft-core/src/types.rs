//! Core value types for the Raft engine. Indices are 1-based; `LogIndex(0)`
//! means "no entry" wherever a `prev_log_index`/`last_index` of none is needed.

use std::fmt;

macro_rules! newtype {
    ($name:ident, $doc:expr) => {
        #[doc = $doc]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
        pub struct $name(pub u64);

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, concat!(stringify!($name), "({})"), self.0)
            }
        }
    };
}

newtype!(
    NodeId,
    "Cluster member identifier (1-based in the harness)."
);
newtype!(Term, "Raft election term.");
newtype!(LogIndex, "1-based log position; 0 encodes \"none\".");

/// One replicated log entry (mirrors PROJECT_BIBLE §4 memory layout).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub term: Term,
    pub index: LogIndex,
    pub client_request_id: u128,
    pub payload: Vec<u8>,
}

impl LogEntry {
    pub fn new(term: Term, index: LogIndex, client_request_id: u128, payload: Vec<u8>) -> Self {
        LogEntry {
            term,
            index,
            client_request_id,
            payload,
        }
    }
}

/// The state that must survive a restart before any further decision is made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HardState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
}

/// Replica role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

impl Role {
    pub fn as_str(&self) -> &'static str {
        match self {
            Role::Follower => "Follower",
            Role::Candidate => "Candidate",
            Role::Leader => "Leader",
        }
    }
}

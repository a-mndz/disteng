//! raft-core — deterministic Raft consensus engine core.
//!
//! Pure logic: leader election, log replication, commit advancement under the
//! current-term rule, lease-based linearizable reads with ReadIndex fallback,
//! and client-request dedup. Time is logical ticks; IO and wall clocks belong
//! to the (Phase-2) transport, not to this core. Correctness is proven by the
//! deterministic cluster harness in [`cluster`] driven from `tests/`.

pub mod cluster;
pub mod config;
pub mod log;
pub mod message;
pub mod node;
pub mod rng;
pub mod types;

pub use cluster::Cluster;
pub use config::RaftConfig;
pub use log::RaftLog;
pub use message::{Envelope, Message, ProposeStatus, ReadOutcome};
pub use node::RaftNode;
pub use rng::Rng;
pub use types::{HardState, LogEntry, LogIndex, NodeId, Role, Term};

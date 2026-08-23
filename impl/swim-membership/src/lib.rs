//! swim-membership — SWIM gossip failure detection + consistent-hash routing
//! (TASKS.md Task 2.2).
//!
//! Deterministic core: logical ticks, seeded scheduling, no wall clock, no IO.
//! Suspicion mechanics (direct → k indirect relays → suspect → confirm) match
//! the Das et al. DSN 2002 protocol with incarnation-guarded refutations.

pub mod cluster;
pub mod member;
pub mod message;
pub mod ring;
pub mod rng;
pub mod router;
pub mod swim;

pub use cluster::SwimCluster;
pub use member::{Gossip, Member, MemberEvent, NodeId, State};
pub use message::{Envelope, Message};
pub use ring::HashRing;
pub use router::Router;
pub use swim::{SwimConfig, SwimNode};

//! Deterministic in-memory cluster harness (mini-VOPR).
//!
//! Routes every envelope through one queue, delivers in RNG-picked order, and
//! can inject message drops, partitions, and node crashes — all from a seed.
//! This is the release-gate tool mandated by PROJECT_BIBLE Axiom 4.

use std::collections::{BTreeMap, BTreeSet};

use crate::config::RaftConfig;
use crate::message::Envelope;
use crate::node::RaftNode;
use crate::rng::Rng;
use crate::types::{LogEntry, LogIndex, NodeId, Role, Term};

pub struct Cluster {
    pub nodes: BTreeMap<NodeId, RaftNode>,
    pub rng: Rng,
    queue: Vec<Envelope>,
    /// Probability (per mille) that any routed envelope is dropped.
    pub drop_permille: u32,
    /// Active partition groups; `None` means the cluster is fully connected.
    pub partition: Option<Vec<Vec<NodeId>>>,
    /// Crashed nodes: never tick, never step; their envelopes vanish.
    pub dead: BTreeSet<NodeId>,
    /// (term, leader) whenever a node first becomes leader at a term.
    pub leader_history: Vec<(Term, NodeId)>,
    /// commit_index trace per node (monotonicity is asserted in tests).
    pub commit_history: BTreeMap<NodeId, Vec<LogIndex>>,
}

impl Cluster {
    pub fn spawn(n_nodes: u64, seed: u64) -> Self {
        let peers: Vec<NodeId> = (1..=n_nodes).map(NodeId).collect();
        let mut nodes = BTreeMap::new();
        for &id in &peers {
            nodes.insert(id, RaftNode::new(RaftConfig::new(id, peers.clone())));
        }
        let mut commit_history = BTreeMap::new();
        for &id in &peers {
            commit_history.insert(id, vec![LogIndex(0)]);
        }
        Cluster {
            nodes,
            rng: Rng::seed(seed),
            queue: Vec::new(),
            drop_permille: 0,
            partition: None,
            dead: BTreeSet::new(),
            leader_history: Vec::new(),
            commit_history,
        }
    }

    // ----- fault injection -------------------------------------------------

    pub fn partition(&mut self, groups: Vec<Vec<NodeId>>) {
        self.partition = Some(groups);
    }

    pub fn heal(&mut self) {
        self.partition = None;
    }

    pub fn crash(&mut self, id: NodeId) {
        self.dead.insert(id);
        self.queue.retain(|e| e.from != id && e.to != id);
    }

    // ----- delivery ----------------------------------------------------------

    fn group_of(&self, id: NodeId) -> usize {
        match &self.partition {
            None => 0,
            Some(groups) => groups
                .iter()
                .position(|g| g.contains(&id))
                .unwrap_or(usize::MAX),
        }
    }

    fn route(&mut self, envs: Vec<Envelope>) {
        for e in envs {
            if self.dead.contains(&e.from) || self.dead.contains(&e.to) {
                continue;
            }
            if self.group_of(e.from) != self.group_of(e.to) {
                continue; // partitioned
            }
            if self.drop_permille > 0 && self.rng.next_permille(self.drop_permille) {
                continue; // lossy link
            }
            self.queue.push(e);
        }
    }

    /// Deliver one randomly chosen queued envelope. Returns false when idle.
    pub fn deliver_one(&mut self) -> bool {
        if self.queue.is_empty() {
            return false;
        }
        let idx = self.rng.next_range(self.queue.len() as u64) as usize;
        let env = self.queue.swap_remove(idx);
        let to = env.to;
        if self.dead.contains(&to) {
            return true; // consumed by the void
        }
        let out = self
            .nodes
            .get_mut(&to)
            .map(|n| n.step(env))
            .unwrap_or_default();
        self.record_transitions(to);
        self.route(out);
        true
    }

    fn record_transitions(&mut self, id: NodeId) {
        if let Some(n) = self.nodes.get(&id) {
            if n.role() == Role::Leader {
                let key = (n.term(), id);
                if self
                    .leader_history
                    .last()
                    .map(|&(t, l)| t != key.0 || l != key.1)
                    .unwrap_or(true)
                {
                    self.leader_history.push(key);
                }
            }
            if let Some(h) = self.commit_history.get_mut(&id) {
                let c = n.commit_index();
                if h.last() != Some(&c) {
                    h.push(c);
                }
            }
        }
    }

    pub fn tick_all(&mut self) {
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            if self.dead.contains(&id) {
                continue;
            }
            let out = {
                let rng = &mut self.rng;
                let node = self
                    .nodes
                    .get_mut(&id)
                    .expect("id collected from nodes map");
                node.tick_with(rng)
            };
            self.record_transitions(id);
            self.route(out);
        }
    }

    /// Observable-progress signature: changes whenever any live node changes
    /// role, term, commit index, log length, or applied length. Heartbeat-only
    /// traffic leaves it untouched, so it is the right convergence signal.
    fn activity_signature(&self) -> u64 {
        fn mix(h: &mut u64, bytes: &[u8]) {
            for &b in bytes {
                *h ^= u64::from(b);
                *h = h.wrapping_mul(0x0100_0000_01B3);
            }
        }
        let mut h: u64 = 0xCBF2_9CE4_8422_2325;
        for (id, n) in &self.nodes {
            if self.dead.contains(id) {
                continue;
            }
            mix(&mut h, &id.0.to_le_bytes());
            mix(
                &mut h,
                &[match n.role() {
                    Role::Follower => 0,
                    Role::Candidate => 1,
                    Role::Leader => 2,
                }],
            );
            mix(&mut h, &n.term().0.to_le_bytes());
            mix(&mut h, &n.commit_index().0.to_le_bytes());
            mix(&mut h, &(n.log().len() as u64).to_le_bytes());
            mix(&mut h, &(n.applied_entries().len() as u64).to_le_bytes());
        }
        h
    }

    /// Drive the cluster (deliver queued envelopes, tick, repeat) until the
    /// observable state is stable for `stable_ticks` consecutive rounds, or a
    /// large safety guard trips (e.g. an unhappy partition keeps churning
    /// terms). `stable_ticks` should exceed `election_tick_max` when the test
    /// wants a settled leader.
    pub fn run_until(&mut self, stable_ticks: u64) {
        let mut sig = self.activity_signature();
        let mut quiet = 0u64;
        let mut guard = 0u64;
        while guard < 200_000 {
            guard += 1;
            let batch = self.queued();
            for _ in 0..batch {
                self.deliver_one();
            }
            self.tick_all();
            let now = self.activity_signature();
            if now == sig {
                quiet += 1;
                if quiet >= stable_ticks {
                    return;
                }
            } else {
                sig = now;
                quiet = 0;
            }
        }
    }

    /// Number of envelopes currently awaiting delivery.
    pub fn queued(&self) -> usize {
        self.queue.len()
    }

    /// Current leader among live nodes (at most one under normal operation).
    pub fn leader(&self) -> Option<NodeId> {
        self.nodes
            .values()
            .filter(|n| !self.dead.contains(&n.id()) && n.role() == Role::Leader)
            .map(|n| n.id())
            .next()
    }

    /// Submit a proposal. Mirrors a real client: go to the current leader when
    /// one is known; otherwise try a random node (the proposal may be dropped,
    /// which is exactly what happens to a client during a partition).
    pub fn propose_random(&mut self, client_request_id: u128, payload: Vec<u8>) {
        let target = self.leader().unwrap_or_else(|| {
            let candidates: Vec<NodeId> = self
                .nodes
                .keys()
                .copied()
                .filter(|id| !self.dead.contains(id))
                .collect();
            candidates[self.rng.next_range(candidates.len() as u64) as usize]
        });
        let out = {
            let node = self
                .nodes
                .get_mut(&target)
                .filter(|_| !self.dead.contains(&target))
                .expect("target is live");
            let (envs, _status) = node.propose(client_request_id, payload);
            envs
        };
        self.route(out);
    }

    /// Entries applied by every live node, keyed by node (for cross-checking).
    pub fn applied_by_node(&self) -> BTreeMap<NodeId, Vec<LogEntry>> {
        self.nodes
            .iter()
            .filter(|(id, _)| !self.dead.contains(id))
            .map(|(id, n)| (*id, n.applied_entries().to_vec()))
            .collect()
    }

    /// FNV-1a hash over the full observable state of every live node, visited
    /// in sorted id order — same seed + same script must produce equal hashes.
    pub fn trace_hash(&self) -> u64 {
        fn mix(h: u64, bytes: &[u8]) -> u64 {
            let mut h = h;
            for &b in bytes {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01B3);
            }
            h
        }
        let mut h: u64 = 0xCBF2_9CE4_8422_2325;
        for (id, n) in &self.nodes {
            if self.dead.contains(id) {
                continue;
            }
            h = mix(h, &id.0.to_le_bytes());
            h = mix(h, &n.term().0.to_le_bytes());
            h = mix(
                h,
                &[match n.role() {
                    Role::Follower => 0,
                    Role::Candidate => 1,
                    Role::Leader => 2,
                }],
            );
            h = mix(h, &n.commit_index().0.to_le_bytes());
            for e in n.log().iter() {
                h = mix(h, &e.index.0.to_le_bytes());
                h = mix(h, &e.term.0.to_le_bytes());
                h = mix(h, &e.client_request_id.to_le_bytes());
            }
        }
        h
    }
}

//! Deterministic SWIM cluster harness: seeded message scheduling, drops,
//! partitions, pairwise link cuts, and node crashes — the same mini-VOPR
//! discipline as raft-core's harness.

use std::collections::{BTreeMap, BTreeSet};

use crate::member::NodeId;
use crate::message::Envelope;
use crate::rng::Rng;
use crate::swim::{SwimConfig, SwimNode};

pub struct SwimCluster {
    pub nodes: BTreeMap<NodeId, SwimNode>,
    pub rng: Rng,
    queue: Vec<Envelope>,
    pub drop_permille: u32,
    pub partition: Option<Vec<Vec<NodeId>>>,
    /// Directed links that silently drop (a, b): used for asymmetric-loss
    /// scenarios; (a, b) and (b, a) are independent.
    pub cut_links: BTreeSet<(NodeId, NodeId)>,
    pub dead: BTreeSet<NodeId>,
}

impl SwimCluster {
    /// Every node starts knowing the full member list (bootstrapped cluster).
    pub fn spawn(n: u64, seed: u64) -> SwimCluster {
        Self::spawn_partial(n, seed, n)
    }

    /// Node i knows only the first `known` ids — tests gossip convergence.
    pub fn spawn_partial(n: u64, seed: u64, known: u64) -> SwimCluster {
        let all: Vec<NodeId> = (1..=n).collect();
        let mut nodes = BTreeMap::new();
        for &id in &all {
            let view: Vec<NodeId> = all
                .iter()
                .copied()
                .filter(|&x| x <= known || x == id)
                .collect();
            nodes.insert(id, SwimNode::new(id, SwimConfig::default(), &view));
        }
        SwimCluster {
            nodes,
            rng: Rng::seed(seed),
            queue: Vec::new(),
            drop_permille: 0,
            partition: None,
            cut_links: BTreeSet::new(),
            dead: BTreeSet::new(),
        }
    }

    /// Cut both directions between a and b (full link loss).
    pub fn cut_link(&mut self, a: NodeId, b: NodeId) {
        self.cut_links.insert((a, b));
        self.cut_links.insert((b, a));
    }

    /// Cut only a -> b (unidirectional loss): the classic SWIM scenario where
    /// direct probes vanish but the target's traffic still reaches us.
    pub fn cut_directed(&mut self, a: NodeId, b: NodeId) {
        self.cut_links.insert((a, b));
    }

    pub fn group_of(&self, id: NodeId) -> usize {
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
                continue;
            }
            if self.cut_links.contains(&(e.from, e.to)) {
                continue;
            }
            if self.drop_permille > 0 && self.rng.next_permille(self.drop_permille) {
                continue;
            }
            self.queue.push(e);
        }
    }

    /// Number of envelopes awaiting delivery.
    pub fn queued(&self) -> usize {
        self.queue.len()
    }

    pub fn deliver_one(&mut self) -> bool {
        if self.queue.is_empty() {
            return false;
        }
        let idx = self.rng.next_range(self.queue.len() as u64) as usize;
        let env = self.queue.swap_remove(idx);
        let to = env.to;
        if self.dead.contains(&to) {
            return true;
        }
        let out = self
            .nodes
            .get_mut(&to)
            .map(|n| n.step(env))
            .unwrap_or_default();
        self.route(out);
        true
    }

    pub fn tick_all(&mut self) {
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            if self.dead.contains(&id) {
                continue;
            }
            let out = self
                .nodes
                .get_mut(&id)
                .map(|n| n.tick())
                .unwrap_or_default();
            self.route(out);
        }
    }

    /// Drive until every live node's view hash is identical for
    /// `stable_ticks` consecutive rounds (or a guard cap trips).
    pub fn run_until_converged(&mut self, stable_ticks: u64) {
        let mut sigs: Vec<u64> = self.nodes.keys().map(|_| 0).collect();
        let mut quiet = 0u64;
        let mut guard = 0u64;
        while guard < 100_000 {
            guard += 1;
            let batch = self.queue.len();
            for _ in 0..batch {
                self.deliver_one();
            }
            self.tick_all();
            let now: Vec<u64> = self
                .nodes
                .values()
                .filter(|n| !self.dead.contains(&n.self_id))
                .map(|n| n.view_hash())
                .collect();
            if now.len() == sigs.len() && now == sigs && now.windows(2).all(|w| w[0] == w[1]) {
                quiet += 1;
                if quiet >= stable_ticks {
                    return;
                }
            } else {
                sigs = now;
                quiet = 0;
            }
        }
    }

    /// All live nodes agree on the full member table?
    pub fn views_agree(&self) -> bool {
        let mut it = self
            .nodes
            .values()
            .filter(|n| !self.dead.contains(&n.self_id));
        let first = match it.next() {
            Some(n) => n.view_hash(),
            None => return true,
        };
        it.all(|n| n.view_hash() == first)
    }

    /// (id, state) table of one node, for assertions.
    pub fn view_of(&self, id: NodeId) -> Vec<(NodeId, crate::member::State)> {
        self.nodes
            .get(&id)
            .map(|n| n.view().into_iter().map(|m| (m.id, m.state)).collect())
            .unwrap_or_default()
    }
}

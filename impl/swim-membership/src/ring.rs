//! Consistent hash ring with virtual nodes. FNV-1a hashing; V vnodes per
//! host smooth the load and bound membership-change redistribution to ≈ 1/n
//! of keys (PROJECT_BIBLE §3).

use std::collections::BTreeMap;

use crate::member::NodeId;

pub fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xCBF2_9CE4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01B3);
    }
    h
}

fn vnode_hash(node: NodeId, v: usize) -> u64 {
    let mut buf = [0u8; 16];
    buf[..8].copy_from_slice(&node.to_le_bytes());
    buf[8..].copy_from_slice(&(v as u64).to_le_bytes());
    fnv1a(&buf)
}

#[derive(Debug, Clone)]
pub struct HashRing {
    vnodes: usize,
    ring: BTreeMap<u64, NodeId>,
    counts: BTreeMap<NodeId, usize>,
}

impl HashRing {
    pub fn new(vnodes: usize) -> HashRing {
        HashRing {
            vnodes: vnodes.max(1),
            ring: BTreeMap::new(),
            counts: BTreeMap::new(),
        }
    }

    pub fn add_node(&mut self, node: NodeId) {
        if self.counts.contains_key(&node) {
            return;
        }
        let mut added = 0usize;
        for v in 0..self.vnodes {
            // Deterministic collision avoidance: rehash with a salt until free.
            let mut slot = vnode_hash(node, v);
            while self.ring.contains_key(&slot) {
                slot = fnv1a(&slot.to_le_bytes());
            }
            self.ring.insert(slot, node);
            added += 1;
        }
        self.counts.insert(node, added);
    }

    pub fn remove_node(&mut self, node: NodeId) {
        if self.counts.remove(&node).is_none() {
            return;
        }
        self.ring.retain(|_, &mut n| n != node);
    }

    pub fn contains(&self, node: NodeId) -> bool {
        self.counts.contains_key(&node)
    }

    pub fn len(&self) -> usize {
        self.counts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.counts.is_empty()
    }

    pub fn nodes(&self) -> Vec<NodeId> {
        self.counts.keys().copied().collect()
    }

    fn successor(&self, hash: u64) -> Option<NodeId> {
        self.ring
            .range(hash..)
            .next()
            .or_else(|| self.ring.iter().next())
            .map(|(_, &n)| n)
    }

    /// Owning node for a key.
    pub fn lookup(&self, key: &[u8]) -> Option<NodeId> {
        self.successor(fnv1a(key))
    }

    /// Up to `rf` DISTINCT owners for a key (replication placements).
    pub fn owners(&self, key: &[u8], rf: usize) -> Vec<NodeId> {
        let start = fnv1a(key);
        let mut out = Vec::with_capacity(rf);
        for (_, &n) in self.ring.range(start..).chain(self.ring.iter()) {
            if !out.contains(&n) {
                out.push(n);
                if out.len() == rf {
                    break;
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vnode_slots_unique_per_ring() {
        let mut r = HashRing::new(160);
        r.add_node(1);
        r.add_node(2);
        r.add_node(3);
        assert_eq!(r.ring.len(), 3 * 160, "collision salt keeps slots distinct");
    }

    #[test]
    fn lookup_hits_every_node_when_populated() {
        let mut r = HashRing::new(160);
        (1..=5).for_each(|n| r.add_node(n));
        let mut hits = std::collections::BTreeSet::new();
        for i in 0..10_000u64 {
            if let Some(n) = r.lookup(&i.to_le_bytes()) {
                hits.insert(n);
            }
        }
        assert_eq!(hits.len(), 5, "with V=160 all nodes receive keys");
    }

    #[test]
    fn owners_distinct_and_bounded() {
        let mut r = HashRing::new(160);
        (1..=3).for_each(|n| r.add_node(n));
        let owners = r.owners(b"key", 3);
        assert_eq!(owners.len(), 3);
        let d: std::collections::BTreeSet<NodeId> = owners.into_iter().collect();
        assert_eq!(d.len(), 3);
    }

    #[test]
    fn remove_then_readd() {
        let mut r = HashRing::new(160);
        (1..=4).for_each(|n| r.add_node(n));
        r.remove_node(2);
        assert_eq!(r.len(), 3);
        assert!(!r.contains(2));
        r.add_node(2);
        assert_eq!(r.len(), 4);
    }
}

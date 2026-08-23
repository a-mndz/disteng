//! Router: folds membership events into the hash ring so lookups always
//! target live members (Tier-4/12 upgrade path: region scheduling above this).

use crate::member::{MemberEvent, NodeId};
use crate::ring::HashRing;

pub struct Router {
    ring: HashRing,
}

impl Router {
    pub fn new(vnodes: usize) -> Router {
        Router {
            ring: HashRing::new(vnodes),
        }
    }

    pub fn seed(&mut self, nodes: &[NodeId]) {
        for &n in nodes {
            self.ring.add_node(n);
        }
    }

    /// Apply one membership event. Alive (re)adds; Confirmed/Left remove;
    /// Suspect keeps the node (traffic still routes; it is only suspicious).
    pub fn apply(&mut self, ev: &MemberEvent) {
        match ev {
            MemberEvent::Alive(id) => self.ring.add_node(*id),
            MemberEvent::Suspect(_) => {}
            MemberEvent::Confirmed(id) | MemberEvent::Left(id) => self.ring.remove_node(*id),
        }
    }

    pub fn apply_all(&mut self, events: &[MemberEvent]) {
        for ev in events {
            self.apply(ev);
        }
    }

    pub fn lookup(&self, key: &[u8]) -> Option<NodeId> {
        self.ring.lookup(key)
    }

    pub fn owners(&self, key: &[u8], rf: usize) -> Vec<NodeId> {
        self.ring.owners(key, rf)
    }

    pub fn nodes(&self) -> Vec<NodeId> {
        self.ring.nodes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_drive_ring_membership() {
        let mut r = Router::new(160);
        r.seed(&[1, 2, 3]);
        assert_eq!(r.nodes().len(), 3);
        r.apply(&MemberEvent::Confirmed(2));
        assert_eq!(r.nodes().len(), 2);
        assert!(!r.nodes().contains(&2));
        // A late Alive for a confirmed node re-adds (the SWIM layer would not
        // emit this; the router stays mechanical).
        r.apply(&MemberEvent::Alive(2));
        assert_eq!(r.nodes().len(), 3);
        // Suspect does not evict.
        r.apply(&MemberEvent::Suspect(3));
        assert!(r.nodes().contains(&3));
    }
}

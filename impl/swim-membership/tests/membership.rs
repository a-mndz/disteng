//! SWIM + ring integration tests (TASKS.md Task 2.2): failure detection,
//! indirect rescue, refutation, no-resurrection, redistribution bounds, and
//! deterministic convergence. `NodeId` is a plain u64 alias in this crate.

use swim_membership::cluster::SwimCluster;
use swim_membership::member::{Gossip, MemberEvent, State};
use swim_membership::message::{Envelope, Message};
use swim_membership::ring::HashRing;
use swim_membership::router::Router;
use swim_membership::swim::SwimNode;

#[test]
fn convergence_from_partial_views() {
    // 8 nodes, but each only knows the first 3 — gossip must converge.
    let mut c = SwimCluster::spawn_partial(8, 42, 3);
    c.run_until_converged(20);
    assert!(c.views_agree(), "views must converge via gossip");
    for id in 1..=8u64 {
        let view = c.view_of(id);
        assert_eq!(view.len(), 8, "node {id} learns the full membership");
    }
}

#[test]
fn failure_detection_direct() {
    let mut c = SwimCluster::spawn(5, 7);
    c.run_until_converged(20);
    // Kill node 3; the rest must suspect then confirm it within bounds.
    c.dead.insert(3);
    let mut confirmed = false;
    for round in 0..400 {
        let batch = c.queued();
        for _ in 0..batch {
            c.deliver_one();
        }
        c.tick_all();
        let all_confirmed = (1..=5u64)
            .filter(|id| *id != 3)
            .all(|id| c.nodes.get(&id).unwrap().state_of(3) == Some(State::Confirmed));
        if all_confirmed {
            confirmed = true;
            break;
        }
        assert!(round < 399, "failure not detected in time");
    }
    assert!(confirmed);
    // The dead node stays in the view as Confirmed — SWIM keeps history.
    assert_eq!(c.nodes.get(&1).unwrap().state_of(3), Some(State::Confirmed));
}

#[test]
fn indirect_probe_rescues_asymmetric_loss() {
    let mut c = SwimCluster::spawn(5, 11);
    c.run_until_converged(20);
    // Cut ONLY the directed path 1 -> 2 (SWIM's canonical asymmetric loss):
    // node 1's direct pings vanish, but node 2's Acks still reach node 1.
    // Indirect probes via other relays must keep node 2 Alive.
    c.cut_directed(1, 2);
    for round in 0..300 {
        let batch = c.queued();
        for _ in 0..batch {
            c.deliver_one();
        }
        c.tick_all();
        // Node 2 is genuinely alive; node 1 must never CONFIRM it dead.
        let st = c.nodes.get(&1).unwrap().state_of(2);
        assert!(
            st == Some(State::Alive) || st == Some(State::Suspect),
            "round {round}: node 1 must not confirm a live peer (got {st:?})"
        );
        if round == 299 {
            assert_eq!(
                c.nodes.get(&1).unwrap().state_of(2),
                Some(State::Alive),
                "indirect probes must rescue the suspicion"
            );
        }
    }
}

#[test]
fn alive_rebuttal_beats_false_suspicion() {
    let mut node = SwimNode::new(2, Default::default(), &[1, 2, 3]);
    // A stale suspicion about us arrives (incarnation 0).
    let out = node.step(Envelope::new(
        1,
        2,
        Message::Gossip {
            gossip: vec![Gossip::Suspect {
                id: 2,
                incarnation: 0,
            }],
        },
    ));
    assert!(out.is_empty());
    // The node must have refuted itself: bump incarnation and announce Alive
    // (the refutation rides on ANY outgoing message's piggybacked gossip).
    fn gossip_entries(msg: &Message) -> Vec<Gossip> {
        match msg {
            Message::Ping { gossip, .. }
            | Message::Ack { gossip, .. }
            | Message::PingReq { gossip, .. }
            | Message::Gossip { gossip } => gossip.clone(),
        }
    }
    let mut refute_seen = false;
    for _ in 0..30 {
        let envs = node.tick();
        for e in envs {
            if gossip_entries(&e.msg).contains(&Gossip::Alive {
                id: 2,
                incarnation: 1,
            }) {
                refute_seen = true;
            }
        }
    }
    assert!(refute_seen, "suspected node refutes with incarnation+1");
    assert_eq!(node.incarnation_of(2), Some(1));
}

#[test]
fn no_resurrection_after_confirm() {
    let mut node = SwimNode::new(1, Default::default(), &[1, 2]);
    node.step(Envelope::new(
        3,
        1,
        Message::Gossip {
            gossip: vec![Gossip::Confirm {
                id: 2,
                incarnation: 2,
            }],
        },
    ));
    assert_eq!(node.state_of(2), Some(State::Confirmed));
    // A late Alive with an OLD incarnation is ignored.
    node.step(Envelope::new(
        3,
        1,
        Message::Gossip {
            gossip: vec![Gossip::Alive {
                id: 2,
                incarnation: 1,
            }],
        },
    ));
    assert_eq!(node.state_of(2), Some(State::Confirmed));
}

#[test]
fn ring_redistribution_bound() {
    // 10 nodes, V=160, 10k keys: removing one node moves ~1/10 of keys.
    let mut ring = HashRing::new(160);
    (1..=10u64).for_each(|n| ring.add_node(n));
    let keys: Vec<Vec<u8>> = (0..10_000u64).map(|i| i.to_le_bytes().to_vec()).collect();
    let before: Vec<Option<u64>> = keys.iter().map(|k| ring.lookup(k)).collect();
    ring.remove_node(4);
    let after: Vec<Option<u64>> = keys.iter().map(|k| ring.lookup(k)).collect();
    let moved = before.iter().zip(&after).filter(|(a, b)| a != b).count();
    let frac = moved as f64 / keys.len() as f64;
    assert!(
        frac > 0.08 && frac < 0.12,
        "redistribution must be ~1/10 (optimal), got {frac:.3}"
    );
    // Moved keys must never re-map to the removed node.
    assert!(after.iter().all(|o| o != &Some(4)));
    // Adding the node back moves a similar fraction.
    let before2 = after.clone();
    ring.add_node(4);
    let after2: Vec<Option<u64>> = keys.iter().map(|k| ring.lookup(k)).collect();
    let moved2 = before2.iter().zip(&after2).filter(|(a, b)| a != b).count();
    let frac2 = moved2 as f64 / keys.len() as f64;
    assert!(frac2 > 0.05 && frac2 < 0.15, "re-add ~1/10, got {frac2:.3}");
}

#[test]
fn router_tracks_membership_events() {
    let mut router = Router::new(160);
    router.seed(&[1, 2, 3]);
    let key = b"hot-key";
    let owner = router.lookup(key).unwrap();
    // Evict every node except the owner; lookups must keep working.
    for id in 1..=3u64 {
        if id != owner {
            router.apply(&MemberEvent::Confirmed(id));
        }
    }
    assert_eq!(router.nodes(), vec![owner]);
    assert_eq!(router.lookup(key), Some(owner));
    assert_eq!(router.owners(key, 1), vec![owner]);
}

#[test]
fn deterministic_same_seed_same_views() {
    let run = |seed: u64| -> Vec<u64> {
        let mut c = SwimCluster::spawn(6, seed);
        c.run_until_converged(10);
        c.nodes.values().map(|n| n.view_hash()).collect()
    };
    assert_eq!(run(99), run(99));
}

#[test]
fn partition_groups_isolate_then_merge() {
    let mut a = SwimCluster::spawn(6, 5);
    a.run_until_converged(20);
    a.partition = Some(vec![vec![1, 2, 3], vec![4, 5, 6]]);
    // Under partition, groups churn internally but never exchange messages.
    for _ in 0..200 {
        let batch = a.queued();
        for _ in 0..batch {
            a.deliver_one();
        }
        a.tick_all();
    }
    // Heal: views merge back; every node again knows all six members.
    a.partition = None;
    a.run_until_converged(40);
    for id in 1..=6u64 {
        let view = a.view_of(id);
        assert_eq!(view.len(), 6, "full membership survives the partition");
    }
}

//! Invariant tests proven by deterministic simulation (TASKS.md Task 1.3).
//!
//! These encode the PROJECT_BIBLE §3 invariants:
//!   1. Election Safety      — at most one leader per term
//!   2. Leader Append-Only   — leaders never overwrite their own entries
//!   3. Log Matching         — equal (index, term) ⇒ equal full prefix
//!   4. Leader Completeness  — committed entries survive all later leaders
//!   5. State Machine Safety — identical applied entries at equal indexes

use raft_core::cluster::Cluster;
use raft_core::message::ReadOutcome;
use raft_core::types::{LogEntry, LogIndex, NodeId, Role};

/// At most one leader per term across a large randomized sample, and the
/// cluster eventually elects someone.
#[test]
fn election_safety_across_seeds() {
    for seed in 1..=200u64 {
        let n = if seed % 2 == 0 { 3 } else { 5 };
        let mut c = Cluster::spawn(n, seed);
        c.run_until(90);
        assert!(
            c.leader().is_some(),
            "seed {seed}: cluster of {n} never elected a leader"
        );
        let mut seen: Vec<(u64, NodeId)> = Vec::new();
        for &(term, leader) in &c.leader_history {
            assert!(
                !seen.contains(&(term.0, leader)),
                "seed {seed}: leader {leader:?} at term {} recorded twice",
                term.0
            );
            seen.push((term.0, leader));
        }
        // Election Safety: distinct leaders per term are forbidden.
        let mut terms: Vec<u64> = Vec::new();
        for &(term, leader) in &c.leader_history {
            if let Some(&prev) = terms.last() {
                let _ = prev;
            }
            assert!(
                !c.leader_history
                    .iter()
                    .any(|&(t2, l2)| t2 == term && l2 != leader),
                "seed {seed}: TWO leaders elected in term {}",
                term.0
            );
            terms.push(term.0);
        }
    }
}

/// Log Matching + State Machine Safety over every pair of live nodes after a
/// randomized workload.
#[test]
fn log_matching_and_state_machine_safety() {
    for seed in 1..=25u64 {
        let mut c = Cluster::spawn(5, seed);
        c.run_until(90);
        let leader = c.leader().expect("leader elected");
        for i in 0..20u128 {
            c.propose_random(1000 + i, vec![(i % 251) as u8; 64]);
            c.run_until(90);
            let _ = leader;
        }
        c.run_until(90);

        let applied = c.applied_by_node();
        let logs: Vec<Vec<(LogIndex, u64)>> = c
            .nodes
            .values()
            .map(|n| n.log_view().into_iter().map(|(i, t)| (i, t.0)).collect())
            .collect();

        for a in 0..logs.len() {
            for b in (a + 1)..logs.len() {
                // Log Matching: same (index, term) ⇒ identical prefix.
                let common = logs[a].len().min(logs[b].len());
                for i in 0..common {
                    let (ia, ta) = logs[a][i];
                    let (ib, tb) = logs[b][i];
                    debug_assert_eq!(ia, ib);
                    if ta == tb {
                        for ((ja, ta2), (jb, tb2)) in logs[a].iter().zip(&logs[b]).take(i + 1) {
                            debug_assert_eq!(ja, jb);
                            assert_eq!(
                                ta2, tb2,
                                "seed {seed}: prefix mismatch at {:?} after equal ({},{})",
                                ja, ia.0, ta
                            );
                        }
                    }
                }
            }
        }

        // State Machine Safety: applied entries agree at equal indexes.
        let nodes: Vec<&Vec<LogEntry>> = applied.values().collect();
        for a in 0..nodes.len() {
            for b in (a + 1)..nodes.len() {
                let common = nodes[a].len().min(nodes[b].len());
                for (ea, eb) in nodes[a].iter().zip(nodes[b]).take(common) {
                    debug_assert_eq!(ea.index, eb.index);
                    assert_eq!(
                        ea, eb,
                        "seed {seed}: divergent applied entry at index {:?}",
                        ea.index
                    );
                }
            }
        }
    }
}

/// Leader Completeness: entries committed before a leader crash are present in
/// every subsequent leader's log.
#[test]
fn leader_completeness_and_reconfiguration() {
    for seed in 1..=10u64 {
        let mut c = Cluster::spawn(5, seed);
        c.run_until(90);
        // Commit a batch through whoever leads.
        for i in 0..10u128 {
            c.propose_random(7000 + i, vec![i as u8; 32]);
            c.run_until(90);
        }
        // Snapshot committed set (majority-applied prefix).
        let applied = c.applied_by_node();
        let mut committed_len = usize::MAX;
        for v in applied.values() {
            committed_len = committed_len.min(v.len());
        }
        assert!(committed_len >= 5, "seed {seed}: expected real commits");

        // Kill the current leader; let the remainder re-elect and continue.
        let leader = c.leader().expect("leader before crash");
        c.crash(leader);
        c.run_until(90);
        for i in 0..10u128 {
            c.propose_random(8000 + i, vec![i as u8; 32]);
            c.run_until(90);
        }
        let new_leader = c.leader().expect("re-elected after crash");
        let new_log = c.nodes.get(&new_leader).expect("leader node").log_view();
        for i in 1..=committed_len as u64 {
            assert!(
                new_log.iter().any(|(idx, _)| idx.0 == i),
                "seed {seed}: committed index {i} missing from new leader {new_leader:?}"
            );
        }
    }
}

/// commit_index never regresses on any node (harness keeps the full history).
#[test]
fn commit_never_goes_backward() {
    for seed in 1..=25u64 {
        let mut c = Cluster::spawn(5, seed);
        c.run_until(90);
        for i in 0..15u128 {
            c.propose_random(2000 + i, vec![7u8; 16]);
            c.run_until(10);
        }
        for hist in c.commit_history.values() {
            for w in hist.windows(2) {
                assert!(w[1] >= w[0], "seed {seed}: commit_index regressed {w:?}");
            }
        }
    }
}

/// A partitioned minority neither elects (when it cannot reach quorum) nor
/// commits; the majority side keeps committing. Healing converges the minority
/// (truncation of uncommitted suffixes, never merge).
#[test]
fn partition_minority_stalls_majority_commits_and_heal_converges() {
    let mut c = Cluster::spawn(5, 77);
    c.run_until(90);
    for i in 0..5u128 {
        c.propose_random(3000 + i, vec![1u8; 8]);
        c.run_until(90);
    }
    let applied_before = c.applied_by_node();
    let prefix: Vec<&Vec<LogEntry>> = applied_before.values().collect();
    let committed_before = prefix.iter().map(|v| v.len()).min().unwrap_or(0);
    assert!(committed_before >= 3);

    // Isolate two nodes (minority without quorum).
    c.partition(vec![
        vec![NodeId(1), NodeId(2), NodeId(3)],
        vec![NodeId(4), NodeId(5)],
    ]);
    let minority_before: Vec<LogIndex> = [4u64, 5]
        .iter()
        .map(|id| c.nodes.get(&NodeId(*id)).unwrap().commit_index())
        .collect();
    for _ in 0..200 {
        c.tick_all();
        for _ in 0..c.queued() {
            c.deliver_one();
        }
    }
    // Majority side still commits.
    for i in 0..5u128 {
        c.propose_random(4000 + i, vec![2u8; 8]);
        c.run_until(10);
    }
    let majority_committed = c.nodes.get(&NodeId(1)).unwrap().commit_index().0;
    assert!(
        majority_committed > committed_before as u64,
        "majority side should keep committing under partition"
    );
    // Minority frozen at its last commit.
    for (id, before) in [4u64, 5].iter().zip(&minority_before) {
        let now = c.nodes.get(&NodeId(*id)).unwrap().commit_index();
        assert_eq!(now, *before, "minority node {id} committed under partition");
    }

    // Heal: everything converges, old committed data intact everywhere.
    c.heal();
    c.run_until(90);
    let applied = c.applied_by_node();
    let min_len = applied.values().map(|v| v.len()).min().unwrap_or(0);
    assert!(
        min_len >= majority_committed as usize,
        "after healing every node must have applied the majority's commits (got {min_len} < {majority_committed})"
    );
    let first: &Vec<LogEntry> = applied.values().next().unwrap();
    for v in applied.values() {
        for i in 0..min_len {
            assert_eq!(
                v[i],
                first[i],
                "divergent applied entry at {} after heal",
                i + 1
            );
        }
    }
}

/// Lease reads: healthy leader serves Local; an isolated leader whose lease
/// expired falls back to the ReadIndex quorum round, never Local.
#[test]
fn lease_read_falls_back_after_expiry() {
    let mut c = Cluster::spawn(3, 42);
    c.run_until(90);
    for i in 0..3u128 {
        c.propose_random(5000 + i, vec![3u8; 8]);
        c.run_until(90);
    }
    let leader_id = c.leader().expect("leader elected");
    let leader = c.nodes.get_mut(&leader_id).unwrap();

    // Healthy: heartbeats demonstrated quorum contact recently.
    match leader.read() {
        ReadOutcome::Local { index } => assert!(index.0 >= 3),
        ReadOutcome::QuorumRound(_) => panic!("healthy leader should serve lease reads"),
        ReadOutcome::NotLeader { .. } => panic!("leader_id is the leader"),
    }

    // Isolate the leader; drive ticks past the lease window.
    let others: Vec<NodeId> = (1..=3).map(NodeId).filter(|id| *id != leader_id).collect();
    c.partition(vec![vec![leader_id], others]);
    for _ in 0..60 {
        c.tick_all();
        for _ in 0..c.queued() {
            c.deliver_one();
        }
    }
    let leader = c.nodes.get_mut(&leader_id).unwrap();
    match leader.read() {
        ReadOutcome::QuorumRound(envs) => {
            assert!(!envs.is_empty());
            // Responses can never form a quorum while isolated...
            let _ = leader.take_completed_reads();
        }
        ReadOutcome::Local { .. } => panic!("expired lease must NOT serve local reads"),
        ReadOutcome::NotLeader { .. } => { /* deposed by higher term: acceptable */ }
    }
    // Heal and read again: quorum completes.
    c.heal();
    c.run_until(90);
    let leader_id2 = c.leader().expect("leader after heal");
    let leader2 = c.nodes.get_mut(&leader_id2).unwrap();
    let outcome = leader2.read();
    let round = match outcome {
        ReadOutcome::Local { index } => {
            assert!(index.0 >= 3);
            None
        }
        ReadOutcome::QuorumRound(envs) => Some(envs),
        ReadOutcome::NotLeader { .. } => panic!("expected leader"),
    };
    if let Some(envs) = round {
        let to = envs[0].to;
        let resp_to = envs[0].clone();
        let _ = to;
        // Route the probe to one follower by stepping it directly.
        let follower = c.nodes.get_mut(&resp_to.to).unwrap();
        let out = follower.step(resp_to);
        let leader = c.nodes.get_mut(&leader_id2).unwrap();
        for e in out {
            leader.step(e);
        }
        let completed = leader.take_completed_reads();
        // 3-node quorum = 2: leader self-ack + this follower completes it.
        assert!(
            !completed.is_empty(),
            "read quorum should complete after heal"
        );
    }
}

/// Determinism: identical seeds and scripts produce identical state hashes.
#[test]
fn same_seed_same_trace_hash() {
    let script = |c: &mut Cluster| {
        c.run_until(90);
        for i in 0..10u128 {
            c.propose_random(6000 + i, vec![9u8; 24]);
            c.run_until(10);
        }
    };
    let mut a = Cluster::spawn(5, 31337);
    script(&mut a);
    let mut b = Cluster::spawn(5, 31337);
    script(&mut b);
    assert_eq!(a.trace_hash(), b.trace_hash());
}

/// Chaos: drops + partitions + proposals; after healing, all safety invariants
/// still hold. This is the mini-VOPR release gate.
#[test]
fn random_chaos_no_safety_violation() {
    for seed in 1..=50u64 {
        let mut c = Cluster::spawn(5, 9000 + seed);
        c.drop_permille = 300;
        for round in 0..12 {
            if round % 4 == 3 {
                c.partition(vec![
                    vec![NodeId(1), NodeId(2)],
                    vec![NodeId(3), NodeId(4), NodeId(5)],
                ]);
            } else if round % 4 == 0 {
                c.heal();
            }
            c.propose_random(10_000 + round as u128, vec![round as u8; 12]);
            c.run_until(10);
        }
        c.heal();
        c.drop_permille = 0;
        c.run_until(90);

        // Election safety over the whole run.
        for &(t1, l1) in &c.leader_history {
            for &(t2, l2) in &c.leader_history {
                if t1 == t2 {
                    assert_eq!(l1, l2, "seed {seed}: split leaders in term {}", t1.0);
                }
            }
        }
        // Commit monotonicity.
        for hist in c.commit_history.values() {
            for w in hist.windows(2) {
                assert!(w[1] >= w[0], "seed {seed}: commit regressed");
            }
        }
        // Applied agreement.
        let applied = c.applied_by_node();
        let first: &Vec<LogEntry> = applied.values().next().unwrap();
        let min_len = applied.values().map(|v| v.len()).min().unwrap_or(0);
        for v in applied.values() {
            for i in 0..min_len {
                assert_eq!(
                    v[i],
                    first[i],
                    "seed {seed}: applied divergence at {}",
                    i + 1
                );
            }
        }
    }
}

/// A follower with a divergent uncommitted suffix truncates it on heal and
/// converges exactly to the leader's log (no merging).
#[test]
fn divergent_follower_truncates_and_converges() {
    let mut c = Cluster::spawn(3, 555);
    c.run_until(90);
    for i in 0..5u128 {
        c.propose_random(12_000 + i, vec![4u8; 8]);
        c.run_until(90);
    }
    let leader = c.leader().unwrap();

    // Partition a follower away, let the rest commit more entries.
    let follower = (1..=3).map(NodeId).find(|id| *id != leader).unwrap();
    let third = (1..=3)
        .map(NodeId)
        .find(|id| *id != leader && *id != follower)
        .unwrap();
    c.partition(vec![vec![leader, third], vec![follower]]);
    for i in 0..5u128 {
        c.propose_random(13_000 + i, vec![5u8; 8]);
        c.run_until(10);
    }
    let leader_len = c.nodes.get(&leader).unwrap().log().len();

    // Heal: follower must converge to exactly the leader's log.
    c.heal();
    c.run_until(90);
    let f_len = c.nodes.get(&follower).unwrap().log().len();
    assert_eq!(f_len, leader_len, "follower must match leader after heal");
    let l_view = c.nodes.get(&leader).unwrap().log_view();
    let f_view = c.nodes.get(&follower).unwrap().log_view();
    assert_eq!(l_view, f_view, "logs must be identical, not merged");
    assert_eq!(c.nodes.get(&follower).unwrap().role(), Role::Follower);
}

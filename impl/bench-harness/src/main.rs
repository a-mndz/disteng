//! Automated micro-benchmark harness (TASKS.md Task 2.3).
//!
//! Wall-clock time is used for MEASUREMENT ONLY (never for correctness —
//! RULES.md). Every payload comes from a seeded RNG so runs are reproducible
//! in shape; absolute numbers vary by machine, which is expected.

use std::time::Instant;

use log_broker::log::{CommitLog, LogConfig};
use log_broker::rng::Rng;
use raft_core::config::RaftConfig;
use raft_core::node::RaftNode;
use raft_core::rng::Rng as RaftRng;
use raft_core::types::NodeId;
use swim_membership::ring::HashRing;

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (((sorted.len() as f64) - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn report(name: &str, samples: &[f64], unit: &str) -> (f64, f64, f64) {
    let mut s = samples.to_vec();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p50 = percentile(&s, 0.50);
    let p99 = percentile(&s, 0.99);
    let p999 = percentile(&s, 0.999);
    println!(
        "{name:<38} n={:<7} p50={:>10.3} {u} p99={:>10.3} {u} p99.9={:>10.3} {u}",
        samples.len(),
        p50,
        p99,
        p999,
        u = unit
    );
    (p50, p99, p999)
}

/// Broker append path: batched produce + flush (group commit), p50/p99/p99.9
/// per-batch latency and messages/second throughput.
fn bench_broker_append(n_batches: usize, batch_size: usize, record_bytes: usize) {
    let mut rng = Rng::seed(2026);
    let mut log = CommitLog::open(LogConfig::default()).expect("in-memory log");
    let mut latencies: Vec<f64> = Vec::with_capacity(n_batches);

    let batches: Vec<Vec<Vec<u8>>> = (0..n_batches)
        .map(|_| (0..batch_size).map(|_| rng.payload(record_bytes)).collect())
        .collect();

    let total_msgs = n_batches * batch_size;
    let total_bytes = total_msgs * record_bytes;
    let start = Instant::now();
    for batch in batches {
        let t0 = Instant::now();
        log.append(batch, 0).expect("append");
        latencies.push(t0.elapsed().as_nanos() as f64 / 1000.0);
    }
    let elapsed = start.elapsed().as_secs_f64();

    let (p50, p99, p999) = report("broker append (group commit)", &latencies, "\u{b5}s/batch");
    println!(
        "    throughput: {:>12.0} msg/s   {:>8.2} MB/s   ({} x {} x {}B)",
        total_msgs as f64 / elapsed,
        total_bytes as f64 / 1024.0 / 1024.0 / elapsed,
        n_batches,
        batch_size,
        record_bytes
    );
    assert!(p50 > 0.0 && p99 >= p50 && p999 >= p99, "percentile sanity");
}

/// Raft engine commit path: a 1-node cluster is the pure engine floor
/// (propose -> append -> advance_commit -> apply), no transport.
fn bench_raft_engine_commit(n_ops: usize) {
    let mut rng = RaftRng::seed(7);
    let mut node = RaftNode::new(RaftConfig::new(NodeId(1), vec![NodeId(1)]));
    // Elect.
    for _ in 0..100 {
        node.tick_with(&mut rng);
        if node.role() == raft_core::types::Role::Leader {
            break;
        }
    }
    assert_eq!(node.role(), raft_core::types::Role::Leader);

    let mut latencies: Vec<f64> = Vec::with_capacity(n_ops);
    let payload: Vec<u8> = vec![0u8; 64];
    let start = Instant::now();
    for i in 0..n_ops as u128 {
        let t0 = Instant::now();
        let (envs, status) = node.propose(i, payload.clone());
        debug_assert!(envs.is_empty());
        debug_assert!(matches!(
            status,
            raft_core::message::ProposeStatus::Ok { .. }
        ));
        latencies.push(t0.elapsed().as_nanos() as f64);
    }
    let elapsed = start.elapsed().as_secs_f64();
    assert_eq!(node.commit_index().0, n_ops as u64, "all ops committed");
    report("raft engine propose+commit", &latencies, "ns/op");
    println!("    throughput: {:>12.0} ops/s", n_ops as f64 / elapsed);
}

/// Consistent-hash ring lookup: pure in-memory routing floor.
fn bench_ring_lookup(n: usize, nodes: u64, vnodes: usize) {
    let mut ring = HashRing::new(vnodes);
    (1..=nodes).for_each(|i| ring.add_node(i));
    let keys: Vec<Vec<u8>> = (0..n as u64)
        .take(4096)
        .map(|i| i.to_le_bytes().to_vec())
        .collect();
    let mut latencies: Vec<f64> = Vec::with_capacity(n);
    let mut sink = 0u64;
    let start = Instant::now();
    for i in 0..n {
        let k = &keys[i % keys.len()];
        let t0 = Instant::now();
        sink += ring.lookup(k).unwrap_or(0);
        latencies.push(t0.elapsed().as_nanos() as f64);
    }
    let elapsed = start.elapsed().as_secs_f64();
    assert_ne!(sink, u64::MAX);
    report("ring lookup (160 vnodes)", &latencies, "ns/key");
    println!("    throughput: {:>12.0} ops/s", n as f64 / elapsed);
}

fn main() {
    println!("=== Domain 07 bench harness (seeded, in-memory cores) ===\n");
    bench_broker_append(20_000, 100, 256);
    println!();
    bench_raft_engine_commit(200_000);
    println!();
    bench_ring_lookup(1_000_000, 10, 160);
    println!("\nAll benches completed; percentile sanity assertions passed.");
}

# 🧠 Memory & Knowledge Store: High-Performance Distributed Systems & Cloud Infrastructure

---

## 1. Domain Context & Architectural Decisions
- **Domain Identity**: Distributed Systems / Cloud Infra
- **Primary Goal**: Deliver production-grade, research-backed project specifications with zero hand-wavy tutorial patterns.

---

## 2. Literature Findings (2024–2026)
- **Consensus lineage**: Raft (ATC 2014) is now the substrate everywhere — Kafka's KRaft controller replaced ZooKeeper (production-ready 3.3, 2022; **fully removed in Kafka 4.0, March 2025** — KRaft is the only mode; current line 4.3.x); Redpanda rewrote Kafka in C++ and replaced ISR with Raft; TiKV/CockroachDB scale via Multi-Raft group sharding (tikv/raft-rs is the canonical Rust implementation).
- **Broker architecture shift**: AutoMQ-style S3Stream shared storage makes brokers stateless (WAL on EBS/NVMe + log on S3); WarpStream took the opposite shared-nothing route — Go agents writing the Kafka protocol directly to object storage (Confluent-acquired Sept 2024). The shared-storage vs shared-nothing split defines the 2025-2026 design space, joined by Queues for Kafka share groups (KIP-932: EA in 4.0 → preview in 4.1 → GA in 4.2, Feb 2026) adding per-record ack queue semantics.
- **Sagas -> durable execution**: Temporal and Restate absorb hand-rolled saga orchestration — workflow state is event-sourced so compensations execute even after worker failures; positioned as scaling beyond 2PC. Restate 1.0 GA'd June 2024 (distributed HA clusters followed in 1.2); Temporal raised $146M at a $1.72B valuation (March 2025); agentic-AI workflow orchestration is the dominant 2025-2026 adoption driver.
- **Mesh goes sidecar-less**: Istio ambient (ztunnel per-node L4 + optional waypoint L7, GA in Istio 1.24, Nov 2024) and Cilium eBPF kernel-native mesh cut per-pod proxy overhead dramatically; Kubernetes Gateway API v1.4 (released Oct 2025) adds an experimental Mesh resource unifying ingress + mesh configuration, with Envoy Gateway as the reference Envoy-based implementation.
- **Testing practice**: TigerBeetle's VOPR deterministic simulation testing and continued Jepsen analyses are the correctness bar for consensus engines in 2024-2026 hiring conversations.

## 3. Common Anti-Patterns & Pitfalls to Avoid
1. **Ack-Before-Fsync**: Acknowledging writes on page-cache flush alone — the classic data-loss-on-power-cycle bug; durability requires group-committed fsync.
2. **The "Wrapper Trap"**: Avoid gluing etcd/Kafka client libraries together with no custom replication, storage, or transport engineering underneath.
3. **Unbounded Queues**: Never use unbounded in-memory queues; always implement strict backpressure, capacity limits, and drop/retry policies.
4. **Lock Contention Under High Load**: Avoid coarse-grained mutexes in multi-threaded replication workflows. Prefer lock-free SPSC/MPMC ring buffers or partitioned sharded locks.

---

## 4. Benchmark Targets & Standard Baselines
- **Target Metric 1**: Linearizable read/write latency p99 <= 5ms under healthy 3-node cluster
- **Target Metric 2**: Message broker write throughput >= 1.5M messages/sec on single NVMe node
- **Target Metric 3**: Zero data loss or split-brain states under Jepsen network partition injection
- **Target Metric 4**: Sub-second automatic leader election upon leader node crash
- **Target Metric 5**: Service mesh proxy added p99 latency <= 1ms per hop at 100K RPS

# ⚖️ Architecture Decision Records (ADRs): High-Performance Distributed Systems & Cloud Infrastructure

---

## ADR-001: Core Technology Stack & Language Selection
- **Status:** Accepted
- **Context:** Need maximum execution speed, memory safety, and hardware utilization for Distributed Systems / Cloud Infra.
- **Decision:** Selected `Rust 1.85+ (2024 edition), Tokio, Go 1.24+, gRPC, Protobuf, RocksDB, tikv/raft-rs, hashicorp/memberlist, Linux io_uring, OpenTelemetry, Docker`.
- **Consequences:** Provides native access to hardware primitives, zero garbage collection pauses on hot paths, and robust concurrency safety.

---

## ADR-002: Concurrency & Threading Architecture
- **Status:** Accepted
- **Context:** Must achieve ultra-low tail latency (p99) under heavy concurrent load without sacrificing durability.
- **Decision:** Adopted non-blocking asynchronous event loops with lock-free data structures and cache-line aligned memory padding; WAL appends are group-committed with bounded fsync latency budgets; every queue in the replication path is bounded.
- **Consequences:** Eliminates OS context-switching overhead and CPU false sharing across cores; durability is batched but never skipped.

---

## ADR-003: SOTA Literature Compliance & Algorithmic Design
- **Status:** Accepted
- **Context:** The system must incorporate 2024–2026 cutting-edge research to maintain long-term hiring and commercial relevancy.
- **Decision:** Implemented algorithms directly grounded in:
  - `In Search of an Understandable Consensus Algorithm (Raft)` (Ongaro & Ousterhout, USENIX ATC 2014); modern lineage: Multi-Raft (TiKV/CockroachDB), KRaft, Redpanda, deterministic simulation testing (TigerBeetle VOPR practice)
  - `Kafka: A Distributed Messaging System for Log Processing` (Kreps et al., NetDB 2011); successors: KRaft-only Kafka 4.x (ZooKeeper removed March 2025), Redpanda C++/Raft rewrite, AutoMQ S3Stream stateless brokers, WarpStream (Confluent-acquired Sept 2024), KIP-932 share groups (GA Kafka 4.2, Feb 2026)
  - `Concurrency Control and Recovery in Database Systems` (Bernstein, Hadzilacos & Goodman); successors: durable execution engines Temporal and Restate (Restate 1.0 GA June 2024; agentic-AI orchestration is the 2025-2026 driver)
  - `Dynamo` (DeCandia et al., SOSP 2007) / `SWIM` (Das et al., DSN 2002); modern baselines: hashicorp/memberlist, TiKV Multi-Raft KV
  - `Envoy` (Klein et al., ACM Queue 2017); successors: Istio ambient ztunnel/waypoint (GA in Istio 1.24, Nov 2024), Cilium eBPF mesh, Gateway API v1.4 experimental Mesh resource (released Oct 2025) + Envoy Gateway
- **Consequences:** Ensures state-of-the-art accuracy, memory efficiency, and strong technical differentiation.

---

## ADR-004: Deterministic Simulation & Successor-Tracking Policy
- **Status:** Accepted
- **Context:** Partition bugs do not surface in happy-path tests, and systems SOTA (broker architectures, mesh data planes) shifts on a ~18-month cadence.
- **Decision:** (1) Consensus/coordinator logic ships with seeded deterministic simulation schedules (message drops, partitions, clock skew) as a CI release gate. (2) Every foundational citation carries verified 2024-2026 successor lineage confirmed against primary sources; refresh quarterly (last refreshed 2026-Q3 against Apache Kafka, Istio, Kubernetes Gateway API, Confluent, and Restate primary announcements; next review: 2026-Q4); never cite unverified identifiers.
- **Consequences:** Correctness evidence and freshness come from reproducible gates, not claims; quarterly review cost stays bounded to one pass over the 5 base projects.

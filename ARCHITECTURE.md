# 🏗️ System Architecture: High-Performance Distributed Systems & Cloud Infrastructure

## 1. High-Level Component & Sequence Flows

### 1.1 Raft Log Replication (Linearizable Write Path)

```mermaid
sequenceDiagram
    autonumber
    participant Client as Client Application
    participant Leader as Raft Leader (Node 1)
    participant F1 as Follower (Node 2)
    participant F2 as Follower (Node 3)
    participant Storage as RocksDB WAL Storage

    Client->>Leader: Propose State Mutation Command
    Leader->>Leader: Append Entry to Local WAL (Term=5, Index=1042)
    par Replicate to Quorum
        Leader->>F1: AppendEntriesRPC(Term=5, PrevIndex=1041, Entries=[1042])
        Leader->>F2: AppendEntriesRPC(Term=5, PrevIndex=1041, Entries=[1042])
    end
    F1-->>Leader: AppendEntries Success (MatchIndex=1042)
    F2-->>Leader: AppendEntries Success (MatchIndex=1042)
    Leader->>Leader: Quorum Reached -> Advance CommitIndex to 1042
    Leader->>Storage: Apply Command to State Machine
    Leader-->>Client: Return Mutation Confirmed (Linearizable)
```

### 1.2 SWIM Gossip Failure Detection (Suspicion Mechanism)

```mermaid
sequenceDiagram
    autonumber
    participant A as Member A (Prober)
    participant B as Member B (Suspect)
    participant C as Member C (Indirect Probe Relay)
    participant Cluster as Gossip Cluster (UDP Multicast)

    A->>B: Direct Ping (probe period T)
    Note over A,B: No ACK within protocol timeout
    A->>C: Indirect Ping -> B (via k relay nodes)
    A->>B: Indirect Ping -> B (via k relay nodes)
    Note over A,B: Still no ACK -> suspicion reached
    A->>Cluster: Piggyback SUSPECT(B) on gossip message
    Cluster-->>B: B receives SUSPECT(B) about itself
    B->>Cluster: ALIVE(B) rebuttal with incarnation+1 (if actually alive)
    Note over Cluster: If no rebuttal before suspicion timeout
    A->>Cluster: Piggyback CONFIRM(B-dead) on gossip message
    Cluster->>Cluster: Membership delta propagates infection-style in O(log N) rounds
```

## 2. Low-Level Memory & Data Structures

```rust
// Raft Log Entry and State Machine Memory Layout in Rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry<T> {
    pub term: u64,
    pub index: u64,
    client_request_id: u128,
    pub payload: T,
}

#[derive(Debug)]
pub enum RaftRole {
    Follower { current_leader: Option<u64>, last_heartbeat: Instant },
    Candidate { votes_received: usize },
    Leader { next_index: HashMap<u64, u64>, match_index: HashMap<u64, u64> },
}
```

## 3. Core Architectural Subsystems
### 1. Distributed Raft Consensus Engine with Linearizable Read Leases in Rust
- **Responsibility**: Implements leader election, log replication, commit-index advancement, and lease-based local reads with clock-skew budgets; exposes a typed state-machine apply hook.
- **Concurrency & Memory**: Single-shard async event loop per Raft group; lock-free log reading; group-committed WAL fsync; Multi-Raft sharding readiness.
- **Interface Contract**: Propose/Read APIs with zero-copy payload passing and explicit durability acknowledgments.
- **2026 Upgrade Path**: Multi-Raft group sharding (tikv/raft-rs pattern) and deterministic simulation testing (TigerBeetle VOPR methodology) as a CI release gate.

### 2. Zero-Copy Append-Only Segmented Commit Log Broker (Kafka-like)
- **Responsibility**: Produces and consumes partitioned append-only logs with zero-copy `sendfile`/`io_uring` transfers, segment rolling, retention policies, and consumer-offset management.
- **Concurrency & Memory**: Per-partition append queues with bounded inflight requests; page-cache-friendly sequential reads; spill-free ring buffers on the produce path.
- **Interface Contract**: Kafka-compatible produce/fetch protocol semantics (acks=all default).
- **2026 Upgrade Path**: KRaft-style internal metadata quorum (KRaft-only since Kafka 4.0, March 2025); KIP-932-style share groups for per-record ack queue semantics (GA Kafka 4.2, Feb 2026); AutoMQ/WarpStream-style offload of segments to object storage with stateless broker failover.

### 3. Distributed Two-Phase Commit (2PC) & Saga Transaction Coordinator
- **Responsibility**: Coordinates distributed transactions — prepare/commit 2PC flow with participant leases, plus saga orchestration with persisted compensation logs and deterministic replay.
- **Concurrency & Memory**: Bounded per-transaction state machines persisted in RocksDB; idempotent compensations; no in-flight transaction state kept only in memory.
- **Interface Contract**: Begin/Prepare/Commit/Abort + saga step/compensation API with exactly-once semantics at the coordinator.
- **2026 Upgrade Path**: Durable-execution semantics (Temporal/Restate model) — event-sourced workflow state so compensations execute even after coordinator restarts.

### 4. Decentralized Consistent Hashing & SWIM Gossip Membership Cluster
- **Responsibility**: Maintains cluster membership via SWIM gossip with suspicion mechanism and indirect pings; routes requests via consistent hashing with virtual nodes and bounded redistribution.
- **Concurrency & Memory**: Fixed-size gossip UDP payloads piggybacking membership deltas; sharded ring state with lock-free reads; suspicion timers absorb correlated transient failures.
- **Interface Contract**: Membership change events + ring lookup API returning owning nodes for a key.
- **2026 Upgrade Path**: hashicorp/memberlist protocol parity and TiKV-style region scheduling on top of the membership layer.

### 5. Asynchronous io_uring Layer 7 Service Mesh Proxy & Load Balancer
- **Responsibility**: Terminates L7 traffic (HTTP/2, gRPC) with io_uring-driven I/O, performs load balancing, retries with budgets, circuit breaking, outlier detection, and mTLS passthrough/upgrades.
- **Concurrency & Memory**: io_uring SQ/CQ rings with pre-registered buffers; zero-copy header parsing; per-endpoint connection pools with bounded concurrency.
- **Interface Contract**: Listener -> filter-chain -> upstream routing pipeline with OpenTelemetry context propagation.
- **2026 Upgrade Path**: Sidecar-less ambient modes (ztunnel per-node L4 + waypoint L7) and Gateway API conformance; eBPF-accelerated L4 fast path.

---

## 4. Data Flow & Execution Pipeline
1. **Ingress Stage**: Client commands enter via zero-copy network buffers; admission control bounds inflight proposals.
2. **Processing Stage**: Leader replicates to quorum via async AppendEntries fan-out; group-committed fsync batches durability.
3. **Validation & State Update**: Commit-index advancement applies entries to the state machine deterministically; saga/2PC coordinators persist transitions before ack.
4. **Egress Stage**: Responses return with per-stage latency telemetry (quorum RTT, fsync wait, apply time) attached for tail-latency attribution.

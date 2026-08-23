# 📖 Project Bible: High-Performance Distributed Systems & Cloud Infrastructure

**Domain:** Distributed Systems / Cloud Infra  
**Target Seniority:** Staff / Principal Engineer  
**Coverage Window:** 2024–2026+ Modern Systems & SOTA Standards  

---

## 1. First-Principles Axioms & Theoretical Foundations
### Axiom 1: CAP Theorem, PACELC & Linearizability
In the presence of network partitions, a distributed system must choose between Availability and Consistency. The PACELC extension adds that even in the absence of partitions (Else), there is a tradeoff between Latency and Consistency: synchronous quorum writes pay an RTT; local fast acks sacrifice recency. Raft resolves this by guaranteeing linearizable state machine replication while allowing lease-based reads to skip quorum RTTs under bounded clock-skew assumptions.

### Axiom 2: Sequential Log Invariant
Disk write throughput on NVMe/SSDs is maximized when appending sequential logs; random seek overhead is eliminated.

### Axiom 3: Zero-Copy Kernel Networking
Bypassing user-space memory copies via `sendfile`, `splice`, or `io_uring` reduces CPU cycles per byte transferred to near zero.

### Axiom 4: Deterministic Simulation Testing
A replicated state machine driven by a seeded, deterministic schedule of messages, disk faults, and clock skew exposes partition/leader-change bugs that random soak testing misses — the TigerBeetle VOPR / Jepsen methodology is a release gate, not an afterthought.

### Axiom 5: Durability Can Be Offloaded, Not Skipped
The 2024-2026 shared-storage trend (AutoMQ S3Stream, cloud-native Kafka variants) makes brokers stateless by offloading the log to object storage behind a WAL — durability guarantees move to the storage layer; they are never removed.

---

## 2. Hardware & Systems Constraints Matrix
- **Memory & Cache Hierarchy**: L1/L2 cache line alignment (64-byte padding), non-blocking memory reclamation, and NUMA-aware node allocation; Raft log caches and memtables must be shard-local.
- **Concurrency Model**: Asynchronous non-blocking event loops (Tokio/Go netpoller), atomic operations with acquire-release memory orderings, and zero locks on the replication hot path; group commit batches fsync calls.
- **I/O & Networking Boundaries**: Kernel-bypass or async I/O multiplexing (`io_uring`, `DPDK`, `XDP`) avoiding unnecessary kernel context switches; WAL appends are group-committed with bounded fsync latency budgets.

---

## 3. Mathematical Formulations & Algorithms

### Mathematical & Algorithmic Formulations

#### 1. Raft Election & State Machine Invariants
- **Election Safety**: At most one leader can be elected in a given term $\tau$:
$$\forall l_1, l_2 \in \text{Leaders}(\tau) \implies l_1 = l_2$$
- **Leader Append-Only**: A leader never overwrites or truncates its own log entries; it only appends new entries.
- **Log Matching Invariant**: If two logs contain an entry with the same index $i$ and term $\tau$, then the logs are identical in all entries from $1$ up to $i$:
$$\text{Log}_1[i].\text{term} == \text{Log}_2[i].\text{term} \implies \text{Log}_1[1..i] == \text{Log}_2[1..i]$$
- **Leader Completeness**: If an entry is committed in term $\tau$, it is present in the logs of every leader for all later terms — quorum intersection makes silent rollback of committed entries impossible:
$$\text{committed}(\tau, i) \implies \forall \tau' > \tau: \text{Log}_{\text{leader}(\tau')}[i] = \text{Log}(\tau, i)$$

#### 2. Linearizable Read Leases
A leader serves reads locally without round-trip network consensus if its clock satisfies:
$$t_{\text{now}} < t_{\text{heartbeat\_ack}} + \Delta_{\text{lease}} - \epsilon_{\text{clock\_skew}}$$

#### 3. Quorum Intersection & Consistent Hashing
Any two Raft majorities intersect, guaranteeing committed-entry visibility:
$$|Q_1 \cap Q_2| \geq 1, \quad |Q_i| \geq \left\lfloor \frac{n}{2} \right\rfloor + 1$$
Consistent hashing with $V$ virtual nodes per host bounds ring redistribution on membership change to the optimal $\approx \frac{1}{n}$ of keys — each of the $n$ hosts owns $\frac{V}{V \cdot n}$ of the ring, and larger $V$ tightens the variance around $\frac{1}{n}$ (versus nearly all keys remapping under naive modulo hashing).

## 4. Concrete Memory & Data Structures Layout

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

## 5. Domain Glossary & Formal Axioms

- **Hot Path**: The replication/append execution loop where $>90\%$ of latency accumulates; zero dynamic allocations permitted.
- **Tail Latency (p99/p99.9)**: The latency experienced by the slowest 1% or 0.1% of requests, governed by fsync jitter, leader election, lock contention, and garbage collection.
- **Throughput Goodput**: Net useful payload processed per unit time after subtracting protocol headers, padding, and retransmissions.
- **KRaft**: Apache Kafka's Raft-based metadata quorum that replaced ZooKeeper.
- **Multi-Raft**: Sharding the keyspace into many independent Raft groups, each with its own leader — the TiKV/CockroachDB scalability pattern.
- **SWIM**: Scalable Weakly-consistent Infection-style Process Group Membership — gossip-based failure detection with suspicion mechanism.
- **Durable Execution**: Workflow engine guarantee (Temporal/Restate) that execution state and compensations survive process and worker failures.
- **Ambient Mesh**: Sidecar-less service mesh data plane (ztunnel per-node L4 + waypoint L7) with materially lower per-pod resource overhead.
- **Share Groups (KIP-932)**: Queues for Kafka — per-record acknowledgement and cooperative queue semantics on top of Kafka partitions (GA in Kafka 4.2, Feb 2026), built on the KIP-848 consumer group protocol that became default in Kafka 4.0.

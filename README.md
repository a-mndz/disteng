# disteng

**Deterministic distributed-systems engines in Rust. Correctness by simulation, not by hope.**

Raft consensus, a Kafka-like log broker, a 2PC/Saga coordinator, and SWIM
membership — each built as a pure, std-only deterministic core and proven by
seeded simulation (a mini TigerBeetle-VOPR): election safety across 200 seeds,
log matching, leader completeness, partition healing, chaos with message drops,
and same-seed/same-trace reproducibility. Hot paths are allocation-gated in CI:
CRC streaming, ring lookups, and replication slicing must be **zero-allocation**.

## The engines (`impl/`)

| Crate | What it implements | Tests |
|---|---|---|
| [`raft-core`](impl/raft-core) | Leader election, log replication with conflict backtracking, the figure-8 current-term commit rule, lease-based linearizable reads with ReadIndex fallback, client dedup — plus the deterministic cluster harness (drops, partitions, crashes, RNG-scheduled delivery) | 25 |
| [`log-broker`](impl/log-broker) | Segmented append-only commit log: CRC-32-framed record batches, corruption quarantine + torn-tail recovery, sparse index, size/time retention, group-commit batching, bounded capacity (`LogFull`), consumer offset coordinator with snapshots | 21 |
| [`txn-coordinator`](impl/txn-coordinator) | Two-Phase Commit with participant leases and a Saga engine with reverse-order compensation; every decision persists to a CRC-framed WAL **before** effects are emitted; crash recovery replays and resumes mid-flight work; poison compensations dead-letter (and the DLQ survives restarts) | 18 |
| [`swim-membership`](impl/swim-membership) | SWIM gossip failure detection (direct → k-relay indirect probes → suspicion → confirm), incarnation-guarded refutation, no-resurrection tombstones, plus a consistent-hash ring (160 vnodes, ≈1/n redistribution) with an event-driven router | 14 |
| [`bench-harness`](impl/bench-harness) | Micro-benchmark binary (p50/p99/p99.9 + throughput) and the thread-local counting-allocator gate that enforces zero-alloc hot paths | 4 |

**82 tests · `clippy --all-targets -- -D warnings` clean · `cargo fmt --check` clean.**

## Measured (release, in-memory cores, seeded payloads)

| Benchmark | Throughput | Tail latency |
|---|---|---|
| Broker append (group commit, 100×256B batches) | **809k msg/s · 197 MB/s** | p99 233 µs/batch · p99.9 2.9 ms |
| Raft engine propose→commit (1-node floor) | **3.6M ops/s** | p99 600 ns/op |
| Ring lookup (10 nodes × 160 vnodes) | **10.6M ops/s** | p99 100 ns/key |

Absolute numbers vary by machine; run `cargo run --release -p bench-harness` yourself.

## Quickstart

```bash
cargo test --workspace                                      # 82 tests incl. simulation gates
cargo clippy --workspace --all-targets -- -D warnings       # lint gate (CI-enforced)
cargo fmt --all -- --check                                  # formatting gate
cargo run --release -p bench-harness                        # benchmarks + percentile sanity
docker build -t disteng impl                                # reproducible gate chain
```

CI runs the identical chain on every push (`.github/workflows/07-distributed-systems-ci.yml`).

## Design rules (enforced, not aspirational)

- **No wall clocks in correctness paths.** Time is logical ticks; retention and
  timeouts take a caller-supplied tick/`now_ms`. Monotonic clocks only.
- **Durability before acknowledge.** Coordinator state persists to the WAL
  before any effect escapes; broker flush is explicit group commit.
- **Bounded everywhere.** Unbounded queues are forbidden — capacity violations
  surface as `LogFull`-style errors, never silent growth.
- **Deterministic cores, pluggable transport.** No IO, threads, or async in the
  cores; Tokio/gRPC/io_uring layers attach above them (Phase 3: the L7 proxy).

## Engineering spec suite (local)

Development is driven by a full engineering documentation suite — PROJECT_BIBLE
(axioms + math), PRD (SLOs, edge cases), ARCHITECTURE (Mermaid sequence flows),
RULES (the gates above), MEMORY (verified 2024–2026 literature: KRaft-only
Kafka 4.x, AutoMQ/WarpStream, Temporal/Restate, Istio ambient, Gateway API
v1.4), TASKS (roadmap + live checklist), DECISIONS (ADRs), and a 75-project
catalog. These are working documents kept local and out of the public repo;
the enforced subset of their rules is captured in the sections above.

## Roadmap

- **Phase 3**: io_uring L7 service-mesh proxy & load balancer (the fifth
  engine), continuous fuzzing of every protocol parser, 48h soak, SOTA
  benchmark-target validation, release tag.

Phases 1–2 are complete and green.

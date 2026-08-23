# 📏 Engineering & Implementation Rules: High-Performance Distributed Systems & Cloud Infrastructure

---

## 1. Durability & Correctness Invariants
- **Durability Before Acknowledge**: An append is acknowledged only after a group-committed fsync (or quorum + WAL persistence) — never on page-cache write alone.
- **Deterministic Simulation in CI**: Consensus, membership, and coordinator logic must run under seeded schedules of message drops, partitions, and clock skew (Jepsen/TigerBeetle VOPR methodology) as a release gate.
- **Explicit Unclean-Election Policy**: Leader failover policy must be declared (durability-default vs availability); silent unclean election is forbidden.
- **Bounded Inflight Everywhere**: Produce paths, replication pipelines, and proxy upstreams use bounded inflight windows with explicit backpressure — unbounded queues are forbidden.
- **Monotonic Clocks Gate Correctness**: Lease expiry, election timeouts, and retry deadlines use monotonic clocks only; wall-clock (NTP-stepped) time never decides a correctness-relevant transition.

---

## 2. Memory Safety & Performance Invariants
- **Hot-Path Zero-Allocation Rule**: No dynamic memory allocations (`malloc`, `new`, `Box`, `Vec::push` with reallocation) on the replication/append hot path.
- **Cache-Line Padding**: All concurrent atomic variables shared across threads must be explicitly aligned to 64-byte boundaries to eliminate false sharing.
- **Explicit Memory Orderings**: Never use `SeqCst` blindly. Use `Acquire`/`Release` or `Relaxed` where mathematically sound.

---

## 3. Code Quality & Formatting Standards
- **Compiler Warnings**: Rust must compile with `#![deny(warnings, unsafe_code)]`; C++ with `-Wall -Wextra -Werror` — exceptions only for verified `unsafe` blocks with safety proofs, documented in-line.
- **Linting & Formatting**: `cargo clippy -- -D warnings`, `go vet`, `clang-tidy`; all gates enforced in CI.

---

## 4. Testing & Verification Gates
- **Test Coverage**: Minimum $>90\%$ unit test line coverage.
- **Jepsen Partition Matrix**: Every release candidate runs the network-partition injection suite (partitions, clock skew, leader kills) with zero data loss / zero split-brain tolerated.
- **Benchmark CI**: Automated microbenchmarks with regression thresholds ($<3\%$ performance drop tolerated); p99 latency regressions are hard gates.
- **Fuzz Testing**: Continuous fuzz testing with `cargo-fuzz` or `libFuzzer` for all protocol parsers (RPC frames, gossip packets, HTTP/2).

# impl/ — Phase 1 Implementation (Domain 07)

Rust workspace implementing the deterministic cores specified in the domain suite.
Maps to `TASKS.md` Phase 1:

| Crate | TASKS.md | Spec |
|---|---|---|
| `raft-core` | Tasks 1.2–1.3 | Raft engine: election, log replication, commit advancement, lease reads + invariant tests via deterministic simulation (mini-VOPR) |
| `log-broker` | Task 1.4 | Segmented append-only commit log: CRC-framed record batches, sparse index, retention, consumer offsets |

Both crates are **std-only by design** — pure deterministic logic with logical ticks and
injectable message scheduling (PROJECT_BIBLE Axiom 4). Network transport (Tokio/gRPC),
WAL fsync, and io_uring layers attach above these cores in Phase 2.

## Build & gates

```bash
cargo test --workspace            # unit + deterministic simulation tests
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
```

`Dockerfile` reproduces the identical gate chain (RULES.md §3–4).

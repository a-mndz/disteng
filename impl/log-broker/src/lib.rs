//! log-broker — segmented append-only commit log broker core.
//!
//! CRC-framed record batches, sparse-indexed segments, size/retention rolling,
//! bounded capacity, group-commit batching, and a consumer offset coordinator.
//! Everything is std-only; retention decisions take a logical `now_ms` so
//! tests are deterministic (RULES.md — no wall clock in correctness paths).

pub mod crc32;
pub mod log;
pub mod offsets;
pub mod record;
pub mod rng;
pub mod segment;

pub use log::{CommitLog, LogConfig, LogError};
pub use offsets::{OffsetCoordinator, OffsetError};
pub use record::{RecordBatch, RecordError};
pub use rng::Rng;
pub use segment::Segment;

//! txn-coordinator — 2PC + Saga coordinator core (TASKS.md Task 2.1).
//!
//! All state transitions are persisted to a CRC-framed WAL before effects are
//! emitted; crash recovery replays the log and continues in-flight work.
//! Timeouts and retries fire from a logical tick — no wall clocks, no threads,
//! no blocking (RULES.md §1).

pub mod crc32;
pub mod effect;
pub mod participant;
pub mod replay;
pub mod saga;
pub mod twopc;
pub mod wal;

pub use effect::{Effect, TxnError};
pub use participant::{MockParticipant, ScriptedOutcome};
pub use replay::{coordinator_from, recover, saga_from};
pub use saga::{SagaCoordinator, SagaState, SagaStep, StepResult};
pub use twopc::{Coordinator, CoordinatorConfig, ParticipantMsg, Phase, TxnState};
pub use wal::{FileLog, InMemoryLog, TxnLog, WalError, WalRecord};

#[cfg(test)]
mod crc32_tests {
    // crc32 module is shared-shape with log-broker; re-verify vectors here.
    use crate::crc32::crc32;

    #[test]
    fn known_vectors() {
        assert_eq!(crc32(b""), 0);
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }
}

//! Crash recovery: replay a TxnLog and rebuild coordinator state so decisions
//! and compensations continue exactly where they left off.

use std::collections::HashMap;

use crate::saga::{fold_saga, SagaCoordinator, SagaState};
use crate::twopc::{fold_twopc, Coordinator, CoordinatorConfig, TxnState};
use crate::wal::TxnLog;

pub struct Recovered {
    pub twopc_states: HashMap<u128, TxnState>,
    pub saga_states: HashMap<u128, SagaState>,
}

/// Replay the log once; both coordinators can then be rebuilt from the result.
/// The FileLog replay also quarantines any torn/corrupt tail.
pub fn recover(log: &mut dyn TxnLog) -> Result<Recovered, crate::wal::WalError> {
    let records = log.replay()?;
    Ok(Recovered {
        twopc_states: fold_twopc(&records),
        saga_states: fold_saga(&records),
    })
}

/// Rebuild a 2PC coordinator that continues on the same log.
pub fn coordinator_from(
    cfg: CoordinatorConfig,
    log: Box<dyn TxnLog>,
    recovered: &Recovered,
) -> Coordinator {
    Coordinator::recovered(cfg, log, recovered.twopc_states.clone())
}

/// Rebuild a saga coordinator that continues on the same log.
pub fn saga_from(
    max_retries: u32,
    retry_ticks: u64,
    log: Box<dyn TxnLog>,
    recovered: &Recovered,
) -> SagaCoordinator {
    SagaCoordinator::recovered(max_retries, retry_ticks, log, recovered.saga_states.clone())
}

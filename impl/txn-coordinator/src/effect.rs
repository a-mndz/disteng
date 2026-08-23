//! Outbound effects: the coordinator's only way of touching the world. Every
//! API returns `Vec<Effect>` immediately (non-blocking); timeouts and retries
//! fire deterministically from `tick(now_tick)`.

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    Prepare {
        txn: u128,
        to: String,
    },
    Commit {
        txn: u128,
        to: String,
    },
    Abort {
        txn: u128,
        to: String,
    },
    TxnComplete {
        txn: u128,
    },
    DeadLetter {
        txn: u128,
        what: String,
        reason: String,
    },
    /// Saga forward step: run `action` (index `step`).
    SagaRun {
        txn: u128,
        step: usize,
        action: String,
    },
    /// Saga compensation for a completed step.
    SagaCompensate {
        txn: u128,
        step: usize,
        compensation: String,
    },
    SagaComplete {
        txn: u128,
    },
}

impl fmt::Display for Effect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Effect::Prepare { txn, to } => write!(f, "Prepare(txn={txn}, to={to})"),
            Effect::Commit { txn, to } => write!(f, "Commit(txn={txn}, to={to})"),
            Effect::Abort { txn, to } => write!(f, "Abort(txn={txn}, to={to})"),
            Effect::TxnComplete { txn } => write!(f, "TxnComplete(txn={txn})"),
            Effect::DeadLetter { txn, what, reason } => {
                write!(f, "DeadLetter(txn={txn}, {what}: {reason})")
            }
            Effect::SagaRun { txn, step, action } => {
                write!(f, "SagaRun(txn={txn}, step={step}, {action})")
            }
            Effect::SagaCompensate {
                txn,
                step,
                compensation,
            } => {
                write!(f, "SagaCompensate(txn={txn}, step={step}, {compensation})")
            }
            Effect::SagaComplete { txn } => write!(f, "SagaComplete(txn={txn})"),
        }
    }
}

#[derive(Debug)]
pub enum TxnError {
    UnknownTxn(u128),
    AlreadyClosed(u128),
    Wal(crate::wal::WalError),
}

impl fmt::Display for TxnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TxnError::UnknownTxn(id) => write!(f, "unknown txn {id}"),
            TxnError::AlreadyClosed(id) => write!(f, "txn {id} already closed"),
            TxnError::Wal(e) => write!(f, "wal: {e}"),
        }
    }
}

impl std::error::Error for TxnError {}

impl From<crate::wal::WalError> for TxnError {
    fn from(e: crate::wal::WalError) -> Self {
        TxnError::Wal(e)
    }
}

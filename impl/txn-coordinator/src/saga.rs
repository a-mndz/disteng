//! Saga orchestration: forward steps with reverse-order compensation, durable
//! step/compensation records, bounded retries, and a dead-letter queue that
//! survives coordinator restarts (rebuilt deterministically from the log).

use std::collections::HashMap;

use crate::effect::{Effect, TxnError};
use crate::wal::{TxnLog, WalRecord};

#[derive(Debug, Clone)]
pub struct SagaStep {
    pub action: String,
    pub compensate: String,
}

#[derive(Debug, Clone)]
pub struct SagaState {
    pub id: u128,
    pub steps: Vec<SagaStep>,
    /// Forward steps completed, in execution order.
    pub completed: Vec<usize>,
    /// Next forward step to run (== completed.len() while progressing).
    pub next_step: usize,
    pub failed_step: Option<usize>,
    pub compensating: bool,
    /// Current compensation target (walks `completed` in reverse).
    pub comp_cursor: Option<usize>,
    pub comp_retries: HashMap<usize, u32>,
    pub closed: bool,
    pub closed_with_error: bool,
    pub dead_letters: Vec<(usize, String)>,
    pub last_attempt_tick: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepResult {
    Done,
    Failed(String),
}

pub struct SagaCoordinator {
    max_retries: u32,
    retry_ticks: u64,
    log: Box<dyn TxnLog>,
    sagas: HashMap<u128, SagaState>,
}

impl SagaCoordinator {
    pub fn new(max_retries: u32, retry_ticks: u64, log: Box<dyn TxnLog>) -> Self {
        SagaCoordinator {
            max_retries,
            retry_ticks,
            log,
            sagas: HashMap::new(),
        }
    }

    pub fn recovered(
        max_retries: u32,
        retry_ticks: u64,
        log: Box<dyn TxnLog>,
        sagas: HashMap<u128, SagaState>,
    ) -> Self {
        SagaCoordinator {
            max_retries,
            retry_ticks,
            log,
            sagas,
        }
    }

    pub fn saga(&self, id: u128) -> Option<&SagaState> {
        self.sagas.get(&id)
    }

    pub fn start(
        &mut self,
        txn: u128,
        steps: Vec<SagaStep>,
        now_tick: u64,
    ) -> Result<Vec<Effect>, TxnError> {
        if self.sagas.contains_key(&txn) {
            return Err(TxnError::AlreadyClosed(txn));
        }
        self.log.append(&WalRecord::SagaStarted {
            id: txn,
            steps: steps
                .iter()
                .map(|s| (s.action.clone(), s.compensate.clone()))
                .collect(),
        })?;
        if steps.is_empty() {
            self.log.append(&WalRecord::TxnClosed {
                id: txn,
                error: false,
            })?;
            self.sagas.insert(
                txn,
                SagaState {
                    id: txn,
                    steps,
                    completed: vec![],
                    next_step: 0,
                    failed_step: None,
                    compensating: false,
                    comp_cursor: None,
                    comp_retries: HashMap::new(),
                    closed: true,
                    closed_with_error: false,
                    dead_letters: vec![],
                    last_attempt_tick: now_tick,
                },
            );
            return Ok(vec![Effect::SagaComplete { txn }]);
        }
        self.log
            .append(&WalRecord::SagaStepStarted { id: txn, step: 0 })?;
        let first = &steps[0];
        let effects = vec![Effect::SagaRun {
            txn,
            step: 0,
            action: first.action.clone(),
        }];
        self.sagas.insert(
            txn,
            SagaState {
                id: txn,
                steps,
                completed: vec![],
                next_step: 1,
                failed_step: None,
                compensating: false,
                comp_cursor: None,
                comp_retries: HashMap::new(),
                closed: false,
                closed_with_error: false,
                dead_letters: vec![],
                last_attempt_tick: now_tick,
            },
        );
        Ok(effects)
    }

    pub fn on_step_result(
        &mut self,
        txn: u128,
        step: usize,
        result: StepResult,
        now_tick: u64,
    ) -> Result<Vec<Effect>, TxnError> {
        let st = self.sagas.get_mut(&txn).ok_or(TxnError::UnknownTxn(txn))?;
        if st.closed || st.compensating {
            return Ok(vec![]); // absorb stragglers
        }
        match result {
            StepResult::Done => {
                self.log
                    .append(&WalRecord::SagaStepDone { id: txn, step })?;
                st.completed.push(step);
                st.last_attempt_tick = now_tick;
                if st.next_step < st.steps.len() {
                    let next = st.next_step;
                    self.log.append(&WalRecord::SagaStepStarted {
                        id: txn,
                        step: next,
                    })?;
                    let action = st.steps[next].action.clone();
                    st.next_step += 1;
                    Ok(vec![Effect::SagaRun {
                        txn,
                        step: next,
                        action,
                    }])
                } else {
                    // All forward steps done: saga succeeded.
                    self.log.append(&WalRecord::TxnClosed {
                        id: txn,
                        error: false,
                    })?;
                    st.closed = true;
                    Ok(vec![Effect::SagaComplete { txn }])
                }
            }
            StepResult::Failed(reason) => {
                self.log.append(&WalRecord::SagaStepFailed {
                    id: txn,
                    step,
                    reason: reason.clone(),
                })?;
                st.failed_step = Some(step);
                st.compensating = true;
                st.last_attempt_tick = now_tick;
                // Begin compensating the most recent completed step.
                if let Some(&last) = st.completed.last() {
                    self.log.append(&WalRecord::SagaCompensationStarted {
                        id: txn,
                        step: last,
                    })?;
                    st.comp_cursor = Some(last);
                    let comp = st.steps[last].compensate.clone();
                    Ok(vec![Effect::SagaCompensate {
                        txn,
                        step: last,
                        compensation: comp,
                    }])
                } else {
                    // Nothing to compensate: close with error.
                    self.log.append(&WalRecord::TxnClosed {
                        id: txn,
                        error: true,
                    })?;
                    st.closed = true;
                    st.closed_with_error = true;
                    Ok(vec![Effect::SagaComplete { txn }])
                }
            }
        }
    }

    pub fn on_compensation_result(
        &mut self,
        txn: u128,
        step: usize,
        result: StepResult,
        now_tick: u64,
    ) -> Result<Vec<Effect>, TxnError> {
        let st = self.sagas.get_mut(&txn).ok_or(TxnError::UnknownTxn(txn))?;
        if st.closed || st.comp_cursor != Some(step) {
            return Ok(vec![]); // duplicate ack: absorb (exactly-once visible)
        }
        match result {
            StepResult::Done => {
                self.log
                    .append(&WalRecord::SagaCompensationDone { id: txn, step })?;
                st.last_attempt_tick = now_tick;
                // Walk to the next lower completed step.
                let remaining: Vec<usize> = st
                    .completed
                    .iter()
                    .copied()
                    .filter(|&i| i != step)
                    .collect();
                if let Some(&next) = remaining.iter().filter(|&&i| i < step).max() {
                    self.log.append(&WalRecord::SagaCompensationStarted {
                        id: txn,
                        step: next,
                    })?;
                    st.comp_cursor = Some(next);
                    let comp = st.steps[next].compensate.clone();
                    Ok(vec![Effect::SagaCompensate {
                        txn,
                        step: next,
                        compensation: comp,
                    }])
                } else {
                    // Compensation chain finished. The saga closes with error
                    // whenever the forward run failed or a compensation was
                    // lost to the DLQ.
                    let err = st.failed_step.is_some() || !st.dead_letters.is_empty();
                    self.log.append(&WalRecord::TxnClosed {
                        id: txn,
                        error: err,
                    })?;
                    st.closed = true;
                    st.closed_with_error = err;
                    st.comp_cursor = None;
                    Ok(vec![Effect::SagaComplete { txn }])
                }
            }
            StepResult::Failed(reason) => {
                self.log.append(&WalRecord::SagaCompensationFailed {
                    id: txn,
                    step,
                    reason: reason.clone(),
                })?;
                st.last_attempt_tick = now_tick;
                let retries = st.comp_retries.entry(step).or_insert(0);
                *retries += 1;
                if *retries >= self.max_retries {
                    self.log.append(&WalRecord::SagaDlq {
                        id: txn,
                        step,
                        reason: reason.clone(),
                    })?;
                    st.dead_letters.push((step, reason));
                    // Skip this poisoned compensation; move to the next lower.
                    let remaining: Vec<usize> = st
                        .completed
                        .iter()
                        .copied()
                        .filter(|&i| i != step && i < step)
                        .collect();
                    if let Some(&next) = remaining.last() {
                        self.log.append(&WalRecord::SagaCompensationStarted {
                            id: txn,
                            step: next,
                        })?;
                        st.comp_cursor = Some(next);
                        let comp = st.steps[next].compensate.clone();
                        Ok(vec![Effect::SagaCompensate {
                            txn,
                            step: next,
                            compensation: comp,
                        }])
                    } else {
                        self.log.append(&WalRecord::TxnClosed {
                            id: txn,
                            error: true,
                        })?;
                        st.closed = true;
                        st.closed_with_error = true;
                        st.comp_cursor = None;
                        Ok(vec![Effect::SagaComplete { txn }])
                    }
                } else {
                    Ok(vec![]) // tick() drives the retry
                }
            }
        }
    }

    /// Retry driver: re-emit the outstanding compensation when its retry
    /// interval elapses (deterministic from the logical clock).
    pub fn tick(&mut self, now_tick: u64) -> Vec<Effect> {
        let mut effects = Vec::new();
        let ids: Vec<u128> = self.sagas.keys().copied().collect();
        for id in ids {
            let st = match self.sagas.get_mut(&id) {
                Some(s) => s,
                None => continue,
            };
            if st.closed || !st.compensating {
                continue;
            }
            if let Some(step) = st.comp_cursor {
                if now_tick.saturating_sub(st.last_attempt_tick) >= self.retry_ticks {
                    st.last_attempt_tick = now_tick;
                    let comp = st.steps[step].compensate.clone();
                    effects.push(Effect::SagaCompensate {
                        txn: id,
                        step,
                        compensation: comp,
                    });
                }
            }
        }
        effects
    }

    /// Dead-letter queue across all sagas (survives restart via replay).
    pub fn dead_letters(&self) -> Vec<(u128, usize, &str)> {
        self.sagas
            .values()
            .flat_map(|s| {
                s.dead_letters
                    .iter()
                    .map(move |(step, reason)| (s.id, *step, reason.as_str()))
            })
            .collect()
    }
}

/// Fold saga records into states (crash recovery).
pub fn fold_saga(records: &[WalRecord]) -> HashMap<u128, SagaState> {
    let mut sagas: HashMap<u128, SagaState> = HashMap::new();
    for rec in records {
        match rec {
            WalRecord::SagaStarted { id, steps } => {
                sagas.insert(
                    *id,
                    SagaState {
                        id: *id,
                        steps: steps
                            .iter()
                            .map(|(a, c)| SagaStep {
                                action: a.clone(),
                                compensate: c.clone(),
                            })
                            .collect(),
                        completed: vec![],
                        next_step: 0,
                        failed_step: None,
                        compensating: false,
                        comp_cursor: None,
                        comp_retries: HashMap::new(),
                        closed: false,
                        closed_with_error: false,
                        dead_letters: vec![],
                        last_attempt_tick: 0,
                    },
                );
            }
            WalRecord::SagaStepStarted { id, step } => {
                if let Some(st) = sagas.get_mut(id) {
                    st.next_step = (*step + 1).max(st.next_step);
                }
            }
            WalRecord::SagaStepDone { id, step } => {
                if let Some(st) = sagas.get_mut(id) {
                    if !st.completed.contains(step) {
                        st.completed.push(*step);
                    }
                }
            }
            WalRecord::SagaStepFailed { id, step, .. } => {
                if let Some(st) = sagas.get_mut(id) {
                    st.failed_step = Some(*step);
                    st.compensating = true;
                    st.comp_cursor = st.completed.last().copied();
                }
            }
            WalRecord::SagaCompensationStarted { id, step } => {
                if let Some(st) = sagas.get_mut(id) {
                    st.compensating = true;
                    st.comp_cursor = Some(*step);
                }
            }
            WalRecord::SagaCompensationDone { id, step } => {
                if let Some(st) = sagas.get_mut(id) {
                    st.comp_cursor = st
                        .completed
                        .iter()
                        .copied()
                        .filter(|&i| i < *step && i != *step)
                        .max();
                    if st.comp_cursor.is_none() {
                        // chain finished; TxnClosed record finalizes
                    }
                }
            }
            WalRecord::SagaCompensationFailed { id, step, .. } => {
                if let Some(st) = sagas.get_mut(id) {
                    let retries = st.comp_retries.entry(*step).or_insert(0);
                    *retries += 1;
                }
            }
            WalRecord::SagaDlq { id, step, reason } => {
                if let Some(st) = sagas.get_mut(id) {
                    st.dead_letters.push((*step, reason.clone()));
                }
            }
            WalRecord::TxnClosed { id, error } => {
                if let Some(st) = sagas.get_mut(id) {
                    st.closed = true;
                    st.closed_with_error = *error;
                    st.comp_cursor = None;
                }
            }
            _ => {}
        }
    }
    sagas
}

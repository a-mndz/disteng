//! Two-Phase Commit coordinator: Init → Preparing → Committing|Aborting →
//! Committed|Aborted, with participant leases (prepare timeouts abort),
//! idempotent decision retries, and dead-lettering of poison participants.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::effect::{Effect, TxnError};
use crate::wal::{TxnLog, WalRecord};

#[derive(Debug, Clone)]
pub struct CoordinatorConfig {
    /// Ticks before a silent PREPARE lease expires → abort.
    pub prepare_timeout_ticks: u64,
    /// Ticks between decision retries (COMMIT/ABORT re-sends).
    pub completion_timeout_ticks: u64,
    /// Max retries before dead-lettering a non-acking participant.
    pub max_retries: u32,
}

impl Default for CoordinatorConfig {
    fn default() -> Self {
        CoordinatorConfig {
            prepare_timeout_ticks: 50,
            completion_timeout_ticks: 10,
            max_retries: 3,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Preparing,
    Committing,
    Aborting,
    Committed,
    Aborted,
}

#[derive(Debug, Clone)]
pub struct TxnState {
    pub id: u128,
    pub participants: Vec<String>,
    pub phase: Phase,
    pub prepared: BTreeSet<String>,
    pub abort_votes: BTreeSet<String>,
    pub commit_acked: BTreeSet<String>,
    pub abort_acked: BTreeSet<String>,
    pub prepare_sent_tick: u64,
    pub last_decision_tick: u64,
    pub decision_retries: u32,
    /// Poison path: txn closed with unresolved participants.
    pub errored: bool,
}

/// Inbound participant messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParticipantMsg {
    Prepared,
    VoteAbort,
    CommittedAck,
    AbortedAck,
}

pub struct Coordinator {
    cfg: CoordinatorConfig,
    log: Box<dyn TxnLog>,
    txns: HashMap<u128, TxnState>,
}

impl Coordinator {
    pub fn new(cfg: CoordinatorConfig, log: Box<dyn TxnLog>) -> Coordinator {
        Coordinator {
            cfg,
            log,
            txns: HashMap::new(),
        }
    }

    /// Rebuild from an already-replayed log (see crate::replay).
    pub fn recovered(
        cfg: CoordinatorConfig,
        log: Box<dyn TxnLog>,
        txns: HashMap<u128, TxnState>,
    ) -> Coordinator {
        Coordinator { cfg, log, txns }
    }

    pub fn state(&self, id: u128) -> Option<&TxnState> {
        self.txns.get(&id)
    }

    pub fn begin(
        &mut self,
        txn: u128,
        participants: Vec<String>,
        now_tick: u64,
    ) -> Result<Vec<Effect>, TxnError> {
        if self.txns.contains_key(&txn) {
            return Err(TxnError::AlreadyClosed(txn));
        }
        self.log.append(&WalRecord::TxnStarted {
            id: txn,
            participants: participants.clone(),
        })?;
        self.log.append(&WalRecord::PrepareSent { id: txn })?;
        let effects = participants
            .iter()
            .map(|to| Effect::Prepare {
                txn,
                to: to.clone(),
            })
            .collect();
        self.txns.insert(
            txn,
            TxnState {
                id: txn,
                participants,
                phase: Phase::Preparing,
                prepared: BTreeSet::new(),
                abort_votes: BTreeSet::new(),
                commit_acked: BTreeSet::new(),
                abort_acked: BTreeSet::new(),
                prepare_sent_tick: now_tick,
                last_decision_tick: now_tick,
                decision_retries: 0,
                errored: false,
            },
        );
        Ok(effects)
    }

    pub fn on_participant_msg(
        &mut self,
        txn: u128,
        participant: &str,
        msg: ParticipantMsg,
        now_tick: u64,
    ) -> Result<Vec<Effect>, TxnError> {
        let st = self.txns.get_mut(&txn).ok_or(TxnError::UnknownTxn(txn))?;
        match msg {
            ParticipantMsg::Prepared => {
                match st.phase {
                    Phase::Preparing => {
                        self.log.append(&WalRecord::Prepared {
                            id: txn,
                            participant: participant.to_string(),
                        })?;
                        st.prepared.insert(participant.to_string());
                        if st.prepared.contains_all(&st.participants) {
                            // All votes YES → decide COMMIT, then inform.
                            self.log.append(&WalRecord::DecisionCommit { id: txn })?;
                            st.phase = Phase::Committing;
                            st.last_decision_tick = now_tick;
                            st.decision_retries = 0;
                            let effects = st
                                .participants
                                .iter()
                                .map(|to| Effect::Commit {
                                    txn,
                                    to: to.clone(),
                                })
                                .collect();
                            return Ok(effects);
                        }
                        Ok(vec![])
                    }
                    // Late YES after a decision: answer with the decision.
                    Phase::Committing => Ok(vec![Effect::Commit {
                        txn,
                        to: participant.to_string(),
                    }]),
                    Phase::Aborting | Phase::Aborted => Ok(vec![Effect::Abort {
                        txn,
                        to: participant.to_string(),
                    }]),
                    Phase::Committed => Ok(vec![Effect::Commit {
                        txn,
                        to: participant.to_string(),
                    }]),
                }
            }
            ParticipantMsg::VoteAbort => {
                if st.phase != Phase::Preparing {
                    return Ok(vec![]); // decision already made; absorb
                }
                self.log.append(&WalRecord::VoteAbort {
                    id: txn,
                    participant: participant.to_string(),
                })?;
                st.abort_votes.insert(participant.to_string());
                // First NO decides ABORT.
                self.log.append(&WalRecord::DecisionAbort { id: txn })?;
                st.phase = Phase::Aborting;
                st.last_decision_tick = now_tick;
                st.decision_retries = 0;
                let effects = st
                    .participants
                    .iter()
                    .map(|to| Effect::Abort {
                        txn,
                        to: to.clone(),
                    })
                    .collect();
                Ok(effects)
            }
            ParticipantMsg::CommittedAck => {
                if st.phase == Phase::Committing {
                    self.log.append(&WalRecord::CommittedAck {
                        id: txn,
                        participant: participant.to_string(),
                    })?;
                    st.commit_acked.insert(participant.to_string());
                    if st.commit_acked.contains_all(&st.participants) {
                        self.log.append(&WalRecord::TxnClosed {
                            id: txn,
                            error: false,
                        })?;
                        st.phase = Phase::Committed;
                        return Ok(vec![Effect::TxnComplete { txn }]);
                    }
                }
                Ok(vec![])
            }
            ParticipantMsg::AbortedAck => {
                if st.phase == Phase::Aborting {
                    self.log.append(&WalRecord::AbortedAck {
                        id: txn,
                        participant: participant.to_string(),
                    })?;
                    st.abort_acked.insert(participant.to_string());
                    if st.abort_acked.contains_all(&st.participants) {
                        self.log.append(&WalRecord::TxnClosed {
                            id: txn,
                            error: false,
                        })?;
                        st.phase = Phase::Aborted;
                        return Ok(vec![Effect::TxnComplete { txn }]);
                    }
                }
                Ok(vec![])
            }
        }
    }

    /// Lease expiry and decision retries. Deterministic from the logical clock.
    pub fn tick(&mut self, now_tick: u64) -> Vec<Effect> {
        let mut effects = Vec::new();
        let ids: Vec<u128> = self.txns.keys().copied().collect();
        for id in ids {
            let cfg = self.cfg.clone();
            let st = match self.txns.get_mut(&id) {
                Some(s) => s,
                None => continue,
            };
            match st.phase {
                Phase::Preparing => {
                    if now_tick.saturating_sub(st.prepare_sent_tick) > cfg.prepare_timeout_ticks {
                        // A participant's prepare lease expired: abort.
                        if self.log.append(&WalRecord::DecisionAbort { id }).is_err() {
                            continue;
                        }
                        st.phase = Phase::Aborting;
                        st.last_decision_tick = now_tick;
                        st.decision_retries = 0;
                        effects.extend(st.participants.iter().map(|to| Effect::Abort {
                            txn: id,
                            to: to.clone(),
                        }));
                    }
                }
                Phase::Committing | Phase::Aborting => {
                    let acked = if st.phase == Phase::Committing {
                        &st.commit_acked
                    } else {
                        &st.abort_acked
                    };
                    let stragglers: Vec<String> = st
                        .participants
                        .iter()
                        .filter(|p| !acked.contains(*p))
                        .cloned()
                        .collect();
                    if stragglers.is_empty() {
                        continue;
                    }
                    if now_tick.saturating_sub(st.last_decision_tick) > cfg.completion_timeout_ticks
                    {
                        st.last_decision_tick = now_tick;
                        st.decision_retries += 1;
                        if st.decision_retries > cfg.max_retries {
                            let decision = if st.phase == Phase::Committing {
                                "COMMIT"
                            } else {
                                "ABORT"
                            };
                            let _ = self.log.append(&WalRecord::TxnClosed { id, error: true });
                            st.errored = true;
                            st.phase = if st.phase == Phase::Committing {
                                Phase::Committed
                            } else {
                                Phase::Aborted
                            };
                            effects.push(Effect::DeadLetter {
                                txn: id,
                                what: format!("{decision} ack"),
                                reason: format!(
                                    "no ack from {} after {} retries",
                                    stragglers.join(","),
                                    cfg.max_retries
                                ),
                            });
                            effects.push(Effect::TxnComplete { txn: id });
                        } else {
                            let resend = |to: String| {
                                if st.phase == Phase::Committing {
                                    Effect::Commit { txn: id, to }
                                } else {
                                    Effect::Abort { txn: id, to }
                                }
                            };
                            let msgs: Vec<Effect> = stragglers.into_iter().map(resend).collect();
                            effects.extend(msgs);
                        }
                    }
                }
                Phase::Committed | Phase::Aborted => {}
            }
        }
        effects
    }

    /// Test/introspection helper: live (non-terminal) transactions.
    pub fn live_txns(&self) -> Vec<u128> {
        self.txns
            .values()
            .filter(|s| !matches!(s.phase, Phase::Committed | Phase::Aborted))
            .map(|s| s.id)
            .collect()
    }
}

trait ContainsAll {
    fn contains_all(&self, items: &[String]) -> bool;
}

impl ContainsAll for BTreeSet<String> {
    fn contains_all(&self, items: &[String]) -> bool {
        items.iter().all(|i| self.contains(i))
    }
}

/// Replay `WalRecord`s into coordinator states (used by crash recovery and
/// tests). 2PC-relevant records are folded; saga records are ignored here.
pub fn fold_twopc(records: &[WalRecord]) -> HashMap<u128, TxnState> {
    let mut txns: HashMap<u128, TxnState> = HashMap::new();
    let mut tick = 0u64;
    tick += 1; // logical fold order, values only matter relatively
    for rec in records {
        match rec {
            WalRecord::TxnStarted { id, participants } => {
                txns.insert(
                    *id,
                    TxnState {
                        id: *id,
                        participants: participants.clone(),
                        phase: Phase::Preparing,
                        prepared: BTreeSet::new(),
                        abort_votes: BTreeSet::new(),
                        commit_acked: BTreeSet::new(),
                        abort_acked: BTreeSet::new(),
                        prepare_sent_tick: tick,
                        last_decision_tick: tick,
                        decision_retries: 0,
                        errored: false,
                    },
                );
            }
            WalRecord::Prepared { id, participant } => {
                if let Some(st) = txns.get_mut(id) {
                    st.prepared.insert(participant.clone());
                }
            }
            WalRecord::VoteAbort { id, participant } => {
                if let Some(st) = txns.get_mut(id) {
                    st.abort_votes.insert(participant.clone());
                }
            }
            WalRecord::DecisionCommit { id } => {
                if let Some(st) = txns.get_mut(id) {
                    st.phase = Phase::Committing;
                }
            }
            WalRecord::DecisionAbort { id } => {
                if let Some(st) = txns.get_mut(id) {
                    st.phase = Phase::Aborting;
                }
            }
            WalRecord::CommittedAck { id, participant } => {
                if let Some(st) = txns.get_mut(id) {
                    st.commit_acked.insert(participant.clone());
                    if st.commit_acked.contains_all(&st.participants) {
                        st.phase = Phase::Committed;
                    }
                }
            }
            WalRecord::AbortedAck { id, participant } => {
                if let Some(st) = txns.get_mut(id) {
                    st.abort_acked.insert(participant.clone());
                    if st.abort_acked.contains_all(&st.participants) {
                        st.phase = Phase::Aborted;
                    }
                }
            }
            WalRecord::TxnClosed { id, error } => {
                if let Some(st) = txns.get_mut(id) {
                    st.errored = *error;
                    st.phase = match st.phase {
                        Phase::Committing => Phase::Committed,
                        Phase::Aborting => Phase::Aborted,
                        other => other,
                    };
                }
            }
            _ => {}
        }
    }
    txns
}

/// Convenience map for saga tests: unused here, re-exported for symmetry.
pub type TxnTable = BTreeMap<u128, Phase>;

//! Deterministic mock participants: scripted outcomes, full request history
//! (for exactly-once assertions), and reference adapters for tests.

use std::collections::HashMap;

use crate::effect::Effect;
use crate::saga::StepResult;
use crate::twopc::ParticipantMsg;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScriptedOutcome {
    /// 2PC: reply Prepared / saga: Done.
    Ok,
    /// 2PC: reply VoteAbort / saga: Failed(reason).
    Fail(String),
    /// Say nothing at all (drives lease timeouts / retries).
    Timeout,
}

#[derive(Debug, Default)]
pub struct MockParticipant {
    pub name: String,
    /// Script keyed by action name (saga) or `prepare`/`commit`/`abort` (2PC).
    pub script: HashMap<String, ScriptedOutcome>,
    /// Every request this participant saw, in order.
    pub seen: Vec<String>,
}

impl MockParticipant {
    pub fn new(name: &str) -> Self {
        MockParticipant {
            name: name.to_string(),
            script: HashMap::new(),
            seen: Vec::new(),
        }
    }

    pub fn script(mut self, action: &str, outcome: ScriptedOutcome) -> Self {
        self.script.insert(action.to_string(), outcome);
        self
    }

    fn outcome(&mut self, key: &str) -> ScriptedOutcome {
        self.seen.push(key.to_string());
        self.script.get(key).cloned().unwrap_or(ScriptedOutcome::Ok)
    }

    /// React to a 2PC effect aimed at this participant.
    pub fn on_twopc(&mut self, effect: &Effect) -> Option<(String, ParticipantMsg)> {
        match effect {
            Effect::Prepare { txn, to } if *to == self.name => {
                let msg = match self.outcome("prepare") {
                    ScriptedOutcome::Ok => ParticipantMsg::Prepared,
                    ScriptedOutcome::Fail(_) => ParticipantMsg::VoteAbort,
                    ScriptedOutcome::Timeout => return None,
                };
                Some((format!("txn:{txn}"), msg))
            }
            Effect::Commit { txn, to } if *to == self.name => match self.outcome("commit") {
                ScriptedOutcome::Timeout => None,
                _ => Some((format!("txn:{txn}"), ParticipantMsg::CommittedAck)),
            },
            Effect::Abort { txn, to } if *to == self.name => match self.outcome("abort") {
                ScriptedOutcome::Timeout => None,
                _ => Some((format!("txn:{txn}"), ParticipantMsg::AbortedAck)),
            },
            _ => None,
        }
    }

    /// React to a saga effect aimed at this participant.
    pub fn on_saga(&mut self, effect: &Effect) -> Option<(String, usize, StepResult)> {
        match effect {
            Effect::SagaRun {
                txn, step, action, ..
            } => {
                let r = match self.outcome(action) {
                    ScriptedOutcome::Ok => StepResult::Done,
                    ScriptedOutcome::Fail(reason) => StepResult::Failed(reason),
                    ScriptedOutcome::Timeout => return None,
                };
                Some((format!("txn:{txn}"), *step, r))
            }
            Effect::SagaCompensate {
                txn,
                step,
                compensation,
                ..
            } => {
                let r = match self.outcome(compensation) {
                    ScriptedOutcome::Ok => StepResult::Done,
                    ScriptedOutcome::Fail(reason) => StepResult::Failed(reason),
                    ScriptedOutcome::Timeout => return None,
                };
                Some((format!("txn:{txn}"), *step, r))
            }
            _ => None,
        }
    }

    /// How many times a given action key was requested.
    pub fn count(&self, key: &str) -> usize {
        self.seen.iter().filter(|s| s.as_str() == key).count()
    }
}

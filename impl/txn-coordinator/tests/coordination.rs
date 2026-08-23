//! 2PC + Saga coordination tests: decisions, leases, idempotency, crash
//! recovery, compensation ordering, and dead-lettering (TASKS.md Task 2.1).

use txn_coordinator::effect::Effect;
use txn_coordinator::participant::{MockParticipant, ScriptedOutcome};
use txn_coordinator::saga::{SagaCoordinator, SagaStep, StepResult};
use txn_coordinator::twopc::{Coordinator, CoordinatorConfig, ParticipantMsg, Phase};
use txn_coordinator::wal::{FileLog, InMemoryLog};
use txn_coordinator::{recover, saga_from};

fn cfg() -> CoordinatorConfig {
    CoordinatorConfig::default()
}

/// Deterministic 2PC simulation: pumps effects -> participant replies ->
/// coordinator outputs until quiescent, recording completions and dead letters.
struct Sim {
    coord: Coordinator,
    parts: Vec<MockParticipant>,
    now: u64,
    completed: Vec<u128>,
    dead_letters: Vec<Effect>,
}

impl Sim {
    fn new(parts: Vec<MockParticipant>) -> Sim {
        Sim {
            coord: Coordinator::new(cfg(), Box::new(InMemoryLog::new())),
            parts,
            now: 0,
            completed: vec![],
            dead_letters: vec![],
        }
    }

    fn apply(&mut self, effects: Vec<Effect>) {
        let mut queue = effects;
        while !queue.is_empty() {
            let mut next = Vec::new();
            for e in queue.drain(..) {
                match &e {
                    Effect::TxnComplete { txn } => self.completed.push(*txn),
                    Effect::DeadLetter { .. } => self.dead_letters.push(e.clone()),
                    _ => {}
                }
                let txn = match &e {
                    Effect::Prepare { txn, .. }
                    | Effect::Commit { txn, .. }
                    | Effect::Abort { txn, .. } => *txn,
                    _ => continue,
                };
                for i in 0..self.parts.len() {
                    if let Some((_, msg)) = self.parts[i].on_twopc(&e) {
                        let name = self.parts[i].name.clone();
                        if let Ok(mut out) =
                            self.coord.on_participant_msg(txn, &name, msg, self.now)
                        {
                            next.append(&mut out);
                        }
                    }
                }
            }
            queue = next;
        }
    }

    fn tick(&mut self, now: u64) {
        self.now = now;
        let out = self.coord.tick(now);
        self.apply(out);
    }

    fn begin(&mut self, txn: u128, participants: &[&str]) {
        let fx = self
            .coord
            .begin(
                txn,
                participants.iter().map(|s| s.to_string()).collect(),
                self.now,
            )
            .unwrap();
        self.apply(fx);
    }

    fn part(&mut self, idx: usize) -> &mut MockParticipant {
        &mut self.parts[idx]
    }
}

#[test]
fn twopc_happy_path_commits() {
    let mut sim = Sim::new(vec![
        MockParticipant::new("inventory"),
        MockParticipant::new("payments"),
    ]);
    sim.begin(1, &["inventory", "payments"]);
    assert_eq!(sim.coord.state(1).unwrap().phase, Phase::Committed);
    assert_eq!(sim.completed, vec![1]);
    assert!(sim.dead_letters.is_empty());
    // Exactly one prepare and one commit seen by each participant.
    let inv = sim.part(0);
    assert_eq!(inv.count("prepare"), 1);
    assert_eq!(inv.count("commit"), 1);
    let pay = sim.part(1);
    assert_eq!(pay.count("prepare"), 1);
    assert_eq!(pay.count("commit"), 1);
}

#[test]
fn twopc_any_vote_abort_aborts() {
    let mut sim = Sim::new(vec![
        MockParticipant::new("a").script("prepare", ScriptedOutcome::Ok),
        MockParticipant::new("b").script("prepare", ScriptedOutcome::Fail("no stock".into())),
    ]);
    sim.begin(1, &["a", "b"]);
    assert_eq!(sim.coord.state(1).unwrap().phase, Phase::Aborted);
    assert_eq!(sim.completed, vec![1], "aborted txns still complete");
    assert!(sim.coord.state(1).unwrap().abort_votes.contains("b"));
    // Nobody ever received a Commit.
    assert_eq!(sim.part(0).count("commit"), 0);
    assert_eq!(sim.part(1).count("commit"), 0);
}

#[test]
fn twopc_prepare_timeout_aborts() {
    let mut sim = Sim::new(vec![
        MockParticipant::new("fast").script("prepare", ScriptedOutcome::Ok),
        MockParticipant::new("slow").script("prepare", ScriptedOutcome::Timeout),
    ]);
    sim.begin(7, &["fast", "slow"]);
    assert_eq!(
        sim.coord.state(7).unwrap().phase,
        Phase::Preparing,
        "one Prepared vote must not decide"
    );
    // Lease expiry past prepare_timeout_ticks (50): abort and process acks.
    sim.tick(100);
    assert_eq!(sim.coord.state(7).unwrap().phase, Phase::Aborted);
    assert_eq!(sim.completed, vec![7]);
    // The slow participant wakes late with Prepared: answered with ABORT.
    let fx = sim
        .coord
        .on_participant_msg(7, "slow", ParticipantMsg::Prepared, 101)
        .unwrap();
    assert!(matches!(fx.as_slice(), [Effect::Abort { txn: 7, .. }]));
}

#[test]
fn twopc_crash_restart_mid_prepare() {
    let dir = std::env::temp_dir().join(format!("txn-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("wal.log");

    // Generation 1: begin + one Prepared, then "crash".
    {
        let log = FileLog::open(&path).unwrap();
        let mut c1 = Coordinator::new(cfg(), Box::new(log));
        c1.begin(9, vec!["p1".into(), "p2".into()], 0).unwrap();
        let p = "p1".to_string();
        let out = c1
            .on_participant_msg(9, &p, ParticipantMsg::Prepared, 1)
            .unwrap();
        assert!(out.is_empty(), "one vote is not a decision");
        drop(c1); // WAL already holds TxnStarted/PrepareSent/Prepared
    }
    // Generation 2: recover, deliver the second Prepared -> commit decided.
    let mut log = FileLog::open(&path).unwrap();
    let rec = recover(&mut log).unwrap();
    let mut c2 = Coordinator::recovered(cfg(), Box::new(log), rec.twopc_states);
    assert_eq!(c2.state(9).unwrap().phase, Phase::Preparing);
    assert!(c2.state(9).unwrap().prepared.contains("p1"));
    let p2 = "p2".to_string();
    let out = c2
        .on_participant_msg(9, &p2, ParticipantMsg::Prepared, 2)
        .unwrap();
    assert_eq!(out.len(), 2, "decision commit to both participants");
    assert!(matches!(&out[0], Effect::Commit { txn: 9, to } if to == "p1"));
    assert!(matches!(&out[1], Effect::Commit { txn: 9, to } if to == "p2"));
    // Acks close the txn; Complete fires exactly once.
    for p in ["p1", "p2"] {
        let ack = c2
            .on_participant_msg(9, p, ParticipantMsg::CommittedAck, 3)
            .unwrap();
        if p == "p2" {
            assert!(matches!(ack.as_slice(), [Effect::TxnComplete { txn: 9 }]));
        } else {
            assert!(ack.is_empty());
        }
    }
    assert_eq!(c2.state(9).unwrap().phase, Phase::Committed);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn twopc_decision_replay_is_idempotent() {
    let mut sim = Sim::new(vec![MockParticipant::new("x"), MockParticipant::new("y")]);
    sim.begin(5, &["x", "y"]);
    assert_eq!(sim.coord.state(5).unwrap().phase, Phase::Committed);
    assert_eq!(sim.completed, vec![5]);
    // Lagging duplicate Prepared after the decision: answered with Commit.
    let dup = sim
        .coord
        .on_participant_msg(5, "x", ParticipantMsg::Prepared, 2)
        .unwrap();
    assert!(matches!(dup.as_slice(), [Effect::Commit { txn: 5, .. }]));
    // Duplicate CommittedAck is absorbed silently (no new Complete).
    let dup2 = sim
        .coord
        .on_participant_msg(5, "x", ParticipantMsg::CommittedAck, 2)
        .unwrap();
    assert!(dup2.is_empty());
    assert_eq!(sim.completed, vec![5]);
}

#[test]
fn twopc_retry_then_deadletter() {
    let mut sim = Sim::new(vec![
        MockParticipant::new("good"),
        MockParticipant::new("poison").script("commit", ScriptedOutcome::Timeout),
    ]);
    sim.begin(3, &["good", "poison"]);
    assert_eq!(
        sim.coord.state(3).unwrap().phase,
        Phase::Committing,
        "poison has not acked the commit"
    );
    // completion_timeout=10, max_retries=3: drive retry ticks.
    for t in (20..=200).step_by(10) {
        sim.tick(t);
    }
    assert_eq!(sim.dead_letters.len(), 1);
    assert!(matches!(&sim.dead_letters[0],
        Effect::DeadLetter { txn: 3, what, .. } if what.contains("COMMIT")));
    assert!(sim.coord.state(3).unwrap().errored);
    assert!(
        sim.completed.contains(&3),
        "poisoned txn closes (with error)"
    );
    // Poison saw the initial commit + every retry.
    assert!(sim.part(1).count("commit") >= 3);
}

fn three_steps() -> Vec<SagaStep> {
    ["a", "b", "c"]
        .iter()
        .map(|s| SagaStep {
            action: format!("do_{s}"),
            compensate: format!("undo_{s}"),
        })
        .collect()
}

#[test]
fn saga_forward_then_complete() {
    let mut coord = SagaCoordinator::new(3, 10, Box::new(InMemoryLog::new()));
    let fx = coord.start(21, three_steps(), 0).unwrap();
    assert!(matches!(&fx[0], Effect::SagaRun { step: 0, action, .. } if action == "do_a"));
    let fx2 = coord.on_step_result(21, 0, StepResult::Done, 1).unwrap();
    assert!(matches!(&fx2[0], Effect::SagaRun { step: 1, action, .. } if action == "do_b"));
    let fx3 = coord.on_step_result(21, 1, StepResult::Done, 2).unwrap();
    assert!(matches!(&fx3[0], Effect::SagaRun { step: 2, action, .. } if action == "do_c"));
    let fx4 = coord.on_step_result(21, 2, StepResult::Done, 3).unwrap();
    assert!(matches!(fx4.as_slice(), [Effect::SagaComplete { txn: 21 }]));
    assert!(coord.saga(21).unwrap().closed);
    assert!(!coord.saga(21).unwrap().closed_with_error);
}

#[test]
fn saga_step_failure_compensates_in_reverse() {
    let mut coord = SagaCoordinator::new(3, 10, Box::new(InMemoryLog::new()));
    coord.start(22, three_steps(), 0).unwrap();
    coord.on_step_result(22, 0, StepResult::Done, 1).unwrap();
    coord.on_step_result(22, 1, StepResult::Done, 2).unwrap();
    // Step 2 fails -> compensate step 1 first (reverse), then step 0.
    let fx = coord
        .on_step_result(22, 2, StepResult::Failed("kaboom".into()), 3)
        .unwrap();
    assert!(matches!(&fx[0],
        Effect::SagaCompensate { step: 1, compensation, .. } if compensation == "undo_b"));
    let fx2 = coord
        .on_compensation_result(22, 1, StepResult::Done, 4)
        .unwrap();
    assert!(matches!(&fx2[0],
        Effect::SagaCompensate { step: 0, compensation, .. } if compensation == "undo_a"));
    let fx3 = coord
        .on_compensation_result(22, 0, StepResult::Done, 5)
        .unwrap();
    assert!(matches!(fx3.as_slice(), [Effect::SagaComplete { txn: 22 }]));
    assert!(coord.saga(22).unwrap().closed);
    assert!(
        coord.saga(22).unwrap().closed_with_error,
        "forward failure closes with error"
    );
}

#[test]
fn saga_crash_restart_resumes_compensation() {
    let dir = std::env::temp_dir().join(format!("saga-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("saga.wal");

    // Generation 1: step0 done, step1 fails (compensation for step 0 starts),
    // then "crash" BEFORE the compensation result arrives.
    {
        let log = FileLog::open(&path).unwrap();
        let mut c = SagaCoordinator::new(3, 10, Box::new(log));
        c.start(31, three_steps(), 0).unwrap();
        c.on_step_result(31, 0, StepResult::Done, 1).unwrap();
        c.on_step_result(31, 1, StepResult::Failed("down".into()), 2)
            .unwrap();
        drop(c); // CompensationStarted(step 0) is durable
    }
    // Generation 2: recover; tick re-emits the outstanding compensation.
    let mut log = FileLog::open(&path).unwrap();
    let rec = recover(&mut log).unwrap();
    let mut c2 = saga_from(3, 10, Box::new(log), &rec);
    let st = c2.saga(31).unwrap();
    assert!(st.compensating);
    assert_eq!(st.comp_cursor, Some(0));
    let fx = c2.tick(50);
    assert!(
        matches!(
            &fx[0],
            Effect::SagaCompensate {
                txn: 31,
                step: 0,
                ..
            }
        ),
        "restarted coordinator must resume the outstanding compensation, got {fx:?}"
    );
    let fx2 = c2
        .on_compensation_result(31, 0, StepResult::Done, 51)
        .unwrap();
    assert!(
        matches!(fx2.as_slice(), [Effect::SagaComplete { txn: 31 }]),
        "nothing left to compensate: {fx2:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn saga_compensation_failure_deadletters() {
    let mut coord = SagaCoordinator::new(3, 10, Box::new(InMemoryLog::new()));
    coord.start(41, three_steps(), 0).unwrap();
    coord.on_step_result(41, 0, StepResult::Done, 1).unwrap();
    coord.on_step_result(41, 1, StepResult::Done, 2).unwrap();
    coord
        .on_step_result(41, 2, StepResult::Failed("fwd fail".into()), 3)
        .unwrap();
    // undo_q (step 1) keeps failing.
    for round in 0..3u32 {
        coord
            .on_compensation_result(
                41,
                1,
                StepResult::Failed("db down".into()),
                10 + u64::from(round),
            )
            .unwrap();
    }
    // Third failure hits max_retries=3 -> DLQ, cursor skips to step 0.
    let dlq = coord.dead_letters();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq[0].1, 1);
    let st = coord.saga(41).unwrap();
    assert_eq!(st.comp_cursor, Some(0), "poisoned step skipped");
    // Finish undo_a: saga closes WITH error (a compensation was lost).
    coord
        .on_compensation_result(41, 0, StepResult::Done, 30)
        .unwrap();
    assert!(coord.saga(41).unwrap().closed);
    assert!(coord.saga(41).unwrap().closed_with_error);

    // DLQ survives a coordinator restart (rebuilt from the log).
    let dir = std::env::temp_dir().join(format!("saga-dlq-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("s.wal");
    {
        use txn_coordinator::TxnLog;
        let mut log = FileLog::open(&path).unwrap();
        log.append(&txn_coordinator::WalRecord::SagaStarted {
            id: 41,
            steps: three_steps()
                .iter()
                .map(|s| (s.action.clone(), s.compensate.clone()))
                .collect(),
        })
        .unwrap();
        log.append(&txn_coordinator::WalRecord::SagaStepDone { id: 41, step: 0 })
            .unwrap();
        log.append(&txn_coordinator::WalRecord::SagaStepDone { id: 41, step: 1 })
            .unwrap();
        log.append(&txn_coordinator::WalRecord::SagaStepFailed {
            id: 41,
            step: 2,
            reason: "fwd fail".into(),
        })
        .unwrap();
        log.append(&txn_coordinator::WalRecord::SagaDlq {
            id: 41,
            step: 1,
            reason: "db down".into(),
        })
        .unwrap();
        log.append(&txn_coordinator::WalRecord::TxnClosed {
            id: 41,
            error: true,
        })
        .unwrap();
    }
    let mut log = FileLog::open(&path).unwrap();
    let rec = recover(&mut log).unwrap();
    let c2 = saga_from(3, 10, Box::new(log), &rec);
    assert_eq!(c2.dead_letters().len(), 1, "DLQ rebuilt after restart");
    assert!(c2.saga(41).unwrap().closed_with_error);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn wal_tail_corruption_quarantined() {
    let dir = std::env::temp_dir().join(format!("wal-corrupt-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("w.wal");
    {
        use txn_coordinator::TxnLog;
        let mut log = FileLog::open(&path).unwrap();
        log.append(&txn_coordinator::WalRecord::DecisionCommit { id: 1 })
            .unwrap();
        log.append(&txn_coordinator::WalRecord::TxnClosed {
            id: 1,
            error: false,
        })
        .unwrap();
        log.sync().unwrap();
    }
    // Corrupt the last frame's payload.
    let mut bytes = std::fs::read(&path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();

    use txn_coordinator::TxnLog;
    let mut log = FileLog::open(&path).unwrap();
    let recs = log.replay().unwrap();
    assert_eq!(recs.len(), 1, "valid prefix kept, corrupt tail quarantined");
    log.append(&txn_coordinator::WalRecord::DecisionCommit { id: 2 })
        .unwrap();
    let recs2 = log.replay().unwrap();
    assert_eq!(recs2.len(), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn no_blocking_api_shape() {
    // Every coordinator method returns effects or results immediately;
    // timeouts come only from tick(now). Compile-time shape check.
    let mut c = Coordinator::new(cfg(), Box::new(InMemoryLog::new()));
    let fx: Vec<Effect> = c.begin(77, vec!["p".into()], 0).unwrap();
    assert_eq!(fx.len(), 1);
    let t: Vec<Effect> = c.tick(1);
    assert!(t.is_empty());
    let mut s = SagaCoordinator::new(3, 10, Box::new(InMemoryLog::new()));
    let fx2: Vec<Effect> = s.start(78, vec![], 0).unwrap();
    assert!(matches!(fx2.as_slice(), [Effect::SagaComplete { txn: 78 }]));
    let _t2: Vec<Effect> = s.tick(5);
}

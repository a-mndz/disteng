//! The Raft node state machine: a pure, deterministic transition system.
//!
//! `tick_with` advances the logical clock; `step` consumes one envelope. Both
//! return outbound envelopes. No IO, no threads, no wall clock — the harness
//! (crate::cluster) and the future Phase-2 transport own delivery and durability.

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::config::RaftConfig;
use crate::log::RaftLog;
use crate::message::{Envelope, Message, ProposeStatus, ReadOutcome};
use crate::rng::Rng;
use crate::types::{HardState, LogEntry, LogIndex, NodeId, Role, Term};

#[derive(Debug, Clone)]
struct PendingRead {
    read_index: LogIndex,
    acks: HashSet<NodeId>,
}

#[derive(Debug, Clone)]
pub struct RaftNode {
    cfg: RaftConfig,
    role: Role,
    current_term: Term,
    voted_for: Option<NodeId>,
    leader_id: Option<NodeId>,
    log: RaftLog,
    commit_index: LogIndex,
    last_applied: LogIndex,

    election_elapsed: u64,
    election_deadline: u64,
    heartbeat_elapsed: u64,

    votes_received: HashSet<NodeId>,
    next_index: BTreeMap<NodeId, LogIndex>,
    match_index: BTreeMap<NodeId, LogIndex>,

    /// Logical clock, +1 per tick.
    tick: u64,
    /// Last tick at which quorum contact was demonstrated (lease anchor).
    last_quorum_tick: u64,
    /// Heartbeat-round quorum tracking for the lease anchor.
    hb_target: LogIndex,
    hb_acks: HashSet<NodeId>,

    pending_reads: Vec<PendingRead>,
    completed_reads: Vec<LogIndex>,

    /// client_request_id -> appended index (dedup; cleared wholesale at capacity).
    client_index: HashMap<u128, LogIndex>,
    /// Applied-entry history (the state machine contract under test).
    applied: Vec<LogEntry>,
    /// Internal jitter stream so timeout resets decorrelate without an
    /// externally supplied RNG (deterministic: seeded from node id).
    jitter_state: u64,
}

impl RaftNode {
    pub fn new(cfg: RaftConfig) -> Self {
        let id = cfg.node_id;
        let mut node = RaftNode {
            cfg,
            role: Role::Follower,
            current_term: Term(0),
            voted_for: None,
            leader_id: None,
            log: RaftLog::new(),
            commit_index: LogIndex(0),
            last_applied: LogIndex(0),
            election_elapsed: 0,
            election_deadline: 0,
            heartbeat_elapsed: 0,
            votes_received: HashSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            tick: 0,
            last_quorum_tick: 0,
            hb_target: LogIndex(0),
            hb_acks: HashSet::new(),
            pending_reads: Vec::new(),
            completed_reads: Vec::new(),
            client_index: HashMap::new(),
            applied: Vec::new(),
            jitter_state: id.0 ^ 0xD1B5_4A32_D192_ED03 | 1,
        };
        node.reset_election_timer();
        node
    }

    // ----- accessors ------------------------------------------------------

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn term(&self) -> Term {
        self.current_term
    }

    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    pub fn last_applied(&self) -> LogIndex {
        self.last_applied
    }

    pub fn hard_state(&self) -> HardState {
        HardState {
            current_term: self.current_term,
            voted_for: self.voted_for,
        }
    }

    pub fn leader_hint(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn id(&self) -> NodeId {
        self.cfg.node_id
    }

    pub fn log(&self) -> &RaftLog {
        &self.log
    }

    pub fn applied_entries(&self) -> &[LogEntry] {
        &self.applied
    }

    pub fn take_completed_reads(&mut self) -> Vec<LogIndex> {
        std::mem::take(&mut self.completed_reads)
    }

    pub fn logical_tick(&self) -> u64 {
        self.tick
    }

    // ----- clock ----------------------------------------------------------

    fn jitter(&mut self) -> u64 {
        // xorshift on the private stream; nonzero by construction (| 1 in new).
        let mut x = self.jitter_state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.jitter_state = x;
        x
    }

    fn reset_election_timer(&mut self) {
        let span = self
            .cfg
            .election_tick_max
            .saturating_sub(self.cfg.election_tick_min)
            + 1;
        self.election_deadline = self.cfg.election_tick_min + self.jitter() % span;
        self.election_elapsed = 0;
    }

    /// Advance the logical clock. `rng` decorrelates election start order
    /// across nodes in the harness (it is not used for anything else).
    pub fn tick_with(&mut self, _rng: &mut Rng) -> Vec<Envelope> {
        self.tick += 1;
        match self.role {
            Role::Leader => {
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.cfg.heartbeat_tick {
                    self.heartbeat_elapsed = 0;
                    self.broadcast_append()
                } else {
                    Vec::new()
                }
            }
            Role::Follower | Role::Candidate => {
                self.election_elapsed += 1;
                if self.election_elapsed >= self.election_deadline {
                    self.start_election()
                } else {
                    Vec::new()
                }
            }
        }
    }

    // ----- role transitions ----------------------------------------------

    fn become_follower(&mut self, term: Term, leader: Option<NodeId>) {
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = None;
        }
        self.role = Role::Follower;
        self.leader_id = leader;
        self.votes_received.clear();
        self.reset_election_timer();
    }

    fn start_election(&mut self) -> Vec<Envelope> {
        self.role = Role::Candidate;
        self.current_term = Term(self.current_term.0 + 1);
        self.voted_for = Some(self.cfg.node_id);
        self.leader_id = None;
        self.votes_received.clear();
        self.votes_received.insert(self.cfg.node_id);
        self.reset_election_timer();

        // Single-node cluster: self-vote already is the quorum.
        if self.votes_received.len() >= self.cfg.quorum() {
            return self.become_leader();
        }

        let msg = Message::RequestVote {
            term: self.current_term,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        };
        self.to_peers(msg)
    }

    fn become_leader(&mut self) -> Vec<Envelope> {
        self.role = Role::Leader;
        self.leader_id = Some(self.cfg.node_id);
        self.heartbeat_elapsed = self.cfg.heartbeat_tick; // broadcast immediately
        let next = LogIndex(self.log.last_index().0 + 1);
        for &p in &self.cfg.peers {
            if p != self.cfg.node_id {
                self.next_index.insert(p, next);
                self.match_index.insert(p, LogIndex(0));
            }
        }
        self.match_index
            .insert(self.cfg.node_id, self.log.last_index());
        self.broadcast_append()
    }

    // ----- replication ----------------------------------------------------

    fn to_peers(&self, msg: Message) -> Vec<Envelope> {
        self.cfg
            .others()
            .map(|to| Envelope::new(self.cfg.node_id, to, msg.clone()))
            .collect()
    }

    fn append_entries_for(&mut self, to: NodeId) -> Option<Envelope> {
        let next = *self.next_index.get(&to)?;
        let from = next.0.saturating_sub(1);
        let prev = LogIndex(from);
        let prev_term = if prev.0 == 0 {
            Term(0)
        } else {
            // If prev is past our log the follower will bounce us back with a
            // conflict index; that is the protocol working as designed.
            self.log.term_at(prev).unwrap_or(Term(0))
        };
        let entries: Vec<LogEntry> = self
            .log
            .slice_from(next, self.cfg.max_entries_per_append)
            .to_vec();
        Some(Envelope::new(
            self.cfg.node_id,
            to,
            Message::AppendEntries {
                term: self.current_term,
                prev_log_index: prev,
                prev_log_term: prev_term,
                entries,
                leader_commit: self.commit_index,
            },
        ))
    }

    fn broadcast_append(&mut self) -> Vec<Envelope> {
        if self.role != Role::Leader {
            return Vec::new();
        }
        // New heartbeat round: quorum proof target is our current last index.
        self.hb_target = self.log.last_index();
        self.hb_acks.clear();
        self.hb_acks.insert(self.cfg.node_id);

        let peers: Vec<NodeId> = self.cfg.others().collect();
        peers
            .into_iter()
            .filter_map(|p| self.append_entries_for(p))
            .collect()
    }

    fn replicate_to(&mut self, to: NodeId) -> Vec<Envelope> {
        if self.role != Role::Leader {
            return Vec::new();
        }
        self.append_entries_for(to).into_iter().collect()
    }

    /// Advance commit_index to the largest N > commit such that log[N] is in
    /// the CURRENT term and is replicated on a majority (the figure-8 rule:
    /// older-term entries commit only transitively once a current-term entry
    /// above them commits).
    fn advance_commit(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        let mut n = self.log.last_index();
        while n > self.commit_index {
            let term_ok = self.log.term_at(n) == Some(self.current_term);
            if term_ok {
                let replicated = self.match_index.values().filter(|&&m| m >= n).count();
                if replicated >= self.cfg.quorum() {
                    self.commit_index = n;
                    self.last_quorum_tick = self.tick;
                    self.apply_committed();
                    return;
                }
            }
            n = LogIndex(n.0 - 1);
        }
    }

    fn apply_committed(&mut self) {
        while self.last_applied < self.commit_index {
            let next = LogIndex(self.last_applied.0 + 1);
            if let Some(e) = self.log.entry(next).cloned() {
                debug_assert_eq!(e.index, next);
                self.applied.push(e);
            }
            self.last_applied = next;
        }
    }

    // ----- message handling ----------------------------------------------

    pub fn step(&mut self, env: Envelope) -> Vec<Envelope> {
        let from = env.from;
        if from == self.cfg.node_id {
            return Vec::new();
        }
        match env.msg {
            Message::RequestVote {
                term,
                last_log_index,
                last_log_term,
            } => self.on_request_vote(from, term, last_log_index, last_log_term),
            Message::RequestVoteResp { term, vote_granted } => {
                self.on_vote_resp(from, term, vote_granted)
            }
            Message::AppendEntries {
                term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => self.on_append_entries(
                from,
                term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            ),
            Message::AppendEntriesResp {
                term,
                success,
                match_index,
                conflict_index,
            } => self.on_append_resp(from, term, success, match_index, conflict_index),
            Message::ReadIndexProbe { term, read_index } => {
                self.on_read_probe(from, term, read_index)
            }
            Message::ReadIndexProbeResp { term, read_index } => {
                self.on_read_probe_resp(from, term, read_index);
                Vec::new()
            }
        }
    }

    fn on_request_vote(
        &mut self,
        candidate: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) -> Vec<Envelope> {
        if term > self.current_term {
            self.become_follower(term, None);
        }
        let up_to_date = last_log_term > self.log.last_term()
            || (last_log_term == self.log.last_term() && last_log_index >= self.log.last_index());
        let grant = term == self.current_term
            && up_to_date
            && (self.voted_for.is_none() || self.voted_for == Some(candidate));
        if grant {
            self.voted_for = Some(candidate);
            self.reset_election_timer();
        }
        vec![Envelope::new(
            self.cfg.node_id,
            candidate,
            Message::RequestVoteResp {
                term: self.current_term,
                vote_granted: grant,
            },
        )]
    }

    fn on_vote_resp(&mut self, from: NodeId, term: Term, granted: bool) -> Vec<Envelope> {
        if term > self.current_term {
            self.become_follower(term, None);
            return Vec::new();
        }
        if self.role != Role::Candidate || term != self.current_term || !granted {
            return Vec::new();
        }
        self.votes_received.insert(from);
        if self.votes_received.len() >= self.cfg.quorum() {
            self.become_leader()
        } else {
            Vec::new()
        }
    }

    fn on_append_entries(
        &mut self,
        leader: NodeId,
        term: Term,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex,
    ) -> Vec<Envelope> {
        if term > self.current_term {
            self.become_follower(term, Some(leader));
        } else if term == self.current_term && self.role == Role::Candidate {
            // A leader for our term exists; step down.
            self.become_follower(term, Some(leader));
        }
        if term != self.current_term {
            return vec![Envelope::new(
                self.cfg.node_id,
                leader,
                Message::AppendEntriesResp {
                    term: self.current_term,
                    success: false,
                    match_index: LogIndex(0),
                    conflict_index: None,
                },
            )];
        }

        self.leader_id = Some(leader);
        self.reset_election_timer();

        // Log Matching precondition.
        let conflict = if !self.log.matched(prev_log_index, prev_log_term) {
            let ci = if prev_log_index > self.log.last_index() {
                // We are short: ask for everything after our last entry.
                LogIndex(self.log.last_index().0 + 1)
            } else {
                // Term clash: rewind to the first index of the offending term.
                self.log
                    .first_index_of_term_at(prev_log_index)
                    .unwrap_or(LogIndex(1))
            };
            Some(ci)
        } else {
            None
        };

        if let Some(ci) = conflict {
            return vec![Envelope::new(
                self.cfg.node_id,
                leader,
                Message::AppendEntriesResp {
                    term: self.current_term,
                    success: false,
                    match_index: LogIndex(0),
                    conflict_index: Some(ci),
                },
            )];
        }

        // Append, resolving conflicts by truncation (never merge).
        for e in entries {
            match self.log.term_at(e.index) {
                Some(t) if t == e.term => continue, // already have it
                Some(_) => self.log.truncate_from(e.index),
                None => {}
            }
            self.log.append([e]);
        }

        // Commit advancement on follower authority of the leader's commit.
        let limit = self.log.last_index().min(leader_commit);
        if limit > self.commit_index {
            self.commit_index = limit;
            self.apply_committed();
        }

        vec![Envelope::new(
            self.cfg.node_id,
            leader,
            Message::AppendEntriesResp {
                term: self.current_term,
                success: true,
                match_index: self.log.last_index(),
                conflict_index: None,
            },
        )]
    }

    fn on_append_resp(
        &mut self,
        from: NodeId,
        term: Term,
        success: bool,
        match_index: LogIndex,
        conflict_index: Option<LogIndex>,
    ) -> Vec<Envelope> {
        if term > self.current_term {
            self.become_follower(term, None);
            return Vec::new();
        }
        if self.role != Role::Leader || term != self.current_term {
            return Vec::new();
        }

        if success {
            let m = self.match_index.get(&from).copied().unwrap_or(LogIndex(0));
            if match_index > m {
                self.match_index.insert(from, match_index);
                self.next_index.insert(from, LogIndex(match_index.0 + 1));
            }
            // Heartbeat-round lease proof.
            if match_index >= self.hb_target || self.hb_target == LogIndex(0) {
                self.hb_acks.insert(from);
                if self.hb_acks.len() >= self.cfg.quorum() {
                    self.last_quorum_tick = self.tick;
                }
            }
            self.advance_commit();
            // Follow-up batch if the follower is still behind.
            if *self.next_index.get(&from).unwrap_or(&LogIndex(1)) <= self.log.last_index() {
                return self.replicate_to(from);
            }
            Vec::new()
        } else {
            // Stale/failed: rewind to the follower's conflict hint.
            let hint = conflict_index.unwrap_or(LogIndex(1));
            let cur = self.next_index.get(&from).copied().unwrap_or(LogIndex(1));
            if hint < cur {
                self.next_index.insert(from, hint.max(LogIndex(1)));
            }
            self.replicate_to(from)
        }
    }

    fn on_read_probe(&mut self, leader: NodeId, term: Term, read_index: LogIndex) -> Vec<Envelope> {
        if term > self.current_term {
            self.become_follower(term, Some(leader));
        }
        if term == self.current_term {
            self.leader_id = Some(leader);
            self.reset_election_timer();
        }
        vec![Envelope::new(
            self.cfg.node_id,
            leader,
            Message::ReadIndexProbeResp {
                term: self.current_term,
                read_index,
            },
        )]
    }

    fn on_read_probe_resp(&mut self, from: NodeId, term: Term, read_index: LogIndex) {
        if term > self.current_term {
            self.become_follower(term, None);
            return;
        }
        if self.role != Role::Leader || term != self.current_term {
            return;
        }
        for pr in self.pending_reads.iter_mut() {
            if pr.read_index == read_index {
                pr.acks.insert(from);
                break;
            }
        }
        let quorum = self.cfg.quorum();
        let mut done: Vec<LogIndex> = Vec::new();
        self.pending_reads.retain(|pr| {
            if pr.acks.len() >= quorum {
                done.push(pr.read_index);
                false
            } else {
                true
            }
        });
        self.completed_reads.extend(done);
    }

    // ----- client API ------------------------------------------------------

    pub fn propose(
        &mut self,
        client_request_id: u128,
        payload: Vec<u8>,
    ) -> (Vec<Envelope>, ProposeStatus) {
        if let Some(&idx) = self.client_index.get(&client_request_id) {
            return (Vec::new(), ProposeStatus::Duplicate { index: idx });
        }
        if self.role != Role::Leader {
            return (
                Vec::new(),
                ProposeStatus::NotLeader {
                    hint: self.leader_id,
                },
            );
        }
        let entry = LogEntry::new(
            self.current_term,
            LogIndex(self.log.last_index().0 + 1),
            client_request_id,
            payload,
        );
        let index = entry.index;
        self.log.append([entry]);
        self.match_index.insert(self.cfg.node_id, index);
        self.remember_client(client_request_id, index);
        // A single-node leader already holds the quorum; multi-node clusters
        // re-run this on every AppendEntriesResp.
        self.advance_commit();

        let peers: Vec<NodeId> = self.cfg.others().collect();
        let mut out = Vec::new();
        for p in peers {
            out.extend(self.replicate_to(p));
        }
        (out, ProposeStatus::Ok { index })
    }

    fn remember_client(&mut self, client_request_id: u128, index: LogIndex) {
        if self.client_index.len() >= self.cfg.client_cache_capacity {
            self.client_index.clear(); // wholesale clear keeps the cache bounded
        }
        self.client_index.insert(client_request_id, index);
    }

    /// Linearizable read. Leader with a live lease serves locally; otherwise a
    /// ReadIndex quorum round is required (lease expiry must fall back —
    /// PRD edge case 2).
    pub fn read(&mut self) -> ReadOutcome {
        if self.role != Role::Leader {
            return ReadOutcome::NotLeader {
                hint: self.leader_id,
            };
        }
        if self.lease_valid() {
            return ReadOutcome::Local {
                index: self.commit_index,
            };
        }
        let read_index = self.commit_index;
        self.pending_reads.push(PendingRead {
            read_index,
            acks: HashSet::from([self.cfg.node_id]),
        });
        let envs = self.to_peers(Message::ReadIndexProbe {
            term: self.current_term,
            read_index,
        });
        ReadOutcome::QuorumRound(envs)
    }

    pub fn lease_valid(&self) -> bool {
        self.role == Role::Leader && self.tick < self.last_quorum_tick + self.cfg.lease_tick
    }

    /// Test/diagnostic view of the raw log (index, term) pairs.
    pub fn log_view(&self) -> Vec<(LogIndex, Term)> {
        self.log.iter().map(|e| (e.index, e.term)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RaftConfig;
    use crate::types::NodeId;

    fn cfg_for(id: u64, n: u64) -> RaftConfig {
        RaftConfig::new(NodeId(id), (1..=n).map(NodeId).collect())
    }

    fn ent(node: &mut RaftNode, term: u64) -> LogIndex {
        // Helper: append directly (test-only) preserving contiguity.
        let idx = node.log.last_index().0 + 1;
        node.log.append([LogEntry::new(
            Term(term),
            LogIndex(idx),
            idx as u128,
            vec![idx as u8],
        )]);
        LogIndex(idx)
    }

    /// A lone node in a 1-node cluster becomes leader immediately after its
    /// first election and can commit alone.
    #[test]
    fn single_node_cluster_self_elects_and_commits() {
        let mut rng = Rng::seed(1);
        let mut node = RaftNode::new(cfg_for(1, 1));
        for _ in 0..100 {
            let out = node.tick_with(&mut rng);
            assert!(out.is_empty()); // no peers to message
            if node.role() == Role::Leader {
                break;
            }
        }
        assert_eq!(node.role(), Role::Leader);
        let (envs, status) = node.propose(7, b"x".to_vec());
        assert!(envs.is_empty());
        assert_eq!(status, ProposeStatus::Ok { index: LogIndex(1) });
        assert_eq!(node.commit_index(), LogIndex(1));
        assert_eq!(node.applied_entries().len(), 1);
    }

    /// Figure-8 rule: a leader must not advance commit over old-term entries
    /// replicated on a majority until a current-term entry commits above them.
    #[test]
    fn commit_requires_current_term_entry() {
        let mut node = RaftNode::new(cfg_for(1, 3));
        // Test-only state construction: leader at term 2.
        node.current_term = Term(2);
        node.role = Role::Leader;
        node.log.append([
            LogEntry::new(Term(1), LogIndex(1), 1, vec![1]),
            LogEntry::new(Term(1), LogIndex(2), 2, vec![2]),
        ]);
        node.match_index.insert(NodeId(1), LogIndex(2));
        node.match_index.insert(NodeId(2), LogIndex(2)); // majority has term-1 entries
        node.match_index.insert(NodeId(3), LogIndex(0));
        node.advance_commit();
        assert_eq!(
            node.commit_index(),
            LogIndex(0),
            "term-1 entries replicated on a majority must not commit at term 2"
        );

        // A current-term entry above them commits and covers the prefix.
        node.log
            .append([LogEntry::new(Term(2), LogIndex(3), 3, vec![3])]);
        node.match_index.insert(NodeId(1), LogIndex(3));
        node.match_index.insert(NodeId(2), LogIndex(3));
        node.advance_commit();
        assert_eq!(node.commit_index(), LogIndex(3));
        assert_eq!(node.last_applied(), LogIndex(3));
        assert_eq!(node.applied_entries().len(), 3);
    }

    /// Vote granting refuses candidates with stale logs (§5.4.1).
    #[test]
    fn vote_requires_up_to_date_log() {
        let mut rng = Rng::seed(3);
        let mut a = RaftNode::new(cfg_for(1, 3));
        ent(&mut a, 1);
        ent(&mut a, 2); // A: last term 2
        a.current_term = Term(2);

        // Candidate at term 3 but stale log (last term 1).
        let out = a.step(Envelope::new(
            NodeId(2),
            NodeId(1),
            Message::RequestVote {
                term: Term(3),
                last_log_index: LogIndex(5),
                last_log_term: Term(1),
            },
        ));
        match &out[0].msg {
            Message::RequestVoteResp { vote_granted, .. } => assert!(!*vote_granted),
            other => panic!("unexpected {other:?}"),
        }
        let _ = &mut rng;

        // Same term 3 but up-to-date log is granted exactly once.
        let out = a.step(Envelope::new(
            NodeId(3),
            NodeId(1),
            Message::RequestVote {
                term: Term(3),
                last_log_index: LogIndex(2),
                last_log_term: Term(2),
            },
        ));
        match &out[0].msg {
            Message::RequestVoteResp { vote_granted, .. } => assert!(*vote_granted),
            other => panic!("unexpected {other:?}"),
        }
        // Second candidate at the same term: vote already spent.
        let out = a.step(Envelope::new(
            NodeId(2),
            NodeId(1),
            Message::RequestVote {
                term: Term(3),
                last_log_index: LogIndex(9),
                last_log_term: Term(9),
            },
        ));
        match &out[0].msg {
            Message::RequestVoteResp { vote_granted, .. } => assert!(!*vote_granted),
            other => panic!("unexpected {other:?}"),
        }
    }

    /// Conflict backtracking: follower short of prev -> hint last+1.
    #[test]
    fn conflict_hint_when_follower_short() {
        let mut b = RaftNode::new(cfg_for(2, 3));
        b.current_term = Term(3);
        let out = b.step(Envelope::new(
            NodeId(1),
            NodeId(2),
            Message::AppendEntries {
                term: Term(3),
                prev_log_index: LogIndex(4),
                prev_log_term: Term(2),
                entries: vec![],
                leader_commit: LogIndex(0),
            },
        ));
        match &out[0].msg {
            Message::AppendEntriesResp {
                success,
                conflict_index,
                ..
            } => {
                assert!(!*success);
                assert_eq!(*conflict_index, Some(LogIndex(1)));
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    /// Duplicate client proposals never double-append.
    #[test]
    fn client_dedup() {
        let mut rng = Rng::seed(4);
        let mut node = RaftNode::new(cfg_for(1, 1));
        for _ in 0..100 {
            node.tick_with(&mut rng);
            if node.role() == Role::Leader {
                break;
            }
        }
        let (_, s1) = node.propose(42, b"a".to_vec());
        assert_eq!(s1, ProposeStatus::Ok { index: LogIndex(1) });
        let (_, s2) = node.propose(42, b"a".to_vec());
        assert_eq!(s2, ProposeStatus::Duplicate { index: LogIndex(1) });
        assert_eq!(node.log().last_index(), LogIndex(1));
    }
}

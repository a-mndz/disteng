//! The SWIM protocol engine: round-robin direct probes, k-way indirect
//! probes before suspicion, incarnation-guarded suspicion/refutation, and
//! gossip piggybacking. Fully deterministic — logical ticks only.

use std::collections::{BTreeMap, BTreeSet};

use crate::member::{Gossip, Member, MemberEvent, NodeId, State};
use crate::message::{Envelope, Message};

#[derive(Debug, Clone)]
pub struct SwimConfig {
    pub probe_interval_ticks: u64,
    pub ping_timeout_ticks: u64,
    pub suspicion_timeout_ticks: u64,
    /// Indirect probe relays per escalation.
    pub indirect_k: usize,
    /// Max gossip entries piggybacked per message.
    pub gossip_fanout: usize,
}

impl Default for SwimConfig {
    fn default() -> Self {
        SwimConfig {
            probe_interval_ticks: 10,
            ping_timeout_ticks: 5,
            suspicion_timeout_ticks: 60,
            indirect_k: 2,
            gossip_fanout: 4,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbeStage {
    Direct,
    Indirect,
}

#[derive(Debug, Clone)]
struct Pending {
    target: NodeId,
    seq: u64,
    stage: ProbeStage,
    sent_tick: u64,
}

pub struct SwimNode {
    cfg: SwimConfig,
    pub self_id: NodeId,
    tick: u64,
    seq: u64,
    incarnation: u64,
    members: BTreeMap<NodeId, Member>,
    /// Round-robin probe order over other members.
    probe_order: Vec<NodeId>,
    probe_pos: usize,
    outstanding: Option<Pending>,
    /// Dissemination store: fresh entries sampled by a rotating cursor with
    /// a TTL (deterministic, diverse piggyback — no FIFO starvation).
    disseminate: Vec<(Gossip, u64)>,
    disseminate_cursor: usize,
    /// Membership events awaiting pickup by the router layer.
    events: Vec<MemberEvent>,
    /// Nodes this node has Confirmed/Left (guards resurrection).
    tombstones: BTreeSet<NodeId>,
}

impl SwimNode {
    pub fn new(self_id: NodeId, cfg: SwimConfig, known: &[NodeId]) -> SwimNode {
        let mut members = BTreeMap::new();
        members.insert(
            self_id,
            Member {
                id: self_id,
                state: State::Alive,
                incarnation: 0,
                suspect_deadline: None,
            },
        );
        for &id in known {
            if id != self_id {
                members.insert(
                    id,
                    Member {
                        id,
                        state: State::Alive,
                        incarnation: 0,
                        suspect_deadline: None,
                    },
                );
            }
        }
        let probe_order: Vec<NodeId> = members
            .keys()
            .copied()
            .filter(|&id| id != self_id)
            .collect();
        SwimNode {
            cfg,
            self_id,
            tick: 0,
            seq: 0,
            incarnation: 0,
            members,
            probe_order,
            probe_pos: 0,
            outstanding: None,
            disseminate: Vec::new(),
            disseminate_cursor: 0,
            events: Vec::new(),
            tombstones: BTreeSet::new(),
        }
    }

    // ----- views ------------------------------------------------------------

    pub fn view(&self) -> Vec<Member> {
        self.members.values().copied().collect()
    }

    pub fn alive(&self) -> Vec<NodeId> {
        self.members
            .values()
            .filter(|m| m.state == State::Alive)
            .map(|m| m.id)
            .collect()
    }

    pub fn member(&self, id: NodeId) -> Option<Member> {
        self.members.get(&id).copied()
    }

    pub fn state_of(&self, id: NodeId) -> Option<State> {
        self.members.get(&id).map(|m| m.state)
    }

    pub fn incarnation_of(&self, id: NodeId) -> Option<u64> {
        self.members.get(&id).map(|m| m.incarnation)
    }

    pub fn take_events(&mut self) -> Vec<MemberEvent> {
        std::mem::take(&mut self.events)
    }

    pub fn logical_tick(&self) -> u64 {
        self.tick
    }

    // ----- clock ------------------------------------------------------------

    pub fn tick(&mut self) -> Vec<Envelope> {
        self.tick += 1;
        let mut out = Vec::new();

        // Outstanding probe escalation / failure.
        if let Some(p) = self.outstanding.clone() {
            let elapsed = self.tick.saturating_sub(p.sent_tick);
            let timeout = match p.stage {
                ProbeStage::Direct => self.cfg.ping_timeout_ticks,
                ProbeStage::Indirect => self.cfg.ping_timeout_ticks * 2,
            };
            if elapsed > timeout {
                match p.stage {
                    ProbeStage::Direct => {
                        // Escalate to k indirect relays.
                        let relays: Vec<NodeId> = self
                            .probe_order
                            .iter()
                            .copied()
                            .filter(|id| {
                                *id != p.target && matches!(self.state_of(*id), Some(State::Alive))
                            })
                            .take(self.cfg.indirect_k)
                            .collect();
                        if relays.is_empty() {
                            self.suspect(p.target);
                            self.outstanding = None;
                        } else {
                            for relay in relays {
                                out.push(self.gossipized(
                                    p.target,
                                    relay,
                                    Message::PingReq {
                                        target: p.target,
                                        seq: p.seq,
                                        gossip: vec![],
                                    },
                                ));
                            }
                            self.outstanding = Some(Pending {
                                stage: ProbeStage::Indirect,
                                sent_tick: self.tick,
                                ..p
                            });
                        }
                    }
                    ProbeStage::Indirect => {
                        self.suspect(p.target);
                        self.outstanding = None;
                    }
                }
            }
        }

        // Round-robin probe cadence (when no probe is outstanding).
        if self.outstanding.is_none()
            && self.tick.is_multiple_of(self.cfg.probe_interval_ticks)
            && !self.probe_order.is_empty()
        {
            // Prefer alive/suspect targets; skip tombstoned.
            let mut tried = 0;
            loop {
                let target = self.probe_order[self.probe_pos % self.probe_order.len()];
                self.probe_pos = (self.probe_pos + 1) % self.probe_order.len();
                tried += 1;
                let eligible = matches!(self.state_of(target), Some(State::Alive | State::Suspect));
                if eligible {
                    self.seq += 1;
                    let seq = self.seq;
                    // Anti-entropy: announce SELF (join propagation) and
                    // the probe target's status, so members unknown to some
                    // peers still spread on every probe round.
                    self.announce(Gossip::Alive {
                        id: self.self_id,
                        incarnation: self.incarnation,
                    });
                    if self.state_of(target) == Some(State::Alive) {
                        let inc = self.incarnation_of(target).unwrap_or(0);
                        self.announce(Gossip::Alive {
                            id: target,
                            incarnation: inc,
                        });
                    }
                    out.push(self.gossipized(
                        target,
                        target,
                        Message::Ping {
                            seq,
                            indirect_for: None,
                            gossip: vec![],
                        },
                    ));
                    self.outstanding = Some(Pending {
                        target,
                        seq,
                        stage: ProbeStage::Direct,
                        sent_tick: self.tick,
                    });
                    break;
                }
                if tried > self.probe_order.len() {
                    break;
                }
            }
        }

        // Suspicion expiry: Suspect -> Confirmed.
        let expired: Vec<NodeId> = self
            .members
            .values()
            .filter(|m| {
                m.state == State::Suspect
                    && m.suspect_deadline.map(|d| d <= self.tick).unwrap_or(false)
            })
            .map(|m| m.id)
            .collect();
        for id in expired {
            self.confirm(id);
        }

        // Pure gossip spray when the queue is backed up (keeps dissemination
        // O(log N) even without probe traffic).
        if self.disseminate.len() > self.cfg.gossip_fanout * 2 {
            let gossip = self.pop_gossip(u16::MAX as usize);
            if !gossip.is_empty() {
                let peers: Vec<NodeId> = self
                    .probe_order
                    .iter()
                    .copied()
                    .filter(|id| !self.tombstones.contains(id))
                    .collect();
                if let Some(&peer) = peers.first() {
                    out.push(Envelope::new(
                        self.self_id,
                        peer,
                        Message::Gossip { gossip },
                    ));
                }
            }
        }

        out
    }

    // ----- message handling ---------------------------------------------------

    pub fn step(&mut self, env: Envelope) -> Vec<Envelope> {
        let from = env.from;
        match env.msg {
            Message::Ping {
                seq,
                indirect_for,
                gossip,
            } => {
                self.apply_gossip(gossip);
                // Direct pings ack the PINGER; indirect pings ack the
                // original prober recorded in `indirect_for`.
                let reply_to = indirect_for.unwrap_or(from);
                vec![self.gossipized(
                    from,
                    reply_to,
                    Message::Ack {
                        seq,
                        gossip: vec![],
                    },
                )]
            }
            Message::Ack { seq, gossip } => {
                self.apply_gossip(gossip);
                if let Some(p) = &self.outstanding {
                    if p.seq == seq {
                        // Reachable: clear suspicion if any.
                        let target = p.target;
                        self.outstanding = None;
                        if self.state_of(target) == Some(State::Suspect) {
                            self.revive(target);
                        }
                    }
                }
                Vec::new()
            }
            Message::PingReq {
                target,
                seq,
                gossip,
            } => {
                self.apply_gossip(gossip);
                if target != self.self_id {
                    vec![self.gossipized(
                        target,
                        target,
                        Message::Ping {
                            seq,
                            indirect_for: Some(from),
                            gossip: vec![],
                        },
                    )]
                } else {
                    Vec::new()
                }
            }
            Message::Gossip { gossip } => {
                self.apply_gossip(gossip);
                Vec::new()
            }
        }
    }

    // ----- state transitions ---------------------------------------------------

    fn gossipized(&mut self, _peer: NodeId, to: NodeId, mut msg: Message) -> Envelope {
        let g = self.pop_gossip(self.cfg.gossip_fanout);
        match &mut msg {
            Message::Ping { gossip, .. } => *gossip = g,
            Message::Ack { gossip, .. } => *gossip = g,
            Message::PingReq { gossip, .. } => *gossip = g,
            Message::Gossip { gossip } => *gossip = g,
        }
        Envelope::new(self.self_id, to, msg)
    }

    /// Sample up to `max` fresh entries starting at the rotating cursor —
    /// every message carries a diverse window; no entry starves.
    fn pop_gossip(&mut self, max: usize) -> Vec<Gossip> {
        if self.disseminate.is_empty() {
            return Vec::new();
        }
        let ttl = self.cfg.suspicion_timeout_ticks * 5;
        let mut out = Vec::new();
        let n = self.disseminate.len();
        let mut scanned = 0usize;
        while out.len() < max && scanned < n {
            let idx = self.disseminate_cursor % n;
            self.disseminate_cursor = (self.disseminate_cursor + 1) % n.max(1);
            scanned += 1;
            let (g, born) = self.disseminate[idx];
            if self.tick.saturating_sub(born) <= ttl {
                out.push(g);
                if out.len() >= max {
                    break;
                }
            }
        }
        out
    }

    fn announce(&mut self, g: Gossip) {
        // Bounded dissemination memory (RULES: bounded everywhere); dedupe
        // identical fresh entries so probe-driven announcements don't flood.
        let ttl = self.cfg.suspicion_timeout_ticks * 5;
        if self
            .disseminate
            .iter()
            .any(|(e, born)| *e == g && self.tick.saturating_sub(*born) <= ttl)
        {
            return;
        }
        if self.disseminate.len() >= 256 {
            self.disseminate.remove(0);
            self.disseminate_cursor = self.disseminate_cursor.saturating_sub(1);
        }
        self.disseminate.push((g, self.tick));
    }

    fn set_member(&mut self, id: NodeId, state: State, incarnation: u64) -> Option<Member> {
        let m = self.members.get_mut(&id)?;
        let changed = m.state != state || m.incarnation != incarnation;
        *m = Member {
            id,
            state,
            incarnation,
            suspect_deadline: None,
        };
        changed.then_some(*m)
    }

    fn emit(&mut self, ev: MemberEvent) {
        self.events.push(ev);
    }

    fn suspect(&mut self, id: NodeId) {
        if id == self.self_id || self.tombstones.contains(&id) {
            return;
        }
        let Some(m) = self.members.get(&id).copied() else {
            return;
        };
        if matches!(m.state, State::Confirmed | State::Left) {
            return; // never resurrect via suspicion
        }
        let inc = m.incarnation;
        let deadline = self.tick + self.cfg.suspicion_timeout_ticks;
        if let Some(mm) = self.members.get_mut(&id) {
            let was_suspect = mm.state == State::Suspect;
            mm.state = State::Suspect;
            // Arm the deadline only on the Alive->Suspect transition;
            // repeated failed probes must not push it out forever.
            if !was_suspect {
                mm.suspect_deadline = Some(deadline);
            }
        }
        self.announce(Gossip::Suspect {
            id,
            incarnation: inc,
        });
        self.emit(MemberEvent::Suspect(id));
    }

    fn revive(&mut self, id: NodeId) {
        if let Some(m) = self.members.get_mut(&id) {
            m.state = State::Alive;
            m.suspect_deadline = None;
        }
        let inc = self.incarnation_of(id).unwrap_or(0);
        self.announce(Gossip::Alive {
            id,
            incarnation: inc,
        });
        self.emit(MemberEvent::Alive(id));
    }

    fn confirm(&mut self, id: NodeId) {
        if id == self.self_id {
            return;
        }
        let Some(m) = self.members.get_mut(&id) else {
            return;
        };
        let inc = m.incarnation;
        m.state = State::Confirmed;
        m.suspect_deadline = None;
        self.tombstones.insert(id);
        self.announce(Gossip::Confirm {
            id,
            incarnation: inc,
        });
        self.emit(MemberEvent::Confirmed(id));
    }

    fn refute_self(&mut self) {
        self.incarnation += 1;
        if let Some(m) = self.members.get_mut(&self.self_id) {
            m.incarnation = self.incarnation;
            m.state = State::Alive;
            m.suspect_deadline = None;
        }
        let g = Gossip::Alive {
            id: self.self_id,
            incarnation: self.incarnation,
        };
        self.announce(g);
    }

    fn apply_gossip(&mut self, gossip: Vec<Gossip>) {
        for g in gossip {
            let id = g.id();
            if id == self.self_id {
                if let Gossip::Suspect { incarnation, .. } = g {
                    if incarnation >= self.incarnation {
                        self.refute_self();
                    }
                }
                continue;
            }
            match g {
                Gossip::Alive { id, incarnation } => {
                    if self.tombstones.contains(&id) {
                        continue; // no resurrection after Confirm/Left
                    }
                    if let Some(m) = self.members.get(&id) {
                        // Only a STRICTLY greater incarnation revives a
                        // Suspect (refutation path bumps incarnation). An
                        // equal-incarnation Alive is stale info and must not
                        // reset anyone's suspicion deadline.
                        let was_alive = m.state == State::Alive;
                        let revive = incarnation > m.incarnation
                            || (incarnation == m.incarnation && was_alive);
                        if revive {
                            self.set_member(id, State::Alive, incarnation);
                            if !was_alive {
                                self.emit(MemberEvent::Alive(id));
                            }
                        }
                    } else {
                        self.add_member(id);
                        self.set_member(id, State::Alive, incarnation);
                        self.emit(MemberEvent::Alive(id));
                    }
                }
                Gossip::Suspect { id, incarnation } => {
                    if self.tombstones.contains(&id) {
                        continue;
                    }
                    if let Some(m) = self.members.get(&id) {
                        // Equal incarnation is enough: a suspicion at the
                        // same incarnation is newer information than Alive.
                        if incarnation >= m.incarnation && m.state == State::Alive {
                            self.set_member(id, State::Suspect, incarnation);
                            if let Some(mm) = self.members.get_mut(&id) {
                                mm.suspect_deadline =
                                    Some(self.tick + self.cfg.suspicion_timeout_ticks);
                            }
                            self.emit(MemberEvent::Suspect(id));
                        }
                    }
                }
                Gossip::Confirm { id, incarnation } => {
                    if let Some(m) = self.members.get(&id) {
                        if incarnation >= m.incarnation {
                            self.set_member(id, State::Confirmed, incarnation);
                            self.tombstones.insert(id);
                            self.emit(MemberEvent::Confirmed(id));
                        }
                    }
                }
                Gossip::Left { id, incarnation } => {
                    if let Some(m) = self.members.get(&id) {
                        if incarnation >= m.incarnation {
                            self.set_member(id, State::Left, incarnation);
                            self.tombstones.insert(id);
                            self.emit(MemberEvent::Left(id));
                        }
                    }
                }
            }
        }
    }

    fn add_member(&mut self, id: NodeId) {
        if let std::collections::btree_map::Entry::Vacant(e) = self.members.entry(id) {
            e.insert(Member {
                id,
                state: State::Alive,
                incarnation: 0,
                suspect_deadline: None,
            });
            self.probe_order.push(id);
        }
    }

    /// FNV-1a over the member view (test determinism / convergence checks).
    pub fn view_hash(&self) -> u64 {
        let mut h: u64 = 0xCBF2_9CE4_8422_2325;
        let mut mix = |bytes: &[u8]| {
            for &b in bytes {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01B3);
            }
        };
        for m in self.members.values() {
            mix(&m.id.to_le_bytes());
            let state_code = match m.state {
                State::Alive => 0u8,
                State::Suspect => 1,
                State::Confirmed => 2,
                State::Left => 3,
            };
            mix(&[m.incarnation as u8, state_code]);
        }
        h
    }
}

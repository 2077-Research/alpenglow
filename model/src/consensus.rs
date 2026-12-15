// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Weighted, honest-chain Votor events from the audited scheduler.
use super::*;
use Certificate::*;
use Message::*;

// Encodings in consensus.csv are stable even if the event queue changes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Certificate {
    Fallback = 0,
    Notar = 1,
    Fast = 2,
    Final = 3,
}
#[derive(Clone, Copy)]
pub(super) enum Message {
    Vote,
    FinalVote,
    Cert(Certificate),
}
impl Message {
    fn trace_id(self) -> usize {
        match self {
            Vote => 0,
            FinalVote => 1,
            Cert(c) => c as usize + 2,
        }
    }
}

#[derive(Clone, Copy)]
struct Proof {
    witness: usize,
    bytes: Time,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum VoteState {
    #[default]
    WaitingForBlock,
    Skipped,
    Pending,
    Voted,
}

#[derive(Clone, Default)]
pub(super) struct Node {
    votes: u64,
    finals: u64,
    vote: VoteState,
    pub parent_ready: bool,
    certs: [bool; 4],
    earliest: [Time; 4],
    proof: Option<Proof>,
}

impl Node {
    fn has(&self, c: Certificate) -> bool {
        self.certs[c as usize]
    }
    pub fn proof_bytes(&self) -> Time {
        self.proof.expect("certified block").bytes
    }
}

impl Model {
    fn cert_size(&self, c: Certificate) -> Time {
        self.bitmap_bytes
            + match c {
                Fallback => 170,
                Notar | Fast => 168,
                Final => 136,
            }
    }

    #[inline]
    pub fn serial(&self, v: usize, bytes: Time) -> Time {
        (bytes * 8_000_000_000 + self.bandwidth[v] - 1) / self.bandwidth[v]
    }
    pub fn reserve(&mut self, h: usize, v: usize, bytes: Time) -> Time {
        let start = self.now.max(self.free[v]);
        self.free[v] = start + self.serial(v, bytes);
        let s = &mut self.slots[h];
        s.peak = s.peak.max(start - self.now);
        s.bytes += bytes;
        start
    }
    pub fn enqueue(&mut self, t: Time, e: Event) {
        debug_assert!(t >= self.now);
        self.clock.push(t, e);
    }
    pub fn log(&mut self, op: char, h: usize, v: usize, from: usize, k: usize, bytes: Time) {
        if let Some(out) = &mut self.trace {
            writeln!(out, "{},{op},{h},{v},{from},{k},{bytes}", self.now).unwrap();
        }
    }
    fn broadcast(&mut self, h: usize, v: usize, msg: Message) {
        let bytes = match msg {
            Vote => 152,
            FinalVote => 120,
            Cert(c) => self.cert_size(c),
        };
        self.log('S', h, v, v, msg.trace_id(), bytes);
        // Charge every destination even when its delivery can no longer affect consensus.
        let start = self.reserve(h, v, self.n as Time * bytes);
        for dst in 0..self.n {
            if (h as i32) < self.proof_tip[dst] {
                continue;
            }
            let node = &mut self.slots[h].nodes[dst];
            match msg {
                Vote if node.has(Fast) && node.has(Notar) && node.has(Fallback) => continue,
                FinalVote if node.has(Final) => continue,
                Cert(c) if node.has(c) => continue,
                _ => {}
            }
            let at =
                start + self.serial(v, (dst + 1) as Time * bytes) + self.delay[v * self.n + dst];
            if let Cert(c) = msg {
                let earliest = &mut self.slots[h].nodes[dst].earliest[c as usize];
                if *earliest != 0 && *earliest <= at {
                    continue;
                }
                *earliest = at;
            }
            self.enqueue(at, Event::new(h, dst, Kind::Receive(v as u16, msg)));
        }
    }
    fn vote_if_ready(&mut self, start: usize, v: usize) {
        for h in start..self.slots.len() {
            let slot = &self.slots[h];
            if slot.nodes[v].vote != VoteState::Pending || self.obsolete(h, v) {
                break;
            }
            if h > 0 {
                let parent = &self.slots[h - 1].nodes[v];
                let ready = if is_handoff(h) {
                    parent.parent_ready
                } else {
                    parent.vote == VoteState::Voted
                };
                if !ready {
                    break;
                }
            }
            let slot = &mut self.slots[h];
            slot.nodes[v].vote = VoteState::Voted;
            slot.replicas[v].first_vote = self.now;
            self.broadcast(h, v, Vote);
            // Whichever arrives second, our vote or the notarization, triggers FinalVote.
            if self.slots[h].nodes[v].has(Notar) {
                self.broadcast(h, v, FinalVote);
            }
        }
    }

    fn obsolete(&self, h: usize, v: usize) -> bool {
        (h as i32) / (WINDOW as i32) < self.highest[v] / WINDOW as i32
    }

    fn parent(&mut self, h: usize, v: usize) {
        let x = &mut self.slots[h].nodes[v];
        if x.parent_ready {
            return;
        }
        x.parent_ready = true;
        let next = h + 1;
        if is_handoff(next) && next < self.slots.len() {
            self.vote_if_ready(next, v);
            if self.slots[next].leader == v {
                self.parent_ready(next);
            }
        }
    }
    fn try_proof(&mut self, h: usize, v: usize) {
        let x = &self.slots[h].nodes[v];
        if x.vote == VoteState::WaitingForBlock || x.proof.is_some() {
            return;
        }
        let mut proof = if x.has(Fast) {
            Proof {
                witness: h,
                bytes: self.cert_size(Fast),
            }
        } else if x.has(Final) && x.has(Notar) {
            Proof {
                witness: h,
                bytes: self.cert_size(Final) + self.cert_size(Notar),
            }
        } else if let Some(mut child) = self.slots.get(h + 1).and_then(|s| s.nodes[v].proof) {
            child.bytes += self.link_bytes;
            child
        } else {
            return;
        };
        for j in (0..=h).rev() {
            let a = &mut self.slots[j].nodes[v];
            if a.vote == VoteState::WaitingForBlock || a.proof.is_some() {
                break;
            }
            a.proof = Some(proof);
            if v == self.observer {
                self.slots[j].final_at = self.now;
            }
            self.parent(j, v);
            self.proved(j, v, proof.witness, proof.bytes);
            proof.bytes += self.link_bytes;
        }
        while ((self.proof_tip[v] + 1) as usize) < self.slots.len()
            && self.slots[(self.proof_tip[v] + 1) as usize].nodes[v]
                .proof
                .is_some()
        {
            self.proof_tip[v] += 1;
        }
    }
    pub fn available(&mut self, h: usize, v: usize) {
        let slot = &mut self.slots[h];
        slot.replicas[v].executed_at = self.now;
        let eligible = h as i32 > self.highest[v];
        slot.nodes[v].vote = if eligible {
            VoteState::Pending
        } else {
            VoteState::Skipped
        };
        self.log('B', h, v, v, 0, 0);
        if eligible {
            self.vote_if_ready(h, v);
        }
        self.try_proof(h, v);
    }
    fn accept(&mut self, h: usize, v: usize, k: Certificate) {
        let cert = &mut self.slots[h].nodes[v].certs[k as usize];
        if *cert {
            return;
        }
        *cert = true;
        if matches!(k, Fallback | Notar | Fast) {
            self.parent(h, v);
        }
        if !self.obsolete(h, v) {
            if k == Notar && self.slots[h].nodes[v].vote == VoteState::Voted {
                self.broadcast(h, v, FinalVote);
            }
            if matches!(k, Fast | Final) {
                self.highest[v] = self.highest[v].max(h as i32);
            }
            self.broadcast(h, v, Cert(k));
        }
        self.try_proof(h, v);
    }
    pub fn consensus(&mut self, h: usize, v: usize, from: usize, msg: Message) {
        if (h as i32) < self.proof_tip[v] {
            return;
        }
        self.log('R', h, v, from, msg.trace_id(), 0);
        let weight = self.stakes[from];
        match msg {
            Vote => {
                let node = &mut self.slots[h].nodes[v];
                let before = node.votes;
                node.votes += weight;
                let after = node.votes;
                if before < self.quorum && after >= self.quorum {
                    self.accept(h, v, Fallback);
                    self.accept(h, v, Notar);
                }
                if before < self.fast_quorum && after >= self.fast_quorum {
                    self.accept(h, v, Fast);
                }
            }
            FinalVote => {
                let node = &mut self.slots[h].nodes[v];
                let before = node.finals;
                node.finals += weight;
                if before < self.quorum && node.finals >= self.quorum {
                    self.accept(h, v, Final);
                }
            }
            Cert(k) => self.accept(h, v, k),
        }
    }
}

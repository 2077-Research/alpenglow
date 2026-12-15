// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Weighted, honest-chain Votor events from the audited scheduler.
use super::*;
use Kind::*;
impl Node {
    fn has(&self, certificate: Kind) -> bool {
        self.certs[certificate as usize - Fallback as usize]
    }
}

impl Model {
    fn wire_size(&self, kind: Kind) -> Time {
        match kind {
            Vote => 152,
            FinalVote => 120,
            Fallback => 170 + self.bitmap_bytes,
            Notar | Fast => 168 + self.bitmap_bytes,
            Final => 136 + self.bitmap_bytes,
            Checkpoint => CHECKPOINT_BYTES,
            _ => unreachable!("only votes and certificates are broadcast"),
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
    pub(super) fn broadcast(&mut self, h: usize, v: usize, k: Kind) {
        let bytes = self.wire_size(k);
        let kind = k as usize;
        if kind <= Final as usize {
            self.log('S', h, v, v, kind, bytes);
        }
        let start = self.reserve(h, v, self.n as Time * bytes);
        for dst in 0..self.n {
            let node = &self.slots[h].nodes[dst];
            if kind <= Final as usize && (h as i32) < self.proof_tip[dst] {
                continue;
            }
            if k == Vote && node.has(Fast) && node.has(Notar) && node.has(Fallback) {
                continue;
            }
            if k == FinalVote && node.has(Final) {
                continue;
            }
            let at =
                start + self.serial(v, (dst + 1) as Time * bytes) + self.delay[v * self.n + dst];
            if (Fallback as usize..=Final as usize).contains(&kind) {
                let i = kind - Fallback as usize;
                let node = &mut self.slots[h].nodes[dst];
                if node.certs[i] || (node.earliest[i] != 0 && node.earliest[i] <= at) {
                    continue;
                }
                node.earliest[i] = at;
            }
            self.enqueue(at, Event::new(h, dst, v, k, 0));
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
                let ready = if h % WINDOW == 0 {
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
        if next % WINDOW == 0 && next < self.slots.len() {
            self.vote_if_ready(next, v);
            if self.slots[next].leader == v {
                self.parent_ready(next);
            }
        }
    }
    fn try_proof(&mut self, h: usize, v: usize) {
        let x = &self.slots[h].nodes[v];
        if x.vote == VoteState::WaitingForBlock || x.witness >= 0 {
            return;
        }
        let (witness, mut bytes) = if x.has(Fast) {
            (h as i32, self.wire_size(Fast))
        } else if x.has(Final) && x.has(Notar) {
            (h as i32, self.wire_size(Final) + self.wire_size(Notar))
        } else if let Some(child) = self
            .slots
            .get(h + 1)
            .map(|s| &s.nodes[v])
            .filter(|c| c.witness >= 0)
        {
            (child.witness, child.proof_bytes + self.link_bytes)
        } else {
            return;
        };
        for j in (0..=h).rev() {
            let a = &mut self.slots[j].nodes[v];
            if a.vote == VoteState::WaitingForBlock || a.witness >= 0 {
                break;
            }
            a.witness = witness;
            a.proof_bytes = bytes;
            if v == self.observer {
                self.slots[j].final_at = self.now;
            }
            self.parent(j, v);
            self.proved(j, v, witness as usize, bytes);
            bytes += self.link_bytes;
        }
        while ((self.proof_tip[v] + 1) as usize) < self.slots.len()
            && self.slots[(self.proof_tip[v] + 1) as usize].nodes[v].witness >= 0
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
    fn accept(&mut self, h: usize, v: usize, k: Kind) {
        let cert = &mut self.slots[h].nodes[v].certs[k as usize - Fallback as usize];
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
            self.broadcast(h, v, k);
        }
        self.try_proof(h, v);
    }
    pub fn consensus(&mut self, e: Event) {
        let (h, v, from) = (e.h as usize, e.to as usize, e.from as usize);
        if (h as i32) < self.proof_tip[v] {
            return;
        }
        self.log('R', h, v, from, e.kind as usize, 0);
        let weight = self.stakes[from];
        match e.kind {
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
            k => self.accept(h, v, k),
        }
    }
}

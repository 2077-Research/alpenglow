// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Weighted, honest-chain Votor events from the audited scheduler.
use super::*;
use Kind::*;
impl Model {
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
    pub fn broadcast(&mut self, h: usize, v: usize, k: Kind, bytes: Time) {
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
            if k == Vote && node.certs[2] && node.certs[1] && node.certs[0] {
                continue;
            }
            if k == FinalVote && node.certs[3] {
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
    fn slow_vote(&mut self, h: usize, v: usize) {
        let x = &mut self.slots[h].nodes[v];
        if x.voted && x.certs[1] && !x.slow {
            x.slow = true;
            self.broadcast(h, v, FinalVote, self.wire[1]);
        }
    }
    fn vote_if_ready(&mut self, start: usize, v: usize) {
        for h in start..self.slots.len() {
            let x = &self.slots[h].nodes[v];
            if !x.pending || x.voted || (h as i32) < self.highest[v] / 4 * 4 {
                break;
            }
            if h > 0 {
                let parent = &self.slots[h - 1].nodes[v];
                if !(if h % 4 == 0 {
                    parent.parent_ready
                } else {
                    parent.voted
                }) {
                    break;
                }
            }
            let x = &mut self.slots[h].nodes[v];
            x.voted = true;
            x.pending = false;
            self.heights[h].replicas[v].first_vote = self.now;
            self.broadcast(h, v, Vote, self.wire[0]);
            self.slow_vote(h, v);
        }
    }
    fn parent(&mut self, h: usize, v: usize) {
        let x = &mut self.slots[h].nodes[v];
        if x.parent_ready {
            return;
        }
        x.parent_ready = true;
        if (h + 1) % 4 == 0 && h + 1 < self.slots.len() {
            self.vote_if_ready(h + 1, v);
            self.parent_changed(h + 1, v);
        }
    }
    fn try_proof(&mut self, h: usize, v: usize) {
        let x = &self.slots[h].nodes[v];
        if !x.decoded || x.witness >= 0 {
            return;
        }
        let (witness, mut bytes) = if x.certs[2] {
            (h as i32, self.wire[4])
        } else if x.certs[3] && x.certs[1] {
            (h as i32, self.wire[5] + self.wire[3])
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
            if !a.decoded || a.witness >= 0 {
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
        let x = &mut self.slots[h].nodes[v];
        assert!(!x.decoded);
        x.decoded = true;
        if v == self.observer {
            self.slots[h].block = self.now;
        }
        self.log('B', h, v, v, 0, 0);
        if h as i32 > self.highest[v] {
            self.slots[h].nodes[v].pending = true;
            self.vote_if_ready(h, v);
        }
        self.try_proof(h, v);
        if (h + 1) % 4 == 0 {
            self.start_next();
        }
    }
    fn accept(&mut self, h: usize, v: usize, k: Kind) {
        let cert = &mut self.slots[h].nodes[v].certs[k as usize - 2];
        if *cert {
            return;
        }
        *cert = true;
        if matches!(k, Fallback | Notar | Fast) {
            self.parent(h, v);
        }
        if h as i32 >= self.highest[v] / 4 * 4 {
            if k == Notar {
                self.slow_vote(h, v);
            }
            if matches!(k, Fast | Final) {
                self.highest[v] = self.highest[v].max(h as i32);
            }
            self.broadcast(h, v, k, self.wire[k as usize]);
        }
        self.try_proof(h, v);
    }
    pub fn consensus(&mut self, e: Event) {
        let (h, v, from) = (e.h as usize, e.to as usize, e.from as usize);
        if (h as i32) < self.proof_tip[v] {
            return;
        }
        self.log('R', h, v, from, e.kind as usize, 0);
        match e.kind {
            Vote => {
                self.slots[h].nodes[v].votes += self.stakes[from];
                let votes = self.slots[h].nodes[v].votes;
                if votes >= (3 * self.total).div_ceil(5) {
                    self.accept(h, v, Fallback);
                    self.accept(h, v, Notar);
                }
                if votes >= (4 * self.total).div_ceil(5) {
                    self.accept(h, v, Fast);
                }
            }
            FinalVote => {
                self.slots[h].nodes[v].finals += self.stakes[from];
                if self.slots[h].nodes[v].finals >= (3 * self.total).div_ceil(5) {
                    self.accept(h, v, Final);
                }
            }
            k => self.accept(h, v, k),
        }
    }
}

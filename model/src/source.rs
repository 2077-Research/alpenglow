// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Four streaming erasure-coded groups per block, with serial follower replay.
use super::*;
use Kind::*;
impl Model {
    pub(super) fn client_link(&self, v: usize) -> Time {
        500_000 + self.geography[v]
    }
    pub fn proved(&mut self, h: usize, v: usize, witness: usize, proof: Time) {
        self.log('P', h, v, witness, 0, proof);
        if v != self.observer {
            return;
        }
        let bytes = SOURCE_BYTES + proof;
        let begin = self.reserve(h, v, bytes);
        self.slots[h].received = begin + self.serial(v, bytes) + self.access;
    }
    pub(super) fn submission_delay(&self, leader: usize) -> Time {
        self.client_link(leader) + (leader + 1) as Time * 1024
    }

    pub(super) fn propose(&mut self, h: usize) {
        let at = self.now.max(self.slots[h].ready);
        self.enqueue(at, Event::new(h, 0, 0, Propose, 0));
    }

    // Inside a window the seal opens the next slot. At a handoff the
    // incoming leader opens it upon replay of the parent.
    fn sealed(&mut self, h: usize) {
        let next = h + 1;
        if next < self.slots.len() && next % WINDOW != 0 {
            self.propose(next);
        }
    }

    pub(super) fn parent_ready(&mut self, h: usize) {
        // Evidence can arrive before the incoming leader starts production.
        if self.slots[h].start >= 0 {
            self.schedule_seal(h);
        }
    }

    fn schedule_seal(&mut self, h: usize) {
        let start = if self.reference_handoff {
            self.now
        } else {
            self.slots[h].start
        };
        let seal = self.now.max(start + self.duration);
        self.enqueue(seal, Event::new(h, 0, 0, Release, GROUPS - 1));
    }

    fn replay(&mut self, h: usize, v: usize) {
        if h >= self.slots.len() {
            return;
        }
        if h > 0 && self.slots[h - 1].replicas[v].executed_at < 0 {
            return;
        }
        let r = &mut self.slots[h].replicas[v];
        if r.busy || r.executed == GROUPS || r.available & (1 << r.executed) == 0 {
            return;
        }
        r.busy = true;
        if r.executed == 0 {
            r.first_replay = self.now;
        }
        let cost = if v == self.slots[h].leader {
            0
        } else {
            self.group_replay
        };
        self.enqueue(self.now + cost, Event::new(h, v, 0, ReplayDone, 0));
    }
    fn receive_shred(&mut self, h: usize, v: usize, g: usize) {
        let count = &mut self.slots[h].replicas[v].shards[g];
        *count += 1;
        if *count as usize == SHREDS / 2 {
            self.receive_group(h, v, g);
        }
    }

    fn receive_group(&mut self, h: usize, v: usize, g: usize) {
        let r = &mut self.slots[h].replicas[v];
        r.available |= 1 << g;
        if r.available == (1 << GROUPS) - 1 && r.decoded < 0 {
            r.decoded = self.now;
        }
        self.replay(h, v);
    }
    fn admit(&mut self, h: usize, leader: usize) {
        let travel = self.submission_delay(leader);
        for _ in 0..62 {
            let Some(p) = self.probes.get_mut(self.next_probe) else {
                break;
            };
            if p.client_start + travel > self.now {
                break;
            }
            p.slot = h;
            p.at_leader = p.client_start + travel;
            p.admitted = self.now;
            self.next_probe += 1;
        }
    }
    fn release(&mut self, h: usize, g: usize) {
        let leader = self.slots[h].leader;
        self.admit(h, leader);
        if g == GROUPS - 1 {
            self.slots[h].seal = self.now;
            self.send_promise(h, leader);
        }
        let begin = self.reserve(h, leader, SHREDS as Time * SHRED_BYTES);
        if g == 0 {
            self.slots[h].first_shred = begin;
        }
        self.receive_group(h, leader, g);
        for i in 0..SHREDS {
            let dst = self.slots[h].relay[g * SHREDS + i] as usize;
            let at = begin
                + self.serial(leader, (i + 1) as Time * SHRED_BYTES)
                + self.delay[leader * self.n + dst];
            self.enqueue(at, Event::new(h, dst, leader, Direct, g));
        }
    }
    fn send_promise(&mut self, h: usize, leader: usize) {
        let bytes = 136 + SOURCE_BYTES;
        let begin = self.reserve(h, leader, bytes);
        self.slots[h].promise = begin + self.serial(leader, bytes) + self.client_link(leader);
    }

    fn start(&mut self, h: usize) {
        self.slots[h].start = self.now;
        for g in 0..GROUPS - 1 {
            self.enqueue(
                self.now + (g + 1) as Time * self.duration / GROUPS as Time,
                Event::new(h, 0, 0, Release, g),
            );
        }
        let leader = self.slots[h].leader;
        if h == 0 || h % WINDOW != 0 || self.slots[h - 1].nodes[leader].parent_ready {
            self.schedule_seal(h);
        }
    }
    pub fn event(&mut self, e: Event) {
        let (h, v, g) = (e.h as usize, e.to as usize, e.slice as usize);
        match e.kind {
            Propose => self.start(h),
            Release => {
                self.release(h, g);
                if g == GROUPS - 1 {
                    self.sealed(h);
                }
            }
            Direct => {
                let leader = self.slots[h].leader;
                if v != leader {
                    self.receive_shred(h, v, g);
                }
                let destinations = self.n - if v == leader { 1 } else { 2 };
                let begin = self.reserve(h, v, destinations as Time * SHRED_BYTES);
                let mut position = 0;
                for dst in 0..self.n {
                    if dst == v || dst == leader {
                        continue;
                    }
                    position += 1;
                    if self.slots[h].replicas[dst].available & (1 << g) != 0 {
                        continue;
                    }
                    let at = begin
                        + self.serial(v, position * SHRED_BYTES)
                        + self.delay[v * self.n + dst];
                    self.enqueue(at, Event::new(h, dst, v, Forward, g));
                }
            }
            Forward => self.receive_shred(h, v, g),
            ReplayDone => {
                let r = &mut self.slots[h].replicas[v];
                r.busy = false;
                r.executed += 1;
                if r.executed == GROUPS {
                    self.available(h, v);
                    let next = h + 1;
                    if next < self.slots.len() && next % WINDOW == 0 && self.slots[next].leader == v
                    {
                        self.propose(next);
                    }
                    self.replay(next, v);
                } else {
                    self.replay(h, v);
                }
            }
            _ => self.consensus(e),
        }
    }
}

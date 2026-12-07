// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Four streaming erasure-coded groups per block, with serial follower replay.
use super::*;
use Kind::*;
impl Model {
    pub(super) fn client_link(&self, v: usize) -> Time {
        if self.role == Role::Lan {
            500_000
        } else {
            500_000 + self.geography[v]
        }
    }
    pub fn proved(&mut self, h: usize, v: usize, witness: usize, proof: Time) {
        self.log('P', h, v, witness, 0, proof);
        if self.role == Role::Lan {
            self.upload(h, v, proof);
        }
        if v != self.observer {
            return;
        }
        let bytes = self.receipt_size(h, v, proof);
        let begin = self.reserve(h, v, bytes);
        self.slots[h].received = begin + self.serial(v, bytes) + self.access;
    }
    fn finish(&mut self, h: usize, v: usize) {
        self.heights[h].replicas[v].executed_at = self.now;
        self.available(h, v);
    }
    pub fn start_next(&mut self) {
        let h = self.next_slot;
        if h >= self.slots.len() {
            return;
        }
        let leader = self.draws[h].leader;
        if h > 0
            && (self.heights[h - 1].seal < 0
                || (h % 4 == 0
                    && if self.role == Role::Wan {
                        !self.slots[h - 1].nodes[leader].parent_ready
                    } else {
                        self.heights[h - 1].replicas[leader].executed_at < 0
                    }))
        {
            return;
        }
        self.next_slot += 1;
        self.enqueue(
            self.now.max(self.slots[h].ready),
            Event::new(h, 0, 0, Propose, 0),
        );
    }
    pub fn parent_changed(&mut self, h: usize, v: usize) {
        if v != self.draws[h].leader {
            return;
        }
        if self.role == Role::Wan {
            self.start_next();
            return;
        }
        if self.slots[h].start >= 0 {
            self.schedule_final(h);
        }
    }
    fn schedule_final(&mut self, h: usize) {
        if self.heights[h].final_scheduled {
            return;
        }
        if h != 0 && h % 4 == 0 && !self.slots[h - 1].nodes[self.draws[h].leader].parent_ready {
            return;
        }
        self.heights[h].final_scheduled = true;
        let seal = if self.reference_handoff {
            self.now + self.duration
        } else {
            self.now.max(self.slots[h].start + self.duration)
        };
        self.enqueue(seal, Event::new(h, 0, 0, Release, GROUPS - 1));
    }
    fn replay(&mut self, h: usize, v: usize) {
        if h >= self.heights.len() {
            return;
        }
        if h > 0 && self.heights[h - 1].replicas[v].executed_at < 0 {
            return;
        }
        let r = &mut self.heights[h].replicas[v];
        if r.busy || r.executed == GROUPS || r.available & (1 << r.executed) == 0 {
            return;
        }
        r.busy = true;
        if r.executed == 0 {
            r.first_replay = self.now;
        }
        let cost = if v == self.draws[h].leader {
            0
        } else {
            self.duration * self.percent / (100 * GROUPS as Time)
        };
        self.enqueue(self.now + cost, Event::new(h, v, 0, ReplayDone, 0));
    }
    fn receive_group(&mut self, h: usize, v: usize, g: usize) {
        let r = &mut self.heights[h].replicas[v];
        r.available |= 1 << g;
        if r.available == (1 << GROUPS) - 1 && r.decoded < 0 {
            r.decoded = self.now;
        }
        self.replay(h, v);
    }
    fn admit(&mut self, h: usize, leader: usize) {
        let travel = self.client_link(leader) + (leader + 1) as Time * 1024;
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
        let leader = self.draws[h].leader;
        self.admit(h, leader);
        if g == GROUPS - 1 {
            self.heights[h].seal = self.now;
            if self.role == Role::Stock {
                self.send_promise(h, leader);
            }
        }
        let begin = self.reserve(h, leader, SHREDS as Time * SHRED_BYTES);
        if g == 0 {
            self.heights[h].first_shred = begin;
        }
        self.receive_group(h, leader, g);
        for i in 0..SHREDS {
            let dst = self.draws[h].relay[g * SHREDS + i] as usize;
            let at = begin
                + self.serial(leader, (i + 1) as Time * SHRED_BYTES)
                + self.delay[leader * self.n + dst];
            self.enqueue(at, Event::new(h, dst, leader, Direct, g));
        }
    }
    fn send_promise(&mut self, h: usize, leader: usize) {
        let bytes = 136 + SOURCE_BYTES;
        let begin = self.reserve(h, leader, bytes);
        let arrival = begin + self.serial(leader, bytes) + self.client_link(leader);
        for p in &mut self.probes[self.heights[h].first_probe..self.next_probe] {
            p.received = arrival;
        }
    }
    fn start(&mut self, h: usize) {
        self.slots[h].start = self.now;
        if self.role == Role::Wan {
            let leader = self.draws[h].leader;
            assert!(self.end_of_batch(h, leader).end <= self.now);
            self.heights[h].seal = self.now;
            self.broadcast(h, leader, Checkpoint, 192);
            self.start_next();
            return;
        }
        self.heights[h].first_probe = self.next_probe;
        for g in 0..GROUPS - 1 {
            self.enqueue(
                self.now + (g + 1) as Time * self.duration / GROUPS as Time,
                Event::new(h, 0, 0, Release, g),
            );
        }
        self.schedule_final(h);
        self.start_next();
    }
    pub fn event(&mut self, e: Event) {
        let (h, v, g) = (e.h as usize, e.to as usize, e.slice as usize);
        match e.kind {
            SiteUpload => {
                let bytes = SOURCE_BYTES + self.slots[h].nodes[v].proof_bytes;
                self.site_free = self.site_free.max(self.now)
                    + (bytes as u128 * 8_000_000_000).div_ceil(u128::from(self.site_rate)) as Time;
                self.heights[h].replicas[v].delivered = self.site_free + self.geography[v];
            }
            Checkpoint => {
                self.heights[h].replicas[v].proposal_received = self.now;
                self.enqueue(
                    self.now.max(self.end_of_batch(h, v).end),
                    Event::new(h, v, 0, CheckpointReady, 0),
                );
            }
            CheckpointReady => self.finish(h, v),
            Propose => self.start(h),
            Release => {
                self.release(h, g);
                if g == GROUPS - 1 {
                    self.start_next();
                }
            }
            Direct => {
                let leader = self.draws[h].leader;
                if v != leader {
                    let count = &mut self.heights[h].replicas[v].shards[g];
                    *count += 1;
                    if *count == 32 {
                        self.receive_group(h, v, g);
                    }
                }
                let destinations = self.n - if v == leader { 1 } else { 2 };
                let begin = self.reserve(h, v, destinations as Time * SHRED_BYTES);
                let mut position = 0;
                for dst in 0..self.n {
                    if dst == v || dst == leader {
                        continue;
                    }
                    position += 1;
                    if self.heights[h].replicas[dst].available & (1 << g) != 0 {
                        continue;
                    }
                    let at = begin
                        + self.serial(v, position * SHRED_BYTES)
                        + self.delay[v * self.n + dst];
                    self.enqueue(at, Event::new(h, dst, v, Forward, g));
                }
            }
            Forward => {
                let count = &mut self.heights[h].replicas[v].shards[g];
                *count += 1;
                if *count == 32 {
                    self.receive_group(h, v, g);
                }
            }
            ReplayDone => {
                let r = &mut self.heights[h].replicas[v];
                r.busy = false;
                r.executed += 1;
                if r.executed == GROUPS {
                    self.finish(h, v);
                    self.replay(h + 1, v);
                } else {
                    self.replay(h, v);
                }
            }
            _ => self.consensus(e),
        }
    }
}

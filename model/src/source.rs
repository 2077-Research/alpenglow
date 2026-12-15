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
        if self.role == Role::Lan {
            self.slots[h].promise = self.slots[h].received;
        }
    }
    pub(super) fn submission_delay(&self, leader: usize) -> Time {
        self.client_link(leader) + (leader + 1) as Time * 1024
    }

    pub(super) fn propose(&mut self, h: usize) {
        let at = self.now.max(self.slots[h].ready);
        self.enqueue(at, Event::new(h, 0, Propose));
    }

    // Inside a window the seal opens the next slot. At a handoff the
    // incoming leader opens it upon replay of the parent.
    fn sealed(&mut self, h: usize) {
        let next = h + 1;
        if next < self.slots.len() && !is_handoff(next) {
            self.propose(next);
        }
    }

    pub(super) fn parent_ready(&mut self, h: usize) {
        if self.role == Role::Wan {
            self.propose(h);
            return;
        }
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
        self.enqueue(seal, Event::new(h, 0, Release((GROUPS - 1) as u8)));
    }

    // Only two events can enable a group: its reconstruction or completion
    // of the preceding group. The latter can belong to the previous slot.
    fn replay(&mut self, h: usize, v: usize, g: usize) {
        let slot = &mut self.slots[h];
        if g == 0 {
            slot.replicas[v].first_replay = self.now;
        }
        let cost = if v == slot.leader {
            0
        } else {
            self.group_replay
        };
        self.enqueue(self.now + cost, Event::new(h, v, ReplayDone(g as u8)));
    }

    fn replay_done(&mut self, h: usize, v: usize, g: usize) {
        let next = if g + 1 < GROUPS {
            (h, g + 1)
        } else {
            self.available(h, v);
            let next = h + 1;
            if next < self.slots.len() && is_handoff(next) && self.slots[next].leader == v {
                self.propose(next);
            }
            (next, 0)
        };
        self.next_replay[v] = next;
        let (slot, group) = next;
        if slot < self.slots.len() && self.slots[slot].replicas[v].shards[group] >= DATA_SHREDS {
            self.replay(slot, v, group);
        }
    }

    fn receive_shred(&mut self, h: usize, v: usize, g: usize) {
        let count = &mut self.slots[h].replicas[v].shards[g];
        *count += 1;
        if *count == DATA_SHREDS {
            self.receive_group(h, v, g);
        }
    }

    fn receive_group(&mut self, h: usize, v: usize, g: usize) {
        let r = &mut self.slots[h].replicas[v];
        if r.shards.iter().all(|&count| count >= DATA_SHREDS) {
            r.decoded = self.now;
        }
        if self.next_replay[v] == (h, g) {
            self.replay(h, v, g);
        }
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
            if self.role == Role::Stock {
                self.send_promise(h, leader);
            }
        }
        let begin = self.reserve(h, leader, SHREDS as Time * SHRED_BYTES);
        if g == 0 {
            self.slots[h].first_shred = begin;
        }
        self.slots[h].replicas[leader].shards[g] = DATA_SHREDS;
        self.receive_group(h, leader, g);
        for i in 0..SHREDS {
            let dst = self.slots[h].relay[g * SHREDS + i] as usize;
            let at = begin
                + self.serial(leader, (i + 1) as Time * SHRED_BYTES)
                + self.delay[leader * self.n + dst];
            self.enqueue(at, Event::new(h, dst, Direct(g as u8)));
        }
    }
    fn send_promise(&mut self, h: usize, leader: usize) {
        let bytes = 136 + SOURCE_BYTES;
        let begin = self.reserve(h, leader, bytes);
        self.slots[h].promise = begin + self.serial(leader, bytes) + self.client_link(leader);
    }

    fn start(&mut self, h: usize) {
        self.slots[h].start = self.now;
        if self.role == Role::Wan {
            let leader = self.slots[h].leader;
            assert!(self.end_of_batch(h, leader).end <= self.now);
            self.slots[h].seal = self.now;
            self.send_checkpoint(h, leader);
            self.sealed(h);
            return;
        }
        for g in 0..GROUPS - 1 {
            self.enqueue(
                self.now + (g + 1) as Time * self.duration / GROUPS as Time,
                Event::new(h, 0, Release(g as u8)),
            );
        }
        let leader = self.slots[h].leader;
        if !is_handoff(h) || self.slots[h - 1].nodes[leader].parent_ready {
            self.schedule_seal(h);
        }
    }
    pub fn event(&mut self, e: Event) {
        let (h, v) = (e.h as usize, e.to as usize);
        match e.kind {
            SiteUpload => {
                let bytes = SOURCE_BYTES + self.slots[h].nodes[v].proof_bytes();
                self.site_free = self.site_free.max(self.now)
                    + (bytes as u128 * 8_000_000_000).div_ceil(u128::from(self.site_rate)) as Time;
                self.slots[h].replicas[v].delivered = self.site_free + self.geography[v];
            }
            Checkpoint => {
                self.slots[h].replicas[v].proposal_received = self.now;
                self.enqueue(
                    self.now.max(self.end_of_batch(h, v).end),
                    Event::new(h, v, CheckpointReady),
                );
            }
            CheckpointReady => self.available(h, v),
            Propose => self.start(h),
            Release(group) => {
                let g = group as usize;
                self.release(h, g);
                if g == GROUPS - 1 {
                    self.sealed(h);
                }
            }
            Direct(group) => {
                let g = group as usize;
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
                    if self.slots[h].replicas[dst].shards[g] >= DATA_SHREDS {
                        continue;
                    }
                    let at = begin
                        + self.serial(v, position * SHRED_BYTES)
                        + self.delay[v * self.n + dst];
                    self.enqueue(at, Event::new(h, dst, Forward(g as u8)));
                }
            }
            Forward(g) => self.receive_shred(h, v, g as usize),
            ReplayDone(g) => self.replay_done(h, v, g as usize),
            Receive(from, msg) => self.consensus(h, v, from as usize, msg),
        }
    }
}

// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Independent reference queue for verifying the calendar in a complete run.
use super::{Event, Time};
use std::{cmp::Ordering, collections::BinaryHeap};
struct Entry(Time, u64, Event);
impl Ord for Entry {
    fn cmp(&self, rhs: &Self) -> Ordering {
        (rhs.0, rhs.1).cmp(&(self.0, self.1))
    }
}
impl PartialOrd for Entry {
    fn partial_cmp(&self, rhs: &Self) -> Option<Ordering> {
        Some(self.cmp(rhs))
    }
}
impl PartialEq for Entry {
    fn eq(&self, rhs: &Self) -> bool {
        (self.0, self.1) == (rhs.0, rhs.1)
    }
}
impl Eq for Entry {}
pub struct Clock {
    tick: Time,
    seq: u64,
    entries: BinaryHeap<Entry>,
}
impl Clock {
    pub fn new(tick: Time) -> Self {
        Self {
            tick,
            seq: 0,
            entries: BinaryHeap::new(),
        }
    }
    pub fn push(&mut self, at: Time, e: Event) {
        let rounded = ((at + self.tick - 1) / self.tick) * self.tick;
        self.entries.push(Entry(rounded, self.seq, e));
        self.seq += 1;
    }
    pub fn next(&mut self) -> Option<(Time, Event)> {
        self.entries.pop().map(|e| (e.0, e.2))
    }
}

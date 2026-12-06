// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Sparse pages of nanosecond buckets. Dispatch order is FIFO within a timestamp,
//! including events scheduled at the current time by a running handler.
use super::{Event, Time};
use std::collections::VecDeque;

const WIDTH: usize = 1 << 16;
pub struct Clock {
    tick: Time,
    page: usize,
    active: bool,
    index: usize,
    pages: VecDeque<Vec<(u16, Event)>>,
    bins: Vec<Vec<Event>>,
    words: [u64; 1024],
    groups: [u64; 16],
    occupied: u64,
}
impl Clock {
    pub fn new(tick: Time) -> Self {
        assert!(tick > 0);
        Self {
            tick,
            page: 0,
            active: false,
            index: 0,
            pages: VecDeque::new(),
            bins: vec![Vec::new(); WIDTH],
            words: [0; 1024],
            groups: [0; 16],
            occupied: 0,
        }
    }
    fn insert(&mut self, offset: usize, event: Event) {
        let word = offset / 64;
        let group = word / 64;
        self.bins[offset].push(event);
        self.words[word] |= 1 << (offset % 64);
        self.groups[group] |= 1 << (word % 64);
        self.occupied |= 1 << group;
    }
    pub fn push(&mut self, at: Time, e: Event) {
        let t = ((at + self.tick - 1) / self.tick) as usize;
        let page = t / WIDTH;
        let offset = t % WIDTH;
        assert!(page >= self.page);
        if self.active && page == self.page {
            self.insert(offset, e);
            return;
        }
        let distance = page - self.page;
        if self.pages.len() <= distance {
            self.pages.resize_with(distance + 1, Vec::new);
        }
        self.pages[distance].push((offset as u16, e));
    }
    pub fn next(&mut self) -> Option<(Time, Event)> {
        loop {
            if self.pages.is_empty() {
                return None;
            }
            if !self.active {
                self.active = true;
                let entries = std::mem::take(&mut self.pages[0]);
                for (offset, e) in entries {
                    self.insert(offset as usize, e);
                }
            }
            if self.occupied == 0 {
                self.active = false;
                self.page += 1;
                self.pages.pop_front();
                continue;
            }
            let g = self.occupied.trailing_zeros() as usize;
            let w = 64 * g + self.groups[g].trailing_zeros() as usize;
            let offset = 64 * w + self.words[w].trailing_zeros() as usize;
            let bin = &mut self.bins[offset];
            if let Some(&e) = bin.get(self.index) {
                self.index += 1;
                return Some((((self.page * WIDTH + offset) as Time) * self.tick, e));
            }
            bin.clear();
            self.index = 0;
            self.words[w] &= !(1 << (offset % 64));
            if self.words[w] == 0 {
                self.groups[g] &= !(1 << (w % 64));
            }
            if self.groups[g] == 0 {
                self.occupied &= !(1 << g);
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::Kind::Vote;
    #[test]
    fn ties_and_pages() {
        let mut c = Clock::new(1);
        for (t, id) in [(65536, 4), (2, 1), (2, 2), (65535, 3)] {
            c.push(t, Event::new(0, id, 0, Vote, 0));
        }
        assert_eq!(c.next().unwrap().1.to, 1);
        c.push(2, Event::new(0, 5, 0, Vote, 0));
        let result: Vec<_> = std::iter::from_fn(|| c.next())
            .map(|(t, e)| (t, e.to))
            .collect();
        assert_eq!(result, [(2, 2), (2, 5), (65535, 3), (65536, 4)]);
    }
}

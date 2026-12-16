// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

mod independent {
    use super::SimTime;
    use std::{cmp::Ordering, collections::BinaryHeap};

    struct Entry<A>(SimTime, u64, A);
    impl<A> Ord for Entry<A> {
        fn cmp(&self, rhs: &Self) -> Ordering {
            (rhs.0, rhs.1).cmp(&(self.0, self.1))
        }
    }
    impl<A> PartialOrd for Entry<A> {
        fn partial_cmp(&self, rhs: &Self) -> Option<Ordering> {
            Some(self.cmp(rhs))
        }
    }
    impl<A> PartialEq for Entry<A> {
        fn eq(&self, rhs: &Self) -> bool {
            (self.0, self.1) == (rhs.0, rhs.1)
        }
    }
    impl<A> Eq for Entry<A> {}

    pub(crate) struct Calendar<A> {
        tick: u64,
        seq: u64,
        entries: BinaryHeap<Entry<A>>,
    }
    impl<A> Calendar<A> {
        pub(crate) fn new(tick: u64) -> Self {
            Self { tick, seq: 0, entries: BinaryHeap::new() }
        }
        pub(crate) fn push(&mut self, at: SimTime, action: A) {
            let rounded = SimTime::new(at.nanos().unwrap().div_ceil(self.tick) * self.tick);
            self.entries.push(Entry(rounded, self.seq, action));
            self.seq += 1;
        }
        pub(crate) fn pop(&mut self) -> Option<(SimTime, A)> {
            self.entries.pop().map(|e| (e.0, e.2))
        }
    }
}
pub(crate) use independent::Calendar;

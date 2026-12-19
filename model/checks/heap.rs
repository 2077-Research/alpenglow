// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Independent stable queue for the bounded geographic clock check.
use std::cmp::Reverse;
use std::collections::BinaryHeap;

use super::SimTime;

pub(super) struct Calendar<A> {
    tick: u64,
    queue: BinaryHeap<Reverse<(SimTime, usize)>>,
    actions: Vec<Option<A>>,
}

impl<A> Calendar<A> {
    pub(super) fn new(tick: u64) -> Self {
        Self {
            tick,
            queue: BinaryHeap::new(),
            actions: Vec::new(),
        }
    }

    pub(super) fn push(&mut self, at: SimTime, action: A) {
        let ticks = at.nanos().expect("finite event time").div_ceil(self.tick);
        // The insertion index breaks ties independently of the action payload.
        self.queue.push(Reverse((
            SimTime::new(ticks * self.tick),
            self.actions.len(),
        )));
        self.actions.push(Some(action));
    }

    pub(super) fn pop(&mut self) -> Option<(SimTime, A)> {
        let Reverse((at, index)) = self.queue.pop()?;
        Some((
            at,
            self.actions[index].take().expect("unique insertion index"),
        ))
    }
}

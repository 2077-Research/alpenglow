// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Whole certified blocks cross paired links. WAN voters replay the prefix before voting.
use super::*;
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Role {
    Stock,
    Lan,
    Wan,
}
impl Model {
    // The paired links have no feedback. Replay therefore depends only on
    // arrival and the preceding block at this replica, never on a proposal.
    pub(super) fn import_pairs(
        &mut self,
        path: &Path,
        batch: usize,
        cost: Time,
        detail: bool,
    ) -> Result<()> {
        let raw = fs::read(path)?;
        let (pairs, tail) = raw.as_chunks::<16>();
        let blocks = self.slots.len() * batch;
        if !tail.is_empty() || pairs.len() != blocks * self.n {
            return Err("invalid paired transfer file length".into());
        }
        let mut previous = vec![0; self.n];
        for (height, row) in pairs.chunks_exact(self.n).enumerate() {
            let max_proof = (blocks - 1 - height) as Time * SOURCE_BYTES + self.slow_proof_size();
            let slot = &mut self.slots[height / batch];
            let last = (height + 1).is_multiple_of(batch);
            for (v, pair) in row.iter().enumerate() {
                let arrival = Time::from_le_bytes(pair[..8].try_into()?);
                let proof = Time::from_le_bytes(pair[8..].try_into()?);
                if arrival < 0 || !(1..=max_proof).contains(&proof) {
                    return Err(format!("invalid paired transfer at source height {}, validator {v}: arrival={arrival}, proof={proof}", height + 1).into());
                }
                let start = arrival.max(previous[v]);
                let end = start
                    .checked_add(cost)
                    .ok_or("paired replay exceeds the model clock")?;
                previous[v] = end;
                if detail {
                    self.replay_trace.push((arrival, start, end));
                }
                if v == self.observer {
                    slot.payload_bytes += SOURCE_BYTES + proof;
                }
                // The last covered block determines the checkpoint's execution time.
                if last {
                    let r = &mut slot.replicas[v];
                    r.decoded = arrival;
                    r.first_replay = start;
                    r.executed_at = end;
                }
            }
            if last {
                slot.ready = slot.replicas[slot.leader].executed_at;
            }
        }
        Ok(())
    }

    pub(super) fn receive_checkpoint(&mut self, h: usize, v: usize) {
        let r = &mut self.slots[h].replicas[v];
        r.proposal_received = self.now;
        let ready = self.now.max(r.executed_at);
        self.enqueue(ready, Event::new(h, v, Kind::CheckpointReady));
    }

    pub(super) fn send_checkpoint(&mut self, h: usize, leader: usize) {
        let tx = self.transmit(h, leader, CHECKPOINT_BYTES, self.n);
        for dst in 0..self.n {
            let at = self.arrival(&tx, dst + 1, dst);
            self.enqueue(at, Event::new(h, dst, Kind::Checkpoint));
        }
    }
    pub(super) fn upload(&mut self, h: usize, v: usize, proof: Time) {
        let bytes = SOURCE_BYTES + proof;
        let tx = self.transmit(h, v, bytes, 1);
        let r = &mut self.slots[h].replicas[v];
        r.certified = self.now;
        r.sent = tx.start;
        if self.site_rate != 0 {
            self.enqueue(tx.end, Event::new(h, v, Kind::SiteUpload));
        } else {
            r.delivered = tx.end + self.committee.geography[v];
        }
    }
    pub(super) fn finish_upload(&mut self, h: usize, v: usize) {
        let bytes = SOURCE_BYTES + self.slots[h].nodes[v].proof_bytes();
        self.site_free = self.site_free.max(self.now)
            + (bytes as u128 * BITS_NS_PER_BYTE as u128).div_ceil(u128::from(self.site_rate))
                as Time;
        self.slots[h].replicas[v].delivered = self.site_free + self.committee.geography[v];
    }
}

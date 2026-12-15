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
#[derive(Clone, Copy)]
pub(super) struct Imported {
    pub arrival: Time,
    pub start: Time,
    pub end: Time,
    pub proof: Time,
}

pub(super) fn imports(path: &Path, blocks: usize, n: usize, cost: Time) -> Result<Vec<Imported>> {
    let raw = fs::read(path)?;
    let (pairs, tail) = raw.as_chunks::<16>();
    if !tail.is_empty() || pairs.len() != blocks * n {
        return Err("invalid paired transfer file length".into());
    }
    let mut previous = vec![0; n];
    let mut records = Vec::with_capacity(pairs.len());
    for (i, pair) in pairs.iter().enumerate() {
        let arrival = Time::from_le_bytes(pair[..8].try_into()?);
        let proof = Time::from_le_bytes(pair[8..].try_into()?);
        let height = i / n;
        let v = i % n;
        // The longest possible proof links to the last source block and carries both slow certificates.
        let max_proof =
            (blocks - 1 - height) as Time * SOURCE_BYTES + 304 + 16 * n.div_ceil(64) as Time;
        if arrival < 0 || proof <= 0 || proof > max_proof {
            return Err(format!("invalid paired transfer at source height {}, validator {v}: arrival={arrival}, proof={proof}", height + 1).into());
        }
        let start = arrival.max(previous[v]);
        let end = start
            .checked_add(cost)
            .ok_or("paired replay exceeds the model clock")?;
        previous[v] = end;
        records.push(Imported {
            arrival,
            start,
            end,
            proof,
        });
    }
    Ok(records)
}
impl Model {
    pub(super) fn send_checkpoint(&mut self, h: usize, leader: usize) {
        let begin = self.reserve(h, leader, self.n as Time * CHECKPOINT_BYTES);
        for dst in 0..self.n {
            let at = begin
                + self.serial(leader, (dst + 1) as Time * CHECKPOINT_BYTES)
                + self.delay[leader * self.n + dst];
            self.enqueue(at, Event::new(h, dst, Kind::Checkpoint));
        }
    }
    pub(super) fn end_of_batch(&self, h: usize, v: usize) -> Imported {
        self.imported[((h + 1) * self.batch - 1) * self.n + v]
    }
    pub(super) fn upload(&mut self, h: usize, v: usize, proof: Time) {
        let bytes = SOURCE_BYTES + proof;
        let begin = self.reserve(h, v, bytes);
        let end = begin + self.serial(v, bytes);
        let r = &mut self.slots[h].replicas[v];
        r.certified = self.now;
        r.sent = begin;
        if self.site_rate != 0 {
            self.enqueue(end, Event::new(h, v, Kind::SiteUpload));
        } else {
            r.delivered = end + self.geography[v];
        }
    }
    pub(super) fn receipt_size(&self, h: usize, v: usize, proof: Time) -> Time {
        if self.role != Role::Wan {
            return SOURCE_BYTES + proof;
        }
        let payloads = (h * self.batch..(h + 1) * self.batch)
            .map(|b| SOURCE_BYTES + self.imported[b * self.n + v].proof)
            .sum::<Time>();
        proof + CHECKPOINT_BYTES + payloads
    }
}

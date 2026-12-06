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
    if raw.len() != blocks * n * 16 {
        return Err("invalid paired transfer file length".into());
    }
    let mut previous = vec![0; n];
    let mut records = Vec::with_capacity(blocks * n);
    for (i, pair) in raw.chunks_exact(16).enumerate() {
        let arrival = Time::from_le_bytes(pair[..8].try_into()?);
        let proof = Time::from_le_bytes(pair[8..].try_into()?);
        let v = i % n;
        let start = arrival.max(previous[v]);
        let end = start + cost;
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
    pub(super) fn end_of_batch(&self, h: usize, v: usize) -> Imported {
        self.imported[((h + 1) * self.batch - 1) * self.n + v]
    }
    pub(super) fn upload(&mut self, h: usize, v: usize, proof: Time) {
        let bytes = SOURCE_BYTES + proof;
        let begin = self.reserve(h, v, bytes);
        let end = begin + self.serial(v, bytes);
        let r = &mut self.heights[h].replicas[v];
        r.certified = self.now;
        r.sent = begin;
        if self.site_rate != 0 {
            self.enqueue(end, Event::new(h, v, 0, Kind::SiteUpload, 0));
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
        proof + 192 + payloads
    }
}

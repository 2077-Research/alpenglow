// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Trial output is collected after simulation, except for the optional event stream.
use super::*;

pub(super) fn file(dir: &Path, name: &str) -> io::Result<BufWriter<File>> {
    Ok(BufWriter::new(File::create_new(dir.join(name))?))
}
// Claim the common block trace before opening optional, role-specific outputs.
pub(super) fn open(dir: &Path) -> Result<BufWriter<File>> {
    fs::create_dir_all(dir)?;
    for name in [
        "blocks.csv",
        "clients.csv",
        "consensus.csv",
        "replicas.csv",
        "replay.csv",
        "pairs.bin",
    ] {
        if dir.join(name).try_exists()? {
            return Err(
                format!("trial output already exists: {}", dir.join(name).display()).into(),
            );
        }
    }
    Ok(file(dir, "blocks.csv")?)
}

impl Model {
    pub(super) fn write_results(&mut self, dir: &Path, mut rows: BufWriter<File>) -> Result<()> {
        write!(
            rows,
            "slot,leader,start_ns,first_shred_ns,seal_ns,executed_ns,final_ns,receipt_ns,bytes,queue_ns"
        )?;
        if self.role == Role::Wan {
            write!(rows, ",checkpoint_ready_ns")?;
        }
        writeln!(rows)?;
        for (h, s) in self.slots.iter().enumerate() {
            if s.received < s.final_at || s.final_at < 0 || s.start < s.ready {
                return Err("unfinished source or proof".into());
            }
            let executed = if self.role == Role::Wan {
                self.end_of_batch(h, self.observer).end
            } else {
                s.replicas[self.observer].executed_at
            };
            write!(
                rows,
                "{h},{},{},{},{},{},{},{},{},{}",
                s.leader,
                s.start,
                s.first_shred,
                s.seal,
                executed,
                s.final_at,
                s.received,
                s.bytes,
                s.peak
            )?;
            if self.role == Role::Wan {
                write!(rows, ",{}", s.replicas[self.observer].executed_at)?;
            }
            writeln!(rows)?;
        }
        rows.flush()?;
        let mut clients = file(dir, "clients.csv")?;
        writeln!(clients, "submit_ns,at_leader_ns,included_ns,slot,soft_ns")?;
        for p in &self.probes[..self.next_probe] {
            writeln!(
                clients,
                "{},{},{},{},{}",
                p.submit, p.at_leader, p.admitted, p.slot, self.slots[p.slot].promise
            )?;
        }
        clients.flush()?;
        if self.role == Role::Lan {
            self.write_pairs(dir)?;
        }
        if let Some(trace) = &mut self.trace {
            trace.flush()?;
            self.write_replicas(dir)?;
            if self.role == Role::Wan {
                self.write_replay(dir)?;
            }
        }
        Ok(())
    }

    fn write_pairs(&self, dir: &Path) -> Result<()> {
        let mut out = file(dir, "pairs.bin")?;
        for slot in &self.slots {
            for (r, node) in slot.replicas.iter().zip(&slot.nodes) {
                if r.certified < slot.seal || r.sent < r.certified || r.delivered <= r.sent {
                    return Err("unfinished upload".into());
                }
                out.write_all(&r.delivered.to_le_bytes())?;
                out.write_all(&node.proof_bytes().to_le_bytes())?;
            }
        }
        out.flush()?;
        Ok(())
    }

    fn write_replicas(&self, dir: &Path) -> Result<()> {
        let mut out = file(dir, "replicas.csv")?;
        writeln!(
            out,
            "slot,node,decoded_ns,replay_start_ns,executed_ns,first_vote_ns,cert_ready_ns,send_ns,arrival_ns,proposal_received_ns"
        )?;
        for (h, s) in self.slots.iter().enumerate() {
            for (v, r) in s.replicas.iter().enumerate() {
                let (decoded, start, end) = if self.role == Role::Wan {
                    let p = self.end_of_batch(h, v);
                    (p.arrival, p.start, p.end)
                } else {
                    (r.decoded, r.first_replay, r.executed_at)
                };
                writeln!(
                    out,
                    "{h},{v},{decoded},{start},{end},{},{},{},{},{}",
                    r.first_vote, r.certified, r.sent, r.delivered, r.proposal_received
                )?;
            }
        }
        out.flush()?;
        Ok(())
    }
    fn write_replay(&self, dir: &Path) -> Result<()> {
        let mut out = file(dir, "replay.csv")?;
        writeln!(out, "height,node,arrival_ns,replay_start_ns,replay_end_ns")?;
        for (i, p) in self.imported.iter().enumerate() {
            writeln!(
                out,
                "{},{},{},{},{}",
                i / self.n + 1,
                i % self.n,
                p.arrival,
                p.start,
                p.end
            )?;
        }
        out.flush()?;
        Ok(())
    }
}

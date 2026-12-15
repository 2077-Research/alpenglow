// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Trial output is collected after simulation, except for the optional event stream.
use super::*;
use std::io::{self, BufWriter, Write};

pub(super) enum EventLog {
    Off,
    Active(BufWriter<File>),
    Failed(io::Error),
}

fn file(dir: &Path, name: &str) -> io::Result<BufWriter<File>> {
    Ok(BufWriter::new(File::create_new(dir.join(name))?))
}
// Claim the common block trace before opening optional, role-specific outputs.
fn open(dir: &Path) -> Result<BufWriter<File>> {
    fs::create_dir_all(dir)?;
    for name in [
        "blocks.csv",
        "clients.csv",
        "consensus.csv",
        "replicas.csv",
        "replay.csv",
        "pairs.bin",
    ] {
        let path = dir.join(name);
        if path.try_exists()? {
            return Err(format!("trial output already exists: {}", path.display()).into());
        }
    }
    Ok(file(dir, "blocks.csv")?)
}

impl Model {
    // Preserve the first write error without threading I/O through event handlers.
    pub(super) fn log(&mut self, op: char, h: usize, v: usize, from: usize, k: usize, bytes: Time) {
        if let EventLog::Active(out) = &mut self.trace
            && let Err(error) = writeln!(out, "{},{op},{h},{v},{from},{k},{bytes}", self.now)
        {
            self.trace = EventLog::Failed(error);
        }
    }

    pub(super) fn run(mut self, dir: &Path, detail: bool) -> Result<()> {
        let rows = open(dir)?;
        if detail {
            self.trace = EventLog::Active(file(dir, "consensus.csv")?);
        }
        self.simulate();
        match self.trace {
            EventLog::Failed(error) => return Err(error.into()),
            EventLog::Active(ref mut events) => events.flush()?,
            EventLog::Off => {}
        }
        self.write_blocks(rows)?;
        self.write_clients(dir)?;
        if self.role == Role::Lan {
            self.write_pairs(dir)?;
        }
        if detail {
            self.write_replicas(dir)?;
            if self.role == Role::Wan {
                self.write_replay(dir)?;
            }
        }
        Ok(())
    }

    fn write_blocks(&self, mut rows: BufWriter<File>) -> Result<()> {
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
            let executed = s.replicas[self.observer].executed_at;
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
                write!(rows, ",{}", s.checkpoint_ready)?;
            }
            writeln!(rows)?;
        }
        rows.flush()?;
        Ok(())
    }

    fn write_clients(&self, dir: &Path) -> io::Result<()> {
        let mut clients = file(dir, "clients.csv")?;
        writeln!(clients, "submit_ns,at_leader_ns,included_ns,slot,soft_ns")?;
        for p in &self.probes[..self.next_probe] {
            writeln!(
                clients,
                "{},{},{},{},{}",
                p.submit, p.at_leader, p.admitted, p.slot, self.slots[p.slot].promise
            )?;
        }
        clients.flush()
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

    fn write_replicas(&self, dir: &Path) -> io::Result<()> {
        let mut out = file(dir, "replicas.csv")?;
        writeln!(
            out,
            "slot,node,decoded_ns,replay_start_ns,executed_ns,first_vote_ns,cert_ready_ns,send_ns,arrival_ns,proposal_received_ns"
        )?;
        for (h, s) in self.slots.iter().enumerate() {
            for (v, r) in s.replicas.iter().enumerate() {
                writeln!(
                    out,
                    "{h},{v},{},{},{},{},{},{},{},{}",
                    r.decoded,
                    r.first_replay,
                    r.executed_at,
                    r.first_vote,
                    r.certified,
                    r.sent,
                    r.delivered,
                    r.proposal_received
                )?;
            }
        }
        out.flush()
    }

    fn write_replay(&self, dir: &Path) -> io::Result<()> {
        let mut out = file(dir, "replay.csv")?;
        writeln!(out, "height,node,arrival_ns,replay_start_ns,replay_end_ns")?;
        for (i, &(arrival, start, end)) in self.replay_trace.iter().enumerate() {
            writeln!(
                out,
                "{},{},{arrival},{start},{end}",
                i / self.n + 1,
                i % self.n
            )?;
        }
        out.flush()
    }
}

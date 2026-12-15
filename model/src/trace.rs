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
        writeln!(
            rows,
            "slot,leader,start_ns,first_shred_ns,seal_ns,executed_ns,final_ns,receipt_ns,bytes,queue_ns"
        )?;
        for (h, s) in self.slots.iter().enumerate() {
            if s.received < s.final_at || s.final_at < 0 || s.start < s.ready {
                return Err("unfinished source or proof".into());
            }
            writeln!(
                rows,
                "{h},{},{},{},{},{},{},{},{},{}",
                s.leader,
                s.start,
                s.first_shred,
                s.seal,
                s.replicas[self.observer].executed_at,
                s.final_at,
                s.received,
                s.bytes,
                s.peak
            )?;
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
        if let Some(trace) = &mut self.trace {
            trace.flush()?;
            self.write_replicas(dir)?;
        }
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
                writeln!(
                    out,
                    "{h},{v},{},{},{},{},-1,-1,-1,-1",
                    r.decoded, r.first_replay, r.executed_at, r.first_vote
                )?;
            }
        }
        out.flush()?;
        Ok(())
    }
}

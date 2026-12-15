// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Rust port of the multi-slot Alpenglow event model in consensus.hpp and stream.cpp.
mod clock;
mod consensus;
mod source;
use clock::Clock;
use std::{
    env,
    error::Error,
    fs::{self, File},
    io::{self, BufRead, BufReader, BufWriter, Write},
    path::Path,
};
type Time = i64;
type Result<T> = std::result::Result<T, Box<dyn Error>>;
const WINDOW: usize = 4;
const GROUPS: usize = 4;
const SHREDS: usize = 64;
const DATA_SHREDS: u8 = (SHREDS / 2) as u8;
const SHRED_BYTES: Time = 551;
const SOURCE_BYTES: Time = 31_744 + 40;
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Kind {
    Vote,
    FinalVote,
    Fallback,
    Notar,
    Fast,
    Final,
    Propose,
    Direct,
    Forward,
    Release,
    ReplayDone,
}
#[derive(Clone, Copy)]
struct Event {
    h: u16,
    to: u16,
    from: u16,
    kind: Kind,
    slice: u8,
}
impl Event {
    fn new(h: usize, to: usize, from: usize, kind: Kind, slice: usize) -> Self {
        Self {
            h: h as u16,
            to: to as u16,
            from: from as u16,
            kind,
            slice: slice as u8,
        }
    }
}
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum VoteState {
    #[default]
    WaitingForBlock,
    Skipped,
    Pending,
    Voted,
}

#[derive(Clone, Default)]
struct Node {
    votes: u64,
    finals: u64,
    vote: VoteState,
    parent_ready: bool,
    certs: [bool; 4],
    earliest: [Time; 4],
    witness: i32,
    proof_bytes: Time,
}
struct Slot {
    leader: usize,
    relay: Vec<u16>,
    replicas: Vec<Replica>,
    seal: Time,
    first_shred: Time,
    promise: Time,
    ready: Time,
    start: Time,
    final_at: Time,
    received: Time,
    bytes: Time,
    peak: Time,
    nodes: Vec<Node>,
}
struct Probe {
    submit: Time,
    client_start: Time,
    at_leader: Time,
    admitted: Time,
    slot: usize,
}
#[derive(Clone, Default)]
struct Replica {
    shards: [u8; GROUPS],
    decoded: Time,
    first_replay: Time,
    executed_at: Time,
    first_vote: Time,
}
struct Model {
    n: usize,
    observer: usize,
    duration: Time,
    reference_handoff: bool,
    group_replay: Time,
    access: Time,
    link_bytes: Time,
    now: Time,
    next_probe: usize,
    next_replay: Vec<(usize, usize)>,
    quorum: u64,
    fast_quorum: u64,
    stakes: Vec<u64>,
    bandwidth: Vec<Time>,
    delay: Vec<Time>,
    geography: Vec<Time>,
    free: Vec<Time>,
    proof_tip: Vec<i32>,
    highest: Vec<i32>,
    slots: Vec<Slot>,
    probes: Vec<Probe>,
    clock: Clock,
    bitmap_bytes: Time,
    trace: Option<BufWriter<File>>,
}
fn file(dir: &Path, name: &str) -> io::Result<BufWriter<File>> {
    Ok(BufWriter::new(File::create_new(dir.join(name))?))
}
// Claim the common block trace before opening optional, role-specific outputs.
fn output(dir: &Path) -> Result<BufWriter<File>> {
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
fn routes(path: &Path) -> Result<Vec<Time>> {
    let raw = fs::read(path)?;
    if raw.len() % 4 != 0 {
        return Err("truncated route matrix".into());
    }
    Ok(raw
        .chunks_exact(4)
        .map(|b| Time::from(u32::from_le_bytes(b.try_into().unwrap())) * 1000)
        .collect())
}
fn main() -> Result<()> {
    let mut a: Vec<_> = env::args().collect();
    // Older callers supplied a numeric observer-to-client return leg after TICK_NS.
    let return_override = if a.len() == 18 {
        let ns: Time = a.remove(9).parse()?;
        if ns < 0 {
            return Err("receipt return time must be nonnegative".into());
        }
        Some(ns)
    } else {
        None
    };
    if a.len() != 17 {
        return Err("usage: alpenglow-model ROLE N OBSERVER SLOT_NS REPLAY_PCT BATCH BLOCKS TICK_NS [RECEIPT_RETURN_NS] WEIGHTS MATRIX DRAWS OFFSET SUBMISSIONS OUTPUT PAIRS DETAIL".into());
    }
    if a[1] != "stock" {
        return Err("baseline-alpenglow supports the stock role".into());
    }
    let n: usize = a[2].parse()?;
    let observer: usize = a[3].parse()?;
    let duration: Time = a[4].parse()?;
    let reference_handoff = match env::var("MODEL_HANDOFF") {
        Err(env::VarError::NotPresent) => false,
        Ok(value) if value == "deadline" => false,
        Ok(value) if value == "reference" => true,
        _ => return Err("MODEL_HANDOFF must be deadline or reference".into()),
    };
    let percent: Time = a[5].parse()?;
    let batch: usize = a[6].parse()?;
    let blocks: usize = a[7].parse()?;
    let tick: Time = a[8].parse()?;
    let offset: usize = a[12].parse()?;
    let dir = Path::new(&a[14]);
    let detail = a[16].parse::<u8>()? != 0;
    if !(2..=65535).contains(&n)
        || observer >= n
        || batch == 0
        || blocks == 0
        || blocks >= 65535
        || blocks % batch != 0
        || duration < 0
        || percent < 0
        || tick <= 0
    {
        return Err("invalid model dimensions".into());
    }
    let stakes: Vec<u64> = fs::read_to_string(&a[9])?
        .split_whitespace()
        .map(str::parse)
        .collect::<std::result::Result<_, _>>()?;
    let total = stakes
        .iter()
        .try_fold(0_u64, |sum, &weight| sum.checked_add(weight))
        .ok_or("total stake exceeds u64")?;
    let delay = routes(Path::new(&a[10]))?;
    let geography = routes(&Path::new(&a[10]).with_file_name("client.bin"))?;
    if stakes.len() != n
        || stakes.contains(&0)
        || total >= u64::MAX / 5
        || delay.len() != n * n
        || geography.len() != n
    {
        return Err("roster, route or stake mismatch".into());
    }
    let bandwidth = stakes
        .iter()
        .map(|&w| {
            let rate = (10_000_000_000u128 * n as u128 * w as u128 + u128::from(total) / 2)
                / u128::from(total);
            (rate as i64).max(1_000_000_000)
        })
        .collect();
    let count = blocks;
    if count > 1 && offset % WINDOW != 0 {
        return Err("multi-slot draw offset must be a multiple of four".into());
    }
    let mut model = Model {
        n,
        observer,
        duration,
        reference_handoff,
        group_replay: duration * percent / (100 * GROUPS as Time),
        access: return_override.unwrap_or(500_000 + geography[observer]),
        link_bytes: SOURCE_BYTES,
        now: 0,
        next_probe: 0,
        next_replay: vec![(0, 0); n],
        quorum: (3 * total).div_ceil(5),
        fast_quorum: (4 * total).div_ceil(5),
        stakes,
        bandwidth,
        delay,
        geography,
        free: vec![0; n],
        proof_tip: vec![-1; n],
        highest: vec![-1; n],
        slots: Vec::with_capacity(count),
        probes: vec![],
        clock: Clock::new(tick),
        bitmap_bytes: 8 * n.div_ceil(64) as Time,
        trace: None,
    };
    let mut lines = BufReader::new(File::open(&a[11])?).lines().skip(offset);
    for _h in 0..count {
        let line = lines.next().ok_or("draw file too short")??;
        let mut fields = line.split_whitespace();
        let leader: usize = fields.next().ok_or("missing leader")?.parse()?;
        let relay: Vec<u16> = fields
            .take(SHREDS * GROUPS)
            .map(str::parse)
            .collect::<std::result::Result<_, _>>()?;
        if leader >= n || relay.len() != SHREDS * GROUPS || relay.iter().any(|&v| v as usize >= n) {
            return Err("invalid relay draw".into());
        }
        model.slots.push(Slot {
            leader,
            relay,
            ready: 0,
            start: -1,
            final_at: -1,
            received: -1,
            bytes: 0,
            peak: 0,
            nodes: vec![
                Node {
                    witness: -1,
                    ..Node::default()
                };
                n
            ],
            replicas: vec![
                Replica {
                    decoded: -1,
                    first_replay: -1,
                    executed_at: -1,
                    first_vote: -1,
                    ..Replica::default()
                };
                n
            ],
            seal: -1,
            first_shred: -1,
            promise: -1,
        });
    }
    let mut client_free = 0;
    for s in fs::read_to_string(&a[13])?.split_whitespace() {
        let submit: Time = s.parse()?;
        client_free = submit.max(client_free);
        model.probes.push(Probe {
            submit,
            client_start: client_free,
            at_leader: -1,
            admitted: -1,
            slot: 0,
        });
        client_free += n as Time * 1024;
    }
    if model.probes.len() == 1 {
        let leader = model.slots[0].leader;
        model.slots[0].ready = model.probes[0]
            .client_start
            .checked_add(model.submission_delay(leader))
            .ok_or("isolated submission time exceeds the model clock")?;
    }
    let mut rows = output(dir)?;
    if detail {
        model.trace = Some(file(dir, "consensus.csv")?);
    }
    model.propose(0);
    while let Some((t, e)) = model.clock.next() {
        model.now = t;
        model.event(e);
    }
    let mut clients = file(dir, "clients.csv")?;
    let mut replicas = if detail {
        Some(file(dir, "replicas.csv")?)
    } else {
        None
    };
    if let Some(out) = &mut replicas {
        writeln!(
            out,
            "slot,node,decoded_ns,replay_start_ns,executed_ns,first_vote_ns,cert_ready_ns,send_ns,arrival_ns,proposal_received_ns"
        )?;
    }
    writeln!(
        rows,
        "slot,leader,start_ns,first_shred_ns,seal_ns,executed_ns,final_ns,receipt_ns,bytes,queue_ns"
    )?;
    for (h, s) in model.slots.iter().enumerate() {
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
            s.replicas[observer].executed_at,
            s.final_at,
            s.received,
            s.bytes,
            s.peak
        )?;
        if let Some(out) = &mut replicas {
            for (v, r) in s.replicas.iter().enumerate() {
                writeln!(
                    out,
                    "{h},{v},{},{},{},{},-1,-1,-1,-1",
                    r.decoded, r.first_replay, r.executed_at, r.first_vote
                )?;
            }
        }
    }
    writeln!(clients, "submit_ns,at_leader_ns,included_ns,slot,soft_ns")?;
    for p in &model.probes[..model.next_probe] {
        writeln!(
            clients,
            "{},{},{},{},{}",
            p.submit, p.at_leader, p.admitted, p.slot, model.slots[p.slot].promise
        )?;
    }
    rows.flush()?;
    clients.flush()?;
    if let Some(o) = &mut replicas {
        o.flush()?;
    }
    if let Some(o) = &mut model.trace {
        o.flush()?;
    }
    Ok(())
}

// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Rust port of the multi-slot Alpenglow event model in consensus.hpp and stream.cpp.
mod checkpoint;
mod clock;
use checkpoint::{Imported, Role};
mod consensus;
mod source;
mod trace;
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
const CHECKPOINT_BYTES: Time = 192;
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
    Checkpoint,
    CheckpointReady,
    SiteUpload,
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
    certified: Time,
    sent: Time,
    delivered: Time,
    proposal_received: Time,
}
struct Model {
    role: Role,
    batch: usize,
    imported: Vec<Imported>,
    site_rate: u64,
    site_free: Time,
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
fn is_handoff(slot: usize) -> bool {
    slot > 0 && slot.is_multiple_of(WINDOW)
}

fn routes(path: &Path) -> Result<Vec<Time>> {
    let raw = fs::read(path)?;
    let (routes, tail) = raw.as_chunks::<4>();
    if !tail.is_empty() {
        return Err("truncated route matrix".into());
    }
    Ok(routes
        .iter()
        .map(|&bytes| Time::from(u32::from_le_bytes(bytes)) * 1000)
        .collect())
}
fn main() -> Result<()> {
    let mut args: Vec<_> = env::args().collect();
    // Older callers supplied a numeric observer-to-client return leg after TICK_NS.
    let return_override = if args.len() == 18 {
        let ns: Time = args.remove(9).parse()?;
        if ns < 0 {
            return Err("receipt return time must be nonnegative".into());
        }
        Some(ns)
    } else {
        None
    };
    let [
        _,
        role,
        n,
        observer,
        duration,
        percent,
        batch,
        blocks,
        tick,
        weights,
        matrix,
        draws,
        offset,
        submissions,
        dir,
        pairs,
        detail,
    ] = args.as_slice()
    else {
        return Err("usage: alpenglow-model ROLE N OBSERVER SLOT_NS REPLAY_PCT BATCH BLOCKS TICK_NS [RECEIPT_RETURN_NS] WEIGHTS MATRIX DRAWS OFFSET SUBMISSIONS OUTPUT PAIRS DETAIL".into());
    };
    let role = match role.as_str() {
        "stock" => Role::Stock,
        "lan" => Role::Lan,
        "wan" => Role::Wan,
        _ => return Err("unknown role".into()),
    };
    let n: usize = n.parse()?;
    let observer: usize = observer.parse()?;
    let duration: Time = duration.parse()?;
    let reference_handoff = match env::var("MODEL_HANDOFF") {
        Err(env::VarError::NotPresent) => false,
        Ok(value) if value == "deadline" => false,
        Ok(value) if value == "reference" => true,
        _ => return Err("MODEL_HANDOFF must be deadline or reference".into()),
    };
    let percent: Time = percent.parse()?;
    let batch: usize = batch.parse()?;
    let blocks: usize = blocks.parse()?;
    let tick: Time = tick.parse()?;
    let offset: usize = offset.parse()?;
    let dir = Path::new(dir);
    let detail = detail.parse::<u8>()? != 0;
    if !(2..=65535).contains(&n)
        || observer >= n
        || batch == 0
        || blocks == 0
        || blocks >= 65535
        || !blocks.is_multiple_of(batch)
        || duration < 0
        || percent < 0
        || tick <= 0
    {
        return Err("invalid model dimensions".into());
    }
    let replay_cost = duration
        .checked_mul(percent)
        .ok_or("replay duration exceeds the model clock")?
        / 100;
    let stakes: Vec<u64> = fs::read_to_string(weights)?
        .split_whitespace()
        .map(str::parse)
        .collect::<std::result::Result<_, _>>()?;
    let total = stakes
        .iter()
        .try_fold(0_u64, |sum, &weight| sum.checked_add(weight))
        .ok_or("total stake exceeds u64")?;
    let matrix = Path::new(matrix);
    let mut delay = routes(matrix)?;
    let geography = routes(&matrix.with_file_name("client.bin"))?;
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
    let count = if role == Role::Wan {
        blocks / batch
    } else {
        blocks
    };
    if count > 1 && !offset.is_multiple_of(WINDOW) {
        return Err("multi-slot draw offset must be a multiple of four".into());
    }
    if role == Role::Lan {
        for a in 0..n {
            for b in 0..n {
                delay[a * n + b] = if a == b { 0 } else { 500_000 };
            }
        }
    }
    let site_rate: u64 = match env::var("MODEL_SITE_BPS") {
        Ok(value) => value
            .parse()
            .map_err(|_| "MODEL_SITE_BPS must be a nonnegative integer")?,
        Err(env::VarError::NotPresent) => 0,
        Err(error) => return Err(error.into()),
    };
    let imported = if role == Role::Wan {
        checkpoint::imports(Path::new(pairs), blocks, n, replay_cost)?
    } else {
        vec![]
    };
    let mut model = Model {
        role,
        batch,
        imported,
        site_free: 0,
        site_rate,
        n,
        observer,
        duration,
        reference_handoff,
        group_replay: replay_cost / GROUPS as Time,
        access: return_override.unwrap_or(if role == Role::Lan {
            500_000
        } else {
            500_000 + geography[observer]
        }),
        link_bytes: if role == Role::Wan {
            CHECKPOINT_BYTES
        } else {
            SOURCE_BYTES
        },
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
    model.load_slots(Path::new(draws), offset, count)?;
    if role != Role::Wan {
        model.load_probes(Path::new(submissions))?;
    }
    let rows = trace::open(dir)?;
    if detail {
        model.trace = Some(trace::file(dir, "consensus.csv")?);
    }
    model.propose(0);
    while let Some((t, e)) = model.clock.next() {
        model.now = t;
        model.event(e);
    }
    model.write_results(dir, rows)
}

impl Model {
    fn load_slots(&mut self, path: &Path, offset: usize, count: usize) -> Result<()> {
        let n = self.n;
        let mut lines = BufReader::new(File::open(path)?).lines().skip(offset);
        for h in 0..count {
            let line = lines.next().ok_or("draw file too short")??;
            let mut fields = line.split_whitespace();
            let leader: usize = fields.next().ok_or("missing leader")?.parse()?;
            let relay: Vec<u16> = fields
                .take(SHREDS * GROUPS)
                .map(str::parse)
                .collect::<std::result::Result<_, _>>()?;
            if leader >= n
                || relay.len() != SHREDS * GROUPS
                || relay.iter().any(|&v| v as usize >= n)
            {
                return Err("invalid relay draw".into());
            }
            self.slots.push(Slot {
                leader,
                relay,
                ready: if self.role == Role::Wan {
                    self.end_of_batch(h, leader).end
                } else {
                    0
                },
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
                        certified: -1,
                        sent: -1,
                        delivered: -1,
                        proposal_received: -1,
                        ..Replica::default()
                    };
                    n
                ],
                seal: -1,
                first_shred: -1,
                promise: -1,
            });
        }
        Ok(())
    }

    fn load_probes(&mut self, path: &Path) -> Result<()> {
        let mut client_free = 0;
        for s in fs::read_to_string(path)?.split_whitespace() {
            let submit: Time = s.parse()?;
            client_free = submit.max(client_free);
            self.probes.push(Probe {
                submit,
                client_start: client_free,
                at_leader: -1,
                admitted: -1,
                slot: 0,
            });
            client_free += self.n as Time * 1024;
        }
        if self.probes.len() == 1 {
            let leader = self.slots[0].leader;
            self.slots[0].ready = self.probes[0]
                .client_start
                .checked_add(self.submission_delay(leader))
                .ok_or("isolated submission time exceeds the model clock")?;
        }
        Ok(())
    }
}

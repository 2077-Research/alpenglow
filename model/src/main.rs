// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Multi-slot Alpenglow event simulation.
mod checkpoint;
mod clock;
mod consensus;
mod source;
mod trace;
use checkpoint::{Imported, Role};
use clock::Clock;
use consensus::{Message, Node};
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
const BITS_NS_PER_BYTE: u64 = 8_000_000_000;
const WINDOW: usize = 4;
const GROUPS: usize = 4;
const SHREDS: usize = 64;
const DATA_SHREDS: u8 = (SHREDS / 2) as u8;
const SHRED_BYTES: Time = 551;
const SOURCE_BYTES: Time = 31_744 + 40;
#[derive(Clone, Copy)]
enum Kind {
    Receive(u16, Message),
    Propose,
    Direct(u8),
    Forward(u8),
    Release(u8),
    ReplayDone(u8),
    Checkpoint,
    CheckpointReady,
    SiteUpload,
}
#[derive(Clone, Copy)]
struct Event {
    h: u16,
    to: u16,
    kind: Kind,
}
impl Event {
    fn new(h: usize, to: usize, kind: Kind) -> Self {
        Self {
            h: h as u16,
            to: to as u16,
            kind,
        }
    }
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
// All copies occupy one sender queue, including deliveries the simulator can skip.
struct Transmission {
    start: Time,
    end: Time,
    sender: usize,
    bytes: Time,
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
    group_replay: Time,
    return_override: Option<Time>,
    link_bytes: Time,
    now: Time,
    next_probe: usize,
    next_replay: Vec<(usize, usize)>,
    quorum: u64,
    fast_quorum: u64,
    stakes: Vec<u64>,
    bandwidth: Vec<u64>,
    delay: Vec<Time>,
    geography: Vec<Time>,
    free: Vec<Time>,
    proved_prefix: Vec<usize>,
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
    const USAGE: &str = "usage: alpenglow-model ROLE N OBSERVER SLOT_NS REPLAY_PCT BATCH BLOCKS TICK_NS [RECEIPT_RETURN_NS] WEIGHTS MATRIX DRAWS OFFSET SUBMISSIONS OUTPUT PAIRS DETAIL";
    let args: Vec<_> = env::args().skip(1).collect();
    let [
        role,
        n,
        observer,
        duration,
        percent,
        batch,
        blocks,
        tick,
        receipt @ ..,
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
        return Err(USAGE.into());
    };
    let return_override = match receipt {
        [] => None,
        [ns] => Some(ns.parse::<Time>()?),
        _ => return Err(USAGE.into()),
    };
    if return_override.is_some_and(|ns| ns < 0) {
        return Err("receipt return time must be nonnegative".into());
    }
    let role = match role.as_str() {
        "stock" => Role::Stock,
        "lan" => Role::Lan,
        "wan" => Role::Wan,
        _ => return Err("unknown role".into()),
    };
    let n: usize = n.parse()?;
    let observer: usize = observer.parse()?;
    let duration: Time = duration.parse()?;
    if env::var_os("MODEL_HANDOFF").is_some_and(|value| value != "deadline") {
        return Err("only MODEL_HANDOFF=deadline is supported".into());
    }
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
            (rate as u64).max(1_000_000_000)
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
        delay.fill(500_000);
        for self_link in delay.iter_mut().step_by(n + 1) {
            *self_link = 0;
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
        group_replay: replay_cost / GROUPS as Time,
        return_override,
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
        proved_prefix: vec![0; n],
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
    fn transmit(&mut self, h: usize, sender: usize, bytes: Time, copies: usize) -> Transmission {
        let start = self.now.max(self.free[sender]);
        let total = bytes * copies as Time;
        let duration =
            (total as u128 * BITS_NS_PER_BYTE as u128).div_ceil(self.bandwidth[sender] as u128);
        let end = start + duration as Time;
        self.free[sender] = end;
        let slot = &mut self.slots[h];
        slot.peak = slot.peak.max(start - self.now);
        slot.bytes += total;
        Transmission {
            start,
            end,
            sender,
            bytes,
        }
    }

    // Only fixed-size packets fan out. Even the largest bitmap certificate
    // times 65,535 destinations fits u64 here. Full receipts above can be larger.
    // Position is one-based. Round after serializing the entire prefix.
    #[inline]
    fn arrival(&self, tx: &Transmission, position: usize, dst: usize) -> Time {
        let ns = tx.bytes as u64 * position as u64 * BITS_NS_PER_BYTE;
        let elapsed = ns.div_ceil(self.bandwidth[tx.sender]);
        tx.start + elapsed as Time + self.delay[tx.sender * self.n + dst]
    }

    fn enqueue(&mut self, t: Time, e: Event) {
        debug_assert!(t >= self.now);
        self.clock.push(t, e);
    }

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
                nodes: vec![Node::default(); n],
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

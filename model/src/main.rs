// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Rust port of the multi-slot Alpenglow event model in consensus.hpp and stream.cpp.
mod checkpoint;
mod clock;
use checkpoint::{Imported, Role};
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
const GROUPS: usize = 4;
const SHREDS: usize = 64;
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
struct Draw {
    leader: usize,
    relay: Vec<u16>,
}
#[derive(Clone, Default)]
struct Node {
    votes: u64,
    finals: u64,
    decoded: bool,
    pending: bool,
    voted: bool,
    slow: bool,
    parent_ready: bool,
    certs: [bool; 4],
    earliest: [Time; 4],
    witness: i32,
    proof_bytes: Time,
}
struct Slot {
    ready: Time,
    start: Time,
    block: Time,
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
    received: Time,
}
#[derive(Clone, Default)]
struct Replica {
    shards: [u8; 4],
    available: u8,
    executed: usize,
    busy: bool,
    decoded: Time,
    first_replay: Time,
    executed_at: Time,
    first_vote: Time,
    certified: Time,
    sent: Time,
    delivered: Time,
    proposal_received: Time,
}
struct Height {
    replicas: Vec<Replica>,
    seal: Time,
    first_shred: Time,
    final_scheduled: bool,
    first_probe: usize,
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
    percent: Time,
    access: Time,
    link_bytes: Time,
    now: Time,
    next_slot: usize,
    next_probe: usize,
    total: u64,
    stakes: Vec<u64>,
    bandwidth: Vec<Time>,
    delay: Vec<Time>,
    geography: Vec<Time>,
    free: Vec<Time>,
    proof_tip: Vec<i32>,
    highest: Vec<i32>,
    draws: Vec<Draw>,
    slots: Vec<Slot>,
    heights: Vec<Height>,
    probes: Vec<Probe>,
    clock: Clock,
    wire: [Time; 6],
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
    let role = match a[1].as_str() {
        "stock" => Role::Stock,
        "lan" => Role::Lan,
        "wan" => Role::Wan,
        _ => return Err("unknown role".into()),
    };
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
    let mut delay = routes(Path::new(&a[10]))?;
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
    let count = if role == Role::Wan {
        blocks / batch
    } else {
        blocks
    };
    if count > 1 && offset % 4 != 0 {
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
        checkpoint::imports(Path::new(&a[15]), blocks, n, duration * percent / 100)?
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
        percent,
        access: return_override.unwrap_or(if role == Role::Lan {
            500_000
        } else {
            500_000 + geography[observer]
        }),
        link_bytes: if role == Role::Wan { 192 } else { SOURCE_BYTES },
        now: 0,
        next_slot: 0,
        next_probe: 0,
        total,
        stakes,
        bandwidth,
        delay,
        geography,
        free: vec![0; n],
        proof_tip: vec![-1; n],
        highest: vec![-1; n],
        draws: vec![],
        slots: vec![],
        heights: vec![],
        probes: vec![],
        clock: Clock::new(tick),
        wire: {
            let bitmap = 8 * n.div_ceil(64) as Time;
            [
                152,
                120,
                170 + bitmap,
                168 + bitmap,
                168 + bitmap,
                136 + bitmap,
            ]
        },
        trace: None,
    };
    let mut lines = BufReader::new(File::open(&a[11])?).lines().skip(offset);
    for h in 0..count {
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
        model.draws.push(Draw { leader, relay });
        model.slots.push(Slot {
            ready: if role == Role::Wan {
                model.end_of_batch(h, leader).end
            } else {
                0
            },
            start: -1,
            block: -1,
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
        });
        model.heights.push(Height {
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
            final_scheduled: false,
            first_probe: 0,
        });
    }
    if role != Role::Wan {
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
                received: -1,
            });
            client_free += n as Time * 1024;
        }
        if model.probes.len() == 1 {
            let leader = model.draws[0].leader;
            model.slots[0].ready = model.probes[0]
                .client_start
                .checked_add(model.client_link(leader) + (leader + 1) as Time * 1024)
                .ok_or("isolated submission time exceeds the model clock")?;
        }
    }
    let mut rows = output(dir)?;
    if detail {
        model.trace = Some(file(dir, "consensus.csv")?);
    }
    model.start_next();
    while let Some((t, e)) = model.clock.next() {
        model.now = t;
        model.event(e);
    }
    let mut clients = file(dir, "clients.csv")?;
    let mut pairs = if role == Role::Lan {
        Some(file(dir, "pairs.bin")?)
    } else {
        None
    };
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
    write!(
        rows,
        "slot,leader,start_ns,first_shred_ns,seal_ns,executed_ns,final_ns,receipt_ns,bytes,queue_ns"
    )?;
    if role == Role::Wan {
        write!(rows, ",checkpoint_ready_ns")?;
    }
    writeln!(rows)?;
    for (h, s) in model.slots.iter().enumerate() {
        if s.received < s.final_at || s.final_at < 0 || s.start < s.ready {
            return Err("unfinished source or proof".into());
        }
        let height = &model.heights[h];
        let executed = if role == Role::Wan {
            model.end_of_batch(h, observer).end
        } else {
            s.block
        };
        write!(
            rows,
            "{h},{},{},{},{},{},{},{},{},{}",
            model.draws[h].leader,
            s.start,
            height.first_shred,
            height.seal,
            executed,
            s.final_at,
            s.received,
            s.bytes,
            s.peak
        )?;
        if role == Role::Wan {
            write!(rows, ",{}", s.block)?;
        }
        writeln!(rows)?;
        for (v, r) in height.replicas.iter().enumerate() {
            if let Some(out) = &mut pairs {
                if r.certified < height.seal || r.sent < r.certified || r.delivered <= r.sent {
                    return Err("unfinished upload".into());
                }
                out.write_all(&r.delivered.to_le_bytes())?;
                out.write_all(&s.nodes[v].proof_bytes.to_le_bytes())?;
            }
            if let Some(out) = &mut replicas {
                let (decoded, start, end) = if role == Role::Wan {
                    let p = model.end_of_batch(h, v);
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
    }
    writeln!(clients, "submit_ns,at_leader_ns,included_ns,slot,soft_ns")?;
    for p in &model.probes[..model.next_probe] {
        writeln!(
            clients,
            "{},{},{},{},{}",
            p.submit,
            p.at_leader,
            p.admitted,
            p.slot,
            if role == Role::Stock {
                p.received
            } else {
                model.slots[p.slot].received
            }
        )?;
    }
    if let Some(out) = &mut pairs {
        out.flush()?;
    }
    if detail && role == Role::Wan {
        let mut out = file(dir, "replay.csv")?;
        writeln!(out, "height,node,arrival_ns,replay_start_ns,replay_end_ns")?;
        for (i, p) in model.imported.iter().enumerate() {
            writeln!(
                out,
                "{},{},{},{},{}",
                i / n + 1,
                i % n,
                p.arrival,
                p.start,
                p.end
            )?;
        }
        out.flush()?;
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

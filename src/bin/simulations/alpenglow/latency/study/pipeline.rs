// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Time-ordered, overlapping invocations of the Rotor and Alpenglow matrix stages.
use std::io::BufWriter;

use super::*;
use crate::discrete_event_simulator::Calendar;
use crate::rotor::LatencyEvent as Rotor;

const ACCESS: SimTime = SimTime::new(500_000);
fn ns(t: SimTime) -> u64 {
    t.nanos().expect("finite event")
}
fn id(v: usize) -> ValidatorIndex {
    ValidatorIndex::new(v as u64)
}

#[derive(Clone, Copy)]
enum Action {
    Slice(usize, usize),
    Decide(usize),
}
type Queue = Calendar<Action>;

#[derive(Default)]
struct Block {
    start: SimTime,
    first: SimTime,
    seal: SimTime,
    soft: SimTime,
    receipt: SimTime,
    bytes: u64,
    peak: u64,
    executed: Vec<SimTime>,
    votes: Vec<SimTime>,
    notar: Vec<SimTime>,
    finalized: Vec<SimTime>,
}

fn wait_for(times: &mut [SimTime], required: &[SimTime]) {
    assert_eq!(times.len(), required.len());
    for (t, &at) in times.iter_mut().zip(required) {
        *t = (*t).max(at);
    }
}

type Csv = BufWriter<fs::File>;

fn csv(dir: &Path, name: &str, header: &str) -> Result<Csv> {
    let mut out = BufWriter::new(fs::File::create_new(dir.join(name))?);
    writeln!(out, "{header}")?;
    Ok(out)
}

struct Chain<'a> {
    engine: Engine,
    instance: &'a LatencySimInstance,
    resources: Resources,
    blocks: Vec<Block>,
    written: usize,
    summary: Csv,
    replicas: Option<Csv>,
    replay: Vec<SimTime>,
    opts: &'a Options,
    client: &'a [SimTime],
}

impl<'a> Chain<'a> {
    fn new(
        dir: &Path,
        env: SimulationEnvironment,
        instance: &'a LatencySimInstance,
        opts: &'a Options,
        client: &'a [SimTime],
    ) -> Result<Self> {
        let n = env.num_validators();
        fs::create_dir_all(dir)?;
        Ok(Self {
            written: 0,
            summary: csv(
                dir,
                "blocks.csv",
                "slot,leader,start_ns,first_shred_ns,seal_ns,executed_ns,final_ns,receipt_ns,bytes,queue_ns,soft_ns,access_ns",
            )?,
            replicas: opts
                .detail
                .then(|| {
                    csv(
                        dir,
                        "replicas.csv",
                        "slot,node,executed_ns,vote_ns,notar_ns,final_ns",
                    )
                })
                .transpose()?,
            engine: engine(env, instance.params.clone()),
            instance,
            resources: Resources::new(n),
            blocks: (0..opts.blocks).map(|_| Block::default()).collect(),
            replay: vec![SimTime::ZERO; n],
            opts,
            client,
        })
    }
    fn handoff(&self, h: usize) -> bool {
        h > 0 && h.is_multiple_of(self.instance.params.num_slots_per_window)
    }
    fn leader(&self, h: usize) -> ValidatorIndex {
        self.instance.rotor_instances[h].leader
    }
    fn access(&self, v: usize) -> SimTime {
        ACCESS + self.client[v]
    }

    fn open(&mut self, h: usize, at: SimTime, q: &mut Queue) {
        if h >= self.blocks.len() {
            return;
        }
        let leader = self.leader(h).as_usize();
        let mut start = at;
        let mut evidence = SimTime::ZERO;
        if self.handoff(h) {
            start = start.max(self.blocks[h - 1].executed[leader]);
            evidence = self.blocks[h - 1].notar[leader];
        } else if h == 0 && self.opts.idle {
            start = self.access(leader) + SimTime::new((leader + 1) as u64 * 1024);
        }
        self.blocks[h].start = start;
        for g in 0..ROTOR.slices {
            let deadline =
                start + SimTime::new((g + 1) as u64 * self.opts.slot_ns / ROTOR.slices as u64);
            let release = if g + 1 == ROTOR.slices {
                deadline.max(evidence)
            } else {
                deadline
            };
            q.push(release, Action::Slice(h, g));
        }
    }

    fn account(&mut self, h: usize) {
        let net = &self.resources.network;
        self.blocks[h].bytes += net.bytes;
        self.blocks[h].peak = self.blocks[h].peak.max(net.peak);
    }

    fn slice(&mut self, h: usize, g: usize, now: SimTime, q: &mut Queue) {
        let draw = &self.instance.rotor_instances[h];
        let leader = draw.leader;
        let env = &self.engine.environment;
        let last = g + 1 == ROTOR.slices;
        self.resources.network.begin_matrix();
        if last {
            self.blocks[h].seal = now;
            let bytes = self.opts.block_bytes() + 136;
            let at = self.resources.network.send(leader, now, bytes, env);
            self.blocks[h].soft =
                at + env.transmission_delay(bytes, leader) + self.access(leader.as_usize());
        }
        // Reserve only this slice. Direct(0) measures its offsets from the
        // actual send start, so earlier slices are never charged twice.
        let start = self
            .resources
            .network
            .send(leader, now, ROTOR.shreds * env.shred_bytes, env);
        if g == 0 {
            self.blocks[h].first = start
        }
        let slice = RotorInstance {
            leader,
            params: RotorParams { slices: 1, ..ROTOR },
            relays: vec![draw.relays[g].clone()],
        };
        let direct =
            Rotor::Direct(0).calculate_timing(start, &[], &slice, &mut self.resources, env);
        let forward = Rotor::StartForwarding(0).calculate_timing(
            start,
            &[&direct],
            &slice,
            &mut self.resources,
            env,
        );
        let decoded =
            Rotor::Rotor(0).calculate_timing(start, &[&forward], &slice, &mut self.resources, env);
        let cost =
            SimTime::new(self.opts.slot_ns * self.opts.replay_pct / 100 / ROTOR.slices as u64);
        for (v, t) in self.replay.iter_mut().enumerate() {
            *t = if v == leader.as_usize() {
                now
            } else {
                (*t).max(decoded[v]) + cost
            };
        }
        self.account(h);
        if last {
            self.blocks[h].executed = self.replay.clone();
            self.prepare(h, q);
            if !self.handoff(h + 1) {
                self.open(h + 1, now, q);
            }
        }
    }

    fn prepare(&mut self, h: usize, q: &mut Queue) {
        let mut votes = self.blocks[h].executed.clone();
        if h > 0 {
            let prev = &self.blocks[h - 1];
            let parent = if self.handoff(h) {
                &prev.notar
            } else {
                &prev.votes
            };
            wait_for(&mut votes, parent);
        }
        q.push(
            *votes.iter().min().expect("nonempty roster"),
            Action::Decide(h),
        );
        self.blocks[h].votes = votes;
    }

    fn decide(&mut self, h: usize, now: SimTime, q: &mut Queue) -> Result<()> {
        use LatencyEvent::*;
        use LatencyTestStage::{Final1, Final2};
        let mut rows = Timings::default();
        let b = &mut self.blocks[h];
        rows.set(Block, std::mem::take(&mut b.votes));
        self.resources.network.begin_matrix();
        self.engine.run_stages(
            self.instance,
            &mut rows,
            &mut self.resources,
            [LatencyTestStage::Notar],
        );
        // A certificate can arrive ahead of the data. A final vote still
        // requires this validator's local state and parent evidence.
        b.votes = rows.take(Block);
        b.notar = rows.take(Notar);
        let mut ready = b.notar.clone();
        wait_for(&mut ready, &b.votes);
        rows.set(Notar, ready);
        self.engine.run_stages(
            self.instance,
            &mut rows,
            &mut self.resources,
            [Final1, Final2],
        );
        b.finalized = rows.take(Final);
        wait_for(&mut b.finalized, &b.votes);
        self.account(h);
        let obs = self.opts.observer;
        let bytes =
            self.opts.block_bytes() + self.opts.proof_bytes(self.instance.params.cert_bytes);
        let env = &self.engine.environment;
        self.resources.network.begin_matrix();
        let at = self
            .resources
            .network
            .send(id(obs), self.blocks[h].finalized[obs], bytes, env);
        self.blocks[h].receipt = at + env.transmission_delay(bytes, id(obs)) + self.access(obs);
        self.account(h);
        if self.handoff(h + 1) {
            self.open(h + 1, now, q);
        }
        self.record(h)
    }

    fn record(&mut self, h: usize) -> Result<()> {
        // A child waits for its parent's votes or certificate. Equal vote
        // times are processed in insertion order on the shared calendar.
        ensure!(h == self.written, "out-of-order decision");
        let b = &self.blocks[h];
        let v = self.opts.observer;
        let leader = self.leader(h).as_usize();
        let access = self.access(leader);
        ensure!(
            !b.finalized.is_empty()
                && b.receipt >= b.finalized[v]
                && b.finalized[v] >= b.executed[v],
            "unfinished proof"
        );
        writeln!(
            self.summary,
            "{h},{leader},{},{},{},{},{},{},{},{},{},{}",
            ns(b.start),
            ns(b.first),
            ns(b.seal),
            ns(b.executed[v]),
            ns(b.finalized[v]),
            ns(b.receipt),
            b.bytes,
            b.peak,
            ns(b.soft),
            ns(access)
        )?;
        if let Some(out) = &mut self.replicas {
            for (i, &at) in b.executed.iter().enumerate() {
                writeln!(
                    out,
                    "{h},{i},{},{},{},{}",
                    ns(at),
                    ns(b.votes[i]),
                    ns(b.notar[i]),
                    ns(b.finalized[i])
                )?;
            }
        }
        self.written += 1;
        if h > 0 {
            self.blocks[h - 1] = Block::default();
        }
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        ensure!(self.written == self.blocks.len(), "unfinished proof");
        self.summary.flush()?;
        if let Some(mut out) = self.replicas {
            out.flush()?;
        }
        Ok(())
    }
}

pub(super) fn run(
    opts: &Options,
    dir: &Path,
    env: SimulationEnvironment,
    client: Vec<SimTime>,
    instance: LatencySimInstance,
) -> Result<()> {
    let mut q = Queue::new(opts.tick_ns);
    let mut stock = Chain::new(&dir.join("stock"), env, &instance, opts, &client)?;
    stock.open(0, SimTime::ZERO, &mut q);
    while let Some((now, action)) = q.pop() {
        match action {
            Action::Slice(h, g) => stock.slice(h, g, now, &mut q),
            Action::Decide(h) => stock.decide(h, now, &mut q)?,
        }
    }
    stock.finish()
}

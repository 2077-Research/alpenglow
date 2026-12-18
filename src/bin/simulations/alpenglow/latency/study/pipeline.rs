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

const CHECKPOINT: usize = 192;
#[derive(Clone, Copy, PartialEq, Eq)]
enum Tier {
    Stock,
    Lan,
    One,
    Eight,
    Isolated,
}
use Tier::*;
impl Tier {
    fn batch(self) -> usize {
        if self == Eight { 8 } else { 1 }
    }
    fn source(self) -> bool {
        matches!(self, Lan | Isolated)
    }
    fn wan(self) -> bool {
        matches!(self, One | Eight)
    }
}

enum Action {
    Slice(Tier, usize, usize),
    Decide(Tier, usize),
    Replay(Tier, usize, Vec<SimTime>),
    Propose(Tier, usize),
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
    proposal: Vec<SimTime>,
}

struct Chain<'a> {
    tier: Tier,
    engine: Engine,
    instance: &'a LatencySimInstance,
    resources: Resources,
    blocks: Vec<Block>,
    replay: Vec<SimTime>,
    opts: &'a Options,
    client: &'a [SimTime],
}

impl<'a> Chain<'a> {
    fn new(
        tier: Tier,
        env: SimulationEnvironment,
        instance: &'a LatencySimInstance,
        opts: &'a Options,
        client: &'a [SimTime],
    ) -> Self {
        let n = env.num_validators();
        let count = if opts.idle && matches!(tier, Stock | Isolated | One) {
            1
        } else {
            opts.blocks / tier.batch()
        };
        Self {
            tier,
            engine: engine(env, instance.params.clone()),
            instance,
            resources: Resources::new(n),
            blocks: (0..count).map(|_| Block::default()).collect(),
            replay: vec![SimTime::ZERO; n],
            opts,
            client,
        }
    }
    fn handoff(&self, h: usize) -> bool {
        h > 0 && h.is_multiple_of(self.instance.params.num_slots_per_window)
    }
    fn leader(&self, h: usize) -> ValidatorIndex {
        self.instance.rotor_instances[h].leader
    }
    fn access(&self, v: usize) -> SimTime {
        if self.tier.source() {
            ACCESS
        } else {
            ACCESS + self.client[v]
        }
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
            q.push(release, Action::Slice(self.tier, h, g));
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
            if self.tier == Stock {
                let bytes = self.opts.block_bytes() + 136;
                let at = self.resources.network.send(leader, now, bytes, env);
                self.blocks[h].soft =
                    at + env.transmission_delay(bytes, leader) + self.access(leader.as_usize());
            }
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
        for (v, &arrival) in self.blocks[h].proposal.iter().enumerate() {
            votes[v] = votes[v].max(arrival);
        }
        if h > 0 {
            let prev = &self.blocks[h - 1];
            let parent = if self.handoff(h) {
                &prev.notar
            } else {
                &prev.votes
            };
            for (v, t) in votes.iter_mut().enumerate() {
                *t = (*t).max(parent[v]);
            }
        }
        q.push(
            *votes.iter().min().expect("nonempty roster"),
            Action::Decide(self.tier, h),
        );
        self.blocks[h].votes = votes;
    }

    fn decide(&mut self, h: usize, now: SimTime, q: &mut Queue) {
        use LatencyEvent::*;
        use LatencyTestStage::{Final1, Final2};
        let mut rows = Timings::default();
        let b = &mut self.blocks[h];
        rows.initialize(Block, b.votes.len());
        for (v, &at) in b.votes.iter().enumerate() {
            rows.record(Block, at, id(v));
        }
        self.resources.network.begin_matrix();
        self.engine.run_stages(
            self.instance,
            &mut rows,
            &mut self.resources,
            [LatencyTestStage::Notar],
        );
        // A certificate can arrive ahead of the data. A final vote still
        // requires this validator's local state and parent evidence.
        b.notar = rows
            .get(LatencyEvent::Notar)
            .expect("missing notarization row")
            .to_vec();
        rows.initialize(LatencyEvent::Notar, b.votes.len());
        for (v, &at) in b.notar.iter().enumerate() {
            rows.record(LatencyEvent::Notar, at.max(b.votes[v]), id(v));
        }
        self.engine.run_stages(
            self.instance,
            &mut rows,
            &mut self.resources,
            [Final1, Final2],
        );
        b.finalized = rows
            .get(Final)
            .expect("missing finality row")
            .iter()
            .zip(&b.votes)
            .map(|(&t, &vote)| t.max(vote))
            .collect();
        self.account(h);
        let obs = self.opts.observer;
        let proof = self.opts.proof_bytes(self.instance.params.cert_bytes);
        let block = self.opts.block_bytes() + proof;
        let bytes = if self.tier.wan() {
            CHECKPOINT + proof + self.tier.batch() * block
        } else {
            block
        };
        let env = &self.engine.environment;
        self.resources.network.begin_matrix();
        if self.tier.source() {
            // Each matrix entry sends at its own proof time. The two WAN
            // counterfactuals consume the same single billed LAN upload.
            let mut arrivals = vec![SimTime::ZERO; self.blocks[h].finalized.len()];
            for (v, &at) in self.blocks[h].finalized.iter().enumerate() {
                let start = self.resources.network.send(id(v), at, bytes, env);
                arrivals[v] = start + env.transmission_delay(bytes, id(v));
            }
            q.push(now, Action::Replay(self.tier, h, arrivals));
        }
        let at = self
            .resources
            .network
            .send(id(obs), self.blocks[h].finalized[obs], bytes, env);
        self.blocks[h].receipt = at + env.transmission_delay(bytes, id(obs)) + self.access(obs);
        self.account(h);
        if self.tier.source() {
            self.blocks[h].soft = self.blocks[h].receipt;
        }
        if self.handoff(h + 1) {
            if self.tier.wan() {
                self.try_proposal(h + 1, now, q);
            } else {
                self.open(h + 1, now, q);
            }
        }
    }

    fn replay_prefix(
        &mut self,
        h: usize,
        arrivals: &[SimTime],
        now: SimTime,
        q: &mut Queue,
        trace: &mut Option<BufWriter<fs::File>>,
    ) -> Result<()> {
        let cost = SimTime::new(self.opts.slot_ns * self.opts.replay_pct / 100);
        for (v, (&arrival, end)) in arrivals.iter().zip(&mut self.replay).enumerate() {
            let start = arrival.max(*end);
            *end = start + cost;
            if let Some(out) = trace {
                writeln!(
                    out,
                    "{},{v},{},{},{}",
                    h + 1,
                    ns(arrival),
                    ns(start),
                    ns(*end)
                )?;
            }
        }
        let batch = self.tier.batch();
        if (h + 1).is_multiple_of(batch) {
            let index = h / batch;
            self.blocks[index].executed = self.replay.clone();
            self.try_proposal(index, now, q);
        }
        Ok(())
    }

    // Whichever becomes available second (the prefix or the preceding
    // proposal/parent evidence) schedules this proposal exactly once.
    fn try_proposal(&self, h: usize, now: SimTime, q: &mut Queue) {
        if h >= self.blocks.len() || self.blocks[h].executed.is_empty() {
            return;
        }
        let leader = self.leader(h).as_usize();
        let mut at = self.blocks[h].executed[leader].max(now);
        if h > 0 {
            let parent = &self.blocks[h - 1];
            if parent.votes.is_empty() {
                return;
            }
            at = at.max(parent.seal);
            if self.handoff(h) {
                if parent.notar.is_empty() {
                    return;
                }
                at = at.max(parent.notar[leader]);
            }
        }
        q.push(at, Action::Propose(self.tier, h));
    }

    fn propose(&mut self, h: usize, now: SimTime, q: &mut Queue) {
        let leader = self.leader(h);
        let env = &self.engine.environment;
        self.resources.network.begin_matrix();
        let n = env.num_validators();
        let at = self
            .resources
            .network
            .send(leader, now, n * CHECKPOINT, env);
        let b = &mut self.blocks[h];
        b.start = now;
        b.seal = now;
        b.proposal = (0..n)
            .map(|v| {
                at + env.transmission_delay((v + 1) * CHECKPOINT, leader)
                    + env.propagation_delay(leader, id(v))
            })
            .collect();
        self.account(h);
        self.prepare(h, q);
        if !self.handoff(h + 1) {
            self.try_proposal(h + 1, now, q);
        }
    }

    fn write(&self, dir: &Path) -> Result<()> {
        fs::create_dir_all(dir)?;
        let mut blocks = BufWriter::new(fs::File::create_new(dir.join("blocks.csv"))?);
        writeln!(
            blocks,
            "slot,leader,start_ns,first_shred_ns,seal_ns,executed_ns,final_ns,receipt_ns,bytes,queue_ns,soft_ns,access_ns,checkpoint_ready_ns"
        )?;
        let mut detail = if self.opts.detail {
            let mut out = BufWriter::new(fs::File::create_new(dir.join("replicas.csv"))?);
            writeln!(
                out,
                "slot,node,executed_ns,vote_ns,notar_ns,final_ns,proposal_received_ns"
            )?;
            Some(out)
        } else {
            None
        };
        for (h, b) in self.blocks.iter().enumerate() {
            let v = self.opts.observer;
            let leader = self.leader(h).as_usize();
            ensure!(
                !b.finalized.is_empty()
                    && b.receipt >= b.finalized[v]
                    && b.finalized[v] >= b.executed[v],
                "unfinished proof"
            );
            writeln!(
                blocks,
                "{h},{leader},{},{},{},{},{},{},{},{},{},{},{}",
                ns(b.start),
                ns(b.first),
                ns(b.seal),
                ns(b.executed[v]),
                ns(b.finalized[v]),
                ns(b.receipt),
                b.bytes,
                b.peak,
                ns(b.soft),
                ns(self.access(leader)),
                b.proposal.get(v).map_or(0, |&p| ns(p.max(b.executed[v])))
            )?;
            if let Some(out) = &mut detail {
                for (i, &at) in b.executed.iter().enumerate() {
                    writeln!(
                        out,
                        "{h},{i},{},{},{},{},{}",
                        ns(at),
                        ns(b.votes[i]),
                        ns(b.notar[i]),
                        ns(b.finalized[i]),
                        b.proposal.get(i).copied().map_or(0, ns)
                    )?;
                }
            }
        }
        if let Some(mut out) = detail {
            out.flush()?;
        }
        blocks.flush()?;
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
    let mut chains = vec![Chain::new(Stock, env.clone(), &instance, opts, &client)];
    if opts.paired {
        let n = env.num_validators();
        let mut routes = vec![ACCESS; n * n];
        for t in routes.iter_mut().step_by(n + 1) {
            *t = SimTime::ZERO;
        }
        let mut lan = env.clone().with_routes(routes);
        cache_messages(&mut lan, &instance.params);
        for (tier, links) in [
            (Lan, lan.clone()),
            (One, env.clone()),
            (Eight, env),
            (Isolated, lan),
        ] {
            if tier != Isolated || opts.idle {
                chains.push(Chain::new(tier, links, &instance, opts, &client));
            }
        }
    }
    let mut site = [Resources::new(1), Resources::new(1)];
    let mut traces = [None, None];
    if opts.detail && opts.paired {
        for (trace, name) in traces.iter_mut().zip(["one", "eight"]) {
            fs::create_dir_all(dir.join(name))?;
            let mut out = BufWriter::new(fs::File::create_new(dir.join(name).join("replay.csv"))?);
            writeln!(out, "height,node,arrival_ns,replay_start_ns,replay_end_ns")?;
            *trace = Some(out);
        }
    }
    for chain in &mut chains {
        if !chain.tier.wan() {
            chain.open(0, SimTime::ZERO, &mut q);
        }
    }
    while let Some((now, action)) = q.pop() {
        match action {
            Action::Slice(t, h, g) => chains[t as usize].slice(h, g, now, &mut q),
            Action::Decide(t, h) => chains[t as usize].decide(h, now, &mut q),
            Action::Propose(t, h) => chains[t as usize].propose(h, now, &mut q),
            Action::Replay(source, h, mut arrivals) => {
                if opts.site_bps != 0 {
                    let link = &mut site[usize::from(source == Isolated)].network;
                    link.begin_matrix();
                    let duration = SimTime::new(
                        ((opts.block_bytes() + opts.proof_bytes(instance.params.cert_bytes))
                            as u64
                            * 8_000_000_000)
                            .div_ceil(opts.site_bps),
                    );
                    let mut order: Vec<_> = (0..arrivals.len()).collect();
                    order.sort_unstable_by_key(|&v| (arrivals[v], v));
                    for v in order {
                        arrivals[v] = link.schedule(id(0), arrivals[v], duration);
                    }
                }
                for (t, &delay) in arrivals.iter_mut().zip(&client) {
                    *t += delay;
                }
                if !opts.idle || source == Isolated {
                    chains[One as usize].replay_prefix(
                        h,
                        &arrivals,
                        now,
                        &mut q,
                        &mut traces[0],
                    )?;
                }
                if source == Lan {
                    chains[Eight as usize].replay_prefix(
                        h,
                        &arrivals,
                        now,
                        &mut q,
                        &mut traces[1],
                    )?;
                }
            }
        }
    }
    for out in traces.iter_mut().flatten() {
        out.flush()?;
    }
    for (chain, name) in chains
        .iter()
        .zip(["stock", "lan", "one", "eight", "single"])
    {
        chain.write(&dir.join(name))?;
    }
    Ok(())
}

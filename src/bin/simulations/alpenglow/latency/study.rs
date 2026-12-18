// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Deterministic inputs for the upstream latency experiment.
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;

use ::alpenglow::crypto::{aggsig, signature};
use ::alpenglow::{Stake, ValidatorIndex, ValidatorInfo};
use anyhow::{Context, Result, ensure};

use super::*;

const ROTOR: RotorParams = RotorParams {
    data_shreds: 32,
    shreds: 64,
    slices: 4,
};

fn routes(path: &Path) -> Result<Vec<SimTime>> {
    let data = fs::read(path)?;
    let (words, tail) = data.as_chunks::<4>();
    ensure!(tail.is_empty(), "truncated route matrix");
    Ok(words
        .iter()
        .map(|&x| SimTime::new(u32::from_le_bytes(x) as u64 * 1_000))
        .collect())
}

fn environment(path: &Path) -> Result<SimulationEnvironment> {
    let weights = fs::read_to_string(path.join("weights.txt"))?
        .split_whitespace()
        .map(str::parse::<u64>)
        .collect::<Result<Vec<_>, _>>()?;
    let n = weights.len();
    let total = weights.iter().map(|&x| u128::from(x)).sum::<u128>();
    ensure!(
        (2..=65535).contains(&n) && !weights.contains(&0) && total <= u64::MAX as u128,
        "invalid roster or total stake"
    );
    let links = routes(&path.join("matrix.bin"))?;
    ensure!(links.len() == n * n, "route or stake mismatch");
    // The latency simulator never signs. Only validator IDs and weights enter timing.
    let pubkey = signature::SecretKey::new(&mut rand::rng()).to_pk();
    let voting_pubkey = aggsig::SecretKey::new(&mut rand::rng()).to_pk();
    let socket = ([127, 0, 0, 1], 0).into();
    let validators = weights
        .iter()
        .enumerate()
        .map(|(i, &stake)| ValidatorInfo {
            id: ValidatorIndex::new(i as u64),
            stake: Stake::new(stake),
            pubkey,
            voting_pubkey,
            all2all_address: socket,
            disseminator_address: socket,
            repair_requester_address: socket,
            repair_responder_address: socket,
        })
        .collect();
    let rates = weights
        .iter()
        .map(|&w| {
            let rate = (10_000_000_000u128 * n as u128 * w as u128 + total / 2) / total;
            (rate as u64).max(1_000_000_000)
        })
        .collect();
    Ok(SimulationEnvironment::new(validators, vec![])
        .with_routes(links)
        .with_bandwidths(10_000_000_000, rates))
}

fn draws(path: &Path, n: usize, offset: usize, count: usize) -> Result<Vec<RotorInstance>> {
    let lines = BufReader::new(fs::File::open(path.join("draws"))?).lines();
    let mut result = Vec::with_capacity(count);
    for line in lines.skip(offset).take(count) {
        let row = line?
            .split_whitespace()
            .map(str::parse::<usize>)
            .collect::<Result<Vec<_>, _>>()?;
        ensure!(
            row.len() > ROTOR.slices * ROTOR.shreds && row.iter().all(|&v| v < n),
            "invalid relay draw"
        );
        let relays = row[1..]
            .as_chunks::<{ ROTOR.shreds }>()
            .0
            .iter()
            .take(ROTOR.slices)
            .map(|slice| {
                slice
                    .iter()
                    .map(|&v| ValidatorIndex::new(v as u64))
                    .collect()
            })
            .collect();
        result.push(RotorInstance {
            leader: ValidatorIndex::new(row[0] as u64),
            relays,
            params: ROTOR,
        });
    }
    ensure!(result.len() == count, "draw file too short");
    Ok(result)
}

mod pipeline;

#[derive(Debug, clap::Args)]
pub(crate) struct Options {
    /// Run a chain instead of printing the one-slot latency matrix.
    #[arg(long)]
    output: Option<std::path::PathBuf>,
    #[arg(long, default_value_t = 1)]
    blocks: usize,
    #[arg(long, default_value_t = 0)]
    observer: usize,
    #[arg(long, default_value_t = 20_000_000)]
    slot_ns: u64,
    #[arg(long, default_value_t = 25)]
    replay_pct: u64,
    /// 128-byte application sends, equally split across the four slices.
    #[arg(long, default_value_t = 512)]
    sends_per_block: usize,
    /// Retain the simulator's 192-byte votes and 448-byte certificates.
    #[arg(long)]
    nominal_consensus: bool,
    #[arg(long, default_value_t = 1)]
    tick_ns: u64,
    #[arg(long)]
    idle: bool,
    #[arg(long)]
    detail: bool,
    /// Share one calendar between stock, the source committee and both WAN controls.
    #[arg(long)]
    paired: bool,
    /// Optional aggregate LAN site uplink cap (zero means independent links).
    #[arg(long, default_value_t = 0)]
    site_bps: u64,
}

impl Options {
    fn block_bytes(&self) -> usize {
        // Four serialized SlicePayloads. Only one carries the 40-byte parent.
        self.sends_per_block * 128 + 9 * ROTOR.slices + 40
    }

    fn proof_bytes(&self, cert: usize) -> usize {
        // Reserve space for both notarization and finalization on the slow path.
        if self.nominal_consensus {
            cert
        } else {
            2 * cert - 32
        }
    }
}

fn cache_messages(env: &mut SimulationEnvironment, params: &LatencySimParams) {
    env.cache_broadcast(params.vote_bytes);
    if params.final_vote_bytes != params.vote_bytes {
        env.cache_broadcast(params.final_vote_bytes);
    }
    env.cache_broadcast(params.cert_bytes);
}

type Sampler = ::alpenglow::disseminator::rotor::IidQuorumSampler<StakeWeightedSampler>;
type Engine = SimulationEngine<AlpenglowLatencySimulation<Sampler, Sampler>>;

fn engine(env: SimulationEnvironment, params: LatencySimParams) -> Engine {
    let builder = RotorInstanceBuilder::new(
        StakeWeightedSampler::new(env.validators.clone()).into_quorum_strategy(1),
        StakeWeightedSampler::new(env.validators.clone()).into_quorum_strategy(ROTOR.shreds),
        ROTOR,
    );
    Engine::new(LatencySimInstanceBuilder::new(builder, params), env)
}

pub(crate) fn run(path: &Path, offset: usize, opts: Options) -> Result<()> {
    let mut env = environment(path)?;
    ensure!(
        opts.blocks > 0
            && opts.blocks <= 1024
            && opts.observer < env.num_validators()
            && opts.tick_ns > 0
            && opts.tick_ns <= 1_000_000_000
            && opts.slot_ns <= 10_000_000_000
            && opts.replay_pct <= 1000,
        "invalid dimensions"
    );
    ensure!(
        opts.blocks == 1 || offset.is_multiple_of(4),
        "draw offset must be a multiple of four"
    );
    let rotor_instances = draws(path, env.num_validators(), offset, opts.blocks)?;
    let mut params = LatencySimParams::new(ROTOR, 4, opts.blocks);
    if let Some(dir) = &opts.output {
        ensure!(
            !opts.paired || (opts.blocks.is_multiple_of(8) && (!opts.idle || opts.blocks == 8)),
            "paired runs need complete eight-block batches"
        );
        ensure!(
            (4..=1020).contains(&opts.sends_per_block) && opts.sends_per_block.is_multiple_of(4),
            "sends per block must be a multiple of 4 in 4..=1020"
        );
        // The 9 or 49 header bytes plus RS padding always consume one 64-byte
        // unit. RegularShredder adds 301 wire bytes per shred (study_wire_sizes).
        env.shred_bytes = 301 + 2 * (opts.sends_per_block / ROTOR.slices * 128 / 64 + 1);
        if !opts.nominal_consensus {
            params.vote_bytes = 152;
            params.final_vote_bytes = 120;
            // The merged final-certificate stage uses the larger fast certificate.
            params.cert_bytes = 168 + 8 * env.num_validators().div_ceil(64);
        }
        cache_messages(&mut env, &params);
        let client = routes(&path.join("client.bin"))?;
        ensure!(
            client.len() == env.num_validators(),
            "wrong client route count"
        );
        ensure!(!dir.exists(), "output already exists");
        return pipeline::run(
            &opts,
            dir,
            env,
            client,
            LatencySimInstance {
                rotor_instances,
                params,
            },
        );
    }
    ensure!(opts.blocks == 1, "provide --output for a chain");
    cache_messages(&mut env, &params);
    let engine = engine(env, params.clone());
    let instance = LatencySimInstance {
        rotor_instances,
        params,
    };
    let mut timings = Timings::default();
    engine.run(&instance, &mut timings);
    let mut out = std::io::BufWriter::new(std::io::stdout().lock());
    writeln!(out, "event,node,ns")?;
    for stage in LatencyTestStage::all() {
        for event in stage
            .events(&instance.params)
            .into_iter()
            .filter(Event::should_track_stats)
        {
            for (v, t) in timings
                .get(event)
                .context("missing stage")?
                .iter()
                .enumerate()
            {
                writeln!(
                    out,
                    "{},{v},{}",
                    event.name(),
                    t.nanos().context("unfinished stage")?
                )?;
            }
        }
    }
    out.flush()?;
    Ok(())
}

// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Simulated latency test for the Alpenglow protocol.
//!
//! So far, this test can only simulate the happy path.

pub(crate) mod study;

use std::hash::Hash;
use std::marker::PhantomData;

use alpenglow::disseminator::rotor::{
    QuorumSamplingStrategy, SamplingStrategy, StakeWeightedSampler,
};
use rand::prelude::*;

use crate::discrete_event_simulator::{
    Builder, Event, Protocol, Resources, SimTime, SimulationEngine, SimulationEnvironment, Stage,
    Timings, broadcast, broadcast_first_arrival_or_dep, broadcast_stake_threshold, column_min,
    stake_threshold,
};
use crate::rotor::{RotorInstance, RotorInstanceBuilder, RotorLatencySimulation, RotorParams};

/// Size (in bytes) assumed per vote in the simulation.
const VOTE_SIZE: usize = 128 /* sig */ + 64 /* slot, hash, flags */;
/// Size (in bytes) assumed per certificate in the simulation.
const CERT_SIZE: usize = 128 /* sig */ + 256 /* bitmap */ + 64 /* slot, hash, flags */;

/// Marker type for the Alpenglow latency simulation.
pub(crate) struct AlpenglowLatencySimulation<L: SamplingStrategy, R: QuorumSamplingStrategy> {
    _leader_sampler: PhantomData<L>,
    _rotor_sampler: PhantomData<R>,
}

impl<L: SamplingStrategy, R: QuorumSamplingStrategy> Protocol for AlpenglowLatencySimulation<L, R> {
    type Event = LatencyEvent;
    type Stage = LatencyTestStage;
    type Params = LatencySimParams;
    type Instance = LatencySimInstance;
    type Builder = LatencySimInstanceBuilder<L, R>;
}

/// The sequential stages of the latency test.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum LatencyTestStage {
    Rotor,
    Notar,
    Final1,
    Final2,
}

impl Stage for LatencyTestStage {
    type Event = LatencyEvent;
    type Params = LatencySimParams;

    fn first() -> Self {
        Self::Rotor
    }

    fn next(&self) -> Option<Self> {
        match self {
            Self::Rotor => Some(Self::Notar),
            Self::Notar => Some(Self::Final1),
            Self::Final1 => Some(Self::Final2),
            Self::Final2 => None,
        }
    }

    fn events(&self, _params: &Self::Params) -> Vec<LatencyEvent> {
        match self {
            Self::Rotor => vec![LatencyEvent::Block],
            Self::Notar => vec![
                LatencyEvent::NotarSend,
                LatencyEvent::LocalNotar,
                LatencyEvent::Notar,
            ],
            Self::Final1 => vec![LatencyEvent::LocalFastFinal, LatencyEvent::LocalSlowFinal],
            Self::Final2 => vec![LatencyEvent::LocalFinal, LatencyEvent::Final],
        }
    }
}

/// Events that can occur at each validator.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum LatencyEvent {
    Block,
    NotarSend,
    LocalNotar,
    Notar,
    LocalFastFinal,
    LocalSlowFinal,
    LocalFinal,
    Final,
}

impl Event for LatencyEvent {
    type Params = LatencySimParams;
    type Instance = LatencySimInstance;

    fn name(&self) -> String {
        match self {
            Self::Block => "block",
            Self::NotarSend => "notar_send",
            Self::LocalNotar => "local_notar",
            Self::Notar => "notar",
            Self::LocalFastFinal => "local_fast_final",
            Self::LocalSlowFinal => "local_slow_final",
            Self::LocalFinal => "local_final",
            Self::Final => "final",
        }
        .to_owned()
    }

    fn should_track_stats(&self) -> bool {
        !matches!(self, Self::NotarSend)
    }

    // TODO: simulate actual circular dependency (of certs and status)
    fn dependencies(&self, _params: &LatencySimParams) -> Vec<Self> {
        match self {
            Self::Block => vec![],
            Self::NotarSend => vec![Self::Block],
            Self::LocalNotar | Self::LocalFastFinal => vec![Self::NotarSend],
            Self::Notar => vec![Self::LocalNotar],
            Self::LocalSlowFinal => vec![Self::Notar],
            Self::LocalFinal => vec![Self::LocalFastFinal, Self::LocalSlowFinal],
            Self::Final => vec![Self::LocalFinal],
        }
    }

    fn calculate_timing(
        &self,
        start_time: SimTime,
        dependency_timings: &[&[SimTime]],
        instance: &LatencySimInstance,
        resources: &mut Resources,
        environment: &SimulationEnvironment,
    ) -> Vec<SimTime> {
        // Normal and fast certificates count the same notarization votes.
        let notar_threshold = |threshold| {
            stake_threshold(
                dependency_timings[0],
                environment,
                instance.params.vote_bytes,
                threshold,
            )
        };

        let local_or_cert = |resources: &mut Resources| -> Vec<SimTime> {
            broadcast_first_arrival_or_dep(
                dependency_timings[0],
                resources,
                environment,
                instance.params.cert_bytes,
            )
        };

        match self {
            Self::Block => {
                // TODO: find better way of integrating sub-protocol
                let rotor_shreds = instance.params.rotor_params.shreds;
                let builder = RotorInstanceBuilder::new(
                    StakeWeightedSampler::new(environment.validators.clone())
                        .into_quorum_strategy(1),
                    StakeWeightedSampler::new(environment.validators.clone())
                        .into_quorum_strategy(rotor_shreds),
                    instance.params.rotor_params,
                );
                let engine = SimulationEngine::<RotorLatencySimulation<_, _>>::new(
                    builder,
                    environment.clone(),
                );
                let mut timings = Timings::new(start_time);
                // TODO: actually simulate more than one slot
                engine.run(&instance.rotor_instances[0], &mut timings);
                timings
                    .get(crate::rotor::LatencyEvent::Block)
                    .expect("rotor block event should be recorded")
                    .to_vec()
            }
            Self::NotarSend => broadcast(
                dependency_timings[0],
                resources,
                environment,
                instance.params.vote_bytes,
            ),
            Self::LocalNotar => notar_threshold(0.6),
            Self::Notar => local_or_cert(resources),
            Self::LocalFastFinal => notar_threshold(0.8),
            Self::LocalSlowFinal => broadcast_stake_threshold(
                dependency_timings[0],
                resources,
                environment,
                instance.params.final_vote_bytes,
                0.6,
            ),
            Self::LocalFinal => column_min(dependency_timings),
            // NOTE: when sending final cert, final vote is already scheduled
            // TODO: this is not always optimal, handle this properly
            Self::Final => local_or_cert(resources),
        }
    }
}

/// Parameters for the Alpenglow latency simulation.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct LatencySimParams {
    rotor_params: RotorParams,
    num_slots_per_window: usize,
    num_slots: usize,
    vote_bytes: usize,
    final_vote_bytes: usize,
    cert_bytes: usize,
}

impl LatencySimParams {
    /// Creates a parameter set for the Alpenglow latency simulation.
    pub(crate) fn new(
        rotor_params: RotorParams,
        num_slots_per_window: usize,
        num_slots: usize,
    ) -> Self {
        Self {
            rotor_params,
            num_slots_per_window,
            num_slots,
            vote_bytes: VOTE_SIZE,
            final_vote_bytes: VOTE_SIZE,
            cert_bytes: CERT_SIZE,
        }
    }
}

/// A builder for Alpenglow latency simulation instances.
pub(crate) struct LatencySimInstanceBuilder<L: SamplingStrategy, R: QuorumSamplingStrategy> {
    rotor_builder: RotorInstanceBuilder<L, R>,
    params: LatencySimParams,
}

impl<L: SamplingStrategy, R: QuorumSamplingStrategy> LatencySimInstanceBuilder<L, R> {
    /// Creates a new builder instance from a builder for Rotor instances.
    pub(crate) fn new(rotor_builder: RotorInstanceBuilder<L, R>, params: LatencySimParams) -> Self {
        Self {
            rotor_builder,
            params,
        }
    }
}

impl<L: SamplingStrategy, R: QuorumSamplingStrategy> Builder for LatencySimInstanceBuilder<L, R> {
    type Params = LatencySimParams;
    type Instance = LatencySimInstance;

    fn build(&self, rng: &mut impl Rng) -> LatencySimInstance {
        let rotor_instances = (0..self.params.num_slots)
            .map(|_| self.rotor_builder.build(rng))
            .collect();
        LatencySimInstance {
            rotor_instances,
            params: self.params.clone(),
        }
    }

    fn params(&self) -> &Self::Params {
        &self.params
    }
}

/// A specific instance of the Alpenglow latency simulation.
///
/// Contains one instance of the Rotor latency simulation, [`RotorInstance`], per slot.
pub(crate) struct LatencySimInstance {
    rotor_instances: Vec<RotorInstance>,
    params: LatencySimParams,
}

#[cfg(test)]
mod tests {
    use alpenglow::network::simulated::stake_distribution::{
        VALIDATOR_DATA, validators_from_validator_data,
    };
    use alpenglow::{Stake, ValidatorIndex};

    use super::*;

    #[test]
    fn notarization_and_fast_finality_share_one_broadcast() {
        use LatencyEvent::*;
        let (_, mut validators) = validators_from_validator_data(&VALIDATOR_DATA);
        validators.truncate(5);
        let server = validators[0].1;
        for (v, location) in &mut validators {
            v.stake = Stake::new(1);
            *location = server;
        }
        let rate = 8 * VOTE_SIZE as u64;
        let env = SimulationEnvironment::from_validators_with_ping_data(&validators)
            .with_bandwidths(rate, vec![rate; 5]);
        let params = RotorParams {
            data_shreds: 1,
            shreds: 2,
            slices: 1,
        };
        let instance = LatencySimInstance {
            rotor_instances: Vec::new(),
            params: LatencySimParams::new(params, 4, 1),
        };
        let mut resources = Resources::new(5);
        let mut rows = Timings::default();
        rows.initialize(Block, 5);
        for i in 0..5 {
            rows.record(Block, SimTime::from_secs(i as f64), ValidatorIndex::new(i));
        }
        for stage in [LatencyTestStage::Notar, LatencyTestStage::Final1] {
            for event in stage.events(&instance.params) {
                let deps = event
                    .dependencies(&instance.params)
                    .into_iter()
                    .map(|d| rows.get(d).unwrap())
                    .collect::<Vec<_>>();
                let row =
                    event.calculate_timing(SimTime::ZERO, &deps, &instance, &mut resources, &env);
                rows.initialize(event, 5);
                for (i, t) in row.into_iter().enumerate() {
                    rows.record(event, t, ValidatorIndex::new(i as u64));
                }
            }
        }
        // One second per vote. The third and fourth senders cross 60% and 80%.
        // A separate finalize vote still waits behind the certificate broadcast.
        let first = ValidatorIndex::new(0);
        let delay = env.propagation_delay(first, first);
        assert_eq!(
            rows.get(LocalNotar).unwrap()[0],
            delay + SimTime::from_secs(3.0)
        );
        assert_eq!(
            rows.get(LocalFastFinal).unwrap()[0],
            delay + SimTime::from_secs(4.0)
        );
        assert!(rows.get(LocalSlowFinal).unwrap()[0] > rows.get(LocalFastFinal).unwrap()[0]);
    }
}

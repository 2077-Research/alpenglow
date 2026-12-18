// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! General discrete-event simulator.
//!
//! This module provides a generic discrete-event simulator.
//! It can be used to simulate different protocols and configurations.

mod resources;
mod timings;

use std::cmp::Reverse;
use std::fmt::Debug;
use std::hash::Hash;

use alpenglow::network::simulated::ping_data::{PingServer, get_ping};
use alpenglow::{Stake, ValidatorIndex, ValidatorInfo};
use parking_lot::{RwLock, RwLockReadGuard};
use rand::prelude::*;
use rayon::prelude::*;

pub(crate) use self::resources::Resources;
pub(crate) use self::timings::{SimTime, TimingStats, Timings};

/// Wrapper trait for a specific protocol simulation.
pub(crate) trait Protocol {
    type Event: Event<Params = Self::Params, Instance = Self::Instance>;
    type Stage: Stage<Event = Self::Event, Params = Self::Params>;
    type Params;
    type Instance;
    type Builder: Builder<Params = Self::Params, Instance = Self::Instance>;
}

/// Builder for instances of a protocol with a specific set of parameters.
pub(crate) trait Builder {
    type Params;
    type Instance;

    /// Samples a new instance from the builder.
    fn build(&self, rng: &mut impl Rng) -> Self::Instance;

    /// Returns the parameters used by this builder.
    fn params(&self) -> &Self::Params;
}

/// Events that can occur in a protocol simulation.
///
/// Each event has a name, a list of dependencies, and a calculation function.
/// The simulation engine will pass the timings of its dependencies to the calculation function.
/// The calculation function returns the timings of this event at each validator.
pub(crate) trait Event: Clone + Copy + Debug + Eq + Hash {
    type Params;
    type Instance;

    /// Returns a printable name for the event.
    ///
    /// This will be used as a column label in the output CSV file.
    fn name(&self) -> String;

    /// Returns `true` iff the event should be tracked for timing stats.
    fn should_track_stats(&self) -> bool;

    /// Returns a list of dependency event IDs.
    fn dependencies(&self, params: &Self::Params) -> Vec<Self>;

    /// Calculates timing vector given dependencies.
    fn calculate_timing(
        &self,
        start_time: SimTime,
        dep_timings: &[&[SimTime]],
        instance: &Self::Instance,
        resources: &mut Resources,
        environment: &SimulationEnvironment,
    ) -> Vec<SimTime>;
}

/// Sequential stages of a protocol simulation.
///
/// Each stage contains one or more events.
/// Events in later stages can only depend on events from earlier stages.
pub(crate) trait Stage: Clone + Copy + Debug + Eq + Hash {
    type Event: Event;
    type Params;

    /// Returns a list of all stages, in order.
    fn all() -> Vec<Self> {
        let mut stages = Vec::new();
        let mut stage = Self::first();
        loop {
            stages.push(stage);
            match stage.next() {
                Some(s) => stage = s,
                None => break,
            }
        }
        stages
    }

    /// Returns the first stage.
    fn first() -> Self;

    /// Returns the next stage, if any.
    fn next(&self) -> Option<Self>;

    /// Returns a list of all events within the stage.
    fn events(&self, params: &Self::Params) -> Vec<Self::Event>;
}

/// Matrix-based discrete-event simulation engine.
pub(crate) struct SimulationEngine<P: Protocol> {
    builder: P::Builder,
    pub(crate) environment: SimulationEnvironment,
    stats: RwLock<TimingStats<P>>,
}

impl<P: Protocol> SimulationEngine<P> {
    /// Creates a new simulation engine.
    ///
    /// The `environment` holds the validators, network parameters, etc.
    pub(crate) fn new(builder: P::Builder, environment: SimulationEnvironment) -> Self {
        Self {
            builder,
            environment,
            stats: RwLock::new(TimingStats::default()),
        }
    }

    /// Runs the simulation `iterations` times.
    ///
    /// Samples a new [`Protocol::Instance`] from the [`Protocol::Builder`] for each iteration.
    pub(crate) fn run_many_sequential(&self, iterations: u64) {
        let mut rng = rand::rng();
        let mut timings = Timings::default();
        for _ in 0..iterations {
            let instance = self.builder.build(&mut rng);
            self.run(&instance, &mut timings);
        }
    }

    /// Runs one iteration of the simulation.
    pub(crate) fn run(&self, instance: &P::Instance, timings: &mut Timings<P::Event>) {
        // setup & initialization
        let num_val = self.environment.num_validators();
        timings.clear();

        let mut resources = Resources::new(num_val);

        self.run_stages(instance, timings, &mut resources, P::Stage::all());

        // Frozen matrices have no PingServer locations. Export raw timings instead.
        if self.environment.routes.is_some() {
            return;
        }

        // commit timings to stats
        let mut stats_map = self.stats.write();
        stats_map.record_latencies(timings, &self.environment);
    }

    /// Resume from a supplied dependency row (e.g. replayed blocks).
    pub(crate) fn run_stages(
        &self,
        instance: &P::Instance,
        timings: &mut Timings<P::Event>,
        resources: &mut Resources,
        stages: impl IntoIterator<Item = P::Stage>,
    ) {
        let num_val = self.environment.num_validators();
        // simulation loop
        for stage in stages {
            for event in stage.events(self.builder.params()) {
                timings.initialize(event, num_val);
            }

            for event in stage.events(self.builder.params()) {
                let dep_timings = event
                    .dependencies(self.builder.params())
                    .into_iter()
                    .map(|dep| {
                        timings
                            .get(dep)
                            .expect("dependency timings should be initialized before use")
                    })
                    .collect::<Vec<_>>();
                let latencies = event.calculate_timing(
                    timings.start_time(),
                    &dep_timings,
                    instance,
                    resources,
                    &self.environment,
                );
                for (validator, latency) in latencies.iter().enumerate() {
                    timings.record(event, *latency, ValidatorIndex::new(validator as u64));
                }
            }
        }
    }

    /// References the timing stats.
    pub(crate) fn stats(&'_ self) -> RwLockReadGuard<'_, TimingStats<P>> {
        self.stats.read()
    }

    /// Consumes the engine and returns the accumulated timing stats by value.
    #[cfg(test)]
    pub(crate) fn into_stats(self) -> TimingStats<P> {
        self.stats.into_inner()
    }
}

impl<P: Protocol> SimulationEngine<P>
where
    P::Builder: Send + Sync,
    P::Event: Send + Sync,
{
    /// Runs the simulation `iterations` times in parallel.
    ///
    /// Samples a new [`Protocol::Instance`] from the [`Protocol::Builder`] for each iteration.
    /// Uses the [`rayon`] crate for the thread pool.
    pub(crate) fn run_many_parallel(&self, iterations: u64) {
        (0..iterations).into_par_iter().for_each(|_| {
            let mut rng = rand::rng();
            let mut timings = Timings::default();
            let instance = self.builder.build(&mut rng);
            self.run(&instance, &mut timings);
        });
    }
}

/// The queued unit is a matrix event. Rows retain their individual validator
/// timestamps. Pop equal-time work in insertion order, including new work.
pub(crate) struct Calendar<A> {
    pending: std::collections::BTreeMap<SimTime, std::collections::VecDeque<A>>,
    tick: u64,
    now: SimTime,
}
impl<A> Calendar<A> {
    pub(crate) fn new(tick: u64) -> Self {
        Self {
            pending: Default::default(),
            tick,
            now: SimTime::ZERO,
        }
    }
    pub(crate) fn push(&mut self, at: SimTime, action: A) {
        assert!(at >= self.now);
        let rounded =
            SimTime::new(at.nanos().expect("finite event time").div_ceil(self.tick) * self.tick);
        self.pending.entry(rounded).or_default().push_back(action);
    }
    pub(crate) fn pop(&mut self) -> Option<(SimTime, A)> {
        let mut next = self.pending.first_entry()?;
        self.now = *next.key();
        let action = next.get_mut().pop_front()?;
        if next.get().is_empty() {
            next.remove();
        }
        Some((self.now, action))
    }
}

/// Information about the environment in which the simulation is running.
///
/// This includes the validators, their stakes, bandwidths, ping data, etc.
#[derive(Clone, Debug)]
pub(crate) struct SimulationEnvironment {
    // core setup of the latency test
    pub(crate) validators: Vec<ValidatorInfo>,
    ping_servers: Vec<&'static PingServer>,
    pub(crate) total_stake: Stake,

    // optional bandwidth information
    // if provided, these will be used to simulate transmission delays
    // otherwise, transmission delay is ignored
    pub(crate) shred_bytes: usize,
    delivery: Vec<(usize, std::sync::Arc<[SimTime]>)>,
    routes: Option<std::sync::Arc<[SimTime]>>,
    leader_bandwidth: Option<u64>,
    bandwidths: Option<Vec<u64>>,
}

impl SimulationEnvironment {
    /// Creates a new simulation environment.
    pub(crate) fn new(
        validators: Vec<ValidatorInfo>,
        ping_servers: Vec<&'static PingServer>,
    ) -> Self {
        let total_stake = validators.iter().map(|v| v.stake).sum();
        Self {
            validators,
            ping_servers,
            total_stake,
            shred_bytes: alpenglow::shredder::MAX_DATA_PER_SHRED,
            delivery: vec![],
            routes: None,
            leader_bandwidth: None,
            bandwidths: None,
        }
    }

    /// Creates a new simulation environment from a list of validators with ping data.
    pub(crate) fn from_validators_with_ping_data(
        validators_with_ping_data: &[(ValidatorInfo, &'static PingServer)],
    ) -> Self {
        // sort by stake (from highest to lowest)
        let mut vals_with_ping_data = validators_with_ping_data.to_vec();
        vals_with_ping_data.sort_by_key(|(v, _)| Reverse(v.stake));
        for (i, (v, _)) in vals_with_ping_data.iter_mut().enumerate() {
            v.id = ValidatorIndex::new(i as u64);
        }

        // split and build environment
        let vals = vals_with_ping_data.iter().map(|(v, _)| v.clone()).collect();
        let ping_servers = vals_with_ping_data.iter().map(|(_, p)| *p).collect();
        Self::new(vals, ping_servers)
    }

    /// Use a frozen one-way propagation matrix, in the given validator order.
    pub(crate) fn with_routes(mut self, routes: Vec<SimTime>) -> Self {
        assert_eq!(routes.len(), self.num_validators().pow(2));
        self.delivery.clear();
        self.routes = Some(routes.into());
        self
    }

    /// Sets the bandwidths for all validators for simulating transmission delays.
    pub(crate) fn with_bandwidths(mut self, leader_bandwidth: u64, bandwidths: Vec<u64>) -> Self {
        self.leader_bandwidth = Some(leader_bandwidth);
        self.bandwidths = Some(bandwidths);
        self
    }

    /// Precompute the same propagation and serialization offsets for repeated broadcasts.
    pub(crate) fn cache_broadcast(&mut self, bytes: usize) {
        let n = self.num_validators();
        let mut offsets = Vec::with_capacity(n * n);
        for dst in 0..n {
            for v in &self.validators {
                offsets.push(
                    self.propagation_delay(v.id, ValidatorIndex::new(dst as u64))
                        + self.transmission_delay((dst + 1) * bytes, v.id),
                );
            }
        }
        self.delivery.push((bytes, offsets.into()));
    }

    fn offsets(&self, dst: usize, bytes: usize) -> Option<&[SimTime]> {
        let n = self.num_validators();
        self.delivery
            .iter()
            .find(|(b, _)| *b == bytes)
            .map(|(_, d)| &d[dst * n..(dst + 1) * n])
    }

    /// Returns the number of validators.
    pub(crate) fn num_validators(&self) -> usize {
        self.validators.len()
    }

    /// Calculates how long it takes the `validator` to serialize `bytes` onto the wire.
    pub(crate) fn transmission_delay(&self, bytes: usize, validator: ValidatorIndex) -> SimTime {
        let Some(bandwidths) = &self.bandwidths else {
            return SimTime::ZERO;
        };
        let latency_secs = bytes as f64 * 8.0 / bandwidths[validator.as_usize()] as f64;
        SimTime::from_secs(latency_secs)
    }

    /// Finds the latency between the `sender` and `receiver` validators.
    pub(crate) fn propagation_delay(
        &self,
        sender: ValidatorIndex,
        receiver: ValidatorIndex,
    ) -> SimTime {
        if let Some(routes) = &self.routes {
            return routes[sender.as_usize() * self.num_validators() + receiver.as_usize()];
        }
        let sender_server = self.ping_servers[sender.as_usize()].id;
        let receiver_server = self.ping_servers[receiver.as_usize()].id;
        let rtt_ping_ms = get_ping(sender_server, receiver_server)
            .expect("ping data should exist for all validator pairs");
        let one_way_ping_secs = rtt_ping_ms / 2.0 / 1e3;
        SimTime::from_secs(one_way_ping_secs)
    }
}

/// Calculates the column-wise minimum.
///
/// Requires that all rows have the same non-zero length.
/// Returns a vector of the same length, containing the minimum over all rows in each column.
///
/// # Panics
///
/// - Panics if `rows` is empty.
/// - Panics if not all rows have same length.
pub(crate) fn column_min<T: Copy + Ord>(rows: &[&[T]]) -> Vec<T> {
    assert!(!rows.is_empty());
    let mut result = rows[0].to_vec();
    for row in &rows[1..] {
        assert_eq!(row.len(), result.len(), "all rows must have same length");
        for (res, &val) in result.iter_mut().zip(row.iter()) {
            if val < *res {
                *res = val;
            }
        }
    }
    result
}

/// Calculates the column-wise maximum.
///
/// Requires that all rows have the same non-zero length.
/// Returns a vector of the same length, containing the maximum over all rows in each column.
///
/// # Panics
///
/// - Panics if `rows` is empty.
/// - Panics if not all rows have same length.
pub(crate) fn column_max<T: Copy + Ord>(rows: &[&[T]]) -> Vec<T> {
    assert!(!rows.is_empty());
    let mut result = rows[0].to_vec();
    for row in &rows[1..] {
        assert_eq!(row.len(), result.len(), "all rows must have same length");
        for (res, &val) in result.iter_mut().zip(row.iter()) {
            if val > *res {
                *res = val;
            }
        }
    }
    result
}

/// Simulates a round of broadcast of proofs that an event has occurred.
///
/// The `start_times` vector indicates when each validator locally triggers the event.
/// We then use [`broadcast`] to simulate broadcasting the proofs as soon as possible.
/// Each validator actually triggers the event at the earlier of two times:
/// - The time at which the validator locally triggers the event.
/// - The time at which the validator received the first proof message.
///
/// Returns the time at which each validator triggers the event.
pub(crate) fn broadcast_first_arrival_or_dep(
    start_times: &[SimTime],
    resources: &mut Resources,
    environment: &SimulationEnvironment,
    message_size: usize,
) -> Vec<SimTime> {
    let mut timings = start_times.to_vec();
    let start_send_times = broadcast(start_times, resources, environment, message_size);

    for (recipient, recipient_timing) in timings.iter_mut().enumerate() {
        if let Some(offsets) = environment.offsets(recipient, message_size) {
            for (&start, &offset) in start_send_times.iter().zip(offsets) {
                *recipient_timing = (*recipient_timing).min(start + offset);
            }
            continue;
        }
        // calculate first message arrival time
        let first_arrival_time = start_send_times
            .iter()
            .enumerate()
            .map(|(sender, start_send)| {
                let sender = ValidatorIndex::new(sender as u64);
                let prop_delay =
                    environment.propagation_delay(sender, ValidatorIndex::new(recipient as u64));
                let tx_offset_bytes = (recipient + 1) * message_size;
                let tx_delay = environment.transmission_delay(tx_offset_bytes, sender);
                *start_send + prop_delay + tx_delay
            })
            .min()
            .expect("there should be at least one sender");

        if first_arrival_time < *recipient_timing {
            *recipient_timing = first_arrival_time;
        }
    }
    timings
}

/// Simulates a round of broadcast, where votes from `threshold` fraction of stake must be seen.
///
/// The `start_times` vector indicates when each validator locally triggers the vote.
/// We then use [`broadcast`] to simulate broadcasting the vote message as soon as possible.
///
/// Returns the time at which each validator saw the required threshold of vote messages.
pub(crate) fn broadcast_stake_threshold(
    start_times: &[SimTime],
    resources: &mut Resources,
    environment: &SimulationEnvironment,
    message_size: usize,
    threshold: f64,
) -> Vec<SimTime> {
    let sent = broadcast(start_times, resources, environment, message_size);
    stake_threshold(&sent, environment, message_size, threshold)
}

/// Time each recipient crosses a stake threshold for an already scheduled broadcast.
pub(crate) fn stake_threshold(
    start_send_times: &[SimTime],
    environment: &SimulationEnvironment,
    message_size: usize,
    threshold: f64,
) -> Vec<SimTime> {
    let mut timings = start_send_times.to_vec();
    let mut arrivals = Vec::with_capacity(start_send_times.len());
    let threshold_stake = threshold * environment.total_stake.inner() as f64;
    let unit = environment.validators.iter().all(|v| v.stake.inner() == 1);
    for (recipient, recipient_timing) in timings.iter_mut().enumerate() {
        if let Some(offsets) = environment.offsets(recipient, message_size) {
            arrivals.clear();
            arrivals.extend(
                start_send_times
                    .iter()
                    .zip(offsets)
                    .enumerate()
                    .map(|(i, (&start, &offset))| (start + offset, i)),
            );
            // Same order statistic as sorting, with ties broken by validator ID.
            if unit {
                *recipient_timing = arrivals
                    .select_nth_unstable(threshold_stake.ceil() as usize - 1)
                    .1
                    .0;
            } else {
                let mut row = arrivals.as_mut_slice();
                let mut prior = 0u64;
                loop {
                    let (left, pivot, right) = row.select_nth_unstable(row.len() / 2);
                    let below = prior
                        + left
                            .iter()
                            .map(|&(_, i)| environment.validators[i].stake.inner())
                            .sum::<u64>();
                    let through = below + environment.validators[pivot.1].stake.inner();
                    if below as f64 >= threshold_stake {
                        row = left;
                    } else if through as f64 >= threshold_stake {
                        *recipient_timing = pivot.0;
                        break;
                    } else {
                        prior = through;
                        row = right;
                    }
                }
            }
            continue;
        }
        // calculate message arrival timings
        let mut arrival_timings = start_send_times
            .iter()
            .enumerate()
            .map(|(sender, start_send)| {
                let sender = ValidatorIndex::new(sender as u64);
                let prop_delay =
                    environment.propagation_delay(sender, ValidatorIndex::new(recipient as u64));
                let tx_offset_bytes = (recipient + 1) * message_size;
                let tx_delay = environment.transmission_delay(tx_offset_bytes, sender);
                (*start_send + prop_delay + tx_delay, sender)
            })
            .collect::<Vec<_>>();

        // find time the stake threshold is first reached
        arrival_timings.sort_unstable();
        let mut stake_so_far = Stake::new(0);
        for (arrival_timing, sender) in arrival_timings {
            *recipient_timing = arrival_timing;
            stake_so_far += environment.validators[sender.as_usize()].stake;
            if stake_so_far.inner() as f64 >= threshold * environment.total_stake.inner() as f64 {
                break;
            }
        }
    }

    timings
}

/// Simulates a round of broadcast.
///
/// The `start_times` vector indicates when each validator has met conditions for sending.
/// Every validator sends a message of `message_size` bytes to every other validator.
/// The message is sent out as soon as the network resource is free after that.
/// Updates the network resource for each validator, reserving the time used for the broadcast.
///
/// Returns an iterator over the times at which each validator will start sending the messages.
pub(crate) fn broadcast(
    start_times: &[SimTime],
    resources: &mut Resources,
    environment: &SimulationEnvironment,
    message_size: usize,
) -> Vec<SimTime> {
    let bytes = environment.num_validators() * message_size;
    start_times
        .iter()
        .enumerate()
        .map(|(v, &at)| {
            resources
                .network
                .send(ValidatorIndex::new(v as u64), at, bytes, environment)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use alpenglow::network::simulated::stake_distribution::{
        VALIDATOR_DATA, validators_from_validator_data,
    };

    use super::*;

    // test constants
    const TIME_PER_EVENT: SimTime = SimTime::from_secs(60.0);
    const NUM_EVENTS: u64 = 20;
    const NUM_SIMULATION_ITERATIONS: u64 = 100;

    // simple test protocol
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct TestEvent(u64);
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    struct TestStage;
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    struct TestParams(u64);
    #[derive(Clone, Copy, Debug)]
    struct TestInstance;
    #[derive(Clone, Copy, Debug)]
    struct TestBuilder(TestParams);
    #[derive(Clone, Copy, Debug)]
    struct TestProtocol;

    impl Event for TestEvent {
        type Params = TestParams;
        type Instance = TestInstance;

        fn name(&self) -> String {
            format!("test_event_{}", self.0)
        }

        fn should_track_stats(&self) -> bool {
            true
        }

        fn dependencies(&self, _params: &Self::Params) -> Vec<Self> {
            if self.0 > 0 {
                vec![TestEvent(self.0 - 1)]
            } else {
                vec![]
            }
        }

        fn calculate_timing(
            &self,
            start_time: SimTime,
            dep_timings: &[&[SimTime]],
            _instance: &TestInstance,
            _resources: &mut Resources,
            environment: &SimulationEnvironment,
        ) -> Vec<SimTime> {
            let mut timings = if self.0 == 0 {
                vec![start_time; environment.num_validators()]
            } else {
                dep_timings[0].to_vec()
            };
            for timing in timings.iter_mut() {
                *timing += TIME_PER_EVENT;
            }
            timings
        }
    }

    impl Stage for TestStage {
        type Event = TestEvent;
        type Params = TestParams;

        fn first() -> Self {
            TestStage
        }

        fn next(&self) -> Option<Self> {
            None
        }

        fn events(&self, params: &TestParams) -> Vec<TestEvent> {
            (0..params.0).map(TestEvent).collect()
        }
    }

    impl Builder for TestBuilder {
        type Params = TestParams;
        type Instance = TestInstance;

        fn build(&self, _rng: &mut impl Rng) -> TestInstance {
            TestInstance
        }

        fn params(&self) -> &TestParams {
            &self.0
        }
    }

    impl Protocol for TestProtocol {
        type Event = TestEvent;
        type Stage = TestStage;
        type Params = TestParams;
        type Instance = TestInstance;
        type Builder = TestBuilder;
    }

    fn setup() -> (SimulationEngine<TestProtocol>, TestBuilder) {
        let (_, vals_with_ping) = validators_from_validator_data(&VALIDATOR_DATA);
        let environment = SimulationEnvironment::from_validators_with_ping_data(&vals_with_ping);
        let builder = TestBuilder(TestParams(NUM_EVENTS));
        let engine = SimulationEngine::new(builder, environment);
        (engine, builder)
    }

    #[test]
    fn single() {
        let (engine, builder) = setup();
        let instance = builder.build(&mut rand::rng());
        let mut timings = Timings::default();
        engine.run(&instance, &mut timings);

        // check that the timings are correct
        for event_id in 0..NUM_EVENTS {
            for time in timings.get(TestEvent(event_id)).unwrap() {
                let expected_time_secs = TIME_PER_EVENT.as_secs() * (event_id + 1) as f64;
                let delta = (time.as_secs() - expected_time_secs).abs();
                assert!(delta < f64::EPSILON);
            }
        }
    }

    const CUSTOM_EPSILON: f64 = 1e-6;

    #[test]
    fn many_parallel() {
        let (engine, _builder) = setup();
        engine.run_many_parallel(NUM_SIMULATION_ITERATIONS);

        // check that the timings are correct
        let stats = engine.into_stats();
        for event_id in 0..NUM_EVENTS {
            let event_stats = stats.get(&TestEvent(event_id)).unwrap();
            // timings should be the same for all validators, thus also for all percentiles
            for percentile in 1..=100 {
                let avg_timing_ms = event_stats.get_avg_percentile_latency(percentile);
                let expected_time_ms = TIME_PER_EVENT.as_millis() * (event_id + 1) as f64;
                let delta = (avg_timing_ms - expected_time_ms).abs();
                assert!(delta < CUSTOM_EPSILON);
            }
        }
    }

    #[test]
    fn many_sequential() {
        let (engine, _builder) = setup();
        engine.run_many_sequential(NUM_SIMULATION_ITERATIONS);

        // check that the timings are correct
        let stats = engine.into_stats();
        for event_id in 0..NUM_EVENTS {
            let event_stats = stats.get(&TestEvent(event_id)).unwrap();
            // timings should be the same for all validators, thus also for all percentiles
            for percentile in 1..=100 {
                let avg_timing_ms = event_stats.get_avg_percentile_latency(percentile);
                let expected_time_ms = TIME_PER_EVENT.as_millis() * (event_id + 1) as f64;
                let delta = (avg_timing_ms - expected_time_ms).abs();
                assert!(delta < CUSTOM_EPSILON);
            }
        }
    }

    #[test]
    fn start_broadcast() {
        const MESSAGE_BYTES: usize = 100;

        let (_, vals_with_ping) = validators_from_validator_data(&VALIDATOR_DATA);
        let num_val = vals_with_ping.len();
        let start_times = vec![SimTime::new(0); num_val];
        let mut resources = Resources::new(num_val);
        let environment = SimulationEnvironment::from_validators_with_ping_data(&vals_with_ping);

        // without bandwidth limits, all broadcasts start at time 0
        let send_times = broadcast(&start_times, &mut resources, &environment, MESSAGE_BYTES);
        assert_eq!(send_times, vec![SimTime::new(0); num_val]);
        let send_times = broadcast(&start_times, &mut resources, &environment, MESSAGE_BYTES);
        assert_eq!(send_times, vec![SimTime::new(0); num_val]);

        // set bandwidth limits to 1 msg/sec for simplicity
        let bandwidths = vec![8 * MESSAGE_BYTES as u64; num_val];
        let environment = environment.with_bandwidths(8 * MESSAGE_BYTES as u64, bandwidths);

        // first broadcast starts at time 0
        let send_times = broadcast(&start_times, &mut resources, &environment, MESSAGE_BYTES);
        assert_eq!(send_times, vec![SimTime::new(0); num_val]);

        // with bandwidth limits, second broadcast should start after transmission delay
        let send_times = broadcast(&start_times, &mut resources, &environment, MESSAGE_BYTES);
        assert_eq!(
            send_times,
            vec![SimTime::from_secs(num_val as f64); num_val]
        );
    }
}

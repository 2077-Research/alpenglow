// Copyright (c) Anza Technology, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Data structures for resource utilization.
//!
//! For now, all these resources exist at each validator individually.

// TODO: introduce notion of a shared resource?

use alpenglow::ValidatorIndex;

use crate::discrete_event_simulator::SimTime;

/// Tracks resource utilization across all resources and validators.
// TODO: add other resources
#[derive(Clone, Debug)]
pub(crate) struct Resources {
    pub(crate) network: Resource,
    // pub cpu: Resource,
}

impl Resources {
    /// Creates a new resource utilization tracker.
    ///
    /// All validators start with all resources free to be used.
    pub(crate) fn new(num_validators: usize) -> Self {
        Self {
            network: Resource::new(num_validators),
            // cpu: Resource::new(num_validators),
        }
    }
}

/// Tracks resource utilization for a single resource.
#[derive(Clone, Debug)]
pub(crate) struct Resource {
    next_free: Vec<SimTime>,
    // A matrix operation books future transmissions at many different times.
    // Later slots may use idle gaps but cannot move a reservation already used
    // to calculate an arrival. Within an operation retain upstream stage order.
    bookings: Option<Vec<Vec<(SimTime, SimTime)>>>,
    pub(crate) peak: u64,
    pub(crate) bytes: u64,
}

impl Resource {
    /// Creates a new resource.
    ///
    /// All validators start with this resource free to be used.
    pub(crate) fn new(num_validators: usize) -> Self {
        Self {
            next_free: vec![SimTime::ZERO; num_validators],
            bookings: None,
            peak: 0,
            bytes: 0,
        }
    }

    pub(crate) fn begin_matrix(&mut self) {
        self.next_free.fill(SimTime::ZERO);
        self.bookings
            .get_or_insert_with(|| vec![Vec::new(); self.next_free.len()]);
        self.peak = 0;
        self.bytes = 0;
    }

    /// Returns the next time this resource will be free.
    pub(crate) fn time_next_free(&self, validator: ValidatorIndex) -> SimTime {
        self.next_free[validator.as_usize()]
    }

    /// Returns the next time this resource will be free, after `time`.
    pub(crate) fn time_next_free_after(&self, validator: ValidatorIndex, time: SimTime) -> SimTime {
        time.max(self.time_next_free(validator))
    }

    /// Schedules the resource to be used.
    ///
    /// First, finds the next time this resource will be free after `target_start_time`.
    /// Then, reserves the resource for `duration` starting at that time.
    pub(crate) fn schedule(
        &mut self,
        validator: ValidatorIndex,
        target_start_time: SimTime,
        duration: SimTime,
    ) -> SimTime {
        let mut actual_start_time = self.time_next_free_after(validator, target_start_time);
        if let Some(bookings) = &mut self.bookings {
            let row = &mut bookings[validator.as_usize()];
            let mut i = row.partition_point(|&(_, end)| end <= actual_start_time);
            while i < row.len() && row[i].0 < actual_start_time + duration {
                actual_start_time = row[i].1;
                i += 1;
            }
            row.insert(i, (actual_start_time, actual_start_time + duration));
            self.peak = self.peak.max(
                actual_start_time
                    .nanos()
                    .expect("finite serialization time")
                    - target_start_time
                        .nanos()
                        .expect("finite serialization time"),
            );
        }
        self.reserve(validator, actual_start_time, duration)
    }

    pub(crate) fn send(
        &mut self,
        v: ValidatorIndex,
        at: SimTime,
        bytes: usize,
        env: &super::SimulationEnvironment,
    ) -> SimTime {
        let duration = env.transmission_delay(bytes, v);
        self.bytes += bytes as u64;
        let end = self.schedule(v, at, duration);
        SimTime::new(
            end.nanos().expect("finite serialization time")
                - duration.nanos().expect("finite serialization time"),
        )
    }

    /// Reserves the resource for `duration` starting at `start_time`.
    fn reserve(
        &mut self,
        validator: ValidatorIndex,
        start_time: SimTime,
        duration: SimTime,
    ) -> SimTime {
        let end_time = start_time + duration;
        self.next_free[validator.as_usize()] = end_time;
        end_time
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserve_reservations_across_matrices() {
        let mut network = Resource::new(1);
        let sender = ValidatorIndex::new(0);
        let book = |net: &mut Resource, start, duration| {
            net.schedule(sender, SimTime::new(start), SimTime::new(duration))
        };
        network.begin_matrix();
        assert_eq!(book(&mut network, 10, 5), SimTime::new(15));
        network.begin_matrix();
        assert_eq!(book(&mut network, 2, 8), SimTime::new(10));
        assert_eq!(book(&mut network, 8, 2), SimTime::new(17));
        network.begin_matrix();
        assert_eq!(book(&mut network, 0, 3), SimTime::new(20));
    }

    #[test]
    fn basic() {
        let mut resource = Resource::new(2);
        assert_eq!(
            resource.time_next_free(ValidatorIndex::new(0)),
            SimTime::ZERO
        );
        assert_eq!(
            resource.time_next_free(ValidatorIndex::new(1)),
            SimTime::ZERO
        );

        // schedule resource on validator 0 for time 1-11
        assert_eq!(
            resource.schedule(ValidatorIndex::new(0), SimTime::new(1), SimTime::new(10)),
            SimTime::new(11)
        );

        // next free works
        assert_eq!(
            resource.time_next_free(ValidatorIndex::new(0)),
            SimTime::new(11)
        );
        assert_eq!(
            resource.time_next_free_after(ValidatorIndex::new(0), SimTime::new(10)),
            SimTime::new(11)
        );
        assert_eq!(
            resource.time_next_free_after(ValidatorIndex::new(0), SimTime::new(20)),
            SimTime::new(20)
        );

        // resource still free on other validator
        assert_eq!(
            resource.time_next_free(ValidatorIndex::new(1)),
            SimTime::ZERO
        );
    }
}

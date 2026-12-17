// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! When every record is due, and in which lane.
//!
//! A record's due time is written as its timestamp, whether or not the generator is on time, so
//! that waiting is counted (no coordinated omission).

/// A stretch of a run at one rate.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Phase {
    /// How long it lasts.
    pub seconds: u32,
    /// Records per second, over all lanes; above 0.
    pub rate: u64,
}

/// The records of a run in time order, dealt to the lanes.
#[derive(Debug, Clone)]
pub(crate) struct Schedule {
    /// The stretches, one after the other.
    phases: Vec<Phase>,
    /// Lanes over all topics.
    lanes: u64,
    /// Every record goes to the first lane.
    skew: bool,
}

impl Schedule {
    /// A schedule over `lanes` lanes.
    ///
    /// # Arguments
    ///
    /// * `phases` - the stretches, in order.
    /// * `lanes` - lanes over all topics, at least 1.
    /// * `skew` - put every record in the first lane.
    pub(crate) fn new(phases: Vec<Phase>, lanes: u64, skew: bool) -> Self {
        Self {
            phases,
            lanes,
            skew,
        }
    }

    /// Records of the whole run.
    pub(crate) fn records(&self) -> u64 {
        self.phases
            .iter()
            .map(|phase| phase.rate * u64::from(phase.seconds))
            .sum()
    }

    /// Lanes over all topics.
    pub(crate) fn lanes(&self) -> u64 {
        self.lanes
    }

    /// Length of the run in milliseconds.
    pub(crate) fn millis(&self) -> u64 {
        self.phases
            .iter()
            .map(|phase| u64::from(phase.seconds) * 1000)
            .sum()
    }

    /// When a record is due, in milliseconds after the start.
    ///
    /// # Arguments
    ///
    /// * `record` - its number over all lanes, in time order.
    pub(crate) fn due(&self, record: u64) -> u64 {
        let mut before = 0;
        let mut start = 0;
        for phase in &self.phases {
            let count = phase.rate * u64::from(phase.seconds);
            if record < before + count {
                return start + (record - before) * 1000 / phase.rate;
            }
            before += count;
            start += u64::from(phase.seconds) * 1000;
        }
        start
    }

    /// How many records are due by `millis` after the start.
    ///
    /// # Arguments
    ///
    /// * `millis` - time since the start.
    pub(crate) fn due_by(&self, millis: u64) -> u64 {
        let mut records = 0;
        let mut start = 0;
        for phase in &self.phases {
            let length = u64::from(phase.seconds) * 1000;
            let inside = millis.saturating_sub(start).min(length);
            records += phase.rate * inside / 1000;
            start += length;
        }
        records
    }

    /// The lane of a record and its position there.
    ///
    /// # Arguments
    ///
    /// * `record` - its number over all lanes.
    pub(crate) fn place(&self, record: u64) -> (u64, u64) {
        if self.skew {
            (0, record)
        } else {
            (record % self.lanes, record / self.lanes)
        }
    }

    /// The number over all lanes of the record at a position of a lane.
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane.
    /// * `position` - position in the lane.
    pub(crate) fn record_at(&self, lane: u64, position: u64) -> u64 {
        if self.skew {
            position
        } else {
            position * self.lanes + lane
        }
    }

    /// How many records a lane gets.
    ///
    /// # Arguments
    ///
    /// * `lane` - the lane.
    pub(crate) fn in_lane(&self, lane: u64) -> u64 {
        let records = self.records();
        match self.skew {
            true if lane == 0 => records,
            true => 0,
            false => records / self.lanes + u64::from(lane < records % self.lanes),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Phase, Schedule};

    fn two_phases(lanes: u64, skew: bool) -> Schedule {
        let phases = vec![
            Phase {
                seconds: 2,
                rate: 1000,
            },
            Phase {
                seconds: 4,
                rate: 500,
            },
        ];
        Schedule::new(phases, lanes, skew)
    }

    #[test]
    fn follows_the_rate_of_each_phase() {
        let schedule = two_phases(3, false);
        assert_eq!(schedule.records(), 4000);
        assert_eq!(schedule.due(0), 0);
        assert_eq!(schedule.due(1999), 1999);
        assert_eq!(schedule.due(2000), 2000);
        assert_eq!(schedule.due(2001), 2002);
        assert_eq!(schedule.due_by(3000), 2500);
        assert_eq!(schedule.due_by(60_000), 4000);
    }

    #[test]
    fn deals_every_record_to_one_lane() {
        for skew in [false, true] {
            let schedule = two_phases(3, skew);
            let total: u64 = (0..3).map(|lane| schedule.in_lane(lane)).sum();
            assert_eq!(total, schedule.records());
            for record in [0, 1, 5, 3999] {
                let (lane, position) = schedule.place(record);
                assert_eq!(schedule.record_at(lane, position), record);
                assert!(position < schedule.in_lane(lane));
            }
        }
    }
}

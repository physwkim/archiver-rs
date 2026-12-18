//! `ncount_N`: the number of samples in the request's `[start, end]`, as
//! one sample at `start` (Java `NCount`). `count_N` is a
//! [`super::statistics::Summary`].

use std::time::SystemTime;

use crate::storage::traits::{EventStream, PostProcessor};
use crate::types::{ArchiverSample, ArchiverValue, EventStreamDesc};

/// `ncount_N` — the interval is ignored, as in Java.
pub struct NCountPostProcessor {
    start: SystemTime,
    end: SystemTime,
}

impl NCountPostProcessor {
    pub fn new(start: SystemTime, end: SystemTime) -> Self {
        Self { start, end }
    }
}

impl PostProcessor for NCountPostProcessor {
    fn name(&self) -> &str {
        "ncount"
    }
    fn interval_secs(&self) -> u64 {
        0
    }
    fn process(&self, input: Box<dyn EventStream>) -> Box<dyn EventStream> {
        Box::new(NCountStream {
            input,
            start: self.start,
            end: self.end,
            done: false,
        })
    }
}

struct NCountStream {
    input: Box<dyn EventStream>,
    start: SystemTime,
    end: SystemTime,
    done: bool,
}

impl EventStream for NCountStream {
    fn description(&self) -> &EventStreamDesc {
        self.input.description()
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        if self.done {
            return Ok(None);
        }
        let mut count = 0u64;
        while let Some(sample) = self.input.next_event()? {
            if (self.start..=self.end).contains(&sample.timestamp) {
                count += 1;
            }
        }
        self.done = true;
        Ok(Some(ArchiverSample::new(
            self.start,
            ArchiverValue::ScalarDouble(count as f64),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ArchDbType;
    use std::time::{Duration, UNIX_EPOCH};

    struct VecStream {
        desc: EventStreamDesc,
        items: std::vec::IntoIter<(u64, f64)>,
        start: SystemTime,
    }

    impl VecStream {
        fn new(items: Vec<(u64, f64)>) -> Self {
            Self {
                desc: EventStreamDesc {
                    pv_name: "TEST".to_string(),
                    db_type: ArchDbType::ScalarDouble,
                    year: 2024,
                    element_count: Some(1),
                    headers: Vec::new(),
                },
                items: items.into_iter(),
                start: UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            }
        }
    }

    impl EventStream for VecStream {
        fn description(&self) -> &EventStreamDesc {
            &self.desc
        }
        fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
            Ok(self.items.next().map(|(offset, v)| {
                ArchiverSample::new(
                    self.start + Duration::from_secs(offset),
                    ArchiverValue::ScalarDouble(v),
                )
            }))
        }
    }

    fn ncount(items: Vec<(u64, f64)>, from: u64, to: u64) -> Vec<(SystemTime, f64)> {
        let base = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let pp = NCountPostProcessor::new(
            base + Duration::from_secs(from),
            base + Duration::from_secs(to),
        );
        let mut s = pp.process(Box::new(VecStream::new(items)));
        let mut out = Vec::new();
        while let Some(sample) = s.next_event().unwrap() {
            let ArchiverValue::ScalarDouble(v) = sample.value else {
                panic!("{:?}", sample.value)
            };
            out.push((sample.timestamp, v));
        }
        out
    }

    #[test]
    fn ncount_counts_the_samples_in_the_window_at_its_start() {
        let at = |secs: u64| UNIX_EPOCH + Duration::from_secs(1_700_000_000 + secs);
        let items = vec![(0, 1.0), (2, 2.0), (3, 3.0), (10, 4.0), (12, 5.0)];
        assert_eq!(ncount(items, 2, 10), [(at(2), 3.0)]);
    }

    #[test]
    fn ncount_leaves_out_the_sample_before_the_window() {
        let at = |secs: u64| UNIX_EPOCH + Duration::from_secs(1_700_000_000 + secs);
        assert_eq!(ncount(vec![(0, 1.0)], 5, 10), [(at(5), 0.0)]);
    }
}

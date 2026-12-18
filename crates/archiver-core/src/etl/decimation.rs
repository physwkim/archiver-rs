use std::time::SystemTime;

use crate::storage::traits::{EventStream, PostProcessor};
use crate::types::{ArchiverSample, EventStreamDesc, epoch_parts};

/// Compute the bin number that a timestamp falls into for a given interval.
/// Mirrors Java's `epochSeconds / intervalSecs`, a time before 1970
/// counting back from it. Two PVs aggregating with
/// the same `interval_secs` produce bins anchored on the same wall-clock
/// instants regardless of when their first sample arrived.
pub fn bin_of(ts: SystemTime, interval_secs: u64) -> i64 {
    let (secs, _) = epoch_parts(ts).unwrap_or_default();
    secs / i64::try_from(interval_secs).unwrap_or(i64::MAX)
}

/// First-sample decimation: takes only the first sample in each interval.
pub struct FirstSampleDecimation {
    interval_secs: u64,
}

impl FirstSampleDecimation {
    pub fn new(interval_secs: u64) -> Self {
        Self { interval_secs }
    }
}

impl PostProcessor for FirstSampleDecimation {
    fn name(&self) -> &str {
        "firstSample"
    }

    fn interval_secs(&self) -> u64 {
        self.interval_secs
    }

    fn process(&self, input: Box<dyn EventStream>) -> Box<dyn EventStream> {
        Box::new(FirstSampleStream {
            input,
            interval_secs: self.interval_secs,
            current_bin: None,
        })
    }
}

struct FirstSampleStream {
    input: Box<dyn EventStream>,
    interval_secs: u64,
    /// The bin we've already emitted a sample for, so subsequent samples
    /// in the same bin are skipped. `None` means "haven't emitted yet".
    current_bin: Option<i64>,
}

impl EventStream for FirstSampleStream {
    fn description(&self) -> &EventStreamDesc {
        self.input.description()
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        loop {
            match self.input.next_event()? {
                Some(sample) => {
                    let bin = bin_of(sample.timestamp, self.interval_secs);
                    if self.current_bin != Some(bin) {
                        self.current_bin = Some(bin);
                        return Ok(Some(sample));
                    }
                }
                None => return Ok(None),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;
    use crate::retrieval::postprocessors::last_sample::LastSamplePostProcessor;
    use crate::retrieval::query::TwoWeekRawProcessor;
    use crate::types::{ArchDbType, ArchiverValue};

    struct VecStream {
        desc: EventStreamDesc,
        items: std::vec::IntoIter<ArchiverSample>,
    }

    impl EventStream for VecStream {
        fn description(&self) -> &EventStreamDesc {
            &self.desc
        }
        fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
            Ok(self.items.next())
        }
    }

    /// Samples before 1970 fall in bins of their own, counted back from
    /// it, as Java's `epochSeconds / intervalSecs` puts them.
    #[test]
    fn a_time_before_1970_has_a_bin_of_its_own() {
        let samples = [
            (UNIX_EPOCH - Duration::from_secs(2000), 1.0),
            (UNIX_EPOCH - Duration::from_secs(1000), 2.0),
            (UNIX_EPOCH + Duration::from_secs(10), 3.0),
        ];
        let processors: [Box<dyn PostProcessor>; 3] = [
            Box::new(FirstSampleDecimation::new(900)),
            Box::new(LastSamplePostProcessor::new(900)),
            Box::new(TwoWeekRawProcessor),
        ];
        for pp in processors {
            let mut stream = pp.process(Box::new(VecStream {
                desc: EventStreamDesc {
                    pv_name: "TEST".to_string(),
                    db_type: ArchDbType::ScalarDouble,
                    year: 1969,
                    element_count: Some(1),
                    headers: Vec::new(),
                },
                items: samples
                    .iter()
                    .map(|(at, v)| ArchiverSample::new(*at, ArchiverValue::ScalarDouble(*v)))
                    .collect::<Vec<_>>()
                    .into_iter(),
            }));
            let mut sent = Vec::new();
            while let Some(s) = stream.next_event().unwrap() {
                sent.push(s.value.as_f64().unwrap());
            }
            assert_eq!(sent, [1.0, 2.0, 3.0], "{}", pp.name());
        }
    }
}

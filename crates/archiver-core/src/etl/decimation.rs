use std::time::{SystemTime, UNIX_EPOCH};

use crate::storage::traits::{EventStream, PostProcessor};
use crate::types::{ArchiverSample, EventStreamDesc};

/// Compute the bin number that a timestamp falls into for a given interval.
/// Mirrors Java's `epochSeconds / intervalSecs`. Two PVs aggregating with
/// the same `interval_secs` produce bins anchored on the same wall-clock
/// instants regardless of when their first sample arrived.
pub fn bin_of(ts: SystemTime, interval_secs: u64) -> u64 {
    let secs = ts.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    secs / interval_secs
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
    current_bin: Option<u64>,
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

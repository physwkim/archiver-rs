use std::time::{Duration, SystemTime};

use crate::retrieval::merge::MergedEventStream;
use crate::storage::traits::{EventStream, PostProcessor, StoragePlugin};
use crate::types::{ArchiverSample, EventStreamDesc};

/// Execute a data query across a storage plugin, optionally applying a post-processor.
///
/// Prepends the last sample whose timestamp is strictly before `start` so
/// plots stay continuous when the requested window starts in a gap. Java's
/// `getLastEventOfPreviousPartitionBeforeTimeAsStream` (5666a8b5) does the
/// same: a slow PV last sampled 10 days ago, queried for the last 5
/// minutes, returns that 10-day-old sample as the leading point instead
/// of an empty stream. A [`PostProcessor::summarizes`] one bins it alone,
/// in the bin before `start`'s, unless a sample falls on `start`, as Java's
/// `SummaryStatsPostProcessor.wrap` does (l.175-201, l.226-236). What a
/// caller sends of the result goes through [`Leading`].
pub async fn query_data(
    storage: &dyn StoragePlugin,
    pv: &str,
    start: SystemTime,
    end: SystemTime,
    post_processor: Option<Box<dyn PostProcessor>>,
) -> anyhow::Result<Box<dyn EventStream>> {
    let streams = storage.get_data(pv, start, end).await?;
    let prefix = storage
        .get_last_event_before(pv, start)
        .await
        .unwrap_or(None);

    if streams.is_empty() && prefix.is_none() {
        let desc = EventStreamDesc {
            pv_name: pv.to_string(),
            db_type: crate::types::ArchDbType::ScalarDouble,
            year: chrono::Utc::now().year(),
            element_count: None,
            headers: Vec::new(),
        };
        return Ok(Box::new(EmptyStream { desc }));
    }

    // Pick a description: prefer the first in-range stream's description
    // (it carries the right year/dbr_type for the PV); fall back to a
    // synthetic one if only the prefix sample exists.
    let desc = if let Some(s) = streams.first() {
        s.description().clone()
    } else {
        EventStreamDesc {
            pv_name: pv.to_string(),
            db_type: crate::types::ArchDbType::ScalarDouble,
            year: chrono::Utc::now().year(),
            element_count: None,
            headers: Vec::new(),
        }
    };

    let one = |sample: ArchiverSample| -> Box<dyn EventStream> {
        Box::new(SingleSampleStream {
            sample: Some(sample),
            desc: desc.clone(),
        })
    };
    match post_processor {
        Some(pp) if pp.summarizes() => {
            let mut in_window = MergedEventStream::new(desc.clone(), streams);
            let first = in_window.next_event()?;
            let on_start = first.as_ref().is_some_and(|s| s.timestamp == start);
            let mut in_window: Vec<Box<dyn EventStream>> = vec![Box::new(in_window)];
            in_window.extend(first.map(one));
            let mut bins = Vec::with_capacity(2);
            if let Some(mut sample) = prefix.filter(|_| !on_start) {
                let interval = pp.interval_secs();
                let first_bin = epoch_secs(start) / interval;
                let before = first_bin.saturating_sub(1) * interval;
                sample.timestamp = SystemTime::UNIX_EPOCH + Duration::from_secs(before);
                bins.push(pp.process(one(sample)));
            }
            bins.push(pp.process(Box::new(MergedEventStream::new(desc, in_window))));
            let binned = bins[bins.len() - 1].description().clone();
            Ok(Box::new(MergedEventStream::new(binned, bins)))
        }
        pp => {
            let mut all_streams = Vec::with_capacity(streams.len() + 1);
            all_streams.extend(prefix.map(one));
            all_streams.extend(streams);
            let merged: Box<dyn EventStream> = Box::new(MergedEventStream::new(desc, all_streams));
            match pp {
                Some(pp) => Ok(pp.process(merged)),
                None => Ok(merged),
            }
        }
    }
}

/// The latest sample at or before `at`: what a getData from `at` opens
/// with. The newest sample answers when it is not after `at`.
pub async fn sample_at(
    storage: &dyn StoragePlugin,
    pv: &str,
    at: SystemTime,
) -> anyhow::Result<Option<ArchiverSample>> {
    match storage.get_last_known_event(pv).await {
        Ok(Some(latest)) if latest.timestamp <= at => return Ok(Some(latest)),
        Ok(_) => {}
        Err(e) => tracing::warn!(pv, "get_last_known_event failed: {e}"),
    }
    let mut stream = query_data(storage, pv, at, at, None).await?;
    let mut last = None;
    while let Some(sample) = stream.next_event()? {
        if sample.timestamp > at {
            break;
        }
        last = Some(sample);
    }
    Ok(last)
}

fn epoch_secs(t: SystemTime) -> u64 {
    t.duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// What goes out of a getData answer, as Java's `MergeDedupConsumer` sends
/// it (`consumeEventStreamAndOutputToMimeResponse`, l.117-150;
/// `pushRemainingEvents`, l.75-86): of the samples at or before `start` only
/// the latest, ahead of the first one after `start`, or at the end when
/// none comes after; then every sample.
pub struct Leading {
    start: SystemTime,
    held: Option<ArchiverSample>,
    past_start: bool,
}

impl Leading {
    pub fn new(start: SystemTime) -> Self {
        Self {
            start,
            held: None,
            past_start: false,
        }
    }

    /// What goes out for `sample`, in order.
    pub fn admit(&mut self, sample: ArchiverSample) -> [Option<ArchiverSample>; 2] {
        if !self.past_start && sample.timestamp <= self.start {
            if self
                .held
                .as_ref()
                .is_none_or(|held| held.timestamp <= sample.timestamp)
            {
                self.held = Some(sample);
            }
            return [None, None];
        }
        self.past_start = true;
        [self.held.take(), Some(sample)]
    }

    /// The sample held when none came after `start`.
    pub fn finish(&mut self) -> Option<ArchiverSample> {
        self.held.take()
    }
}

/// One-shot stream that yields a single pre-built sample. Used to prepend
/// the prior-partition continuity sample to a query's results, and (via
/// the crate-public re-export) by the storage layer's stale-file
/// short-circuit (Java parity 88c7601).
pub(crate) struct SingleSampleStream {
    pub(crate) sample: Option<ArchiverSample>,
    pub(crate) desc: EventStreamDesc,
}

impl EventStream for SingleSampleStream {
    fn description(&self) -> &EventStreamDesc {
        &self.desc
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        Ok(self.sample.take())
    }
}

/// Parse a post-processor spec like "mean_600" or "firstSample_3600".
///
/// Java's `SummaryStatsPostProcessor` enforces `intervalSecs >= 1`
/// (CSSTUDIO-2134) — without that floor, `mean_0` makes every sample its
/// own bin (`elapsed >= 0` always true) which both misuses the operator
/// and risks divide-by-zero in any future `epoch_secs / interval_secs`
/// path. Reject `_0` here so the API surface is consistent.
pub fn parse_post_processor(spec: &str) -> Option<Box<dyn PostProcessor>> {
    let parts: Vec<&str> = spec.splitn(2, '_').collect();
    if parts.len() != 2 {
        return None;
    }
    let interval: u64 = parts[1].parse().ok()?;
    if interval == 0 {
        return None;
    }
    use crate::retrieval::postprocessors::{counts, last_sample, statistics};
    match parts[0] {
        "mean" => Some(Box::new(crate::etl::decimation::MeanDecimation::new(
            interval,
        ))),
        "firstSample" => Some(Box::new(
            crate::etl::decimation::FirstSampleDecimation::new(interval),
        )),
        "max" => Some(Box::new(statistics::MaxPostProcessor::new(interval))),
        "min" => Some(Box::new(statistics::MinPostProcessor::new(interval))),
        "std" => Some(Box::new(statistics::StdPostProcessor::new(interval))),
        "median" => Some(Box::new(statistics::MedianPostProcessor::new(interval))),
        "variance" => Some(Box::new(statistics::VariancePostProcessor::new(interval))),
        "rms" => Some(Box::new(statistics::RmsPostProcessor::new(interval))),
        "count" => Some(Box::new(counts::CountPostProcessor::new(interval))),
        "ncount" => Some(Box::new(counts::NCountPostProcessor::new(interval))),
        "lastSample" => Some(Box::new(last_sample::LastSamplePostProcessor::new(
            interval,
        ))),
        _ => None,
    }
}

use chrono::Datelike;

// ── TwoWeekRaw post-processor ──
// Compatible with Java EPICS Archiver Appliance's TwoWeekRaw policy:
// - Data within the last 2 weeks: pass through raw
// - Data older than 2 weeks: firstSample binning (one per 15-minute bin)

const TWO_WEEKS_SECS: u64 = 2 * 7 * 86400;
const SPARSIFY_INTERVAL_SECS: u64 = 900; // 15 minutes (PostProcessors.DEFAULT_SUMMARIZING_INTERVAL)

pub struct TwoWeekRawProcessor;

impl PostProcessor for TwoWeekRawProcessor {
    fn name(&self) -> &str {
        "twoweek"
    }

    fn interval_secs(&self) -> u64 {
        SPARSIFY_INTERVAL_SECS
    }

    fn process(&self, input: Box<dyn EventStream>) -> Box<dyn EventStream> {
        let two_weeks_ago = SystemTime::now() - Duration::from_secs(TWO_WEEKS_SECS);
        Box::new(TwoWeekRawStream {
            input,
            two_weeks_ago,
            interval_secs: SPARSIFY_INTERVAL_SECS,
            last_bin: None,
        })
    }
}

struct TwoWeekRawStream {
    input: Box<dyn EventStream>,
    two_weeks_ago: SystemTime,
    interval_secs: u64,
    last_bin: Option<u64>,
}

impl EventStream for TwoWeekRawStream {
    fn description(&self) -> &EventStreamDesc {
        self.input.description()
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        loop {
            match self.input.next_event()? {
                Some(sample) => {
                    if sample.timestamp >= self.two_weeks_ago {
                        // Recent data: pass through raw
                        return Ok(Some(sample));
                    }
                    // Old data: firstSample binning
                    let epoch_secs = sample
                        .timestamp
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs();
                    let bin = epoch_secs / self.interval_secs;
                    if self.last_bin != Some(bin) {
                        self.last_bin = Some(bin);
                        return Ok(Some(sample));
                    }
                    // Skip: same bin as previous sample
                }
                None => return Ok(None),
            }
        }
    }
}

struct EmptyStream {
    desc: EventStreamDesc,
}

impl EventStream for EmptyStream {
    fn description(&self) -> &EventStreamDesc {
        &self.desc
    }

    fn next_event(&mut self) -> anyhow::Result<Option<crate::types::ArchiverSample>> {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ArchiverValue;

    fn at(secs: u64) -> ArchiverSample {
        ArchiverSample::new(
            SystemTime::UNIX_EPOCH + Duration::from_secs(secs),
            ArchiverValue::ScalarDouble(secs as f64),
        )
    }

    fn sent(leading: &mut Leading, samples: &[u64]) -> Vec<f64> {
        let mut out: Vec<ArchiverSample> = Vec::new();
        for &s in samples {
            out.extend(leading.admit(at(s)).into_iter().flatten());
        }
        out.extend(leading.finish());
        out.iter().filter_map(|s| s.value.as_f64()).collect()
    }

    #[test]
    fn leading_opens_with_the_latest_sample_at_or_before_start() {
        let start = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        assert_eq!(
            sent(&mut Leading::new(start), &[7, 9, 4, 12, 13]),
            [9.0, 12.0, 13.0]
        );
        assert_eq!(sent(&mut Leading::new(start), &[7, 10, 12]), [10.0, 12.0]);
        assert_eq!(sent(&mut Leading::new(start), &[7, 9, 4]), [9.0]);
    }
}

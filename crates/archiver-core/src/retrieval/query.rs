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
/// of an empty stream. The post-processor reads the samples up to `end`
/// and what it makes of them is not cut: a summary's last bin is stamped
/// past `end`. What a caller sends of the result goes through [`Leading`].
pub async fn query_data(
    storage: &dyn StoragePlugin,
    pv: &str,
    start: SystemTime,
    end: SystemTime,
    post_processor: Option<Box<dyn PostProcessor>>,
) -> anyhow::Result<Box<dyn EventStream>> {
    let streams = storage.get_data(pv, start, end).await?;
    let prefix = storage.get_last_event_before(pv, start).await?;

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

    let mut all_streams: Vec<Box<dyn EventStream>> = Vec::with_capacity(streams.len() + 1);
    all_streams.extend(prefix.map(|sample| -> Box<dyn EventStream> {
        Box::new(SingleSampleStream {
            sample: Some(sample),
            desc: desc.clone(),
        })
    }));
    all_streams.extend(streams);
    let samples = up_to(Box::new(MergedEventStream::new(desc, all_streams)), end);
    Ok(match post_processor {
        Some(pp) => pp.process(samples),
        None => samples,
    })
}

/// `stream`'s samples up to `end`; a time-ordered stream ends at the first
/// one after it.
pub fn up_to(stream: Box<dyn EventStream>, end: SystemTime) -> Box<dyn EventStream> {
    Box::new(UpTo {
        stream,
        end,
        past_end: false,
    })
}

struct UpTo {
    stream: Box<dyn EventStream>,
    end: SystemTime,
    past_end: bool,
}

impl EventStream for UpTo {
    fn description(&self) -> &EventStreamDesc {
        self.stream.description()
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        if self.past_end {
            return Ok(None);
        }
        match self.stream.next_event()? {
            Some(sample) if sample.timestamp <= self.end => Ok(Some(sample)),
            _ => {
                self.past_end = true;
                Ok(None)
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
        last = Some(sample);
    }
    Ok(last)
}

/// What goes out of a getData answer, as Java's `MergeDedupConsumer` sends
/// it (`consumeEventStreamAndOutputToMimeResponse`, l.117-150;
/// `pushRemainingEvents`, l.75-86): of the samples at or before `start` only
/// the latest, ahead of the first one after `start`, or at the end when
/// none comes after; then every sample.
pub struct Leading {
    start: SystemTime,
    /// Whether a sample at `start` is one of those only the latest of goes.
    at_start_leads: bool,
    held: Option<ArchiverSample>,
    past_start: bool,
}

impl Leading {
    pub fn new(start: SystemTime) -> Self {
        Self {
            start,
            at_start_leads: true,
            held: None,
            past_start: false,
        }
    }

    /// As [`Self::new`] but a sample at `start` goes out as one after it,
    /// as Java's `PvaMergeDedupConsumer.handleEvent` (l.149) sends a PVA
    /// answer.
    pub fn before(start: SystemTime) -> Self {
        Self {
            at_start_leads: false,
            ..Self::new(start)
        }
    }

    /// What goes out for `sample`, in order.
    pub fn admit(&mut self, sample: ArchiverSample) -> [Option<ArchiverSample>; 2] {
        let leads = match self.at_start_leads {
            true => sample.timestamp <= self.start,
            false => sample.timestamp < self.start,
        };
        if !self.past_start && leads {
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

/// The post-processor a request names (`pp`, as [`parse_post_processor`]
/// reads it), or when it names none Java knows and `usereduced` is true,
/// Java's `DefaultUseReducedPostProcessor`, TwoWeekRaw
/// (DataRetrievalServlet.reducePostprocessor, PvaGetPVData.java:260-276).
pub fn requested_post_processor(
    pp: Option<&str>,
    usereduced: Option<&str>,
    start: SystemTime,
    end: SystemTime,
) -> Result<Option<Box<dyn PostProcessor>>, String> {
    let named = match pp {
        Some(spec) => parse_post_processor(spec, start, end)?,
        None => None,
    };
    Ok(match named {
        None if usereduced.is_some_and(|v| v.eq_ignore_ascii_case("true")) => {
            Some(Box::new(TwoWeekRawProcessor))
        }
        named => named,
    })
}

/// Parse a post-processor spec like "mean_600" or "firstSample_3600" for
/// a request over `[start, end]`. Named without an interval, it takes
/// Java's default of [`DEFAULT_SUMMARIZING_INTERVAL_SECS`]
/// (SummaryStatsPostProcessor.java:117-127), `optimized` 1000 points
/// (Optimized.java:36); `ncount` takes none.
///
/// Java's `SummaryStatsPostProcessor` enforces `intervalSecs >= 1`
/// (CSSTUDIO-2134) — without that floor, `mean_0` makes every sample its
/// own bin (`elapsed >= 0` always true) which both misuses the operator
/// and risks divide-by-zero in any future `epoch_secs / interval_secs`
/// path. Reject `_0` here so the API surface is consistent. The interval
/// is Java's `int`; a larger one would overflow a bin's time.
///
/// `None` sends the samples raw; the reason the request is refused for
/// `optimized` over [`MAX_OPTIMIZED_POINTS`] and for an interval that is
/// no number, which Java's `Integer.parseInt` refuses.
pub fn parse_post_processor(
    spec: &str,
    start: SystemTime,
    end: SystemTime,
) -> Result<Option<Box<dyn PostProcessor>>, String> {
    use crate::retrieval::postprocessors::{counts, last_sample, statistics};
    use std::num::IntErrorKind;
    let Some(&(_, found)) = POST_PROCESSORS
        .iter()
        .find(|(key, ..)| spec.starts_with(key))
    else {
        return Ok(None);
    };
    let binning = match found {
        Found::NCount => return Ok(Some(Box::new(counts::NCountPostProcessor::new(start, end)))),
        Found::Optimized(fill) => Err(fill),
        Found::Binned(binning) => Ok(binning),
    };
    let args = spec.split_once('_').map(|(_, args)| args);
    // Java reads `split("_")[1]`, the argument before any further one.
    let arg = match args.map(|args| args.split('_').next().unwrap_or(args)) {
        None => None,
        Some(arg) => match arg.parse::<i64>() {
            Ok(n) if n <= 0 => return Ok(None),
            Ok(n) => Some(n.unsigned_abs()),
            Err(e) if *e.kind() == IntErrorKind::PosOverflow => Some(u64::MAX),
            Err(e) if *e.kind() == IntErrorKind::NegOverflow => return Ok(None),
            Err(_) => return Err(format!("{spec}: {arg:?} is not a number")),
        },
    };
    let binning = match binning {
        Ok(binning) => binning,
        Err(fill) => {
            let points = arg.unwrap_or(1000);
            if points > MAX_OPTIMIZED_POINTS {
                return Err(format!(
                    "{spec}: optimized bins a window in at most {MAX_OPTIMIZED_POINTS} points"
                ));
            }
            let optimized = statistics::Optimized::new(points, start, end);
            return Ok(Some(match fill {
                true => Box::new(optimized),
                false => Box::new(optimized.without_fill()),
            }));
        }
    };
    if arg.is_some_and(|arg| arg > i32::MAX as u64) {
        return Ok(None);
    }
    let interval = arg.unwrap_or(DEFAULT_SUMMARIZING_INTERVAL_SECS);
    Ok(Some(match binning {
        Binning::FirstSample => {
            Box::new(crate::etl::decimation::FirstSampleDecimation::new(interval))
        }
        Binning::LastSample => Box::new(last_sample::LastSamplePostProcessor::new(interval)),
        Binning::Summary(stat, fill) => {
            let summary = statistics::Summary::new(stat, interval, start, end);
            match fill {
                true => Box::new(summary),
                false => Box::new(summary.without_fill()),
            }
        }
    }))
}

/// A post-processor; a `bool` says whether its empty bins are filled.
#[derive(Clone, Copy)]
enum Found {
    NCount,
    Optimized(bool),
    Binned(Binning),
}

/// A post-processor over bins of an interval.
#[derive(Clone, Copy)]
enum Binning {
    FirstSample,
    LastSample,
    Summary(crate::retrieval::postprocessors::statistics::Stat, bool),
}

/// The post-processors run here, in Java's registration order
/// (PostProcessors.java:62-92), as `findPostProcessor` finds them: the
/// first key the spec starts with. A `<name>Sample` key, registered
/// before its `<name>`, leaves empty bins out. No other Java key is a
/// prefix of one of these or the other way round. `rms` is this
/// archiver's own.
const POST_PROCESSORS: &[(&str, Found)] = {
    use crate::retrieval::postprocessors::statistics::Stat::*;
    use Binning::{FirstSample, LastSample, Summary};
    use Found::{Binned, NCount, Optimized};
    &[
        ("firstSample", Binned(FirstSample)),
        ("meanSample", Binned(Summary(Mean, false))),
        ("mean", Binned(Summary(Mean, true))),
        ("stdSample", Binned(Summary(Std, false))),
        ("std", Binned(Summary(Std, true))),
        ("medianSample", Binned(Summary(Median, false))),
        ("median", Binned(Summary(Median, true))),
        ("varianceSample", Binned(Summary(Variance, false))),
        ("variance", Binned(Summary(Variance, true))),
        ("lastSample", Binned(LastSample)),
        ("maxSample", Binned(Summary(Max, false))),
        ("max", Binned(Summary(Max, true))),
        ("minSample", Binned(Summary(Min, false))),
        ("min", Binned(Summary(Min, true))),
        ("countSample", Binned(Summary(Count, false))),
        ("count", Binned(Summary(Count, true))),
        ("ncount", NCount),
        ("optimizedSample", Optimized(false)),
        ("optimized", Optimized(true)),
        ("rms", Binned(Summary(Rms, true))),
    ]
};

use chrono::Datelike;

// ── TwoWeekRaw post-processor ──
// Compatible with Java EPICS Archiver Appliance's TwoWeekRaw policy:
// - Data within the last 2 weeks: pass through raw
// - Data older than 2 weeks: firstSample binning (one per 15-minute bin)

const TWO_WEEKS_SECS: u64 = 2 * 7 * 86400;
/// Java's `PostProcessors.DEFAULT_SUMMARIZING_INTERVAL`, 15 minutes.
pub const DEFAULT_SUMMARIZING_INTERVAL_SECS: u64 = 900;

/// The most points `optimized_N` takes: the most samples an answer sends,
/// as its raw window is held whole until it is counted.
pub const MAX_OPTIMIZED_POINTS: u64 = 1_000_000;

pub struct TwoWeekRawProcessor;

impl PostProcessor for TwoWeekRawProcessor {
    fn name(&self) -> &str {
        "twoweek"
    }

    fn interval_secs(&self) -> u64 {
        DEFAULT_SUMMARIZING_INTERVAL_SECS
    }

    fn process(&self, input: Box<dyn EventStream>) -> Box<dyn EventStream> {
        let two_weeks_ago = SystemTime::now() - Duration::from_secs(TWO_WEEKS_SECS);
        Box::new(TwoWeekRawStream {
            input,
            two_weeks_ago,
            interval_secs: DEFAULT_SUMMARIZING_INTERVAL_SECS,
            last_bin: None,
        })
    }
}

struct TwoWeekRawStream {
    input: Box<dyn EventStream>,
    two_weeks_ago: SystemTime,
    interval_secs: u64,
    last_bin: Option<i64>,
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
                    let bin = crate::etl::decimation::bin_of(sample.timestamp, self.interval_secs);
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

    /// A store that cannot read the partition holding the answer fails the
    /// lookup instead of answering that there is no sample.
    #[tokio::test]
    async fn sample_at_fails_on_a_partition_it_cannot_read() {
        use crate::storage::partition::PartitionGranularity;
        use crate::storage::plainpb::PlainPbStoragePlugin;
        use crate::types::ArchDbType;
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let store =
            PlainPbStoragePlugin::new("sts", dir.path().to_path_buf(), PartitionGranularity::Hour);
        let hour = 1_700_000_000 - 1_700_000_000 % 3600;
        for secs in [hour + 10, hour + 2 * 3600 + 10] {
            store
                .append_event("PV:At", ArchDbType::ScalarDouble, &at(secs))
                .await
                .unwrap();
        }
        store.flush_writes().await.unwrap();
        let older = walk(dir.path())
            .into_iter()
            .filter(|p| p.extension().is_some_and(|e| e == "pb"))
            .min()
            .expect("the older partition");
        std::fs::set_permissions(&older, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::File::open(&older).is_ok() {
            eprintln!("skipped: root reads a mode-000 file");
            return;
        }

        let when = SystemTime::UNIX_EPOCH + Duration::from_secs(hour + 3600 + 10);
        assert!(sample_at(&store, "PV:At", when).await.is_err());
    }

    fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
        std::fs::read_dir(dir)
            .unwrap()
            .flatten()
            .flat_map(|e| {
                let p = e.path();
                if p.is_dir() { walk(&p) } else { vec![p] }
            })
            .collect()
    }

    #[test]
    fn a_post_processor_interval_is_a_java_int() {
        let t = SystemTime::UNIX_EPOCH;
        assert!(
            parse_post_processor("mean_2147483647", t, t)
                .unwrap()
                .is_some()
        );
        for spec in [
            "mean_2147483648",
            "mean_40000000000000000",
            "mean_400000000000000000000",
            "mean_-5",
            "mean_0",
        ] {
            assert!(
                parse_post_processor(spec, t, t).unwrap().is_none(),
                "{spec}"
            );
        }
    }

    /// Named without an interval, a post-processor takes Java's default;
    /// `ncount` takes none.
    #[test]
    fn a_post_processor_without_an_interval_takes_javas_default() {
        let t = SystemTime::UNIX_EPOCH;
        for spec in ["mean", "max", "count", "firstSample", "lastSample"] {
            let pp = parse_post_processor(spec, t, t)
                .unwrap()
                .unwrap_or_else(|| panic!("{spec}"));
            assert_eq!(
                pp.interval_secs(),
                DEFAULT_SUMMARIZING_INTERVAL_SECS,
                "{spec}"
            );
        }
        assert!(parse_post_processor("ncount", t, t).unwrap().is_some());
        assert!(parse_post_processor("nosuch", t, t).unwrap().is_none());
        let week = t + Duration::from_secs(7 * 86400);
        let optimized = |spec| {
            parse_post_processor(spec, t, week)
                .unwrap()
                .unwrap()
                .interval_secs()
        };
        assert_eq!(optimized("optimized"), 7 * 86400 / 1000);
        assert_eq!(optimized("optimized_7"), 86400);
        assert!(
            parse_post_processor("optimized_0", t, week)
                .unwrap()
                .is_none()
        );
    }

    /// With no post-processor Java knows, `usereduced` takes TwoWeekRaw; a
    /// named one comes first.
    #[test]
    fn usereduced_stands_in_for_a_post_processor_java_does_not_know() {
        let t = SystemTime::UNIX_EPOCH;
        let chosen = |pp, usereduced| {
            requested_post_processor(pp, usereduced, t, t)
                .unwrap()
                .map(|pp| pp.name().to_string())
        };
        assert_eq!(chosen(None, Some("TRUE")).as_deref(), Some("twoweek"));
        assert_eq!(
            chosen(Some("nosuch_5"), Some("true")).as_deref(),
            Some("twoweek")
        );
        assert_eq!(
            chosen(Some("mean_600"), Some("true")).as_deref(),
            Some("mean")
        );
        assert_eq!(chosen(None, Some("yes")), None);
        assert_eq!(chosen(None, None), None);
    }

    /// A post-processor reads its first argument, as Java's
    /// `split("_")[1]`; any after it are not its.
    #[test]
    fn a_post_processor_reads_its_first_argument() {
        let t = SystemTime::UNIX_EPOCH;
        let interval = |spec| {
            parse_post_processor(spec, t, t)
                .unwrap()
                .unwrap_or_else(|| panic!("{spec}"))
                .interval_secs()
        };
        assert_eq!(interval("mean_600_7"), 600);
        assert_eq!(interval("firstSample_60_x"), 60);
        assert!(parse_post_processor("optimized_1000001_5", t, t).is_err());
    }

    /// An interval that is no number fails the request, as Java's
    /// `Integer.parseInt` fails `initialize`; `ncount` takes no argument
    /// and a name Java does not know sends the samples raw.
    #[test]
    fn a_post_processor_refuses_an_interval_that_is_no_number() {
        let t = SystemTime::UNIX_EPOCH;
        for spec in [
            "mean_abc",
            "mean_",
            "mean__600",
            "mean_ 600",
            "firstSample_x",
            "lastSample_1.5",
            "optimized_abc",
        ] {
            assert!(parse_post_processor(spec, t, t).is_err(), "{spec}");
        }
        for spec in ["ncount_abc", "ncount_0"] {
            let pp = parse_post_processor(spec, t, t).unwrap();
            assert_eq!(
                pp.map(|pp| pp.name().to_string()).as_deref(),
                Some("ncount")
            );
        }
        assert!(parse_post_processor("nosuch_abc", t, t).unwrap().is_none());
    }

    /// `optimized` holds its window whole until it is counted: past an
    /// answer's most samples it is refused, not sent raw.
    #[test]
    fn optimized_takes_at_most_an_answers_samples() {
        let t = SystemTime::UNIX_EPOCH;
        let max = format!("optimized_{MAX_OPTIMIZED_POINTS}");
        assert!(parse_post_processor(&max, t, t).unwrap().is_some());
        for spec in [
            format!("optimized_{}", MAX_OPTIMIZED_POINTS + 1),
            "optimized_3000000000".to_string(),
            "optimized_400000000000000000000".to_string(),
        ] {
            assert!(parse_post_processor(&spec, t, t).is_err(), "{spec}");
        }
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
        assert_eq!(
            sent(&mut Leading::before(start), &[7, 10, 12]),
            [7.0, 10.0, 12.0]
        );
        assert_eq!(sent(&mut Leading::before(start), &[7, 9, 4]), [9.0]);
    }
}

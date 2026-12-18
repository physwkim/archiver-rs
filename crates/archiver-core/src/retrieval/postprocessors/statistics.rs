//! Java's `SummaryStatsPostProcessor` kinds — `mean`, `max`, `min`,
//! `std`, `median`, `variance`, `rms` and `count` — over N-second bins of
//! a request's window.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::storage::traits::{EventStream, PostProcessor};
use crate::types::{ArchDbType, ArchiverSample, ArchiverValue, EventStreamDesc, epoch_parts};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stat {
    Mean,
    Max,
    Min,
    Std,
    Median,
    Variance,
    Rms,
    Count,
}

impl Stat {
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "mean" => Self::Mean,
            "max" => Self::Max,
            "min" => Self::Min,
            "std" => Self::Std,
            "median" => Self::Median,
            "variance" => Self::Variance,
            "rms" => Self::Rms,
            "count" => Self::Count,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Self::Mean => "mean",
            Self::Max => "max",
            Self::Min => "min",
            Self::Std => "std",
            Self::Median => "median",
            Self::Variance => "variance",
            Self::Rms => "rms",
            Self::Count => "count",
        }
    }
}

/// One of Java's summary post-processors over `[start, end]`, as
/// `SummaryStatsPostProcessor.wrap` and `SummaryStatsCollectorEventStream`
/// compute it: samples from `start` up to `end` go in bin
/// `epoch_secs / interval`; the latest sample before `start` goes alone in
/// the bin before `start`'s, unless one falls on `start`; every bin from
/// the first with data through `end`'s is sent, an empty one repeating the
/// bin before (`count` gives 0), stamped at its middle.
pub struct Summary {
    stat: Stat,
    interval_secs: u64,
    start: SystemTime,
    end: SystemTime,
}

impl Summary {
    pub fn new(stat: Stat, interval_secs: u64, start: SystemTime, end: SystemTime) -> Self {
        Self {
            stat,
            interval_secs,
            start,
            end,
        }
    }
}

impl PostProcessor for Summary {
    fn name(&self) -> &str {
        self.stat.name()
    }

    fn interval_secs(&self) -> u64 {
        self.interval_secs
    }

    fn process(&self, input: Box<dyn EventStream>) -> Box<dyn EventStream> {
        let mut desc = input.description().clone();
        desc.db_type = ArchDbType::ScalarDouble;
        Box::new(SummaryStream {
            input,
            desc,
            stat: self.stat,
            interval: self.interval_secs,
            start: self.start,
            end: self.end,
            first_bin: bin_of(self.start, self.interval_secs),
            last_bin: bin_of(self.end, self.interval_secs),
            last_in: None,
            prior: None,
            open: None,
            ready: None,
            sent: None,
            read_all: false,
        })
    }
}

/// Java's `optimized_N` (Optimized.java:118-124): the raw samples when
/// the window holds `points` or fewer, else the mean of the window cut in
/// `points` bins. Java's bins carry mean, std, min, max and count; these
/// carry the mean alone.
pub struct Optimized {
    points: u64,
    start: SystemTime,
    end: SystemTime,
}

impl Optimized {
    pub fn new(points: u64, start: SystemTime, end: SystemTime) -> Self {
        Self { points, start, end }
    }
}

impl PostProcessor for Optimized {
    fn name(&self) -> &str {
        "optimized"
    }

    fn interval_secs(&self) -> u64 {
        let range = self.end.duration_since(self.start).unwrap_or_default();
        range.as_secs().checked_div(self.points).unwrap_or(1).max(1)
    }

    fn process(&self, mut input: Box<dyn EventStream>) -> Box<dyn EventStream> {
        let mut head = std::collections::VecDeque::new();
        let mut error = None;
        let mut ended = false;
        while head.len() as u64 <= self.points {
            match input.next_event() {
                Ok(Some(sample)) => head.push_back(sample),
                Ok(None) => {
                    ended = true;
                    break;
                }
                Err(e) => {
                    error = Some(e);
                    break;
                }
            }
        }
        let read = Box::new(Prefetched { head, error, input });
        if ended {
            return read;
        }
        Summary::new(Stat::Mean, self.interval_secs(), self.start, self.end).process(read)
    }
}

/// `input` after the samples, or the error, read from it ahead.
struct Prefetched {
    head: std::collections::VecDeque<ArchiverSample>,
    error: Option<anyhow::Error>,
    input: Box<dyn EventStream>,
}

impl EventStream for Prefetched {
    fn description(&self) -> &EventStreamDesc {
        self.input.description()
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        if let Some(sample) = self.head.pop_front() {
            return Ok(Some(sample));
        }
        match self.error.take() {
            Some(e) => Err(e),
            None => self.input.next_event(),
        }
    }
}

/// What a bin sends: Java's `SummaryValue`.
#[derive(Clone)]
struct BinValue {
    value: f64,
    severity: i32,
    connection_changed: bool,
}

/// Java's `epochSeconds / intervalSecs`: the bin before the epoch's
/// first is -1.
fn bin_of(ts: SystemTime, interval: u64) -> i64 {
    let (secs, _) = epoch_parts(ts).unwrap_or_default();
    secs / interval as i64
}

struct Bin {
    num: i64,
    collector: Collector,
    severity: i32,
    connection_changed: bool,
}

impl Bin {
    fn new(num: i64) -> Self {
        Self {
            num,
            collector: Collector::default(),
            severity: 0,
            connection_changed: false,
        }
    }
}

struct SummaryStream {
    input: Box<dyn EventStream>,
    desc: EventStreamDesc,
    stat: Stat,
    interval: u64,
    start: SystemTime,
    end: SystemTime,
    first_bin: i64,
    last_bin: i64,
    last_in: Option<SystemTime>,
    /// The latest sample before `start`, until a sample at or after it
    /// places it.
    prior: Option<ArchiverSample>,
    open: Option<Bin>,
    /// A closed bin, sent once the empty bins before it are.
    ready: Option<(i64, BinValue)>,
    sent: Option<(i64, BinValue)>,
    read_all: bool,
}

impl SummaryStream {
    fn take(&mut self, sample: ArchiverSample) -> anyhow::Result<()> {
        // ETL copies before it deletes, so two stores can send one sample
        // (SummaryStatsPostProcessor.java:166-181).
        if self.last_in.is_some_and(|last| sample.timestamp <= last) {
            return Ok(());
        }
        self.last_in = Some(sample.timestamp);
        if sample.timestamp < self.start {
            self.prior = Some(sample);
            return Ok(());
        }
        if sample.timestamp == self.start {
            self.prior = None;
        }
        self.place_prior()?;
        if sample.timestamp > self.end {
            return self.finish();
        }
        let num = bin_of(sample.timestamp, self.interval);
        if self.open.as_ref().is_some_and(|bin| bin.num != num) {
            self.close();
        }
        let bin = self.open.get_or_insert_with(|| Bin::new(num));
        bin.collector.add(&sample.value, self.stat)?;
        bin.severity = bin.severity.max(sample.severity);
        bin.connection_changed |= sample
            .field_values
            .iter()
            .any(|(name, _)| name == "cnxregainedepsecs");
        Ok(())
    }

    /// The prior sample's bin; its severity is not kept (Java's
    /// `switchToNewBin` then `addEvent`).
    fn place_prior(&mut self) -> anyhow::Result<()> {
        if let Some(prior) = self.prior.take() {
            let mut bin = Bin::new(self.first_bin - 1);
            bin.collector.add(&prior.value, self.stat)?;
            self.open = Some(bin);
        }
        Ok(())
    }

    fn close(&mut self) {
        if let Some(mut bin) = self.open.take() {
            let value = BinValue {
                value: bin.collector.stat(self.stat),
                severity: bin.severity,
                connection_changed: bin.connection_changed,
            };
            self.ready = Some((bin.num, value));
        }
    }

    fn finish(&mut self) -> anyhow::Result<()> {
        self.place_prior()?;
        self.close();
        self.read_all = true;
        Ok(())
    }

    /// The next bin out, if it is known yet: an empty one before the next
    /// with data (or, once the input is read, through `end`'s), else that.
    fn emit(&mut self) -> Option<ArchiverSample> {
        let bound = match &self.ready {
            Some((num, _)) => *num,
            None if self.read_all => self.last_bin + 1,
            None => return None,
        };
        let next = match &self.sent {
            Some((num, held)) if num + 1 < bound => {
                let fill = match self.stat {
                    Stat::Count => BinValue {
                        value: 0.0,
                        severity: 0,
                        connection_changed: false,
                    },
                    _ => held.clone(),
                };
                (num + 1, fill)
            }
            _ => self.ready.take()?,
        };
        let sample = self.stamp(&next);
        self.sent = Some(next);
        Some(sample)
    }

    /// Bin `num` stamped at its middle, half a second past a whole one for
    /// an odd interval (SummaryStatsCollectorEventStream.java:97, 131).
    fn stamp(&self, (num, bin): &(i64, BinValue)) -> ArchiverSample {
        let millis = (2 * i128::from(*num) + 1) * i128::from(self.interval) * 500;
        let middle = Duration::from_millis(millis.unsigned_abs() as u64);
        let at = match millis < 0 {
            true => UNIX_EPOCH - middle,
            false => UNIX_EPOCH + middle,
        };
        let mut sample = ArchiverSample::new(at, ArchiverValue::ScalarDouble(bin.value));
        sample.severity = bin.severity;
        if bin.connection_changed {
            sample
                .field_values
                .push(("connectionChange".to_string(), "true".to_string()));
        }
        sample
    }
}

impl EventStream for SummaryStream {
    fn description(&self) -> &EventStreamDesc {
        &self.desc
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        loop {
            if let Some(sample) = self.emit() {
                return Ok(Some(sample));
            }
            if self.read_all {
                return Ok(None);
            }
            match self.input.next_event()? {
                Some(sample) => self.take(sample)?,
                None => self.finish()?,
            }
        }
    }
}

/// A bin's values as commons-math's `SummaryStatistics` (and, for the
/// median, `DescriptiveStatistics`) accumulates them.
#[derive(Default)]
struct Collector {
    n: u64,
    m1: f64,
    m2: f64,
    sum_sq: f64,
    min: f64,
    max: f64,
    values: Vec<f64>,
}

impl Collector {
    /// Adds what Java's `getSampleValue().getValue().doubleValue()` reads
    /// of `value`; a NaN is skipped, as every collector does. A value with
    /// no number fails the summary, as Java's `getValue` throws for it.
    fn add(&mut self, value: &ArchiverValue, stat: Stat) -> anyhow::Result<()> {
        let Some(x) = java_number(value) else {
            anyhow::bail!(
                "{} of a {:?} value: it has no number",
                stat.name(),
                value.db_type()
            );
        };
        if x.is_nan() {
            return Ok(());
        }
        if self.n == 0 {
            self.min = x;
            self.max = x;
        } else {
            self.min = self.min.min(x);
            self.max = self.max.max(x);
        }
        self.n += 1;
        let n = self.n as f64;
        let dev = x - self.m1;
        let n_dev = dev / n;
        self.m1 += n_dev;
        self.m2 += (n - 1.0) * dev * n_dev;
        self.sum_sq += x * x;
        if stat == Stat::Median {
            self.values.push(x);
        }
        Ok(())
    }

    fn stat(&mut self, stat: Stat) -> f64 {
        let n = self.n as f64;
        let variance = || {
            if self.n == 1 {
                0.0
            } else {
                self.m2 / (n - 1.0)
            }
        };
        match stat {
            Stat::Count => n,
            _ if self.n == 0 => f64::NAN,
            Stat::Mean => self.m1,
            Stat::Max => self.max,
            Stat::Min => self.min,
            Stat::Variance => variance(),
            Stat::Std => variance().sqrt(),
            Stat::Rms => (self.sum_sq / n).sqrt(),
            Stat::Median => {
                // Percentile(50), its legacy estimate: position (n + 1) / 2.
                self.values.sort_by(f64::total_cmp);
                let pos = (n + 1.0) / 2.0;
                let below = pos.floor() as usize;
                if below >= self.values.len() {
                    return self.values[self.values.len() - 1];
                }
                let lower = self.values[below - 1];
                let upper = self.values[below];
                lower + (pos - pos.floor()) * (upper - lower)
            }
        }
    }
}

/// `SampleValue.getValue()`: the number of a scalar, the first element of
/// a vector (NaN when empty); none for text and V4 bytes, which Java
/// refuses.
fn java_number(value: &ArchiverValue) -> Option<f64> {
    fn first<T: Copy>(items: &[T], number: impl Fn(T) -> f64) -> f64 {
        items.first().map_or(f64::NAN, |&x| number(x))
    }
    Some(match value {
        ArchiverValue::ScalarDouble(v) => *v,
        ArchiverValue::ScalarFloat(v) => f64::from(*v),
        ArchiverValue::ScalarInt(v)
        | ArchiverValue::ScalarShort(v)
        | ArchiverValue::ScalarEnum(v) => f64::from(*v),
        ArchiverValue::ScalarByte(v) => f64::from(*v.first()? as i8),
        ArchiverValue::VectorDouble(v) => first(v, |x| x),
        ArchiverValue::VectorFloat(v) => first(v, f64::from),
        ArchiverValue::VectorInt(v)
        | ArchiverValue::VectorShort(v)
        | ArchiverValue::VectorEnum(v) => first(v, f64::from),
        ArchiverValue::VectorChar(v) => first(v, |x| f64::from(x as i8)),
        ArchiverValue::ScalarString(_)
        | ArchiverValue::VectorString(_)
        | ArchiverValue::V4GenericBytes(_) => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ArchDbType;

    const T0: u64 = 1_700_000_000;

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

    fn at(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    fn sample(offset: u64, value: f64) -> ArchiverSample {
        ArchiverSample::new(at(T0 + offset), ArchiverValue::ScalarDouble(value))
    }

    /// `optimized_N` sends a window of N samples or fewer raw, and bins
    /// one with more.
    #[test]
    fn optimized_sends_a_sparse_window_raw() {
        let run = |points, items: Vec<ArchiverSample>| {
            let pp = Optimized::new(points, at(T0), at(T0 + 1000));
            let mut stream = pp.process(Box::new(VecStream {
                desc: EventStreamDesc {
                    pv_name: "TEST".to_string(),
                    db_type: ArchDbType::ScalarDouble,
                    year: 2023,
                    element_count: Some(1),
                    headers: Vec::new(),
                },
                items: items.into_iter(),
            }));
            let mut out = Vec::new();
            while let Some(s) = stream.next_event().unwrap() {
                out.push((
                    s.timestamp.duration_since(at(T0)).unwrap().as_secs_f64(),
                    s.value.as_f64().unwrap(),
                ));
            }
            out
        };
        let sparse = vec![sample(10, 1.0), sample(500, 2.0), sample(990, 4.0)];
        assert_eq!(
            run(3, sparse.clone()),
            [(10.0, 1.0), (500.0, 2.0), (990.0, 4.0)]
        );
        // Past N samples, 500 s bins through `end`'s: the means, at the
        // bins' middles.
        assert_eq!(run(2, sparse), [(250.0, 1.0), (750.0, 3.0), (1250.0, 3.0)]);
    }

    /// The bins `stat` sends for `items` over `[T0 + from, T0 + to]`, as
    /// (seconds after T0 of the middle, value).
    fn bins(
        stat: Stat,
        interval: u64,
        (from, to): (u64, u64),
        items: Vec<ArchiverSample>,
    ) -> Vec<(f64, f64)> {
        let pp = Summary::new(stat, interval, at(T0 + from), at(T0 + to));
        let mut stream = pp.process(Box::new(VecStream {
            desc: EventStreamDesc {
                pv_name: "TEST".to_string(),
                db_type: ArchDbType::ScalarDouble,
                year: 2023,
                element_count: Some(1),
                headers: Vec::new(),
            },
            items: items.into_iter(),
        }));
        let mut out = Vec::new();
        while let Some(s) = stream.next_event().unwrap() {
            let secs = s.timestamp.duration_since(at(T0)).unwrap().as_secs_f64();
            out.push((secs, s.value.as_f64().unwrap()));
        }
        out
    }

    fn values(stat: Stat, items: &[f64]) -> f64 {
        let items = items
            .iter()
            .enumerate()
            .map(|(i, &v)| sample(i as u64, v))
            .collect();
        let out = bins(stat, 100, (0, 50), items);
        assert_eq!(out.len(), 1);
        out[0].1
    }

    #[test]
    fn stats_are_commons_math_ones() {
        assert_eq!(values(Stat::Median, &[5.0, 1.0, 3.0, 2.0, 4.0]), 3.0);
        assert_eq!(values(Stat::Median, &[4.0, 1.0, 3.0, 2.0]), 2.5);
        let v = values(Stat::Variance, &[2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]);
        assert!((v - 32.0 / 7.0).abs() < 1e-12);
        assert_eq!(values(Stat::Variance, &[3.0]), 0.0);
        assert!((values(Stat::Rms, &[3.0, 4.0]) - 12.5_f64.sqrt()).abs() < 1e-12);
        assert_eq!(values(Stat::Max, &[1.0, 5.0, 3.0]), 5.0);
        assert_eq!(values(Stat::Min, &[1.0, 5.0, 3.0]), 1.0);
        assert!((values(Stat::Std, &[1.0, 2.0, 3.0]) - 1.0).abs() < 1e-12);
        assert_eq!(values(Stat::Mean, &[1.0, 2.0, 6.0]), 3.0);
        assert_eq!(values(Stat::Count, &[1.0, 2.0, 6.0]), 3.0);
    }

    /// A summary of text or V4 bytes fails, as Java's `getValue` throws
    /// for them: it sends no bins.
    #[test]
    fn a_value_with_no_number_fails_the_summary() {
        for value in [
            ArchiverValue::ScalarString("on".to_string()),
            ArchiverValue::VectorString(vec!["on".to_string()]),
            ArchiverValue::V4GenericBytes(vec![1, 2]),
        ] {
            for stat in [Stat::Mean, Stat::Count] {
                let pp = Summary::new(stat, 10, at(T0), at(T0 + 50));
                let mut stream = pp.process(Box::new(VecStream {
                    desc: EventStreamDesc {
                        pv_name: "TEST".to_string(),
                        db_type: value.db_type(),
                        year: 2023,
                        element_count: Some(1),
                        headers: Vec::new(),
                    },
                    items: vec![ArchiverSample::new(at(T0 + 1), value.clone())].into_iter(),
                }));
                assert!(stream.next_event().is_err(), "{stat:?} of {value:?}");
            }
        }
    }

    /// Every collector skips NaN; a bin of none is NaN, or 0 for count.
    #[test]
    fn nan_is_skipped() {
        assert_eq!(values(Stat::Mean, &[1.0, f64::NAN, 3.0]), 2.0);
        assert_eq!(values(Stat::Count, &[1.0, f64::NAN, 3.0]), 2.0);
        assert_eq!(values(Stat::Max, &[f64::NAN, 1.0]), 1.0);
        assert!(values(Stat::Mean, &[f64::NAN]).is_nan());
        assert_eq!(values(Stat::Count, &[f64::NAN]), 0.0);
    }

    /// T0 is 20 s past a minute: 60 s bins start at T0 - 20, T0 + 40, ...
    #[test]
    fn bins_are_stamped_at_their_middle() {
        let out = bins(
            Stat::Max,
            60,
            (0, 90),
            vec![sample(17, 5.0), sample(45, 10.0), sample(75, 7.0)],
        );
        assert_eq!(out, [(10.0, 5.0), (70.0, 10.0)]);
        let out = bins(Stat::Mean, 7, (0, 3), vec![sample(1, 2.0)]);
        // T0 = 242857142 * 7 + 6: the bin holding T0 + 1 starts at T0 + 1.
        assert_eq!(out, [(4.5, 2.0)]);
    }

    #[test]
    fn empty_bins_repeat_the_one_before_or_count_none() {
        let items = || vec![sample(45, 1.0), sample(50, 3.0), sample(170, 5.0)];
        assert_eq!(
            bins(Stat::Mean, 60, (40, 280), items()),
            [
                (70.0, 2.0),
                (130.0, 2.0),
                (190.0, 5.0),
                (250.0, 5.0),
                (310.0, 5.0)
            ]
        );
        assert_eq!(
            bins(Stat::Count, 60, (40, 280), items()),
            [
                (70.0, 2.0),
                (130.0, 0.0),
                (190.0, 1.0),
                (250.0, 0.0),
                (310.0, 0.0)
            ]
        );
    }

    /// The latest sample before the window goes alone in the bin before
    /// the window's, unless a sample falls on the window's start.
    #[test]
    fn the_prior_sample_is_binned_before_the_window() {
        let items = || vec![sample(0, 9.0), sample(10, 1.0), sample(45, 3.0)];
        assert_eq!(
            bins(Stat::Mean, 60, (41, 99), items()),
            [(10.0, 1.0), (70.0, 3.0)]
        );
        assert_eq!(bins(Stat::Mean, 60, (45, 99), items()), [(70.0, 3.0)]);
        assert_eq!(
            bins(Stat::Mean, 60, (41, 99), vec![sample(10, 1.0)]),
            [(10.0, 1.0), (70.0, 1.0)]
        );
    }

    /// A window starting in bin 0 still keeps the prior sample to bin
    /// -1, stamped before the epoch, as Java's `firstBin - 1`.
    #[test]
    fn the_prior_sample_of_bin_zero_goes_in_bin_minus_one() {
        const INTERVAL: u64 = 2_000_000_000;
        let pp = Summary::new(Stat::Mean, INTERVAL, at(T0 + 5), at(T0 + 100));
        let mut stream = pp.process(Box::new(VecStream {
            desc: EventStreamDesc {
                pv_name: "TEST".to_string(),
                db_type: ArchDbType::ScalarDouble,
                year: 2023,
                element_count: Some(1),
                headers: Vec::new(),
            },
            items: vec![sample(0, 1.0), sample(10, 3.0)].into_iter(),
        }));
        let mut out = Vec::new();
        while let Some(s) = stream.next_event().unwrap() {
            out.push((s.timestamp, s.value.as_f64().unwrap()));
        }
        let half = Duration::from_secs(INTERVAL / 2);
        assert_eq!(out, [(UNIX_EPOCH - half, 1.0), (UNIX_EPOCH + half, 3.0)]);
    }

    /// A bin sends its greatest severity and whether a sample in it
    /// regained the connection; the prior sample's bin has neither.
    #[test]
    fn a_bin_keeps_its_greatest_severity_and_connection_change() {
        let mut items = vec![sample(0, 0.0), sample(42, 2.0), sample(43, 3.0)];
        items[0].severity = 3;
        items[0]
            .field_values
            .push(("cnxregainedepsecs".to_string(), "1".to_string()));
        items[1].severity = 2;
        items[1]
            .field_values
            .push(("cnxregainedepsecs".to_string(), "1".to_string()));
        items[2].severity = 1;
        let pp = Summary::new(Stat::Mean, 60, at(T0 + 41), at(T0 + 50));
        let mut stream = pp.process(Box::new(VecStream {
            desc: EventStreamDesc {
                pv_name: "TEST".to_string(),
                db_type: ArchDbType::ScalarDouble,
                year: 2023,
                element_count: Some(1),
                headers: Vec::new(),
            },
            items: items.into_iter(),
        }));
        let prior = stream.next_event().unwrap().unwrap();
        assert_eq!((prior.severity, prior.field_values.len()), (0, 0));
        let bin = stream.next_event().unwrap().unwrap();
        assert_eq!(bin.severity, 2);
        assert_eq!(
            bin.field_values,
            [("connectionChange".to_string(), "true".to_string())]
        );
    }
}

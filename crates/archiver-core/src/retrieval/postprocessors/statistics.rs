//! Java's `SummaryStatsPostProcessor` kinds — `mean`, `max`, `min`,
//! `std`, `median`, `variance`, `rms` and `count` — over N-second bins of
//! a request's window.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::etl::decimation::bin_of;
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
    fill: bool,
}

impl Summary {
    pub fn new(stat: Stat, interval_secs: u64, start: SystemTime, end: SystemTime) -> Self {
        Self {
            stat,
            interval_secs,
            start,
            end,
            fill: true,
        }
    }

    /// Java's `<stat>Sample` variant (`doNotInheritValuesFromPrevioisBins`):
    /// an empty bin is left out, not filled.
    pub fn without_fill(self) -> Self {
        Self {
            fill: false,
            ..self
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
            desc,
            admitted: Admitted::new(input, self.start, self.end),
            bins: Bins::new(
                Kind::Stat(self.stat),
                self.interval_secs,
                (self.start, self.end),
                self.fill,
            ),
        })
    }
}

/// Java's `optimized_N` (Optimized.java:118-124): the samples its bins
/// take, raw, when they are `points` or fewer, else the window cut in
/// `points` bins, each Java's statistics waveform of mean, std, min, max
/// and count (Optimized.java:57-64).
pub struct Optimized {
    points: u64,
    start: SystemTime,
    end: SystemTime,
    fill: bool,
}

impl Optimized {
    pub fn new(points: u64, start: SystemTime, end: SystemTime) -> Self {
        Self {
            points,
            start,
            end,
            fill: true,
        }
    }

    /// Java's `optimizedSample`: its mean's empty bins are left out.
    pub fn without_fill(self) -> Self {
        Self {
            fill: false,
            ..self
        }
    }
}

impl PostProcessor for Optimized {
    fn name(&self) -> &str {
        "optimized"
    }

    /// Java's `(end.getEpochSecond() - start.getEpochSecond()) / N`, from
    /// 1 up to an `int`'s most.
    fn interval_secs(&self) -> u64 {
        let secs = |at| epoch_parts(at).map_or(0, |(secs, _)| secs);
        let range = secs(self.end).saturating_sub(secs(self.start));
        let points = i64::try_from(self.points).unwrap_or(i64::MAX);
        let interval = range.checked_div(points).unwrap_or(1);
        interval.clamp(1, i64::from(i32::MAX)) as u64
    }

    fn process(&self, input: Box<dyn EventStream>) -> Box<dyn EventStream> {
        let bins = Bins::new(
            Kind::Statistics,
            self.interval_secs(),
            (self.start, self.end),
            self.fill,
        );
        Box::new(OptimizedStream {
            // The input's until the window is read and binned.
            desc: input.description().clone(),
            admitted: Admitted::new(input, self.start, self.end),
            points: self.points,
            bins,
            binned: None,
        })
    }
}

struct OptimizedStream {
    desc: EventStreamDesc,
    admitted: Admitted,
    points: u64,
    bins: Bins,
    /// Whether the bins took more than `points` samples, once the first
    /// sample asked for has read that far.
    binned: Option<bool>,
}

impl EventStream for OptimizedStream {
    fn description(&self) -> &EventStreamDesc {
        &self.desc
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        let binned = match self.binned {
            Some(binned) => binned,
            None => {
                let binned = self.admitted.more_than(self.points)?;
                if binned {
                    self.desc.db_type = ArchDbType::WaveformDouble;
                    self.desc.element_count = Some(STATISTICS.len() as i32);
                }
                *self.binned.insert(binned)
            }
        };
        match binned {
            true => self.bins.next(&mut self.admitted),
            false => Ok(self.admitted.next()?.map(|admit| admit.sample)),
        }
    }
}

/// The samples Java's summary post-processors put in bins, read from
/// `input` (SummaryStatsPostProcessor.java:166-245): each later than the
/// last, as ETL copies before it deletes, so two stores can send one;
/// the latest before `start`, unless one falls on `start`; those from
/// `start` up to `end`.
struct Admitted {
    input: Box<dyn EventStream>,
    start: SystemTime,
    end: SystemTime,
    last_in: Option<SystemTime>,
    /// The latest sample before `start`, until a sample at or after it
    /// places it.
    prior: Option<ArchiverSample>,
    ahead: std::collections::VecDeque<Admit>,
    read_all: bool,
}

/// A sample put in a bin, with the number every collector reads of it.
struct Admit {
    sample: ArchiverSample,
    number: f64,
    /// The latest sample before `start`, alone in the bin before its.
    prior: bool,
}

impl Admitted {
    fn new(input: Box<dyn EventStream>, start: SystemTime, end: SystemTime) -> Self {
        Self {
            input,
            start,
            end,
            last_in: None,
            prior: None,
            ahead: std::collections::VecDeque::new(),
            read_all: false,
        }
    }

    fn next(&mut self) -> anyhow::Result<Option<Admit>> {
        if self.ahead.is_empty() {
            self.read()?;
        }
        Ok(self.ahead.pop_front())
    }

    /// Whether more than `n` samples are put in bins, read ahead.
    fn more_than(&mut self, n: u64) -> anyhow::Result<bool> {
        while self.ahead.len() as u64 <= n && !self.read_all {
            self.read()?;
        }
        Ok(self.ahead.len() as u64 > n)
    }

    /// Queues what the next samples read put in bins: one, after the
    /// prior when it places it; or, once the window is read, the prior.
    fn read(&mut self) -> anyhow::Result<()> {
        while !self.read_all {
            let Some(sample) = self.input.next_event()? else {
                self.read_all = true;
                break;
            };
            if self.last_in.is_some_and(|last| sample.timestamp <= last) {
                continue;
            }
            self.last_in = Some(sample.timestamp);
            if sample.timestamp < self.start {
                self.prior = Some(sample);
                continue;
            }
            if sample.timestamp == self.start {
                self.prior = None;
            }
            if sample.timestamp > self.end {
                self.read_all = true;
                break;
            }
            self.place_prior()?;
            return self.admit(sample, false);
        }
        self.place_prior()
    }

    fn place_prior(&mut self) -> anyhow::Result<()> {
        match self.prior.take() {
            Some(prior) => self.admit(prior, true),
            None => Ok(()),
        }
    }

    fn admit(&mut self, sample: ArchiverSample, prior: bool) -> anyhow::Result<()> {
        let number = number(&sample.value)?;
        self.ahead.push_back(Admit {
            sample,
            number,
            prior,
        });
        Ok(())
    }
}

/// What a bin sends: Java's `SummaryValue`.
#[derive(Clone)]
struct BinValue {
    value: ArchiverValue,
    severity: i32,
    connection_changed: bool,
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
    desc: EventStreamDesc,
    admitted: Admitted,
    bins: Bins,
}

impl EventStream for SummaryStream {
    fn description(&self) -> &EventStreamDesc {
        &self.desc
    }

    fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
        self.bins.next(&mut self.admitted)
    }
}

/// What each bin of a summary sends.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Stat(Stat),
    /// Java's statistics waveform, [`STATISTICS`] of the bin.
    Statistics,
}

/// The stats, in order, of Java's statistics waveform.
const STATISTICS: [Stat; 5] = [Stat::Mean, Stat::Std, Stat::Min, Stat::Max, Stat::Count];

/// A summary's bins of what it admits.
struct Bins {
    kind: Kind,
    interval: u64,
    fill: bool,
    first_bin: i64,
    last_bin: i64,
    open: Option<Bin>,
    /// A closed bin, sent once the empty bins before it are.
    ready: Option<(i64, BinValue)>,
    sent: Option<(i64, BinValue)>,
    read_all: bool,
}

impl Bins {
    fn new(kind: Kind, interval: u64, (start, end): (SystemTime, SystemTime), fill: bool) -> Self {
        Self {
            kind,
            interval,
            fill,
            first_bin: bin_of(start, interval),
            last_bin: bin_of(end, interval),
            open: None,
            ready: None,
            sent: None,
            read_all: false,
        }
    }

    fn next(&mut self, admitted: &mut Admitted) -> anyhow::Result<Option<ArchiverSample>> {
        loop {
            if let Some(sample) = self.emit() {
                return Ok(Some(sample));
            }
            if self.read_all {
                return Ok(None);
            }
            match admitted.next()? {
                Some(admit) => self.add(admit),
                None => {
                    self.close();
                    self.read_all = true;
                }
            }
        }
    }

    fn add(&mut self, admit: Admit) {
        if admit.prior {
            // Its severity is not kept (Java's `switchToNewBin` then
            // `addEvent`).
            let mut bin = Bin::new(self.first_bin - 1);
            bin.collector.add(admit.number, self.kind);
            self.open = Some(bin);
            return;
        }
        let sample = admit.sample;
        let num = bin_of(sample.timestamp, self.interval);
        if self.open.as_ref().is_some_and(|bin| bin.num != num) {
            self.close();
        }
        let bin = self.open.get_or_insert_with(|| Bin::new(num));
        bin.collector.add(admit.number, self.kind);
        bin.severity = bin.severity.max(sample.severity);
        bin.connection_changed |= sample
            .field_values
            .iter()
            .any(|(name, _)| name == "cnxregainedepsecs");
    }

    fn close(&mut self) {
        if let Some(mut bin) = self.open.take() {
            let value = BinValue {
                value: bin.collector.value(self.kind),
                severity: bin.severity,
                connection_changed: bin.connection_changed,
            };
            self.ready = Some((bin.num, value));
        }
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
            Some((num, held)) if self.fill && num + 1 < bound => {
                let fill = match self.kind {
                    Kind::Stat(Stat::Count) => BinValue {
                        value: ArchiverValue::ScalarDouble(0.0),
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
        let mut sample = ArchiverSample::new(at, bin.value.clone());
        sample.severity = bin.severity;
        if bin.connection_changed {
            sample
                .field_values
                .push(("connectionChange".to_string(), "true".to_string()));
        }
        sample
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
    /// Adds `x`; a NaN is skipped, as every collector does.
    fn add(&mut self, x: f64, kind: Kind) {
        if x.is_nan() {
            return;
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
        if kind == Kind::Stat(Stat::Median) {
            self.values.push(x);
        }
    }

    fn value(&mut self, kind: Kind) -> ArchiverValue {
        match kind {
            Kind::Stat(stat) => ArchiverValue::ScalarDouble(self.stat(stat)),
            Kind::Statistics => {
                ArchiverValue::VectorDouble(STATISTICS.map(|stat| self.stat(stat)).to_vec())
            }
        }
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

/// What every Java collector reads of a sample it takes,
/// `getSampleValue().getValue().doubleValue()`. A value with no number
/// fails the answer, as Java's `getValue` throws for it.
fn number(value: &ArchiverValue) -> anyhow::Result<f64> {
    match java_number(value) {
        Some(x) => Ok(x),
        None => anyhow::bail!("a {:?} value has no number to summarize", value.db_type()),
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

    fn desc(db_type: ArchDbType) -> EventStreamDesc {
        EventStreamDesc {
            pv_name: "TEST".to_string(),
            db_type,
            year: 2023,
            element_count: Some(1),
            headers: Vec::new(),
        }
    }

    /// Seconds after T0, before it negative.
    fn offset(at_time: SystemTime) -> f64 {
        match at_time.duration_since(at(T0)) {
            Ok(after) => after.as_secs_f64(),
            Err(before) => -before.duration().as_secs_f64(),
        }
    }

    /// What `optimized_{points}` over `[T0, T0 + 1000]` sends of `items`.
    fn optimized(points: u64, items: Vec<ArchiverSample>) -> anyhow::Result<Vec<(f64, f64)>> {
        let pp = Optimized::new(points, at(T0), at(T0 + 1000));
        let mut stream = pp.process(Box::new(VecStream {
            desc: desc(ArchDbType::ScalarDouble),
            items: items.into_iter(),
        }));
        let mut out = Vec::new();
        while let Some(s) = stream.next_event()? {
            out.push((offset(s.timestamp), mean_of(&s.value)));
        }
        Ok(out)
    }

    /// A bin's number: of a statistics waveform, its mean.
    fn mean_of(value: &ArchiverValue) -> f64 {
        match value {
            ArchiverValue::VectorDouble(stats) => stats[0],
            value => value.as_f64().unwrap(),
        }
    }

    fn before(secs: u64, value: f64) -> ArchiverSample {
        ArchiverSample::new(at(T0 - secs), ArchiverValue::ScalarDouble(value))
    }

    /// `optimized_N` sends a window of N samples or fewer raw, and bins
    /// one with more.
    #[test]
    fn optimized_sends_a_sparse_window_raw() {
        let sparse = vec![sample(10, 1.0), sample(500, 2.0), sample(990, 4.0)];
        assert_eq!(
            optimized(3, sparse.clone()).unwrap(),
            [(10.0, 1.0), (500.0, 2.0), (990.0, 4.0)]
        );
        // Past N samples, 500 s bins through `end`'s: the means, at the
        // bins' middles.
        assert_eq!(
            optimized(2, sparse).unwrap(),
            [(250.0, 1.0), (750.0, 3.0), (1250.0, 3.0)]
        );
    }

    /// `optimized_N`'s bins are Java's: the window's whole epoch seconds cut
    /// in N, up to an `int`'s most.
    #[test]
    fn optimized_bins_are_javas() {
        let at_millis = |ms| UNIX_EPOCH + Duration::from_millis(ms);
        let pp = Optimized::new(1, at_millis(10_900), at_millis(20_100));
        assert_eq!(pp.interval_secs(), 10);
        let century = at(100 * 365 * 86400);
        assert_eq!(
            Optimized::new(1, UNIX_EPOCH, century).interval_secs(),
            i32::MAX as u64
        );
    }

    /// `optimized_N` counts, and sends raw, the samples a mean's bins take:
    /// one of two stores' copies; the latest before the window, unless one
    /// falls on its start; none past its end; a NaN.
    #[test]
    fn optimized_counts_what_the_bins_take() {
        let twice = vec![sample(10, 1.0), sample(10, 1.0), sample(500, 2.0)];
        assert_eq!(optimized(2, twice).unwrap(), [(10.0, 1.0), (500.0, 2.0)]);

        let prior = vec![before(20, 7.0), before(5, 8.0), sample(500, 2.0)];
        assert_eq!(
            optimized(2, prior.clone()).unwrap(),
            [(-5.0, 8.0), (500.0, 2.0)]
        );
        assert_eq!(
            optimized(1, prior).unwrap(),
            [(-500.0, 8.0), (500.0, 2.0), (1500.0, 2.0)]
        );

        let on_start = vec![before(5, 8.0), sample(0, 1.0), sample(500, 2.0)];
        assert_eq!(optimized(2, on_start).unwrap(), [(0.0, 1.0), (500.0, 2.0)]);

        let past_end = vec![sample(10, 1.0), sample(1010, 5.0), sample(1020, 6.0)];
        assert_eq!(optimized(1, past_end).unwrap(), [(10.0, 1.0)]);

        let nan = vec![sample(10, f64::NAN), sample(500, 2.0)];
        assert_eq!(optimized(1, nan).unwrap(), [(500.0, 2.0), (1500.0, 2.0)]);
    }

    /// `optimized_N` of text fails, as Java's collector reads its number,
    /// rather than sending it raw.
    #[test]
    fn optimized_of_text_fails() {
        let pp = Optimized::new(10, at(T0), at(T0 + 1000));
        let text = ArchiverSample::new(at(T0 + 1), ArchiverValue::ScalarString("on".into()));
        let mut stream = pp.process(Box::new(VecStream {
            desc: desc(ArchDbType::ScalarString),
            items: vec![text].into_iter(),
        }));
        assert!(stream.next_event().is_err());
    }

    /// `optimized_N`'s bins are Java's statistics waveform of mean, std,
    /// min, max and count, typed a 5-element double waveform; sent raw, the
    /// samples keep the input's type.
    #[test]
    fn optimized_bins_send_javas_statistics_waveform() {
        let items = || vec![sample(10, 1.0), sample(20, 3.0), sample(30, f64::NAN)];
        let stream = |points| {
            Optimized::new(points, at(T0), at(T0 + 1000)).process(Box::new(VecStream {
                desc: desc(ArchDbType::ScalarDouble),
                items: items().into_iter(),
            }))
        };

        let mut binned = stream(1);
        let first = binned.next_event().unwrap().unwrap();
        let stats = vec![2.0, 2f64.sqrt(), 1.0, 3.0, 2.0];
        assert_eq!(first.value, ArchiverValue::VectorDouble(stats));
        assert_eq!(binned.description().db_type, ArchDbType::WaveformDouble);
        assert_eq!(binned.description().element_count, Some(5));
        let repeated = binned.next_event().unwrap().unwrap();
        assert_eq!(repeated.value, first.value);
        assert!(binned.next_event().unwrap().is_none());

        let mut raw = stream(5);
        assert_eq!(
            raw.next_event().unwrap().unwrap().value,
            ArchiverValue::ScalarDouble(1.0)
        );
        assert_eq!(raw.description().db_type, ArchDbType::ScalarDouble);
    }

    /// `optimized_N` reads nothing until its first sample is asked for, as
    /// the reader's work.
    #[test]
    fn optimized_reads_its_window_when_first_asked() {
        struct Counted(VecStream, std::sync::Arc<std::sync::atomic::AtomicUsize>);
        impl EventStream for Counted {
            fn description(&self) -> &EventStreamDesc {
                self.0.description()
            }
            fn next_event(&mut self) -> anyhow::Result<Option<ArchiverSample>> {
                self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.0.next_event()
            }
        }
        let reads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let pp = Optimized::new(1, at(T0), at(T0 + 1000));
        let mut stream = pp.process(Box::new(Counted(
            VecStream {
                desc: desc(ArchDbType::ScalarDouble),
                items: vec![sample(10, 1.0), sample(500, 2.0)].into_iter(),
            },
            reads.clone(),
        )));
        assert_eq!(reads.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(stream.next_event().unwrap().is_some());
        assert!(reads.load(std::sync::atomic::Ordering::Relaxed) > 0);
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

    /// Java's `<name>Sample` post-processors leave empty bins out where the
    /// others repeat the bin before (`count` with 0); Java finds a name by
    /// prefix, `<name>Sample` before `<name>`.
    #[test]
    fn a_sample_variant_leaves_empty_bins_out() {
        let run = |spec: &str| {
            let pp = crate::retrieval::query::parse_post_processor(spec, at(T0), at(T0 + 50))
                .unwrap()
                .expect(spec);
            let mut stream = pp.process(Box::new(VecStream {
                desc: desc(ArchDbType::ScalarDouble),
                items: vec![sample(1, 2.0), sample(31, 4.0)].into_iter(),
            }));
            let mut out = Vec::new();
            while let Some(s) = stream.next_event().unwrap() {
                out.push((offset(s.timestamp), mean_of(&s.value)));
            }
            out
        };
        let filled = [
            (5.0, 2.0),
            (15.0, 2.0),
            (25.0, 2.0),
            (35.0, 4.0),
            (45.0, 4.0),
        ];
        let filled = [&filled[..], &[(55.0, 4.0)]].concat();
        assert_eq!(run("mean_10"), filled);
        assert_eq!(run("meanly_10"), filled);
        assert_eq!(run("meanSample_10"), [(5.0, 2.0), (35.0, 4.0)]);
        assert_eq!(run("meanSamples_10"), [(5.0, 2.0), (35.0, 4.0)]);
        assert_eq!(
            run("count_10"),
            [
                (5.0, 1.0),
                (15.0, 0.0),
                (25.0, 0.0),
                (35.0, 1.0),
                (45.0, 0.0),
                (55.0, 0.0)
            ]
        );
        assert_eq!(run("countSample_10"), [(5.0, 1.0), (35.0, 1.0)]);
        assert_eq!(run("optimized_1"), [(25.0, 3.0), (75.0, 3.0)]);
        assert_eq!(run("optimizedSample_1"), [(25.0, 3.0)]);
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

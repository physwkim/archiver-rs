//! The instants a retrieval request names, read as Java's
//! `TimeUtils.fromString` reads them.

use std::time::{Duration, SystemTime};

use chrono::{NaiveDate, NaiveDateTime, NaiveTime, TimeDelta};

/// How far past now a request without `to` ends.
const DEFAULT_END_AHEAD: Duration = Duration::from_secs(3600);

/// How far before `to` a request without `from` starts.
const DEFAULT_WINDOW: Duration = Duration::from_secs(24 * 3600);

/// An instant written as Java's `Instant.parse` (`ISO_INSTANT`) reads it:
/// `2011-02-02T08:00:00.000Z`; seconds required, up to nine fraction
/// digits, `Z` or `±HH:MM[:SS]`, `T` and `Z` in either case, `24:00:00`
/// as the next midnight and `23:59:60` as `23:59:59`.
pub fn parse_instant(s: &str) -> Option<SystemTime> {
    let mut p = Cursor { s: s.as_bytes() };
    let year = p.year()?;
    p.eat(b'-')?;
    let month = p.number(2)?;
    p.eat(b'-')?;
    let day = p.number(2)?;
    p.eat_either(b'T')?;
    let mut hour = p.number(2)?;
    p.eat(b':')?;
    let min = p.number(2)?;
    p.eat(b':')?;
    let mut sec = p.number(2)?;
    let nanos = if p.eat(b'.').is_some() {
        p.fraction()
    } else {
        0
    };
    let offset = p.offset()?;
    if !p.s.is_empty() {
        return None;
    }

    let mut days = 0;
    if (hour, min, sec, nanos) == (24, 0, 0, 0) {
        hour = 0;
        days = 1;
    } else if (hour, min, sec) == (23, 59, 60) {
        sec = 59;
    }
    let local = NaiveDateTime::new(
        NaiveDate::from_ymd_opt(year, month, day)?,
        NaiveTime::from_hms_opt(hour, min, sec)?,
    );
    let utc = local.checked_add_signed(TimeDelta::days(days) - TimeDelta::seconds(offset))?;
    SystemTime::from(utc.and_utc()).checked_add(Duration::from_nanos(nanos.into()))
}

/// The instant `s` names, `default` when it is absent or empty, as
/// `TimeUtils.fromString` takes it; the reason when it does not parse.
pub fn instant_or(s: Option<&str>, default: SystemTime) -> Result<SystemTime, String> {
    match s.filter(|s| !s.is_empty()) {
        None => Ok(default),
        Some(s) => parse_instant(s).ok_or_else(|| format!("cannot parse time {}", echo(s))),
    }
}

/// The window a getData request names, as Java's
/// `DataRetrievalServlet.getRequestTimes` reads it (l.690-713): `to` is an
/// hour from now when absent and `from` a day before `to`, though never
/// before the earliest date a calendar names, so both ends can be written
/// as dates; one that does not parse, or a `to` before `from`, is refused
/// with the reason.
pub fn request_window(
    from: Option<&str>,
    to: Option<&str>,
) -> Result<(SystemTime, SystemTime), String> {
    let now = SystemTime::now();
    let end = instant_or(to, now.checked_add(DEFAULT_END_AHEAD).unwrap_or(now))?;
    let earliest = SystemTime::from(chrono::DateTime::<chrono::Utc>::MIN_UTC);
    let day_before = end.checked_sub(DEFAULT_WINDOW).unwrap_or(end);
    let start = instant_or(from, day_before.max(earliest))?;
    if end < start {
        return Err(format!(
            "end {} is before start {}",
            chrono::DateTime::<chrono::Utc>::from(end).to_rfc3339(),
            chrono::DateTime::<chrono::Utc>::from(start).to_rfc3339(),
        ));
    }
    Ok((start, end))
}

/// The spans a `timeranges` parameter names, as Java's
/// `DataRetrievalServlet.parseTimeRanges` reads them: start and end
/// pairs, each ending at or after it starts and starting at or after the
/// one before ends; the reason when they do not.
pub fn time_spans(s: &str) -> Result<Vec<(SystemTime, SystemTime)>, String> {
    let iso = |t: SystemTime| chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339();
    let items: Vec<&str> = s.split(',').collect();
    if !items.len().is_multiple_of(2) {
        return Err(format!(
            "Need to specify an even number of times in timeranges for pv. We have {} times",
            items.len()
        ));
    }
    let mut spans: Vec<(SystemTime, SystemTime)> = Vec::with_capacity(items.len() / 2);
    for pair in items.chunks(2) {
        let [t0, t1] = [pair[0], pair[1]]
            .map(|t| parse_instant(t).ok_or_else(|| format!("Cannot parse time {}", echo(t))));
        let (t0, t1) = (t0?, t1?);
        if t1 < t0 {
            return Err(format!(
                "For request, end {} is before start {}",
                iso(t1),
                iso(t0)
            ));
        }
        if let Some(&(_, prev_end)) = spans.last()
            && t0 < prev_end
        {
            return Err(format!(
                "For request, start time {} is before previous end time {}",
                iso(t0),
                iso(prev_end)
            ));
        }
        spans.push((t0, t1));
    }
    Ok(spans)
}

/// `s` cut short for an error reply, so a huge parameter does not come
/// back whole.
fn echo(s: &str) -> String {
    const MAX: usize = 64;
    if s.len() <= MAX {
        return s.to_string();
    }
    let mut end = MAX;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}

struct Cursor<'a> {
    s: &'a [u8],
}

impl Cursor<'_> {
    fn eat(&mut self, b: u8) -> Option<()> {
        let rest = self.s.strip_prefix(&[b])?;
        self.s = rest;
        Some(())
    }

    fn eat_either(&mut self, upper: u8) -> Option<()> {
        self.eat(upper)
            .or_else(|| self.eat(upper.to_ascii_lowercase()))
    }

    fn digits(&self) -> usize {
        self.s.iter().take_while(|b| b.is_ascii_digit()).count()
    }

    fn take(&mut self, n: usize) -> u32 {
        let (digits, rest) = self.s.split_at(n);
        self.s = rest;
        digits.iter().fold(0, |v, d| v * 10 + u32::from(d - b'0'))
    }

    fn number(&mut self, width: usize) -> Option<u32> {
        (self.digits() >= width).then(|| self.take(width))
    }

    /// Four digits, or a sign and up to ten: `+` only past four, `-` not
    /// on zero (`ISO_LOCAL_DATE`'s `SignStyle.EXCEEDS_PAD`, strict).
    fn year(&mut self) -> Option<i32> {
        let sign = match self.s.first() {
            Some(b'+') => Some(1),
            Some(b'-') => Some(-1),
            _ => None,
        };
        if sign.is_some() {
            self.s = &self.s[1..];
        }
        let n = self.digits();
        let ok = match sign {
            None => n == 4,
            Some(1) => (5..=10).contains(&n),
            Some(_) => (4..=10).contains(&n),
        };
        if !ok {
            return None;
        }
        let (digits, rest) = self.s.split_at(n);
        self.s = rest;
        let value: i32 = std::str::from_utf8(digits).ok()?.parse().ok()?;
        match sign {
            Some(-1) if value == 0 => None,
            Some(-1) => Some(-value),
            _ => Some(value),
        }
    }

    /// Up to nine digits after the point, none allowed.
    fn fraction(&mut self) -> u32 {
        let n = self.digits().min(9);
        let value = self.take(n);
        value * 10u32.pow(9 - n as u32)
    }

    /// `Z`, or `±HH:MM[:SS]` within ±18:00, in seconds east of UTC.
    fn offset(&mut self) -> Option<i64> {
        if self.eat_either(b'Z').is_some() {
            return Some(0);
        }
        let sign = match self.s.first()? {
            b'+' => 1,
            b'-' => -1,
            _ => return None,
        };
        self.s = &self.s[1..];
        let hours = self.number(2)?;
        self.eat(b':')?;
        let minutes = self.number(2)?;
        let seconds = match self.eat(b':') {
            Some(()) => self.number(2)?,
            None => 0,
        };
        if hours > 23 || minutes > 59 || seconds > 59 {
            return None;
        }
        let total = i64::from(hours * 3600 + minutes * 60 + seconds);
        (total <= 18 * 3600).then_some(sign * total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(s: &str) -> SystemTime {
        chrono::DateTime::parse_from_rfc3339(s).unwrap().into()
    }

    #[test]
    fn time_spans_are_read_as_java_reads_timeranges() {
        let spans = time_spans(
            "2024-03-15T10:00:00Z,2024-03-15T10:01:00Z,2024-03-15T11:00:00Z,2024-03-15T11:00:00Z",
        )
        .unwrap();
        assert_eq!(
            spans,
            [
                (utc("2024-03-15T10:00:00Z"), utc("2024-03-15T10:01:00Z")),
                (utc("2024-03-15T11:00:00Z"), utc("2024-03-15T11:00:00Z")),
            ]
        );
        for (text, said) in [
            ("2024-03-15T10:00:00Z", "even number"),
            ("2024-03-15T10:00:00Z,soon", "Cannot parse time soon"),
            (
                "2024-03-15T10:01:00Z,2024-03-15T10:00:00Z",
                "is before start",
            ),
            (
                "2024-03-15T10:00:00Z,2024-03-15T10:05:00Z,2024-03-15T10:04:00Z,2024-03-15T10:06:00Z",
                "before previous end time",
            ),
        ] {
            let err = time_spans(text).unwrap_err();
            assert!(err.contains(said), "{text}: {err}");
        }
    }

    #[test]
    fn reads_what_java_instant_parse_reads() {
        for (text, at) in [
            ("2011-02-02T08:00:00.000Z", "2011-02-02T08:00:00Z"),
            ("2011-02-02T08:00:00Z", "2011-02-02T08:00:00Z"),
            ("2011-02-02t08:00:00z", "2011-02-02T08:00:00Z"),
            ("2011-02-02T08:00:00.Z", "2011-02-02T08:00:00Z"),
            ("2011-02-02T08:00:00.5Z", "2011-02-02T08:00:00.5Z"),
            (
                "2011-02-02T08:00:00.123456789Z",
                "2011-02-02T08:00:00.123456789Z",
            ),
            ("2012-11-03T00:00:00-07:00", "2012-11-03T07:00:00Z"),
            ("2012-11-03T00:00:00+05:30:15", "2012-11-02T18:29:45Z"),
            ("2011-02-02T24:00:00Z", "2011-02-03T00:00:00Z"),
            ("2016-12-31T23:59:60Z", "2016-12-31T23:59:59Z"),
        ] {
            assert_eq!(parse_instant(text), Some(utc(at)), "{text}");
        }
    }

    #[test]
    fn refuses_what_java_instant_parse_refuses() {
        for text in [
            "",
            "yesterday",
            "2011-02-02T08:00:00",
            "2011-02-02 08:00:00Z",
            "2011-02-02T08:00Z",
            "2011-02-02T08:00:00.1234567890Z",
            "2011-02-02T08:00:00,5Z",
            "2011-02-30T00:00:00Z",
            "2011-02-02T24:00:01Z",
            "2011-02-02T08:00:00+19:00",
            "2011-02-02T08:00:00+05",
            "+2011-02-02T08:00:00Z",
            "2011-02-02T08:00:00Z ",
        ] {
            assert_eq!(parse_instant(text), None, "{text}");
        }
    }

    #[test]
    fn a_request_window_ends_after_it_starts() {
        let from = "2024-01-02T00:00:00Z";
        let to = "2024-01-01T00:00:00Z";
        assert!(request_window(Some(from), Some(to)).is_err());
        assert_eq!(
            request_window(Some(to), Some(from)),
            Ok((utc(to), utc(from)))
        );
        assert_eq!(
            request_window(None, Some(to)),
            Ok((utc("2023-12-31T00:00:00Z"), utc(to)))
        );
        let soon = SystemTime::now() + Duration::from_secs(60);
        let soon = chrono::DateTime::<chrono::Utc>::from(soon).to_rfc3339();
        assert!(request_window(Some(&soon), None).is_ok());
        assert!(request_window(Some("noon"), None).is_err());
        assert!(request_window(None, Some("noon")).is_err());
    }
}

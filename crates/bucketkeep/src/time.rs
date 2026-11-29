//! UTC time without dependencies: civil dates, the formats S3 speaks, and an injectable clock.
//!
//! The core never reads the system clock directly; it asks a [`Clock`]. That keeps tests
//! deterministic and lets the WASM build (which has no clock of its own) take time from its host.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::{Error, Result};

/// A source of the current time in Unix milliseconds.
pub trait Clock: Send + Sync {
    /// Milliseconds since 1970-01-01T00:00:00Z.
    fn now_ms(&self) -> u64;
}

/// The operating system clock.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

#[cfg(not(target_arch = "wasm32"))]
impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
}

/// A clock that only moves when told to; for tests and for hosts that feed time in.
#[derive(Debug, Default)]
pub struct FixedClock(AtomicU64);

impl FixedClock {
    /// A clock stopped at `ms`.
    pub fn new(ms: u64) -> Self {
        Self(AtomicU64::new(ms))
    }

    /// Move forward by `ms`.
    pub fn advance(&self, ms: u64) {
        self.0.fetch_add(ms, Ordering::SeqCst);
    }

    /// Jump to `ms` (may go backwards, to test clock regressions).
    pub fn set(&self, ms: u64) {
        self.0.store(ms, Ordering::SeqCst);
    }
}

impl Clock for FixedClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

impl<C: Clock + ?Sized> Clock for std::sync::Arc<C> {
    fn now_ms(&self) -> u64 {
        (**self).now_ms()
    }
}

/// A broken-down UTC time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Civil {
    /// Year, 1970..=9999 for anything this crate produces.
    pub year: i64,
    /// 1..=12
    pub month: u32,
    /// 1..=31
    pub day: u32,
    /// 0..=23
    pub hour: u32,
    /// 0..=59
    pub minute: u32,
    /// 0..=59 (leap seconds are not represented)
    pub second: u32,
    /// 0..=999
    pub millis: u32,
}

/// Milliseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Timestamp(u64);

const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap(y) => 29,
        2 => 28,
        _ => 0,
    }
}

/// Days from 1970-01-01 to y-m-d (proleptic Gregorian), after Howard Hinnant's algorithm.
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(m);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

impl Timestamp {
    /// From Unix milliseconds.
    pub const fn from_ms(ms: u64) -> Self {
        Self(ms)
    }

    /// Unix milliseconds.
    pub const fn as_ms(self) -> u64 {
        self.0
    }

    /// From a civil UTC time; fails for impossible dates and years before 1970.
    pub fn from_civil(c: Civil) -> Result<Self> {
        let valid = (1..=12).contains(&c.month)
            && c.day >= 1
            && c.day <= days_in_month(c.year, c.month)
            && c.hour < 24
            && c.minute < 60
            && c.second < 60
            && c.millis < 1000
            && (1970..=9999).contains(&c.year);
        if !valid {
            return Err(Error::invalid(
                "date",
                format!("{c:?} is not a valid UTC time"),
            ));
        }
        let days = u64::try_from(days_from_civil(c.year, c.month, c.day))
            .map_err(|_| Error::invalid("date", "before 1970"))?;
        let secs = days * 86_400
            + u64::from(c.hour) * 3600
            + u64::from(c.minute) * 60
            + u64::from(c.second);
        Ok(Self(secs * 1000 + u64::from(c.millis)))
    }

    /// Broken-down UTC.
    pub fn to_civil(self) -> Civil {
        let secs = self.0 / 1000;
        let days = (secs / 86_400) as i64;
        let rem = secs % 86_400;
        let (year, month, day) = civil_from_days(days);
        Civil {
            year,
            month,
            day,
            hour: (rem / 3600) as u32,
            minute: (rem % 3600 / 60) as u32,
            second: (rem % 60) as u32,
            millis: (self.0 % 1000) as u32,
        }
    }

    /// `YYYYMMDDTHHMMSSZ`, the SigV4 `x-amz-date` form.
    pub fn amz_date(self) -> String {
        let c = self.to_civil();
        format!(
            "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
            c.year, c.month, c.day, c.hour, c.minute, c.second
        )
    }

    /// `YYYYMMDD`, the SigV4 credential-scope date.
    pub fn date_stamp(self) -> String {
        let c = self.to_civil();
        format!("{:04}{:02}{:02}", c.year, c.month, c.day)
    }

    /// `YYYY-MM-DDTHH:MM:SS.mmmZ`.
    pub fn iso8601(self) -> String {
        let c = self.to_civil();
        format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
            c.year, c.month, c.day, c.hour, c.minute, c.second, c.millis
        )
    }

    /// RFC 7231 IMF-fixdate: `Fri, 24 May 2013 01:02:03 GMT`.
    pub fn http_date(self) -> String {
        let c = self.to_civil();
        let weekday = DAYS[((self.0 / 86_400_000) % 7) as usize];
        let month = MONTHS[(c.month - 1) as usize];
        format!(
            "{weekday}, {:02} {month} {:04} {:02}:{:02}:{:02} GMT",
            c.day, c.year, c.hour, c.minute, c.second
        )
    }
}

fn num(s: &str, what: &'static str) -> Result<u32> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::parse(what, format!("`{s}` is not a number")));
    }
    s.parse()
        .map_err(|_| Error::parse(what, format!("`{s}` is out of range")))
}

/// Parse `YYYY-MM-DDTHH:MM:SS[.fff]Z`.
pub fn parse_iso8601(s: &str) -> Result<Timestamp> {
    let bad = || Error::parse("iso8601 time", format!("`{s}`"));
    let body = s.strip_suffix('Z').ok_or_else(bad)?;
    let (date, time) = body.split_once('T').ok_or_else(bad)?;
    let mut d = date.split('-');
    let (y, mo, da) = (d.next(), d.next(), d.next());
    let (hms, frac) = time
        .split_once('.')
        .map_or((time, None), |(a, b)| (a, Some(b)));
    let mut t = hms.split(':');
    let (h, mi, se) = (t.next(), t.next(), t.next());
    if d.next().is_some() || t.next().is_some() {
        return Err(bad());
    }
    let millis = match frac {
        None => 0,
        Some(f) if !f.is_empty() && f.len() <= 9 => {
            let padded = format!("{f:0<3}");
            num(&padded[..3], "iso8601 time")?
        }
        Some(_) => return Err(bad()),
    };
    let field = |v: Option<&str>| v.ok_or_else(bad).and_then(|v| num(v, "iso8601 time"));
    Timestamp::from_civil(Civil {
        year: i64::from(field(y)?),
        month: field(mo)?,
        day: field(da)?,
        hour: field(h)?,
        minute: field(mi)?,
        second: field(se)?,
        millis,
    })
}

/// Parse an RFC 7231 IMF-fixdate (`Wed, 12 Oct 2009 17:50:00 GMT`).
pub fn parse_http_date(s: &str) -> Result<Timestamp> {
    let bad = || Error::parse("http date", format!("`{s}`"));
    let parts: Vec<&str> = s.split(' ').collect();
    let [_, day, month, year, time, "GMT"] = parts.as_slice() else {
        return Err(bad());
    };
    let month = MONTHS.iter().position(|m| m == month).ok_or_else(bad)? as u32 + 1;
    let mut t = time.split(':');
    let field = |v: Option<&str>| v.ok_or_else(bad).and_then(|v| num(v, "http date"));
    let (hour, minute, second) = (field(t.next())?, field(t.next())?, field(t.next())?);
    Timestamp::from_civil(Civil {
        year: i64::from(num(year, "http date")?),
        month,
        day: num(day, "http date")?,
        hour,
        minute,
        second,
        millis: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(y: i64, mo: u32, d: u32, h: u32, mi: u32, s: u32, ms: u32) -> Timestamp {
        Timestamp::from_civil(Civil {
            year: y,
            month: mo,
            day: d,
            hour: h,
            minute: mi,
            second: s,
            millis: ms,
        })
        .unwrap()
    }

    #[test]
    fn maps_epoch_to_zero_when_date_is_1970_01_01() {
        // Arrange / Act
        let t = ts(1970, 1, 1, 0, 0, 0, 0);
        // Assert
        assert_eq!(t.as_ms(), 0);
    }

    #[test]
    fn round_trips_civil_when_dates_are_edge_cases() {
        // Arrange
        let cases = [
            (2000, 2, 29, 951_782_400_000u64),
            (2038, 1, 19, 2_147_472_000_000),
            (2013, 5, 24, 1_369_353_600_000),
            (9999, 12, 31, 253_402_214_400_000),
        ];
        // Act / Assert
        for (y, m, d, ms) in cases {
            let t = ts(y, m, d, 0, 0, 0, 0);
            assert_eq!(t.as_ms(), ms, "{y}-{m}-{d}");
            let c = t.to_civil();
            assert_eq!((c.year, c.month, c.day), (y, m, d));
        }
    }

    #[test]
    fn rejects_civil_when_day_does_not_exist() {
        // Arrange
        let bad = Civil {
            year: 2001,
            month: 2,
            day: 29,
            hour: 0,
            minute: 0,
            second: 0,
            millis: 0,
        };
        // Act
        let result = Timestamp::from_civil(bad);
        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn formats_amz_date_when_signing() {
        // Arrange
        let t = ts(2013, 5, 24, 1, 2, 3, 456);
        // Act / Assert
        assert_eq!(t.amz_date(), "20130524T010203Z");
        assert_eq!(t.date_stamp(), "20130524");
        assert_eq!(t.iso8601(), "2013-05-24T01:02:03.456Z");
        assert_eq!(t.http_date(), "Fri, 24 May 2013 01:02:03 GMT");
    }

    #[test]
    fn parses_iso8601_when_s3_sends_last_modified() {
        // Arrange / Act
        let with_ms = parse_iso8601("2009-10-12T17:50:30.000Z").unwrap();
        let without = parse_iso8601("2009-10-12T17:50:30Z").unwrap();
        // Assert
        assert_eq!(with_ms, ts(2009, 10, 12, 17, 50, 30, 0));
        assert_eq!(without, with_ms);
        assert!(parse_iso8601("2009-13-12T17:50:30Z").is_err());
        assert!(parse_iso8601("2009-10-12 17:50:30").is_err());
    }

    #[test]
    fn parses_http_date_when_server_sends_date_header() {
        // Arrange / Act
        let t = parse_http_date("Wed, 12 Oct 2009 17:50:00 GMT").unwrap();
        // Assert
        assert_eq!(t, ts(2009, 10, 12, 17, 50, 0, 0));
        assert!(parse_http_date("Wed, 12 Foo 2009 17:50:00 GMT").is_err());
    }

    #[test]
    fn advances_when_fixed_clock_is_moved() {
        // Arrange
        let clock = FixedClock::new(1_000);
        // Act
        clock.advance(500);
        // Assert
        assert_eq!(clock.now_ms(), 1_500);
    }
}

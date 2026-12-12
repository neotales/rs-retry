#![doc = include_str!("../README.md")]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http::{HeaderValue, Method, StatusCode};

/// Seconds in one day, used to turn a calendar date into an instant.
const SECONDS_PER_DAY: i128 = 86_400;

/// Whether a response status is worth retrying.
///
/// `408 Request Timeout`, `429 Too Many Requests`, and every `5xx` status are
/// retryable. Nothing else is, including `400` and `404`: repeating the same
/// request cannot change those outcomes.
#[must_use]
pub const fn retry_status(status: StatusCode) -> bool {
    matches!(status.as_u16(), 408 | 429 | 500..=599)
}

/// Reads a `Retry-After` value as a wait no longer than `max`.
///
/// The value is either delta-seconds (`120`) or an HTTP-date
/// (`Sun, 06 Nov 1994 08:49:37 GMT`). A date that has already passed gives
/// [`Duration::ZERO`]. A missing header, a value that is not UTF-8, or a value
/// in neither form gives `None`.
///
/// `now` is supplied by the caller, so this crate reads no clock. `max` caps a
/// server that asks for a longer wait than the caller will accept.
/// HTTP-date tokens and spacing are case-sensitive and exact. Leap seconds
/// (`:60`) are interpreted as `:59 + 1s`. RFC 850 years use the caller's UTC
/// calendar with the RFC's relative 50-year future boundary.
/// Outer ASCII whitespace is trimmed. Weekday tokens must be valid, but their
/// agreement with the calendar date is deliberately not checked. At a Feb 29
/// `now`, the +50-year anniversary is Feb 28 at the same UTC time: that instant is
/// included, while March 1 resolves to the previous century.
///
/// The value is never logged or echoed: an unparseable header is reported as
/// `None` and its text goes no further.
#[must_use]
pub fn retry_after(
    value: Option<&HeaderValue>,
    now: SystemTime,
    max: Duration,
) -> Option<Duration> {
    let text = value?.to_str().ok()?;
    let text = text.trim_ascii();
    if text.is_empty() {
        return None;
    }
    let wait = if text.bytes().all(|byte| byte.is_ascii_digit()) {
        Duration::from_secs(parse_delta_seconds(text))
    } else {
        let now = unix_nanos(now);
        let at = parse_http_date(text, now)?;
        let elapsed = (i128::from(at) * 1_000_000_000 - now).max(0);
        let nanos = u128::try_from(elapsed).ok()?.min(Duration::MAX.as_nanos());
        Duration::new(
            u64::try_from(nanos / 1_000_000_000).ok()?,
            u32::try_from(nanos % 1_000_000_000).ok()?,
        )
    };
    Some(wait.min(max))
}

/// Whether `method` may be retried when the request body can be reused.
///
/// `GET`, `HEAD`, `OPTIONS`, `TRACE`, `PUT`, and `DELETE` may be retried.
/// `POST`, `PATCH`, `CONNECT`, and any method this crate does not know are not:
/// the caller is better placed to know whether an unknown method is idempotent.
///
/// `body_rewindable` is the caller's answer to "can this body be sent again?".
/// When it is `false` no method is retryable, because a body that cannot be
/// replayed makes the second attempt send something different from the first.
/// The function never reads the body itself.
#[must_use]
pub fn may_retry_method(method: &Method, body_rewindable: bool) -> bool {
    if !body_rewindable {
        return false;
    }
    matches!(
        method,
        &Method::GET
            | &Method::HEAD
            | &Method::OPTIONS
            | &Method::TRACE
            | &Method::PUT
            | &Method::DELETE
    )
}

/// Parses delta-seconds, saturating a count too large for `u64`.
///
/// The caller has already checked that every byte is a digit.
fn parse_delta_seconds(value: &str) -> u64 {
    value.bytes().fold(0_u64, |total, byte| {
        total
            .saturating_mul(10)
            .saturating_add(u64::from(byte - b'0'))
    })
}

/// Converts an instant to signed nanoseconds since the Unix epoch.
///
/// A time before 1970 is negative rather than an error, so a clock set to
/// anything sane still produces a comparable number.
fn unix_nanos(time: SystemTime) -> i128 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(elapsed) => i128::try_from(elapsed.as_nanos()).expect("Duration fits i128"),
        Err(before) => -i128::try_from(before.duration().as_nanos()).expect("Duration fits i128"),
    }
}

/// Parses any of the three HTTP-date forms into seconds since the epoch.
///
/// The preferred form is IMF-fixdate. The two obsolete forms, RFC 850 and
/// asctime, are still emitted by deployed servers, so they are accepted.
fn parse_http_date(value: &str, now: i128) -> Option<i64> {
    parse_imf_fixdate(value)
        .or_else(|| parse_rfc850(value, now))
        .or_else(|| parse_asctime(value))
}

/// Parses `Sun, 06 Nov 1994 08:49:37 GMT`.
fn parse_imf_fixdate(value: &str) -> Option<i64> {
    let (weekday, rest) = value.split_once(", ")?;
    if !is_short_weekday(weekday) {
        return None;
    }
    let mut parts = rest.split(' ');
    let day = parse_digits(parts.next()?, 2)?;
    let month = month_number(parts.next()?)?;
    let year = parse_digits(parts.next()?, 4)?;
    let clock = parse_clock(parts.next()?)?;
    if parts.next()? != "GMT" || parts.next().is_some() {
        return None;
    }
    civil_seconds(year, month, day, clock)
}

/// Parses `Sunday, 06-Nov-94 08:49:37 GMT`.
fn parse_rfc850(value: &str, now: i128) -> Option<i64> {
    let (weekday, rest) = value.split_once(", ")?;
    if ![
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
        "Sunday",
    ]
    .contains(&weekday)
    {
        return None;
    }
    let mut parts = rest.split(' ');
    let date = parts.next()?;
    let clock = parse_clock(parts.next()?)?;
    if parts.next()? != "GMT" || parts.next().is_some() {
        return None;
    }
    let mut date_parts = date.split('-');
    let day = parse_digits(date_parts.next()?, 2)?;
    let month = month_number(date_parts.next()?)?;
    let short_year = parse_digits(date_parts.next()?, 2)?;
    if date_parts.next().is_some() {
        return None;
    }
    let now_seconds = now.div_euclid(1_000_000_000);
    let (now_year, now_month, now_day) = civil_from_days(now_seconds.div_euclid(SECONDS_PER_DAY));
    // Pick the century centered on now, then compare the exact timestamp at
    // the +50-calendar-year boundary (rather than a fixed number of days).
    let mut year = (now_year + 50).div_euclid(100) * 100 + i128::from(short_year);
    if year > now_year + 50 {
        year -= 100;
    }
    // The anniversary of Feb 29 is Feb 28 in a non-leap target year.
    let boundary_day = if now_month == 2 && now_day == 29 {
        28
    } else {
        now_day
    };
    let boundary = (wide_days_from_civil(now_year + 50, now_month, boundary_day) * SECONDS_PER_DAY
        + now_seconds.rem_euclid(SECONDS_PER_DAY))
        * 1_000_000_000
        + now.rem_euclid(1_000_000_000);
    // Calculate the candidate before calendar validation: Feb 29 can be valid
    // in the resolved century even when invalid in the provisional century.
    let candidate = (wide_days_from_civil(year, i128::from(month), i128::from(day))
        * SECONDS_PER_DAY
        + i128::from(clock.0 * 3_600 + clock.1 * 60 + clock.2))
        * 1_000_000_000;
    if candidate > boundary {
        year -= 100;
    }
    civil_seconds(i64::try_from(year).ok()?, month, day, clock)
}

/// Parses `Sun Nov  6 08:49:37 1994`.
fn parse_asctime(value: &str) -> Option<i64> {
    if value.len() != 24 || !value.is_ascii() {
        return None;
    }
    if !is_short_weekday(&value[..3]) || [3, 7, 10, 19].iter().any(|&i| value.as_bytes()[i] != b' ')
    {
        return None;
    }
    let month = month_number(&value[4..7])?;
    let day = if value.as_bytes()[8] == b' ' {
        parse_digits(&value[9..10], 1)?
    } else {
        parse_digits(&value[8..10], 2)?
    };
    let clock = parse_clock(&value[11..19])?;
    let year = parse_digits(&value[20..24], 4)?;
    civil_seconds(year, month, day, clock)
}

/// Inverse Gregorian conversion for the caller's UTC calendar year.
fn civil_from_days(days: i128) -> (i128, i128, i128) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    (year + i128::from(month <= 2), month, day)
}

/// Turns a valid calendar date and clock time into seconds since the epoch.
///
/// Every field is range-checked, so an impossible date such as `31 Feb` is
/// rejected instead of silently rolled over into March.
fn civil_seconds(year: i64, month: i64, day: i64, clock: (i64, i64, i64)) -> Option<i64> {
    let (hour, minute, second) = clock;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    if day > days_in_month(year, month) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    if !(0..=9999).contains(&year) {
        return None;
    }
    // Validated four-digit years and two-digit clock fields fit in i64,
    // including the day before year zero and a leap second.
    Some(days_from_civil(year, month, day) * 86_400 + hour * 3_600 + minute * 60 + second)
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    debug_assert!((0..=9999).contains(&year));
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month_of_year = (month + 9) % 12;
    let day_of_year = (153 * month_of_year + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// Days from the Unix epoch to a civil date.
///
/// This is Howard Hinnant's `days_from_civil`: it counts whole days for a
/// proleptic Gregorian calendar, so it needs no table of leap years.
/// Inputs come only from width-checked fields or a `SystemTime`-derived year.
/// Even a u64-second `SystemTime` spans less than 10^12 years, leaving ample
/// i128 headroom for both calendar arithmetic and the nanosecond conversion.
fn wide_days_from_civil(year: i128, month: i128, day: i128) -> i128 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month_of_year = (month + 9) % 12;
    let day_of_year = (153 * month_of_year + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The number of days in a month, honouring the Gregorian leap year rule.
fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

/// Whether `year` is a leap year in the proleptic Gregorian calendar.
fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/// Parses `HH:MM:SS` into its three fields without range-checking them.
fn parse_clock(value: &str) -> Option<(i64, i64, i64)> {
    let mut parts = value.split(':');
    let hour = parse_digits(parts.next()?, 2)?;
    let minute = parse_digits(parts.next()?, 2)?;
    let second = parse_digits(parts.next()?, 2)?;
    if parts.next().is_some() {
        return None;
    }
    Some((hour, minute, second))
}

/// Parses a non-empty run of ASCII digits as a number.
fn parse_digits(value: &str, width: usize) -> Option<i64> {
    if value.len() != width || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok()
}

/// The month number for a three-letter English month name.
fn month_number(name: &str) -> Option<i64> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let index = MONTHS.iter().position(|month| *month == name)?;
    i64::try_from(index).ok().map(|index| index + 1)
}

/// The day-of-week names HTTP servers send in a date.
fn is_short_weekday(name: &str) -> bool {
    const WEEKDAYS: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
    WEEKDAYS.contains(&name)
}

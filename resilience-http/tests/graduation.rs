//! Strict HTTP-date regression coverage.
use http::HeaderValue;
use neotales_resilience_http::retry_after;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[test]
fn malformed_width_is_rejected() {
    let header = HeaderValue::from_static("Sun, 6 Nov 1994 08:49:37 GMT");
    assert_eq!(retry_after(Some(&header), UNIX_EPOCH, Duration::MAX), None);
}

fn at(year: i32, month: usize, day: u32, seconds: u64) -> SystemTime {
    // Deliberately simple independent calendar oracle for these test years.
    let leap = |y| y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let mut days: i64 = 0;
    if year >= 1970 {
        for y in 1970..year {
            days += if leap(y) { 366 } else { 365 };
        }
    } else {
        for y in year..1970 {
            days -= if leap(y) { 366 } else { 365 };
        }
    }
    let months = [
        31,
        if leap(year) { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    days += months[..month - 1].iter().sum::<i64>() + i64::from(day) - 1;
    let seconds = days * 86_400 + i64::try_from(seconds).unwrap();
    if seconds >= 0 {
        UNIX_EPOCH + Duration::from_secs(seconds.unsigned_abs())
    } else {
        UNIX_EPOCH - Duration::from_secs(seconds.unsigned_abs())
    }
}

fn parse(text: &str, now: SystemTime, max: Duration) -> Option<Duration> {
    let header = HeaderValue::from_str(text).unwrap();
    retry_after(Some(&header), now, max)
}

#[test]
fn rfc850_leap_day_anniversary_clamps_to_february_28() {
    let now = at(2024, 2, 29, 12 * 3600);
    assert_eq!(
        parse("Wednesday, 28-Feb-74 12:00:00 GMT", now, Duration::MAX),
        Some(at(2074, 2, 28, 12 * 3600).duration_since(now).unwrap())
    );
    for text in [
        "Wednesday, 28-Feb-74 12:00:01 GMT",
        "Wednesday, 01-Mar-74 00:00:00 GMT",
    ] {
        assert_eq!(parse(text, now, Duration::MAX), Some(Duration::ZERO));
    }
    // Deliberately mismatched weekday, with tolerated outer ASCII whitespace.
    assert_eq!(
        parse("  Wed, 29 Feb 2024 12:00:01 GMT\t", now, Duration::MAX),
        Some(Duration::from_secs(1))
    );
}

#[test]
fn grammar_is_exact_and_overflow_years_are_inert() {
    for text in [
        "Sun, 000006 Nov 1994 08:49:37 GMT",
        "Sun, 06 Nov 1994 08:049:0037 GMT",
        "Sun,\t06 Nov 1994 08:49:37 GMT",
        "Sun, 06  Nov 1994 08:49:37 GMT",
        "Sun, 06 Nov 994 08:49:37 GMT",
        "Sun, 06 Nov 1994 8:49:37 GMT",
        "sun, 06 Nov 1994 08:49:37 GMT",
        "Sun, 06 nov 1994 08:49:37 GMT",
        "Sun, 06 Nov 1994 08:49:37 gmt",
        "Funday, 06-Nov-94 08:49:37 GMT",
        "Sun, 06-Nov-94 08:49:37 GMT",
        "Sunday, 6-Nov-94 08:49:37 GMT",
        "Sunday, 06-Nov-1994 08:49:37 GMT",
        "Sunday, 06-Nov-94  08:49:37 GMT",
        "Sunday, 06-Nov-94\t08:49:37 GMT",
        "Sun Nov 6 08:49:37 1994",
        "Sun Nov   6 08:49:37 1994",
        "Sun\tNov  6 08:49:37 1994",
        "Sun Nov 06 08:49:37 994",
        "Sun, 31 Apr 2000 00:00:00 GMT",
        "Sun, 29 Feb 1900 00:00:00 GMT",
        "Sun, 06 Nov 1994 24:00:00 GMT",
        "Sun, 06 Nov 1994 00:60:00 GMT",
        "Sun, 06 Nov 1994 00:00:61 GMT",
    ] {
        assert_eq!(
            parse(text, UNIX_EPOCH, Duration::MAX),
            None,
            "invalid grammar"
        );
    }
    for digits in 12..=19 {
        let year = "9".repeat(digits);
        for text in [
            format!("Sun, 06 Nov {year} 08:49:37 GMT"),
            format!("Sunday, 06-Nov-{year} 08:49:37 GMT"),
            format!("Sun Nov  6 08:49:37 {year}"),
        ] {
            assert_eq!(parse(&text, UNIX_EPOCH, Duration::MAX), None);
        }
    }
}

#[test]
fn leap_days_leap_seconds_and_fractional_clocks() {
    assert_eq!(
        parse(
            "Wed, 31 Dec 1969 23:59:59 GMT",
            UNIX_EPOCH - Duration::from_millis(1_250),
            Duration::MAX
        ),
        Some(Duration::from_millis(250))
    );
    for text in ["Sunday, 29-Feb-00 00:00:00 GMT", "Tue Feb 29 00:00:00 2000"] {
        assert_eq!(
            parse(text, at(2000, 2, 28, 0), Duration::MAX),
            Some(Duration::from_hours(24))
        );
    }
    assert_eq!(
        parse(
            "Tue, 29 Feb 2000 00:00:00 GMT",
            at(2000, 2, 28, 0),
            Duration::MAX
        ),
        Some(Duration::from_hours(24))
    );
    for text in [
        "Thu, 01 Jan 1970 00:00:00 GMT",
        "Thu Jan  1 00:00:00 1970",
        "Thursday, 01-Jan-70 00:00:00 GMT",
    ] {
        assert_eq!(
            parse(text, UNIX_EPOCH - Duration::from_millis(250), Duration::MAX),
            Some(Duration::from_millis(250))
        );
        assert_eq!(
            parse(text, UNIX_EPOCH + Duration::from_millis(250), Duration::MAX),
            Some(Duration::ZERO)
        );
    }
    let now = at(1994, 11, 6, 8 * 3_600 + 49 * 60 + 37) + Duration::from_millis(250);
    assert_eq!(
        parse("Sun, 06 Nov 1994 08:49:38 GMT", now, Duration::MAX),
        Some(Duration::from_millis(750))
    );
    assert_eq!(
        parse("Sun, 06 Nov 1994 08:49:60 GMT", now, Duration::MAX),
        Some(Duration::from_millis(22_750))
    );
    assert_eq!(
        parse("Sun, 06 Nov 1994 08:49:60 GMT", now, Duration::ZERO),
        Some(Duration::ZERO)
    );
    assert_eq!(
        parse("Sun, 06 Nov 1994 08:49:60 GMT", now, Duration::from_secs(2)),
        Some(Duration::from_secs(2))
    );
}

#[test]
fn rfc850_relative_pivot_and_exact_fifty_year_boundary() {
    for (now_year, short, resolved) in [
        (2026, "70", 2070),
        (2026, "77", 1977),
        (2099, "05", 2105),
        (2001, "99", 1999),
    ] {
        let now = at(now_year, 1, 1, 0);
        let target = at(resolved, 1, 1, 0);
        assert_eq!(
            parse(
                &format!("Sunday, 01-Jan-{short} 00:00:00 GMT"),
                now,
                Duration::MAX
            ),
            Some(target.duration_since(now).unwrap_or(Duration::ZERO))
        );
    }
    let now = at(2026, 6, 15, 12 * 3_600);
    let boundary = at(2076, 6, 15, 12 * 3_600);
    assert_eq!(
        parse("Monday, 15-Jun-76 12:00:00 GMT", now, Duration::MAX),
        Some(boundary.duration_since(now).unwrap())
    );
    assert_eq!(
        parse("Monday, 15-Jun-76 12:00:01 GMT", now, Duration::MAX),
        Some(Duration::ZERO)
    );
    // Windows SystemTime has 100 ns FILETIME resolution.
    assert_eq!(
        parse(
            "Monday, 15-Jun-76 12:00:00 GMT",
            now - Duration::from_micros(1),
            Duration::MAX
        ),
        Some(Duration::ZERO)
    );
    assert_eq!(
        parse(
            "Monday, 15-Jun-76 12:00:00 GMT",
            now + Duration::from_micros(1),
            Duration::MAX
        ),
        Some(
            boundary
                .duration_since(now)
                .unwrap()
                .checked_sub(Duration::from_micros(1))
                .unwrap()
        )
    );
}

#[test]
fn simulated_http_responses_integrate_with_retry_decisions() {
    use http::{Method, StatusCode};
    use neotales_resilience_http::{may_retry_method, retry_status};

    // Response values (including a consumed-body marker) survive exhaustion.
    #[derive(Debug, PartialEq, Eq)]
    struct Response {
        status: StatusCode,
        retry_after: Option<HeaderValue>,
        body: Vec<u8>,
    }
    for (rewindable, status, header, expected_attempts, expected_wait) in [
        (true, StatusCode::TOO_MANY_REQUESTS, Some("120"), 2, 10),
        (true, StatusCode::SERVICE_UNAVAILABLE, None, 3, 1),
        (false, StatusCode::TOO_MANY_REQUESTS, Some("120"), 1, 0),
        (
            true,
            StatusCode::TOO_MANY_REQUESTS,
            Some("Sun, 06 Nov 1994 08:49:37 GMT"),
            2,
            1,
        ),
    ] {
        let mut calls = 0;
        let mut waits = Vec::new();
        let outcome = loop {
            calls += 1;
            if calls > 1 && status == StatusCode::TOO_MANY_REQUESTS {
                break Ok("success");
            }
            let response = Response {
                status,
                retry_after: header.map(HeaderValue::from_static),
                body: vec![1, 2, 3],
            };
            if calls == 3 || !may_retry_method(&Method::GET, rewindable) || !retry_status(status) {
                break Err(response);
            }
            let wait = retry_after(
                response.retry_after.as_ref(),
                at(2026, 1, 1, 0),
                Duration::from_secs(10),
            )
            .unwrap_or(Duration::from_secs(1))
            .max(Duration::from_secs(1));
            waits.push(wait);
        };
        assert_eq!(calls, expected_attempts);
        assert_eq!(
            waits,
            vec![
                Duration::from_secs(expected_wait);
                usize::try_from(expected_attempts - 1).unwrap()
            ]
        );
        if rewindable && status == StatusCode::TOO_MANY_REQUESTS {
            assert_eq!(outcome, Ok("success"));
        } else {
            assert_eq!(
                outcome,
                Err(Response {
                    status,
                    retry_after: header.map(HeaderValue::from_static),
                    body: vec![1, 2, 3]
                })
            );
        }
    }
}

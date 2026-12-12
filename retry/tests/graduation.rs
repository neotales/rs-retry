//! Graduation regressions through the public API.
use neotales_retry::{Delay, RetryDecision, RetryOptions, RetryPolicy, RetryPolicyError};
use std::time::Duration;
use std::{
    cell::{Cell, RefCell},
    future::{Future, ready},
    pin::pin,
    task::{Context, Poll, Waker},
};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}
fn policy(delay: Delay) -> RetryPolicy {
    RetryPolicy::new(4, delay).unwrap()
}
fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut cx) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("only ready futures are used"),
    }
}

#[test]
fn a_wait_that_cannot_fit_is_not_started() {
    let policy = RetryPolicy::new(2, Delay::Fixed(Duration::from_secs(60)))
        .unwrap()
        .with_budget(Duration::from_secs(1));
    let result = policy.run_with_sleeper(
        || Err::<(), _>(7),
        |_| true,
        || 0,
        |_| panic!("wait exceeds remaining budget"),
    );
    assert_eq!(result, Err(7));
    let exact = RetryPolicy::new(2, Delay::Fixed(Duration::from_secs(1)))
        .unwrap()
        .with_budget(Duration::from_secs(1));
    assert_eq!(
        exact.run_with_sleeper(
            || Err::<(), _>(7),
            |_| true,
            || 0,
            |_| panic!("equal wait cannot fit")
        ),
        Err(7)
    );
    assert_eq!(
        block_on(exact.run_async(
            || ready(Err::<(), _>(7)),
            |_| true,
            || 0,
            |_| async { panic!("equal async wait cannot fit") }
        )),
        Err(7)
    );
}

#[test]
fn capped_schedules_validate_and_allow_zero() {
    for build in [
        (|base, max| Delay::Exponential { base, max }) as fn(Duration, Duration) -> Delay,
        |base, max| Delay::JitteredExponential { base, max },
        |base, max| Delay::FullJitter { base, max },
    ] {
        assert_eq!(
            RetryPolicy::new(3, build(ms(2), ms(1))),
            Err(RetryPolicyError::MaxBelowBase {
                base: ms(2),
                max: ms(1)
            })
        );
        for max in [Duration::ZERO, ms(1)] {
            let mut sequence = policy(build(Duration::ZERO, max)).delays();
            assert_eq!(sequence.next_delay(|| u64::MAX), Duration::ZERO);
        }
    }
    assert_eq!(
        RetryPolicyError::ZeroAttempts.to_string(),
        "retry policy needs at least one attempt"
    );
}

#[test]
fn large_jitter_preserves_floor_and_endpoints() {
    // Larger than u64::MAX nanoseconds (approximately 585 years).
    let base = Duration::from_mins(500_000_000);
    let max = base * 4;
    let p = policy(Delay::JitteredExponential { base, max });
    let mut low = p.delays();
    assert_eq!(low.next_delay(|| 0), base);
    let mut high = p.delays();
    assert_eq!(high.next_delay(|| u64::MAX), base * 3);
    assert_eq!(high.next_delay(|| u64::MAX), max);
    let clone = high.clone();
    assert_eq!(high, clone);
    for draw in [0, 1, u64::MAX / 2, u64::MAX - 1, u64::MAX] {
        let delay = high.next_delay(|| draw);
        assert!((base..=max).contains(&delay));
    }
    let mut sequence = policy(Delay::JitteredExponential {
        base: Duration::MAX,
        max: Duration::MAX,
    })
    .delays();
    assert_eq!(sequence.next_delay(|| u64::MAX), Duration::MAX);
}

#[test]
fn full_jitter_ceiling_is_independent_of_previous_draw() {
    let p = policy(Delay::FullJitter {
        base: ms(10),
        max: ms(35),
    });
    let mut sequence = p.delays();
    assert_eq!(sequence.next_delay(|| 0), Duration::ZERO);
    assert_eq!(sequence.next_delay(|| u64::MAX), ms(20));
    assert_eq!(sequence.next_delay(|| u64::MAX), ms(35));
    let mut large = policy(Delay::FullJitter {
        base: Duration::MAX,
        max: Duration::MAX,
    })
    .delays();
    assert_eq!(large.next_delay(|| u64::MAX), Duration::MAX);
    let middle = large.next_delay(|| u64::MAX / 2);
    assert!(middle > Duration::from_secs(u64::MAX / 3));
    assert!(middle < Duration::MAX / 2);
    assert_eq!(sequence.next_delay(|| u64::MAX), ms(35));
    let mut exponential = policy(Delay::Exponential {
        base: ms(10),
        max: ms(35),
    })
    .delays();
    for expected in [10, 20, 35, 35] {
        assert_eq!(
            exponential.next_delay(|| panic!("no randomness")),
            ms(expected)
        );
    }
}

#[test]
fn tiny_jitter_ranges_use_both_halves_of_the_draw_space() {
    let p = policy(Delay::FullJitter {
        base: Duration::from_nanos(1),
        max: Duration::from_nanos(1),
    });
    let mut sequence = p.delays();
    for draw in [0, u64::MAX / 2] {
        assert_eq!(sequence.next_delay(|| draw), Duration::ZERO);
    }
    for draw in [u64::MAX / 2 + 1, u64::MAX] {
        assert_eq!(sequence.next_delay(|| draw), Duration::from_nanos(1));
    }
}

#[test]
fn named_options_decisions_and_reports_have_sync_async_parity() {
    let p = policy(Delay::Exponential {
        base: ms(10),
        max: ms(100),
    });
    let waits = RefCell::new(Vec::new());
    let seen = RefCell::new(Vec::new());
    let count = Cell::new(0);
    let operation = || {
        count.set(count.get() + 1);
        Err::<(), _>(count.get())
    };
    let decision = |error: &u32, attempt, delay| {
        assert_eq!(*error, attempt);
        seen.borrow_mut().push(delay);
        if attempt == 1 {
            RetryDecision::RetryAfter(ms(90))
        } else {
            RetryDecision::Retry
        }
    };
    let report = p.run_report(
        operation,
        decision,
        RetryOptions::default()
            .with_random(|| panic!("exponential needs no random source"))
            .with_sleeper(|wait| waits.borrow_mut().push(wait))
            .with_observer(|attempt, wait| {
                assert!(attempt > 0);
                assert!(wait > Duration::ZERO);
            }),
    );
    assert_eq!(report.attempts, 4);
    assert_eq!(report.outcome, Err(4));
    assert_eq!(*seen.borrow(), [ms(10), ms(20), ms(40)]);
    assert_eq!(*waits.borrow(), [ms(90), ms(20), ms(40)]);
    count.set(0);
    let async_waits = RefCell::new(Vec::new());
    let asynchronous = block_on(p.run_async_report(
        || {
            count.set(count.get() + 1);
            ready(Err::<(), _>(count.get()))
        },
        |_, attempt, _| {
            if attempt == 1 {
                RetryDecision::RetryAfter(ms(90))
            } else {
                RetryDecision::Retry
            }
        },
        RetryOptions::default().with_sleeper(|wait| {
            async_waits.borrow_mut().push(wait);
            ready(())
        }),
    ));
    assert_eq!(report, asynchronous);
    assert_eq!(*waits.borrow(), *async_waits.borrow());
}

#[test]
fn stop_cap_budget_and_short_entry_point() {
    let p = policy(Delay::Fixed(Duration::ZERO));
    let stopped = p.run_report(
        || Err::<(), _>("intact"),
        |_, _, _| RetryDecision::Stop,
        RetryOptions::default().with_sleeper(|_| panic!("stopped")),
    );
    assert_eq!(stopped.attempts, 1);
    assert_eq!(stopped.outcome, Err("intact"));
    let asynchronous = block_on(p.run_async_report(
        || ready(Err::<(), _>("intact")),
        |_, _, _| RetryDecision::Stop,
        RetryOptions::default().with_sleeper(|_| async { panic!("stopped") }),
    ));
    assert_eq!(stopped, asynchronous);
    for budget in [Duration::ZERO, Duration::from_secs(1)] {
        let p = p.with_budget(budget);
        let report = p.run_report(
            || Err::<(), _>(7),
            |_, _, _| RetryDecision::RetryAfter(Duration::from_secs(60)),
            RetryOptions::default().with_sleeper(|_| panic!("cannot fit")),
        );
        assert_eq!(report.attempts, 1);
        let asynchronous = block_on(p.run_async_report(
            || ready(Err::<(), _>(7)),
            |_, _, _| RetryDecision::RetryAfter(Duration::from_secs(60)),
            RetryOptions::default().with_sleeper(|_| {
                panic!("cannot fit");
                #[allow(unreachable_code)]
                ready(())
            }),
        ));
        assert_eq!(report, asynchronous);
    }
    assert_eq!(p.run_simple(|| Ok::<_, ()>(42), |()| true), Ok(42));
    assert_eq!(
        p.with_budget(Duration::ZERO)
            .run_simple(|| Ok::<_, ()>(42), |()| true),
        Ok(42)
    );
}

#[test]
fn reports_do_not_require_payload_traits() {
    struct Payload;
    let report = policy(Delay::Fixed(Duration::ZERO)).run_report(
        || Ok::<_, Payload>(Payload),
        |_, _, _| RetryDecision::Stop,
        RetryOptions::default(),
    );
    assert!(report.outcome.is_ok());
    assert_eq!(report.attempts, 1);
}

//! Deterministic public-contract regressions for the Wave 2 primitives.

use neotales_resilience::*;
use std::{
    future::Future,
    pin::{Pin, pin},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

fn run<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..512 {
        if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
            return result;
        }
    }
    panic!("bounded store driver exhausted");
}
fn poll<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
}
fn allowed(decision: RateLimitDecision) -> Quota {
    match decision {
        RateLimitDecision::Allowed(quota) => quota,
        other => panic!("expected admission, got {other:?}"),
    }
}
fn denied(decision: RateLimitDecision) -> TooManyAttempts {
    match decision {
        RateLimitDecision::Denied(denied) => denied,
        other => panic!("expected denial, got {other:?}"),
    }
}

#[test]
fn bulkhead_fifo_reservations_cannot_be_barged_and_drop_transfers() {
    fn send<T: Send>(_: &T) {}
    let bulkhead = Bulkhead::new(1, 3);
    let held = bulkhead.try_acquire().unwrap();
    send(&held);
    let mut first = bulkhead.acquire_async();
    let mut second = bulkhead.acquire_async();
    let mut third = bulkhead.acquire_async();
    send(&first);
    assert!(poll(&mut first).is_pending());
    assert!(poll(&mut second).is_pending());
    assert!(poll(&mut third).is_pending());
    assert!(matches!(
        poll(&mut bulkhead.acquire_async()),
        Poll::Ready(Err(BulkheadAcquireError::Full))
    ));
    drop(held);
    assert!(bulkhead.try_acquire().is_none());
    assert!(poll(&mut second).is_pending());
    drop(first); // already granted: transfer reservation rather than lose it.
    assert!(bulkhead.try_acquire().is_none());
    let Poll::Ready(Ok(second)) = poll(&mut second) else {
        panic!("reservation stranded");
    };
    assert!(poll(&mut third).is_pending());
    drop(second);
    let Poll::Ready(Ok(third)) = poll(&mut third) else {
        panic!("next ticket stranded");
    };
    drop(third);
    assert!(bulkhead.try_acquire().is_some());
    // All queue accounting was removed; a new full queue can be populated.
    let held = bulkhead.try_acquire().unwrap();
    let mut futures: Vec<_> = (0..3).map(|_| bulkhead.acquire_async()).collect();
    for future in &mut futures {
        assert!(poll(future).is_pending());
    }
    drop(futures);
    drop(held);
    assert!(bulkhead.try_acquire().is_some());
}

#[test]
fn bulkhead_cancellation_after_grant_transfers_and_unrelated_fast_path_never_registers() {
    let bulkhead = Bulkhead::new(1, 2);
    let held = bulkhead.try_acquire().unwrap();
    let cancel = Cancellation::new();
    let mut first = bulkhead.acquire_async_with(&cancel);
    let mut second = bulkhead.acquire_async();
    assert!(poll(&mut first).is_pending());
    assert!(poll(&mut second).is_pending());
    drop(held);
    cancel.cancel();
    // Transfer occurs in the cancellation callback, even if the cancelled
    // future is retained without being polled or dropped by its executor.
    let Poll::Ready(Ok(permit)) = poll(&mut second) else {
        panic!("cancel stranded slot");
    };
    assert!(matches!(
        poll(&mut first),
        Poll::Ready(Err(BulkheadAcquireError::Cancelled))
    ));
    drop(permit);
    let cancelled = Cancellation::new();
    cancelled.cancel();
    assert!(matches!(
        poll(&mut bulkhead.acquire_async_with(&cancelled)),
        Poll::Ready(Err(BulkheadAcquireError::Cancelled))
    ));
    assert!(matches!(
        poll(&mut Bulkhead::new(1, 0).acquire_async()),
        Poll::Ready(Ok(_))
    ));
}

#[test]
fn breaker_stale_closed_settlement_never_mutates_new_epoch() {
    for success in [true, false] {
        let clock = Arc::new(ManualClock::new());
        let breaker =
            CircuitBreaker::with_clock(1, Duration::from_secs(1), ManualClock::handle(&clock))
                .unwrap();
        let stale = breaker.try_admit().unwrap();
        assert_eq!(
            breaker.try_admit().unwrap().failure(),
            Some(Reason::BreakerOpen)
        );
        if success {
            assert_eq!(stale.success(), None);
        } else {
            assert_eq!(stale.failure(), None);
        }
        assert_eq!(breaker.state(), BreakerState::Open);
        clock.advance(Duration::from_secs(1));
        let probe = breaker.try_admit().unwrap();
        assert!(probe.is_probe());
        assert_eq!(probe.transition(), Some(Reason::BreakerHalfOpen));
        assert_eq!(probe.success(), Some(Reason::BreakerClosed));
    }
    // Also settle old Closed guards while an actual new-epoch probe is active.
    let clock = Arc::new(ManualClock::new());
    let breaker =
        CircuitBreaker::with_clock(1, Duration::ZERO, ManualClock::handle(&clock)).unwrap();
    let stale_success = breaker.try_admit().unwrap();
    let stale_failure = breaker.try_admit().unwrap();
    let _ = breaker.try_admit().unwrap().failure();
    let probe = breaker.try_admit().unwrap();
    assert_eq!(stale_failure.failure(), None);
    assert_eq!(stale_success.success(), None);
    assert_eq!(breaker.state(), BreakerState::HalfOpen);
    assert!(breaker.try_admit().is_err());
    assert_eq!(probe.failure(), Some(Reason::BreakerOpen));
}

#[test]
fn stale_pipeline_success_does_not_close_breaker_opened_by_nested_call() {
    let breaker = CircuitBreaker::new(1, Duration::from_secs(60)).unwrap();
    let pipeline = Pipeline::<(), ()>::new([Policy::breaker(breaker.clone())]);
    let _ = pipeline.execute(
        |_| {
            let _ = pipeline.execute(
                |_| Err(()),
                &Exec::new(),
                |_| Class::Handled,
                |_| {},
                || 0,
                |_| {},
            );
            Ok(())
        },
        &Exec::new(),
        |_| Class::Handled,
        |_| {},
        || 0,
        |_| {},
    );
    assert_eq!(breaker.state(), BreakerState::Open);
}

#[test]
fn breaker_probe_ignore_has_no_duplicate_transition_and_owned_permits_are_send() {
    fn send<T: Send>(_: &T) {}
    let breaker = CircuitBreaker::new(1, Duration::ZERO).unwrap();
    let closed = breaker.try_admit().unwrap();
    send(&closed);
    assert!(!closed.is_probe());
    assert_eq!(closed.failure(), Some(Reason::BreakerOpen));
    let probe = breaker.try_admit().unwrap();
    assert_eq!(probe.transition(), Some(Reason::BreakerHalfOpen));
    probe.ignore();
    let probe = breaker.try_admit().unwrap();
    assert_eq!(probe.transition(), None);
    drop(probe);
    let probe = breaker.try_admit().unwrap();
    assert_eq!(probe.transition(), None);
    assert_eq!(probe.failure(), Some(Reason::BreakerOpen));
    let probe = breaker.try_admit().unwrap();
    assert_eq!(probe.transition(), Some(Reason::BreakerHalfOpen));
    assert_eq!(probe.success(), Some(Reason::BreakerClosed));
}

#[test]
fn breaker_concurrent_failures_emit_exactly_one_open() {
    let breaker = CircuitBreaker::new(1, Duration::from_secs(60)).unwrap();
    let guards: Vec<_> = (0..8).map(|_| breaker.try_admit().unwrap()).collect();
    let (completed, results) = mpsc::channel();
    let threads: Vec<_> = guards
        .into_iter()
        .map(|guard| {
            let completed = completed.clone();
            std::thread::spawn(move || {
                completed.send(guard.failure()).unwrap();
            })
        })
        .collect();
    let transitions: Vec<_> = (0..threads.len())
        .filter_map(|_| {
            results
                .recv_timeout(Duration::from_secs(5))
                .expect("breaker worker stalled")
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(transitions, [Reason::BreakerOpen]);
    assert_eq!(breaker.state(), BreakerState::Open);
}

#[test]
fn pipeline_breaker_observers_report_failed_probe_both_transitions_without_duplicates() {
    for asynchronous in [false, true] {
        let breaker = CircuitBreaker::new(1, Duration::ZERO).unwrap();
        let pipeline = Pipeline::<(), ()>::new([Policy::breaker(breaker.clone())]);
        let _ = breaker.try_admit().unwrap().failure();
        let mut events = Vec::new();
        let classify = |_: Classified<'_, ()>| Class::Handled;
        let result = if asynchronous {
            run(pipeline.execute_async(
                |_| std::future::ready(Err(())),
                &Exec::new(),
                classify,
                |event| events.push(event.reason),
                || 0,
                |_| std::future::ready(()),
            ))
        } else {
            pipeline.execute(
                |_| Err(()),
                &Exec::new(),
                classify,
                |event| events.push(event.reason),
                || 0,
                |_| {},
            )
        };
        assert!(matches!(result, Outcome::Failure { .. }));
        let transitions: Vec<_> = events
            .into_iter()
            .filter(|reason| {
                matches!(
                    reason,
                    Reason::BreakerHalfOpen | Reason::BreakerOpen | Reason::BreakerClosed
                )
            })
            .collect();
        assert_eq!(transitions, [Reason::BreakerHalfOpen, Reason::BreakerOpen]);

        // Dropping an admitted async probe leaves HalfOpen, but its replacement
        // must not claim a second Open -> HalfOpen transition.
        let exec = Exec::new();
        let mut abandoned_events = Vec::new();
        let mut abandoned = Box::pin(pipeline.execute_async(
            |_| std::future::pending::<Result<(), ()>>(),
            &exec,
            classify,
            |event| abandoned_events.push(event.reason),
            || 0,
            |_| std::future::pending::<()>(),
        ));
        assert!(
            abandoned
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(abandoned);
        assert!(abandoned_events.contains(&Reason::BreakerHalfOpen));
        let mut events = Vec::new();
        let _ = pipeline.execute(
            |_| Err(()),
            &Exec::new(),
            |_| Class::Unhandled,
            |event| events.push(event.reason),
            || 0,
            |_| {},
        );
        assert!(!events.contains(&Reason::BreakerHalfOpen));
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
    }
}

#[test]
fn local_bucket_large_elapsed_and_fractional_remainder_do_not_replay_history() {
    let clock = Arc::new(ManualClock::new());
    let bucket = RateLimiter::token_bucket_with_clock(
        2,
        1,
        Duration::from_nanos(1),
        ManualClock::handle(&clock),
    )
    .unwrap();
    assert!(bucket.try_acquire());
    assert!(bucket.try_acquire());
    clock.advance(Duration::from_secs(5)); // > u32::MAX one-ns intervals.
    assert!(bucket.try_acquire());
    assert!(bucket.try_acquire());
    assert!(!bucket.try_acquire()); // Old code replayed the remaining ~705M intervals.
    let clock = Arc::new(ManualClock::new());
    let bucket = RateLimiter::token_bucket_with_clock(
        1,
        1,
        Duration::from_nanos(3),
        ManualClock::handle(&clock),
    )
    .unwrap();
    assert!(bucket.try_acquire());
    clock.advance(Duration::from_nanos(5));
    assert!(bucket.try_acquire());
    assert!(!bucket.try_acquire());
    clock.advance(Duration::from_nanos(1));
    assert!(bucket.try_acquire()); // retain the 2ns remainder from previous sample.
}

#[derive(Debug)]
struct ReversibleClock(Mutex<Instant>);
impl Clock for ReversibleClock {
    fn now(&self) -> Instant {
        *self.0.lock().unwrap()
    }
}
#[test]
fn local_bucket_backward_sample_does_not_refill_or_lose_alignment() {
    let origin = Instant::now();
    let clock = Arc::new(ReversibleClock(Mutex::new(origin)));
    let bucket =
        RateLimiter::token_bucket_with_clock(1, 1, Duration::from_secs(1), clock.clone()).unwrap();
    assert!(bucket.try_acquire());
    *clock.0.lock().unwrap() = origin.checked_sub(Duration::from_secs(1)).unwrap();
    assert!(!bucket.try_acquire());
    *clock.0.lock().unwrap() = origin + Duration::from_secs(1);
    assert!(bucket.try_acquire());
    assert!(!bucket.try_acquire());
}

#[test]
fn manual_clocks_saturate_monotonically() {
    let clock = ManualClock::new();
    let mut previous = clock.now();
    for _ in 0..3 {
        clock.advance(Duration::MAX);
        let current = clock.now();
        assert!(current >= previous);
        previous = current;
    }
    let wall = ManualWallClock::new();
    wall.advance(Duration::MAX);
    assert_eq!(wall.now_nanos(), u64::MAX);
    wall.advance(Duration::from_nanos(1));
    assert_eq!(wall.now_nanos(), u64::MAX);
}

#[test]
fn gcra_integer_validation_burst_and_conservative_refill() {
    assert_eq!(GcraLimit::per_second(0), Err(InvalidPolicy::ZeroGcraMax));
    assert_eq!(
        GcraLimit::per(1, Duration::ZERO),
        Err(InvalidPolicy::ZeroInterval)
    );
    assert_eq!(
        GcraLimit::per(2, Duration::from_nanos(1)),
        Err(InvalidPolicy::GcraResolution)
    );
    assert_eq!(
        GcraLimit::per(1, Duration::MAX),
        Err(InvalidPolicy::GcraOutOfRange)
    );
    assert_eq!(
        GcraLimit::per(2, Duration::from_nanos(u64::MAX)),
        Err(InvalidPolicy::GcraOutOfRange)
    );
    // Regression: ceil(1,000,000 / 600,000) is 2ns, so max+1 must not fit.
    for (max, span) in [
        (600_000, Duration::from_millis(1)),
        (3, Duration::from_nanos(10)),
        (7, Duration::from_secs(1)),
        (1_000, Duration::from_secs(1)),
    ] {
        let clock = Arc::new(ManualWallClock::new());
        let limiter =
            GcraRateLimiter::in_memory_with_clock(clock.clone(), InMemoryStoreLimits::default());
        let limit = GcraLimit::per(max, span).unwrap();
        for remaining in (0..max).rev() {
            assert_eq!(
                allowed(run(limiter.attempt("burst", limit)).unwrap()).remaining(),
                remaining
            );
        }
        let rejection = denied(run(limiter.attempt("burst", limit)).unwrap());
        let interval = Duration::from_nanos(
            u64::try_from((span.as_nanos() - 1) / u128::from(max) + 1).unwrap(),
        );
        assert_eq!(rejection.retry_after(), interval);
        assert!(!rejection.to_string().contains("after 0s"));
        clock.advance(interval);
        assert_eq!(
            allowed(run(limiter.attempt("burst", limit)).unwrap()).remaining(),
            0
        );
    }
}

#[test]
fn gcra_clock_overflow_cannot_bypass_limits_and_store_ttl_does_not_wrap() {
    let clock = Arc::new(ManualWallClock::new());
    clock.advance(Duration::MAX);
    let limiter = GcraRateLimiter::in_memory_with_clock(clock, InMemoryStoreLimits::default());
    assert_eq!(
        run(limiter.attempt("overflow", GcraLimit::per_second(1).unwrap())),
        Err(RateLimitError::ClockOutOfRange)
    );
    assert!(
        run(limiter
            .store()
            .compare_and_swap("ttl", None, "1".into(), Duration::ZERO))
        .unwrap()
    );
    assert_eq!(
        run(limiter.store().get("ttl")).unwrap().as_deref(),
        Some("1")
    );
    assert_eq!(limiter.store().prune_expired(), 0);
}

#[test]
fn memory_store_is_bounded_at_1023_1024_1025_and_churn_reclaims_capacity() {
    let clock = Arc::new(ManualWallClock::new());
    let limits = InMemoryStoreLimits::default().with_max_entries(1024);
    let store = InMemoryRateLimitStore::with_clock_and_limits(clock.clone(), limits);
    for index in 0..1024 {
        assert!(
            run(store.compare_and_swap(
                &index.to_string(),
                None,
                "1".into(),
                Duration::from_secs(1)
            ))
            .unwrap()
        );
    }
    assert!(run(store.get("1022")).unwrap().is_some());
    assert!(run(store.get("1023")).unwrap().is_some());
    assert_eq!(
        run(store.compare_and_swap("1024", None, "1".into(), Duration::from_secs(1))),
        Err(RateLimitStoreError::CapacityExceeded)
    );
    assert!(
        run(store.compare_and_swap("1023", Some("1"), "2".into(), Duration::from_secs(2))).unwrap()
    );
    clock.advance(Duration::from_secs(1));
    assert_eq!(store.prune_expired(), 1023);
    assert_eq!(run(store.get("1023")).unwrap().as_deref(), Some("2"));
    for round in 0..4 {
        for index in 0..1023 {
            assert!(
                run(store.compare_and_swap(
                    &format!("churn-{round}-{index}"),
                    None,
                    "1".into(),
                    Duration::from_nanos(1)
                ))
                .unwrap()
            );
        }
        clock.advance(Duration::from_nanos(1));
        assert_eq!(store.prune_expired(), 1023);
    }
    let small = InMemoryRateLimitStore::with_limits(
        InMemoryStoreLimits::default()
            .with_max_entries(1)
            .with_max_key_bytes(3)
            .with_max_value_bytes(2),
    );
    assert_eq!(
        run(small.get("long")),
        Err(RateLimitStoreError::KeyTooLarge)
    );
    assert_eq!(
        run(small.compare_and_swap("key", None, "123".into(), Duration::ZERO)),
        Err(RateLimitStoreError::ValueTooLarge)
    );
}

#[test]
fn memory_debug_and_errors_redact_keys_and_corrupt_values_are_not_reset() {
    let limiter = GcraRateLimiter::in_memory();
    let sentinel = "sentinel-secret-key";
    assert!(
        run(limiter.store().compare_and_swap(
            sentinel,
            None,
            "corrupt-secret".into(),
            Duration::from_secs(60)
        ))
        .unwrap()
    );
    let error = run(limiter.attempt(sentinel, GcraLimit::per_second(1).unwrap())).unwrap_err();
    assert_eq!(error, RateLimitError::CorruptState);
    for output in [
        format!("{limiter:?}"),
        format!("{:?}", limiter.store()),
        format!("{error:?}"),
        error.to_string(),
    ] {
        assert!(!output.contains(sentinel));
        assert!(!output.contains("corrupt-secret"));
    }
    assert_eq!(
        run(limiter.store().get(sentinel)).unwrap().as_deref(),
        Some("corrupt-secret")
    );
}

#[derive(Debug, Default)]
struct SleepCount(AtomicUsize);
impl RateLimitSleeper for SleepCount {
    fn sleep(&self, _: Duration) -> StoreFuture<'_, ()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {})
    }
}
#[derive(Debug)]
struct ConflictStore(AtomicUsize);
impl RateLimitStore for ConflictStore {
    fn get<'a>(
        &'a self,
        _: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>> {
        Box::pin(async { Ok(None) })
    }
    fn compare_and_swap<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a str>,
        _: String,
        _: Duration,
    ) -> StoreFuture<'a, Result<bool, RateLimitStoreError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(false) })
    }
    fn delete<'a>(&'a self, _: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>> {
        Box::pin(async { Ok(()) })
    }
}
#[test]
fn cas_budget_stops_without_final_sleep_or_key_leak() {
    let sleeper = Arc::new(SleepCount::default());
    let limiter = GcraRateLimiter::new(ConflictStore(AtomicUsize::new(0)))
        .with_sleeper(sleeper.clone())
        .with_cas_retry_policy(CasRetryPolicy::new(3, Duration::ZERO).unwrap());
    let error =
        run(limiter.attempt("secret-sentinel", GcraLimit::per_second(1).unwrap())).unwrap_err();
    assert!(matches!(
        error,
        RateLimitError::ContentionExceeded { attempts: 3, .. }
    ));
    assert_eq!(limiter.store().0.load(Ordering::SeqCst), 3);
    assert_eq!(sleeper.0.load(Ordering::SeqCst), 2);
    assert!(!format!("{error:?} {error}").contains("secret-sentinel"));
    assert_eq!(
        CasRetryPolicy::new(0, Duration::ZERO),
        Err(InvalidPolicy::ZeroCasAttempts)
    );
}

#[derive(Debug)]
struct DelayedRead {
    store: InMemoryRateLimitStore,
    clock: Arc<ManualWallClock>,
}
impl RateLimitStore for DelayedRead {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>> {
        Box::pin(async move {
            let value = self.store.get(key).await?;
            self.clock.advance(Duration::from_secs(1));
            YieldSleeper.sleep(Duration::ZERO).await;
            Ok(value)
        })
    }
    fn compare_and_swap<'a>(
        &'a self,
        key: &'a str,
        current: Option<&'a str>,
        new: String,
        ttl: Duration,
    ) -> StoreFuture<'a, Result<bool, RateLimitStoreError>> {
        self.store.compare_and_swap(key, current, new, ttl)
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>> {
        self.store.delete(key)
    }
}
#[test]
fn gcra_samples_clock_after_delayed_read() {
    let clock = Arc::new(ManualWallClock::new());
    let store = InMemoryRateLimitStore::with_clock(clock.clone());
    let expected = clock.now_nanos() + 2_000_000_000;
    let limiter = GcraRateLimiter::new(DelayedRead {
        store,
        clock: clock.clone(),
    })
    .with_clock(clock);
    let quota =
        allowed(run(limiter.attempt("delayed", GcraLimit::per_second(1).unwrap())).unwrap());
    assert_eq!(quota.remaining(), 0);
    assert_eq!(
        run(limiter.store().store.get("delayed")).unwrap().unwrap(),
        expected.to_string()
    );
}

#[test]
fn sequential_denial_retains_debt_and_empty_duplicates_are_defined() {
    let clock = Arc::new(ManualWallClock::new());
    let limiter =
        GcraRateLimiter::in_memory_with_clock(clock.clone(), InMemoryStoreLimits::default());
    let fast = GcraLimit::per_minute(5).unwrap();
    let tight = GcraLimit::per_day(2).unwrap();
    assert_eq!(
        run(limiter.attempt_sequential(&[])).unwrap(),
        SequentialDecision::Allowed(vec![])
    );
    assert_eq!(
        run(limiter.attempt_sequential(&[("duplicate", fast), ("duplicate", tight)])),
        Err(RateLimitError::DuplicateKey)
    );
    assert_eq!(run(limiter.store().get("duplicate")).unwrap(), None);
    for _ in 0..2 {
        let SequentialDecision::Allowed(quotas) =
            run(limiter.attempt_sequential(&[("fast", fast), ("tight", tight)])).unwrap()
        else {
            panic!("expected allowed");
        };
        assert_eq!(quotas.len(), 2);
    }
    let previous = run(limiter.store().get("fast")).unwrap();
    let SequentialDecision::Incomplete {
        acquired,
        failed_index,
        cause,
        ..
    } = run(limiter.attempt_sequential(&[("fast", fast), ("tight", tight)])).unwrap()
    else {
        panic!("expected denial");
    };
    assert_eq!(acquired.len(), 1);
    assert_eq!(failed_index, 1);
    assert!(matches!(cause, SequentialCause::Denied(_)));
    assert_ne!(run(limiter.store().get("fast")).unwrap(), previous);
    assert_eq!(
        allowed(run(limiter.check("fast", fast)).unwrap()).remaining(),
        2
    );
    run(limiter.hit("tight", tight)).unwrap();
    assert!(matches!(
        run(limiter.check("tight", tight)).unwrap(),
        RateLimitDecision::Denied(_)
    ));
    run(limiter.give_back("tight", tight)).unwrap();
    run(limiter.clear("tight")).unwrap();
    assert_eq!(
        allowed(run(limiter.check("tight", tight)).unwrap()).remaining(),
        2
    );
    // Shared clock causes expired backend entries and limiter debt to agree.
    clock.advance(Duration::from_secs(86_401));
    assert_eq!(limiter.store().prune_expired(), 1);
    assert_eq!(
        allowed(run(limiter.check("fast", fast)).unwrap()).remaining(),
        5
    );
}

#[derive(Debug)]
struct FaultStore {
    memory: InMemoryRateLimitStore,
    error: bool,
    interfere: bool,
}
impl RateLimitStore for FaultStore {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>> {
        Box::pin(async move {
            if key == "later" {
                if self.interfere {
                    let previous = self.memory.get("first").await?.unwrap();
                    // Frozen-clock ABA: delete and recreate identical decimal TAT.
                    self.memory.delete("first").await?;
                    assert!(
                        self.memory
                            .compare_and_swap("first", None, previous, Duration::from_secs(60))
                            .await?
                    );
                }
                if self.error {
                    return Err(RateLimitStoreError::new("injected read failure"));
                }
            }
            self.memory.get(key).await
        })
    }
    fn compare_and_swap<'a>(
        &'a self,
        key: &'a str,
        current: Option<&'a str>,
        new: String,
        ttl: Duration,
    ) -> StoreFuture<'a, Result<bool, RateLimitStoreError>> {
        self.memory.compare_and_swap(key, current, new, ttl)
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>> {
        self.memory.delete(key)
    }
}
#[test]
fn sequential_error_and_denial_never_refund_replacement_charges() {
    for error in [false, true] {
        for interfere in [false, true] {
            let clock = Arc::new(ManualWallClock::new());
            let now = clock.now_nanos();
            let store = InMemoryRateLimitStore::with_clock(clock.clone());
            let limiter = GcraRateLimiter::new(FaultStore {
                memory: store.clone(),
                error,
                interfere,
            })
            .with_clock(clock);
            let limit = GcraLimit::per_second(1).unwrap();
            // Saturate the later key to force denial when not injecting an error.
            assert!(store_compare(&store, "later", now + 1_000_000_000));
            let SequentialDecision::Incomplete {
                acquired,
                failed_index,
                cause,
                ..
            } = run(limiter.attempt_sequential(&[("first", limit), ("later", limit)])).unwrap()
            else {
                panic!("expected stop");
            };
            assert_eq!(acquired.len(), 1);
            assert_eq!(failed_index, 1);
            if error {
                assert!(matches!(cause, SequentialCause::Error(_)));
            } else {
                assert!(matches!(cause, SequentialCause::Denied(_)));
            }
            let final_tat = run(store.get("first"))
                .unwrap()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            assert_eq!(final_tat, now + 1_000_000_000);
        }
    }
}
fn store_compare(store: &InMemoryRateLimitStore, key: &str, tat: u64) -> bool {
    run(store.compare_and_swap(key, None, tat.to_string(), Duration::from_secs(60))).unwrap()
}

#[test]
fn two_bulkhead_releases_reserve_distinct_waiters_despite_spurious_polls() {
    let bulkhead = Bulkhead::new(2, 3);
    let first = bulkhead.try_acquire().unwrap();
    let second = bulkhead.try_acquire().unwrap();
    let mut a = bulkhead.acquire_async();
    let mut b = bulkhead.acquire_async();
    let mut c = bulkhead.acquire_async();
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..16 {
        // Spurious task wakes/polls must neither grant nor duplicate a ticket.
        cx.waker().wake_by_ref();
        assert!(Pin::new(&mut a).poll(&mut cx).is_pending());
        assert!(Pin::new(&mut b).poll(&mut cx).is_pending());
        assert!(Pin::new(&mut c).poll(&mut cx).is_pending());
    }
    assert!(matches!(
        run(bulkhead.acquire_async()),
        Err(BulkheadAcquireError::Full)
    ));
    let (done, received) = mpsc::channel();
    let release_a = done.clone();
    // Barrier::wait itself has no timeout. The completion watchdog below bounds
    // the entire rendezvous and release, including a stalled peer.
    let start = Arc::new(std::sync::Barrier::new(2));
    let start_a = start.clone();
    let a_thread = std::thread::spawn(move || {
        start_a.wait();
        drop(first);
        release_a.send(()).unwrap();
    });
    let b_thread = std::thread::spawn(move || {
        start.wait();
        drop(second);
        done.send(()).unwrap();
    });
    for _ in 0..2 {
        received
            .recv_timeout(Duration::from_secs(5))
            .expect("release stalled");
    }
    a_thread.join().unwrap();
    b_thread.join().unwrap();
    assert!(
        bulkhead.try_acquire().is_none(),
        "released slots remain reserved"
    );
    assert!(Pin::new(&mut c).poll(&mut cx).is_pending());
    let Poll::Ready(Ok(a_permit)) = Pin::new(&mut a).poll(&mut cx) else {
        panic!("first reservation lost");
    };
    let Poll::Ready(Ok(b_permit)) = Pin::new(&mut b).poll(&mut cx) else {
        panic!("second reservation lost");
    };
    drop(a_permit);
    let Poll::Ready(Ok(c_permit)) = Pin::new(&mut c).poll(&mut cx) else {
        panic!("third reservation stranded");
    };
    drop((b_permit, c_permit));
    assert!(bulkhead.try_acquire().is_some());
}

#[derive(Default)]
struct WakeCount(AtomicUsize);
impl Wake for WakeCount {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn queued_async_cancellation_wakes_registered_task() {
    let bulkhead = Bulkhead::new(0, 1);
    let cancel = Cancellation::new();
    let mut future = bulkhead.acquire_async_with(&cancel);
    let count = Arc::new(WakeCount::default());
    let waker = Waker::from(count.clone());
    assert!(
        Pin::new(&mut future)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    cancel.cancel();
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert!(matches!(
        poll(&mut future),
        Poll::Ready(Err(BulkheadAcquireError::Cancelled))
    ));
}

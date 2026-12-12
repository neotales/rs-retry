//! Partial persistence and injected-clock regressions.
use neotales_resilience::{
    GcraLimit, GcraRateLimiter, InMemoryRateLimitStore, InMemoryStoreLimits, ManualWallClock,
    RateLimitDecision, RateLimitStore, RateLimitStoreError, StoreFuture, WallClock,
};
use std::{
    future::{Future, pending},
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    task::{Context, Poll, Waker},
    time::Duration,
};
fn run<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let Poll::Ready(value) = future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("uncontended store must complete");
    };
    value
}

#[derive(Debug)]
struct PartialStore {
    memory: InMemoryRateLimitStore,
    pending: bool,
    ambiguous: bool,
}
impl RateLimitStore for PartialStore {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>> {
        Box::pin(async move {
            if key == "second" {
                if self.pending {
                    pending::<()>().await;
                }
                if !self.ambiguous {
                    // Recreate the first key at the frozen timestamp. This charge
                    // belongs to a replacement caller, not the sequential call.
                    let same = self.memory.get("first").await?.unwrap();
                    self.memory.delete("first").await?;
                    assert!(
                        self.memory
                            .compare_and_swap("first", None, same, Duration::from_secs(1),)
                            .await?
                    );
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
        Box::pin(async move {
            let wrote = self.memory.compare_and_swap(key, current, new, ttl).await?;
            if key == "second" && self.ambiguous {
                return Err(RateLimitStoreError::new("injected ambiguous write failure"));
            }
            Ok(wrote)
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>> {
        self.memory.delete(key)
    }
}

#[test]
fn frozen_clock_delete_recreate_charge_is_never_refunded() {
    let clock = Arc::new(ManualWallClock::new());
    let memory = InMemoryRateLimitStore::with_clock(clock.clone());
    let limiter = GcraRateLimiter::new(PartialStore {
        memory: memory.clone(),
        pending: false,
        ambiguous: false,
    })
    .with_clock(clock);
    let limit = GcraLimit::per_second(1).unwrap();
    let _ = run(limiter.attempt_sequential(&[("first", limit), ("second", limit)])).unwrap();
    assert!(matches!(
        run(limiter.check("first", limit)).unwrap(),
        RateLimitDecision::Denied(_)
    ));
}

#[test]
fn dropping_a_genuinely_partial_future_retains_earlier_charge() {
    let clock = Arc::new(ManualWallClock::new());
    let memory = InMemoryRateLimitStore::with_clock(clock.clone());
    let limiter = GcraRateLimiter::new(PartialStore {
        memory: memory.clone(),
        pending: true,
        ambiguous: false,
    })
    .with_clock(clock);
    let limit = GcraLimit::per_second(1).unwrap();
    let checks = [("first", limit), ("second", limit)];
    let mut future = Box::pin(limiter.attempt_sequential(&checks));
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(run(memory.get("first")).unwrap().is_some());
    assert_eq!(run(memory.get("second")).unwrap(), None);
    drop(future);
    assert!(matches!(
        run(limiter.check("first", limit)).unwrap(),
        RateLimitDecision::Denied(_)
    ));
}

#[derive(Debug, Default)]
struct ReentrantClock {
    store: Mutex<Option<InMemoryRateLimitStore>>,
    sampling: AtomicBool,
}
impl WallClock for ReentrantClock {
    fn now_nanos(&self) -> u64 {
        if !self.sampling.swap(true, Ordering::SeqCst) {
            let store = self.store.lock().unwrap().clone();
            if let Some(store) = store {
                let _ = store.prune_expired();
            }
            self.sampling.store(false, Ordering::SeqCst);
        }
        0
    }
}
#[test]
fn injected_clock_can_reenter_store_without_deadlock() {
    let (send, recv) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let clock = Arc::new(ReentrantClock::default());
        let limiter =
            GcraRateLimiter::in_memory_with_clock(clock.clone(), InMemoryStoreLimits::default());
        *clock.store.lock().unwrap() = Some(limiter.store().clone());
        let result = run(limiter.attempt("key", GcraLimit::per_second(1).unwrap()));
        // Break the deliberate clock/store reference cycle.
        *clock.store.lock().unwrap() = None;
        send.send(result).unwrap();
    });
    assert!(
        recv.recv_timeout(Duration::from_secs(5))
            .expect("clock reentrancy deadlocked")
            .is_ok()
    );
    thread.join().unwrap();
}

#[test]
fn ambiguous_second_write_reports_first_charge_and_failed_step_without_keys() {
    use neotales_resilience::{SequentialCause, SequentialDecision};
    let clock = Arc::new(ManualWallClock::new());
    let memory = InMemoryRateLimitStore::with_clock(clock.clone());
    let limiter = GcraRateLimiter::new(PartialStore {
        memory: memory.clone(),
        pending: false,
        ambiguous: true,
    })
    .with_clock(clock);
    let limit = GcraLimit::per_second(1).unwrap();
    let result = run(limiter.attempt_sequential(&[("first", limit), ("second", limit)])).unwrap();
    let diagnostic = format!("{result:?}");
    assert!(!diagnostic.contains("first") && !diagnostic.contains("second"));
    let SequentialDecision::Incomplete {
        acquired,
        failed_index,
        cause,
        ..
    } = result
    else {
        panic!("ambiguous write must report incomplete progress");
    };
    assert_eq!(acquired.len(), 1);
    assert_eq!(failed_index, 1);
    assert!(matches!(cause, SequentialCause::Error(_)));
    for key in ["first", "second"] {
        assert!(matches!(
            run(limiter.check(key, limit)).unwrap(),
            RateLimitDecision::Denied(_)
        ));
    }
}

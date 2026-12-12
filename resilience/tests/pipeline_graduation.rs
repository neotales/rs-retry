//! Deterministic graduation regressions: no runtime, wall-clock sleeps or I/O.
use std::{
    cell::{Cell, RefCell},
    future::{Future, pending, poll_fn, ready},
    pin::pin,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

use neotales_resilience::{
    Bulkhead, Cancellation, CircuitBreaker, Class, Classified, Delay, Exec, ManualClock, Outcome,
    OutcomeKind, Pipeline, Policy, RateLimiter, Reason, RetryPolicy, execute_idempotent_retry,
};

struct Signal(AtomicBool);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[test]
fn cancellation_wakes_pending_local_leaf() {
    let cancel = Cancellation::new();
    let exec = Exec::new().cancellation(&cancel);
    let pipeline = Pipeline::<(), ()>::new([]);
    let signal = Arc::new(Signal(AtomicBool::new(false)));
    let waker = Waker::from(signal.clone());
    let mut cx = Context::from_waker(&waker);
    let mut run = pin!(pipeline.execute_async(
        |_| pending(),
        &exec,
        |_| Class::Handled,
        |_| {},
        || 0,
        |_| ready(()),
    ));
    assert!(run.as_mut().poll(&mut cx).is_pending());
    cancel.cancel();
    assert!(signal.0.load(Ordering::SeqCst));
    assert!(matches!(
        run.as_mut().poll(&mut cx),
        Poll::Ready(Outcome::Cancelled { .. })
    ));
}

#[test]
fn total_timer_stops_ready_retry_loop_before_second_start() {
    let pipeline = Pipeline::<(), ()>::new([
        Policy::timeout(Duration::from_secs(1)),
        Policy::retry(RetryPolicy::new(10_000, Delay::fixed(Duration::ZERO)).unwrap()),
    ]);
    let exec = Exec::new().idempotent();
    let calls = Cell::new(0);
    let mut run = pin!(pipeline.execute_async(
        |_| {
            calls.set(calls.get() + 1);
            ready(Err(()))
        },
        &exec,
        |_| Class::Handled,
        |_| {},
        || 0,
        |_| ready(()),
    ));
    assert!(matches!(
        run.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Outcome::TimedOut { .. })
    ));
    assert_eq!(calls.get(), 1);
}

#[test]
fn handled_failure_keeps_pending_hedge_schedule() {
    let pipeline = Pipeline::<(), ()>::new([Policy::hedge(2, Duration::from_secs(1)).unwrap()]);
    let exec = Exec::new().idempotent();
    let delay = Rc::new(Cell::new(false));
    let calls = Cell::new(0);
    let mut run = pin!(pipeline.execute_async(
        |_| {
            calls.set(calls.get() + 1);
            ready(if calls.get() == 1 { Err(()) } else { Ok(()) })
        },
        &exec,
        |_| Class::Handled,
        |_| {},
        || 0,
        |_| {
            let delay = delay.clone();
            poll_fn(move |_| {
                if delay.get() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
        },
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut cx).is_pending());
    delay.set(true);
    assert!(matches!(
        run.as_mut().poll(&mut cx),
        Poll::Ready(Outcome::Success { .. })
    ));
    assert_eq!(calls.get(), 2);
}

fn retry(cap: u32) -> Policy<(), ()> {
    Policy::retry(RetryPolicy::new(cap, Delay::fixed(Duration::ZERO)).unwrap())
}

fn drive<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..128 {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
    }
    panic!("bounded driver exhausted");
}

#[derive(Clone, Default)]
struct Gate(Rc<GateState>);
#[derive(Default)]
struct GateState {
    ready: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}
impl Gate {
    fn open(&self) {
        self.0.ready.set(true);
        if let Some(waker) = self.0.waker.borrow_mut().take() {
            waker.wake();
        }
    }
    fn wait(&self) -> impl Future<Output = ()> + use<> {
        let state = self.0.clone();
        poll_fn(move |cx| {
            if state.ready.get() {
                Poll::Ready(())
            } else {
                *state.waker.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            }
        })
    }
}

struct Dropped(Rc<Cell<u32>>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

#[test]
fn cancellation_interrupts_backoff_hedge_delay_and_queued_bulkhead() {
    for mode in 0..3 {
        let cancel = Cancellation::new();
        let bulkhead = Bulkhead::new(1, 1);
        let _permit = bulkhead.try_acquire().unwrap();
        let pipeline = Pipeline::<(), ()>::new(match mode {
            0 => vec![retry(10)],
            1 => vec![Policy::hedge(2, Duration::from_secs(1)).unwrap()],
            _ => vec![Policy::bulkhead(bulkhead.clone())],
        });
        let exec = Exec::new().idempotent().cancellation(&cancel);
        let drops = Rc::new(Cell::new(0));
        let calls = Cell::new(0);
        let terminal_drops = Cell::new(None);
        let signal = Arc::new(Signal(AtomicBool::new(false)));
        let waker = Waker::from(signal.clone());
        let mut cx = Context::from_waker(&waker);
        let mut run = pin!(pipeline.execute_async(
            |_| {
                calls.set(calls.get() + 1);
                ready(Err(()))
            },
            &exec,
            |_| Class::Handled,
            |event| if event.reason == Reason::CallerCancelled && mode != 2 {
                terminal_drops.set(Some(drops.get()));
            },
            || 0,
            |_| {
                let guard = Dropped(drops.clone());
                async move {
                    let _guard = guard;
                    pending::<()>().await;
                }
            },
        ));
        assert!(run.as_mut().poll(&mut cx).is_pending());
        cancel.cancel();
        assert!(signal.0.load(Ordering::SeqCst));
        assert!(matches!(
            run.as_mut().poll(&mut cx),
            Poll::Ready(Outcome::Cancelled { .. })
        ));
        assert_eq!(calls.get(), u32::from(mode != 2));
        if mode != 2 {
            assert_eq!(terminal_drops.get(), Some(1));
        }
    }
}

#[test]
fn changed_local_waker_is_replaced_and_unregistered() {
    let cancel = Cancellation::new();
    let exec = Exec::new().cancellation(&cancel);
    let pipeline = Pipeline::<(), ()>::new([]);
    let first = Arc::new(Signal(AtomicBool::new(false)));
    let second = Arc::new(Signal(AtomicBool::new(false)));
    let weak_first = Arc::downgrade(&first);
    let weak_second = Arc::downgrade(&second);
    {
        let mut run = pin!(pipeline.execute_async(
            |_| pending(),
            &exec,
            |_| Class::Handled,
            |_| {},
            || 0,
            |_| ready(()),
        ));
        for signal in [&first, &second] {
            let waker = Waker::from(signal.clone());
            assert!(
                run.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
        }
        cancel.cancel();
        assert!(!first.0.load(Ordering::SeqCst));
        assert!(second.0.load(Ordering::SeqCst));
        assert!(
            run.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
    }
    drop(first);
    drop(second);
    assert!(weak_first.upgrade().is_none());
    assert!(weak_second.upgrade().is_none());
}

#[test]
fn cancellation_during_registration_preserves_started_ready_success() {
    struct CancelOnDrop(Arc<Cancellation>, Arc<AtomicBool>);
    #[allow(clippy::manual_noop_waker)] // Destructor deliberately triggers registration race.
    impl Wake for CancelOnDrop {
        fn wake(self: Arc<Self>) {}
    }
    impl Drop for CancelOnDrop {
        fn drop(&mut self) {
            self.1.store(true, Ordering::SeqCst);
            self.0.cancel();
        }
    }
    let cancel = Arc::new(Cancellation::new());
    let ready_flag = Arc::new(AtomicBool::new(false));
    let exec = Exec::new().cancellation(&cancel);
    let pipeline = Pipeline::<u32, ()>::new([]);
    let mut run = pin!(pipeline.execute_async(
        |_| poll_fn(|_| if ready_flag.load(Ordering::SeqCst) {
            Poll::Ready(Ok(42))
        } else {
            Poll::Pending
        }),
        &exec,
        |_| Class::Handled,
        |_| {},
        || 0,
        |_| ready(()),
    ));
    {
        let waker = Waker::from(Arc::new(CancelOnDrop(cancel.clone(), ready_flag.clone())));
        assert!(
            run.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
    }
    assert!(matches!(
        run.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Outcome::Success { value: 42, .. })
    ));
}

#[test]
fn ready_success_beats_cancel_and_timer_but_cancel_beats_timeout_on_error() {
    for success in [false, true] {
        let cancel = Cancellation::new();
        let exec = Exec::new().cancellation(&cancel);
        let operation = Gate::default();
        let timer = Gate::default();
        let drops = Rc::new(Cell::new(0));
        let pipeline = Pipeline::<u32, ()>::new([Policy::timeout(Duration::from_secs(1))]);
        let terminal_drops = Cell::new(None);
        let mut run = pin!(pipeline.execute_async(
            |_| {
                let guard = Dropped(drops.clone());
                let wait = operation.wait();
                async move {
                    let _guard = guard;
                    wait.await;
                    if success { Ok(42) } else { Err(()) }
                }
            },
            &exec,
            |_| Class::Handled,
            |_| terminal_drops.set(Some(drops.get())),
            || 0,
            |_| timer.wait(),
        ));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(run.as_mut().poll(&mut cx).is_pending());
        operation.open();
        timer.open();
        cancel.cancel();
        let Poll::Ready(outcome) = run.as_mut().poll(&mut cx) else {
            panic!("still pending");
        };
        assert_eq!(
            outcome.kind(),
            if success {
                OutcomeKind::Success
            } else {
                OutcomeKind::Cancelled
            }
        );
        assert_eq!(outcome.attempts(), 1);
        assert_eq!(terminal_drops.get(), Some(1));
    }
}

#[test]
fn total_deadline_and_ready_backoff_tie_prevent_second_start_in_both_orders() {
    for total_outer in [false, true] {
        let timeout = Policy::timeout(Duration::from_secs(1));
        let policies = if total_outer {
            vec![timeout, retry(10_000)]
        } else {
            vec![retry(10_000), timeout]
        };
        let pipeline = Pipeline::<(), ()>::new(policies);
        let timer = Gate::default();
        let backoff = Gate::default();
        let starts = Cell::new(0);
        let exec = Exec::new().idempotent();
        let mut run = pin!(pipeline.execute_async(
            |_| {
                starts.set(starts.get() + 1);
                ready(Err(()))
            },
            &exec,
            |_| Class::Handled,
            |_| {},
            || 0,
            |duration| if duration.is_zero() {
                backoff.wait()
            } else {
                timer.wait()
            },
        ));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(run.as_mut().poll(&mut cx).is_pending());
        backoff.open();
        timer.open();
        if total_outer {
            assert!(matches!(
                run.as_mut().poll(&mut cx),
                Poll::Ready(Outcome::TimedOut { .. })
            ));
            assert_eq!(starts.get(), 1);
        } else {
            // Per-attempt timeouts are not inherited by the outer retry.
            for _ in 0..3 {
                assert!(run.as_mut().poll(&mut cx).is_pending());
            }
            assert_eq!(starts.get(), 3);
        }
    }
}

#[test]
fn observed_deadlines_are_fresh_on_every_attempt_sync_and_async() {
    for asynchronous in [false, true] {
        let clock = Arc::new(ManualClock::new());
        let exec = Exec::new().idempotent().clock(ManualClock::handle(&clock));
        let pipeline = Pipeline::<(), ()>::new([retry(2), Policy::timeout(Duration::from_secs(1))]);
        let classifications = RefCell::new(Vec::new());
        let classify = |item: Classified<'_, ()>| {
            classifications
                .borrow_mut()
                .push(matches!(item, Classified::TimedOut));
            Class::Handled
        };
        let operation = |flag: &neotales_resilience::CancelFlag<'_>| {
            clock.advance(Duration::from_secs(1));
            assert!(flag.is_timed_out());
            Err(())
        };
        let outcome = if asynchronous {
            drive(pipeline.execute_async(
                |flag| ready(operation(flag)),
                &exec,
                classify,
                |_| {},
                || 0,
                |duration| {
                    assert!(duration.is_zero() || duration == Duration::from_secs(1));
                    ready(())
                },
            ))
        } else {
            pipeline.execute(operation, &exec, classify, |_| {}, || 0, |_| {})
        };
        assert!(matches!(outcome, Outcome::TimedOut { .. }));
        assert_eq!(outcome.attempts(), 2);
        assert_eq!(*classifications.borrow(), vec![true, true]);
    }
}

#[test]
fn nested_deadline_is_minimum_and_does_not_mislabel_outer_fallback() {
    let clock = Arc::new(ManualClock::new());
    let exec = Exec::new().clock(ManualClock::handle(&clock));
    let pipeline = Pipeline::<(), ()>::new([
        Policy::timeout(Duration::from_secs(10)),
        Policy::fallback(|| Err(())),
        Policy::timeout(Duration::from_secs(1)),
    ]);
    let classes = Cell::new(0);
    let outcome = pipeline.execute(
        |flag| {
            clock.advance(Duration::from_secs(2));
            assert!(flag.is_timed_out());
            Err(())
        },
        &exec,
        |_| {
            classes.set(classes.get() + 1);
            Class::Handled
        },
        |_| {},
        || 0,
        |_| {},
    );
    assert!(matches!(outcome, Outcome::Failure { .. }));
    assert_eq!(classes.get(), 2, "one timeout and one fallback error");

    let pipeline = Pipeline::<(), ()>::new([
        Policy::timeout(Duration::from_secs(1)),
        Policy::timeout(Duration::from_secs(10)),
    ]);
    let outcome = pipeline.execute_sync_with(
        &exec,
        |flag| {
            clock.advance(Duration::from_secs(2));
            assert!(flag.is_timed_out(), "minimum inherited deadline");
            Err(())
        },
        |_| Class::Handled,
    );
    assert!(matches!(outcome, Outcome::TimedOut { .. }));
}

#[test]
fn sync_panic_unwinds_all_timeout_scope_state() {
    let clock = Arc::new(ManualClock::new());
    let exec = Exec::new().clock(ManualClock::handle(&clock));
    let pipeline = Pipeline::<(), ()>::new([Policy::timeout(Duration::from_secs(1))]);
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = pipeline.execute_sync_with(
            &exec,
            |_| {
                clock.advance(Duration::from_secs(2));
                panic!("operation panic");
            },
            |_| Class::Handled,
        );
    }));
    assert!(panicked.is_err());
    let outcome = pipeline.execute_sync_with(
        &exec,
        |flag| {
            assert!(!flag.is_timed_out());
            Err(())
        },
        |_| Class::Handled,
    );
    assert!(matches!(outcome, Outcome::Failure { .. }));
}

#[test]
fn hedge_original_winner_reports_total_starts_and_drops_loser_before_event() {
    let pipeline = Pipeline::<(), ()>::new([Policy::hedge(2, Duration::ZERO).unwrap()]);
    let exec = Exec::new().idempotent();
    let first = Gate::default();
    let starts = Cell::new(0);
    let drops = Rc::new(Cell::new(0));
    let events = RefCell::new(Vec::new());
    let terminal_drops = Cell::new(None);
    let mut run = pin!(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            let original = starts.get() == 1;
            let wait = first.wait();
            let guard = Dropped(drops.clone());
            async move {
                let _guard = guard;
                if original {
                    wait.await;
                    Ok(())
                } else {
                    pending().await
                }
            }
        },
        &exec,
        |_| Class::Handled,
        |event| {
            if event.reason == Reason::Completed {
                terminal_drops.set(Some(drops.get()));
            }
            events.borrow_mut().push(*event);
        },
        || 0,
        |_| ready(()),
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert_eq!(starts.get(), 2);
    first.open();
    let Poll::Ready(outcome) = run.as_mut().poll(&mut cx) else {
        panic!("pending");
    };
    assert!(matches!(outcome, Outcome::Success { .. }));
    assert_eq!(outcome.attempts(), 2);
    assert_eq!(terminal_drops.get(), Some(2));
    assert_eq!(
        events
            .borrow()
            .iter()
            .filter(|e| e.reason == Reason::Hedge)
            .count(),
        1
    );
    assert_eq!(events.borrow()[0].outcome, OutcomeKind::Transition);
}

#[test]
fn zero_delay_hedges_poll_pending_attempts_linearly_and_bound_each_tick() {
    const COUNT: u32 = 256;
    let pipeline = Pipeline::<(), ()>::new([Policy::hedge(COUNT, Duration::ZERO).unwrap()]);
    let exec = Exec::new().idempotent();
    let polls = Cell::new(0);
    let starts = Cell::new(0);
    let mut run = pin!(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            poll_fn(|_| {
                polls.set(polls.get() + 1);
                Poll::Pending
            })
        },
        &exec,
        |_| Class::Handled,
        |_| {},
        || 0,
        |_| ready(()),
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert!(starts.get() <= 33, "bounded synchronous launches");
    for _ in 0..8 {
        assert!(run.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(starts.get(), COUNT);
    assert_eq!(polls.get(), COUNT);
    assert!(Policy::<(), ()>::hedge(u32::MAX, Duration::ZERO).is_err());
}

#[test]
fn fallback_order_and_single_classification_per_produced_result() {
    for outer in [false, true] {
        let fallback_calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let calls = fallback_calls.clone();
        let fallback = Policy::fallback(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(())
        });
        let pipeline = Pipeline::<(), ()>::new(if outer {
            vec![fallback, retry(3)]
        } else {
            vec![retry(3), fallback]
        });
        let classes = Cell::new(0);
        let outcome = pipeline.execute(
            |_| Err(()),
            &Exec::new().idempotent(),
            |_| {
                classes.set(classes.get() + 1);
                Class::Handled
            },
            |_| {},
            || 0,
            |_| {},
        );
        assert!(matches!(outcome, Outcome::Failure { .. }));
        assert_eq!(
            fallback_calls.load(Ordering::SeqCst),
            if outer { 1 } else { 3 }
        );
        assert_eq!(classes.get(), if outer { 4 } else { 6 });
    }
    // Rejections and timeouts carry the same cached decision through every
    // enclosing breaker/retry/fallback layer, just like ordinary errors.
    for timed_out in [false, true] {
        let breaker = CircuitBreaker::new(10, Duration::from_secs(1)).unwrap();
        let limiter = RateLimiter::token_bucket(0, 0, Duration::from_secs(1)).unwrap();
        let pipeline = Pipeline::<(), ()>::new([
            Policy::fallback(|| Ok(())),
            retry(2),
            Policy::breaker(breaker),
            if timed_out {
                Policy::timeout(Duration::from_secs(1))
            } else {
                Policy::rate_limit(limiter)
            },
        ]);
        let classes = Cell::new(0);
        let outcome = drive(pipeline.execute_async(
            |_| pending(),
            &Exec::new().idempotent(),
            |_| {
                classes.set(classes.get() + 1);
                Class::Handled
            },
            |_| {},
            || 0,
            |_| ready(()),
        ));
        assert!(matches!(outcome, Outcome::Success { .. }));
        assert_eq!(classes.get(), 2);
    }
}

#[test]
fn fallback_shared_fn_is_concurrent_and_reentrant_without_a_driver_lock() {
    let reentered = Arc::new(AtomicBool::new(false));
    let slot = Arc::new(std::sync::OnceLock::<Pipeline<(), ()>>::new());
    let weak = Arc::downgrade(&slot);
    let entered = reentered.clone();
    let pipeline = Pipeline::new([Policy::fallback(move || {
        if !entered.swap(true, Ordering::SeqCst) {
            let slot = weak.upgrade().unwrap();
            let outcome = slot
                .get()
                .unwrap()
                .execute_sync(|_| Err(()), |_| Class::Handled);
            assert!(matches!(outcome, Outcome::Success { .. }));
        }
        Ok(())
    })]);
    slot.set(pipeline.clone()).unwrap();
    let (finished, complete) = std::sync::mpsc::channel();
    let threads: Vec<_> = (0..4)
        .map(|_| {
            let pipeline = pipeline.clone();
            let finished = finished.clone();
            std::thread::spawn(move || {
                assert!(matches!(
                    pipeline.execute_sync(|_| Err(()), |_| Class::Handled),
                    Outcome::Success { .. }
                ));
                finished.send(()).unwrap();
            })
        })
        .collect();
    for _ in 0..threads.len() {
        complete
            .recv_timeout(Duration::from_secs(5))
            .expect("fallback worker stalled");
    }
    for thread in threads {
        thread.join().unwrap();
    }
    assert!(reentered.load(Ordering::SeqCst));
}

#[test]
fn cancellation_skips_fallback_and_observer_panics_do_not_change_either_driver() {
    let fallback = Pipeline::<(), ()>::new([Policy::fallback(|| panic!("cancelled fallback"))]);
    let cancel = Cancellation::new();
    let exec = Exec::new().cancellation(&cancel);
    let outcome = fallback.execute_sync_with(
        &exec,
        |_| {
            cancel.cancel();
            Err(())
        },
        |_| Class::Handled,
    );
    assert!(matches!(outcome, Outcome::Cancelled { .. }));
    let outcome = drive(fallback.execute_async_with(
        &exec,
        |_| ready(Err(())),
        |_| Class::Handled,
        |_| ready(()),
    ));
    assert!(matches!(outcome, Outcome::Cancelled { .. }));
    for asynchronous in [false, true] {
        let pipeline = Pipeline::<(), ()>::new([]);
        let outcome = if asynchronous {
            drive(pipeline.execute_async(
                |_| ready(Ok(())),
                &Exec::default(),
                |_| Class::Unhandled,
                |_| panic!("observer"),
                || 0,
                |_| ready(()),
            ))
        } else {
            pipeline.execute(
                |_| Ok(()),
                &Exec::default(),
                |_| Class::Unhandled,
                |_| panic!("observer"),
                || 0,
                |_| {},
            )
        };
        assert!(matches!(outcome, Outcome::Success { .. }));
    }
}

#[test]
fn payloads_need_neither_clone_nor_debug_for_policy_or_pipeline() {
    struct Payload;
    let payload = Payload;
    let classified = Classified::Failure(&payload);
    let copied = classified;
    let _ = format!("{classified:?} {copied:?}");
    let policy = Policy::<Payload, Payload>::fallback(|| Ok(Payload));
    let _ = format!("{:?}", policy.clone());
    let pipeline = Pipeline::new([policy]);
    let _ = format!("{:?}", pipeline.clone());
}

#[test]
fn composed_primitives_and_retry_future_are_send() {
    fn assert_send<T: Send>(_: &T) {}
    let breaker = CircuitBreaker::new(3, Duration::from_secs(1)).unwrap();
    let bulkhead = Bulkhead::new(1, 1);
    let cancel = Cancellation::new();
    let future = async {
        let permit = breaker.try_admit().unwrap();
        let _slot = bulkhead.acquire_async().await.unwrap();
        let result = execute_idempotent_retry(
            RetryPolicy::new(2, Delay::fixed(Duration::ZERO)).unwrap(),
            &cancel,
            pending(),
            || ready(Ok::<_, ()>(42)),
            |()| false,
            || 0,
            |_| ready(()),
        )
        .await;
        let _ = permit.success();
        result
    };
    assert_send(&future);
    assert_eq!(drive(future).attempts(), 1);
}

#[test]
fn hedge_timeout_scopes_complete_out_of_order_without_deadline_leaks() {
    let clock = Arc::new(ManualClock::new());
    let exec = Exec::new().idempotent().clock(ManualClock::handle(&clock));
    let pipeline = Pipeline::<(), ()>::new([
        Policy::hedge(3, Duration::from_secs(1)).unwrap(),
        Policy::timeout(Duration::from_secs(10)),
    ]);
    let hedge_delay = Gate::default();
    let timeouts = [Gate::default(), Gate::default(), Gate::default()];
    let timer_index = Cell::new(0);
    let starts = Cell::new(0);
    let classes = Cell::new(0);
    let mut run = pin!(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            pending()
        },
        &exec,
        |_| {
            classes.set(classes.get() + 1);
            Class::Handled
        },
        |_| {},
        || 0,
        |duration| if duration == Duration::from_secs(10) {
            let index = timer_index.get();
            timer_index.set(index + 1);
            timeouts[index].wait()
        } else {
            hedge_delay.wait()
        },
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut cx).is_pending());
    clock.advance(Duration::from_secs(1));
    hedge_delay.open();
    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert_eq!(starts.get(), 3);
    // The middle scope is removed before either earlier/later siblings.
    timeouts[1].open();
    assert!(run.as_mut().poll(&mut cx).is_pending());
    timeouts[0].open();
    assert!(run.as_mut().poll(&mut cx).is_pending());
    timeouts[2].open();
    let Poll::Ready(outcome) = run.as_mut().poll(&mut cx) else {
        panic!("pending");
    };
    assert!(matches!(outcome, Outcome::TimedOut { .. }));
    assert_eq!(outcome.attempts(), 3);
    assert_eq!(classes.get(), 3);
}

#[test]
fn dropping_hedge_timeout_branch_does_not_poison_outer_retry_deadlines() {
    let clock = Arc::new(ManualClock::new());
    let exec = Exec::new().idempotent().clock(ManualClock::handle(&clock));
    let limiter = RateLimiter::token_bucket_with_clock(
        1,
        1,
        Duration::from_secs(20),
        ManualClock::handle(&clock),
    )
    .unwrap();
    let pipeline = Pipeline::<(), ()>::new([
        retry(2),
        Policy::hedge(2, Duration::ZERO).unwrap(),
        Policy::timeout(Duration::from_secs(1)),
        Policy::rate_limit(limiter),
    ]);
    let starts = Cell::new(0);
    let drops = Rc::new(Cell::new(0));
    let outcome = drive(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            let first = starts.get() == 1;
            let guard = Dropped(drops.clone());
            async move {
                let _guard = guard;
                if first { pending().await } else { Ok(()) }
            }
        },
        &exec,
        |item| match item {
            Classified::Rejected(Reason::RateLimited) => {
                // First hedge race returns rejection, dropping its pending
                // timeout branch. The outer retry must get a fresh deadline.
                clock.advance(Duration::from_secs(20));
                Class::Handled
            }
            Classified::Failure(()) | Classified::TimedOut => Class::Handled,
            _ => Class::Unhandled,
        },
        |_| {},
        || 0,
        |duration| {
            // No actual timeout timer expires: only cancellation of the
            // losing branch should end its deadline scope.
            poll_fn(move |_| {
                if duration.is_zero() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
        },
    ));
    assert!(matches!(outcome, Outcome::Success { .. }));
    assert_eq!(outcome.attempts(), 2);
    assert_eq!(starts.get(), 2);
    assert_eq!(drops.get(), 2);
}

#[test]
fn hedge_schedule_is_not_a_launch_and_unhandled_results_stop_immediately() {
    for rejection in [false, true] {
        let pipeline = Pipeline::<(), ()>::new(if rejection {
            vec![
                Policy::hedge(10, Duration::ZERO).unwrap(),
                Policy::rate_limit(
                    RateLimiter::token_bucket(0, 0, Duration::from_secs(1)).unwrap(),
                ),
            ]
        } else {
            vec![Policy::hedge(10, Duration::ZERO).unwrap()]
        });
        let events = RefCell::new(Vec::new());
        let outcome = drive(pipeline.execute_async(
            |_| ready(Err(())),
            &Exec::new().idempotent(),
            |_| Class::Unhandled,
            |event| events.borrow_mut().push(*event),
            || 0,
            |_| ready(()),
        ));
        assert_eq!(
            outcome.kind(),
            if rejection {
                OutcomeKind::Rejected
            } else {
                OutcomeKind::Failure
            }
        );
        assert_eq!(outcome.attempts(), u32::from(!rejection));
        assert!(
            !events
                .borrow()
                .iter()
                .any(|event| event.reason == Reason::Hedge)
        );
    }
    let pipeline = Pipeline::<(), ()>::new([Policy::hedge(2, Duration::from_secs(1)).unwrap()]);
    let gate = Gate::default();
    let events = RefCell::new(Vec::new());
    let exec = Exec::new().idempotent();
    let mut run = pin!(pipeline.execute_async(
        |_| {
            let wait = gate.wait();
            async {
                wait.await;
                Ok(())
            }
        },
        &exec,
        |_| Class::Unhandled,
        |event| events.borrow_mut().push(*event),
        || 0,
        |_| pending(),
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert!(events.borrow().is_empty(), "arming a timer is not an event");
    gate.open();
    assert!(run.as_mut().poll(&mut cx).is_ready());
    assert_eq!(events.borrow().len(), 1);
}

#[test]
fn half_open_admission_is_a_transition_not_a_rejection() {
    let clock = Arc::new(ManualClock::new());
    let breaker =
        CircuitBreaker::with_clock(1, Duration::from_secs(1), ManualClock::handle(&clock)).unwrap();
    let pipeline = Pipeline::<(), ()>::new([Policy::breaker(breaker)]);
    let _ = pipeline.execute_sync(|_| Err(()), |_| Class::Handled);
    clock.advance(Duration::from_secs(1));
    let events = RefCell::new(Vec::new());
    let outcome = pipeline.execute(
        |_| Ok(()),
        &Exec::default(),
        |_| Class::Handled,
        |event| events.borrow_mut().push(*event),
        || 0,
        |_| {},
    );
    assert!(matches!(outcome, Outcome::Success { .. }));
    let events = events.borrow();
    let transition = events
        .iter()
        .find(|event| event.reason == Reason::BreakerHalfOpen)
        .unwrap();
    assert_eq!(transition.outcome, OutcomeKind::Transition);
    assert_eq!(
        transition.attempt, 0,
        "transition precedes the first operation start"
    );
}

#[test]
fn precancel_prevents_admissions_and_extreme_deadlines_fail_closed() {
    let cancel = Cancellation::new();
    cancel.cancel();
    let limiter = RateLimiter::token_bucket(1, 0, Duration::from_secs(1)).unwrap();
    let pipeline = Pipeline::<(), ()>::new([Policy::rate_limit(limiter.clone())]);
    let exec = Exec::new().cancellation(&cancel);
    let outcome = drive(pipeline.execute_async_with(
        &exec,
        |_| {
            panic!("pre-cancelled work");
            #[allow(unreachable_code)]
            ready(Ok(()))
        },
        |_| panic!("cancellation classified"),
        |_| ready(()),
    ));
    assert_eq!(outcome.attempts(), 0);
    assert!(matches!(outcome, Outcome::Cancelled { .. }));
    assert!(
        limiter.try_acquire(),
        "pre-cancel did not consume admission"
    );
    for asynchronous in [false, true] {
        let pipeline = Pipeline::<(), ()>::new([Policy::timeout(Duration::MAX)]);
        let outcome = if asynchronous {
            drive(pipeline.execute_async_with(
                &Exec::default(),
                |_| pending(),
                |_| Class::Handled,
                |_| pending(),
            ))
        } else {
            pipeline.execute_sync(
                |_| panic!("overflow must not disable timeout"),
                |_| Class::Handled,
            )
        };
        assert!(matches!(outcome, Outcome::TimedOut { .. }));
        assert_eq!(outcome.attempts(), 0);
    }
}

#[test]
fn execution_depth_is_bounded_before_any_operation_start() {
    let pipeline =
        Pipeline::<(), ()>::new((0..65).map(|_| Policy::timeout(Duration::from_secs(1))));
    let outcome = pipeline.execute_sync(|_| panic!("depth guard"), |_| Class::Unhandled);
    assert!(matches!(
        outcome,
        Outcome::Rejected {
            reason: Reason::PolicyDepthExceeded,
            ..
        }
    ));
    let outcome = drive(pipeline.execute_async_with(
        &Exec::default(),
        |_| pending(),
        |_| Class::Unhandled,
        |_| pending(),
    ));
    assert!(matches!(
        outcome,
        Outcome::Rejected {
            reason: Reason::PolicyDepthExceeded,
            ..
        }
    ));
    assert_eq!(outcome.attempts(), 0);
}

#[test]
fn one_hedge_cannot_clear_another_branch_retry_checkpoint() {
    let pipeline = Pipeline::<(), ()>::new([
        Policy::hedge(2, Duration::ZERO).unwrap(),
        Policy::timeout(Duration::from_secs(1)),
        retry(3),
    ]);
    let exec = Exec::new().idempotent();
    let timers = [Gate::default(), Gate::default()];
    let timer_index = Cell::new(0);
    let calls = Cell::new(0);
    let mut run = pin!(pipeline.execute_async(
        |_| {
            calls.set(calls.get() + 1);
            let call = calls.get();
            poll_fn(move |_| {
                if call <= 2 {
                    Poll::Ready(Err(()))
                } else {
                    Poll::Pending
                }
            })
        },
        &exec,
        |_| Class::Handled,
        |_| {},
        || 0,
        |duration| {
            let timer = if duration.is_zero() {
                None
            } else {
                let index = timer_index.get();
                timer_index.set(index + 1);
                Some(timers[index].wait())
            };
            async move {
                if let Some(timer) = timer {
                    timer.await;
                }
            }
        },
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert_eq!(calls.get(), 2);
    // Branch 1 resumes its checkpoint first and starts a pending attempt.
    // Branch 2's deadline must still be checked before it can start again.
    timers[1].open();
    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert_eq!(calls.get(), 3);
    timers[0].open();
    let Poll::Ready(outcome) = run.as_mut().poll(&mut cx) else {
        panic!("pending");
    };
    assert!(matches!(outcome, Outcome::TimedOut { .. }));
    assert_eq!(outcome.attempts(), 3);
}

#[test]
fn nested_hedges_are_rejected_before_execution() {
    let invalid = || (0..5).map(|_| Policy::hedge(4, Duration::ZERO).unwrap());
    assert!(matches!(
        Pipeline::<(), ()>::try_new(invalid()),
        Err(neotales_resilience::InvalidPolicy::NestedHedge)
    ));
    let error = std::panic::catch_unwind(|| Pipeline::<(), ()>::new(invalid())).unwrap_err();
    assert_eq!(
        error.downcast_ref::<neotales_resilience::InvalidPolicy>(),
        Some(&neotales_resilience::InvalidPolicy::NestedHedge)
    );
}

//! Public-contract regressions for the independent review, with manual polling.
use neotales_resilience::{
    Bulkhead, Cancellation, CircuitBreaker, Class, Classified, Exec, ManualClock, Outcome,
    OutcomeKind, Pipeline, Policy, Reason,
};
use std::{
    cell::{Cell, RefCell},
    future::{Future, pending, poll_fn, ready},
    pin::pin,
    rc::Rc,
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};

#[derive(Clone, Default)]
struct Gate(Rc<Cell<bool>>);
impl Gate {
    fn wait(&self) -> impl Future<Output = ()> + use<> {
        let state = self.0.clone();
        poll_fn(move |_| {
            if state.get() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
    }
    fn open(&self) {
        self.0.set(true);
    }
}
struct DropCount(Rc<Cell<u32>>);
impl Drop for DropCount {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

#[test]
fn timer_after_empty_ordinary_drain_preserves_silent_success() {
    let armed = Cell::new(false);
    let samples = Cell::new(0);
    let starts = Cell::new(0);
    let drops = Rc::new(Cell::new(0));
    let pipeline = Pipeline::<(), ()>::new([
        Policy::timeout(Duration::from_secs(1)),
        Policy::hedge(2, Duration::ZERO).unwrap(),
    ]);
    let exec = Exec::new().idempotent();
    let mut run = pin!(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            let sibling = starts.get() == 2;
            let guard = DropCount(drops.clone());
            let armed = &armed;
            async move {
                let _guard = guard;
                // Neither branch wakes: the ordinary ready queue stays empty.
                poll_fn(move |_| {
                    if sibling && armed.get() {
                        Poll::Ready(Ok(()))
                    } else {
                        Poll::Pending
                    }
                })
                .await
            }
        },
        &exec,
        |_| Class::Unhandled,
        |_| {},
        || 0,
        |delay| {
            let armed = &armed;
            let samples = &samples;
            poll_fn(move |_| {
                if delay.is_zero() {
                    return Poll::Ready(());
                }
                if !armed.get() {
                    return Poll::Pending;
                }
                samples.set(samples.get() + 1);
                // Pending at the outer race and ordinary drain sample;
                // Ready at the immediately following interruption check.
                if samples.get() >= 3 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
        },
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert_eq!(starts.get(), 2);
    armed.set(true);
    let mut outcome = None;
    for _ in 0..3 {
        if let Poll::Ready(result) = run.as_mut().poll(&mut cx) {
            outcome = Some(result);
            break;
        }
    }
    let outcome = outcome.expect("bounded forced scan must finish");
    assert!(samples.get() >= 3);
    assert!(matches!(outcome, Outcome::Success { .. }));
    assert_eq!(outcome.attempts(), 2);
    assert_eq!(drops.get(), 2, "silent winner and pending loser cleaned up");
}

#[test]
fn first_hedge_poll_interrupt_scans_primary_before_clearing() {
    let timer = Gate::default();
    let polls = Cell::new(0);
    let drops = Rc::new(Cell::new(0));
    let pipeline = Pipeline::<(), ()>::new([
        Policy::timeout(Duration::from_secs(1)),
        Policy::hedge(2, Duration::ZERO).unwrap(),
    ]);
    let exec = Exec::new().idempotent();
    let mut run = pin!(pipeline.execute_async(
        |_| {
            let guard = DropCount(drops.clone());
            let timer = &timer;
            let polls = &polls;
            async move {
                let _guard = guard;
                poll_fn(move |_| {
                    polls.set(polls.get() + 1);
                    timer.open();
                    if polls.get() == 1 {
                        Poll::Pending
                    } else {
                        Poll::Ready(Ok(()))
                    }
                })
                .await
            }
        },
        &exec,
        |_| Class::Unhandled,
        |_| {},
        || 0,
        |_| timer.wait(),
    ));
    let Poll::Ready(outcome) = run.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("single started branch scan must finish");
    };
    assert!(matches!(outcome, Outcome::Success { .. }));
    assert_eq!(outcome.attempts(), 1);
    assert_eq!(drops.get(), 1);
}

#[test]
fn interrupted_pending_hedges_complete_scan_without_wake_loop() {
    const COUNT: u32 = 65;
    let cancel = Cancellation::new();
    let exec = Exec::new().idempotent().cancellation(&cancel);
    let pipeline = Pipeline::<(), ()>::new([Policy::hedge(COUNT, Duration::ZERO).unwrap()]);
    let starts = Cell::new(0);
    let polls = Cell::new(0);
    let drops = Rc::new(Cell::new(0));
    let mut run = pin!(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            let guard = DropCount(drops.clone());
            let polls = &polls;
            async move {
                let _guard = guard;
                poll_fn(move |_| {
                    polls.set(polls.get() + 1);
                    Poll::Pending
                })
                .await
            }
        },
        &exec,
        |_| Class::Unhandled,
        |_| {},
        || 0,
        |_| ready(()),
    ));
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..3 {
        assert!(run.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(starts.get(), COUNT);
    cancel.cancel();
    for tick in 0..3 {
        let previous = polls.get();
        let result = run.as_mut().poll(&mut cx);
        assert_eq!(polls.get() - previous, if tick < 2 { 32 } else { 1 });
        if tick < 2 {
            assert!(result.is_pending());
        } else {
            assert!(matches!(result, Poll::Ready(Outcome::Cancelled { .. })));
        }
    }
    assert_eq!(drops.get(), COUNT);
}

#[test]
fn cancellation_during_pending_hedge_poll_preserves_silent_success() {
    ordinary_hedge_interruption(false);
}

#[test]
fn timer_during_ordinary_hedge_error_preserves_silent_success() {
    ordinary_hedge_interruption(true);
}

fn ordinary_hedge_interruption(timer_interrupt: bool) {
    let cancel = Cancellation::new();
    let timer = Gate::default();
    let released = Cell::new(false);
    let starts = Cell::new(0);
    let drops = Rc::new(Cell::new(0));
    let pipeline = Pipeline::<(), ()>::new(if timer_interrupt {
        vec![
            Policy::timeout(Duration::from_secs(1)),
            Policy::hedge(2, Duration::ZERO).unwrap(),
        ]
    } else {
        vec![Policy::hedge(2, Duration::ZERO).unwrap()]
    });
    let exec = Exec::new().idempotent().cancellation(&cancel);
    let mut run = pin!(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            let primary = starts.get() == 1;
            let guard = DropCount(drops.clone());
            let released = &released;
            let cancel = &cancel;
            let timer = &timer;
            async move {
                let _guard = guard;
                poll_fn(move |cx| {
                    if !released.get() {
                        // Only the primary queues a wake. The sibling becomes
                        // ready silently, so only an all-started scan finds it.
                        if primary {
                            cx.waker().wake_by_ref();
                        }
                        return Poll::Pending;
                    }
                    if !primary {
                        return Poll::Ready(Ok(()));
                    }
                    if timer_interrupt {
                        timer.open();
                        Poll::Ready(Err(()))
                    } else {
                        cancel.cancel();
                        Poll::Pending
                    }
                })
                .await
            }
        },
        &exec,
        |_| Class::Unhandled,
        |_| {},
        || 0,
        |delay| {
            let wait = timer.wait();
            async move {
                if !delay.is_zero() {
                    wait.await;
                }
            }
        },
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert_eq!(starts.get(), 2);
    released.set(true);
    let mut result = None;
    for _ in 0..4 {
        if let Poll::Ready(outcome) = run.as_mut().poll(&mut cx) {
            result = Some(outcome);
            break;
        }
    }
    let outcome = result.expect("bounded interruption scan must finish");
    assert!(matches!(outcome, Outcome::Success { .. }));
    assert_eq!(outcome.attempts(), 2);
    assert_eq!(drops.get(), 2, "winner and loser cleaned up before return");
}

#[test]
fn timer_during_new_hedge_error_preserves_started_silent_success() {
    let timer = Gate::default();
    let starts = Cell::new(0);
    let drops = Rc::new(Cell::new(0));
    let pipeline = Pipeline::<(), ()>::new([
        Policy::timeout(Duration::from_secs(1)),
        Policy::hedge(2, Duration::ZERO).unwrap(),
    ]);
    let exec = Exec::new().idempotent();
    let mut run = pin!(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            let primary = starts.get() == 1;
            let timer = &timer;
            let guard = DropCount(drops.clone());
            async move {
                let _guard = guard;
                poll_fn(move |_| {
                    if !primary {
                        timer.open();
                        Poll::Ready(Err(()))
                    } else if timer.0.get() {
                        Poll::Ready(Ok(()))
                    } else {
                        Poll::Pending
                    }
                })
                .await
            }
        },
        &exec,
        |_| Class::Unhandled,
        |_| {},
        || 0,
        |delay| {
            let wait = timer.wait();
            async move {
                if !delay.is_zero() {
                    wait.await;
                }
            }
        },
    ));
    let mut cx = Context::from_waker(Waker::noop());
    let mut result = None;
    for _ in 0..4 {
        if let Poll::Ready(outcome) = run.as_mut().poll(&mut cx) {
            result = Some(outcome);
            break;
        }
    }
    let outcome = result.expect("bounded scan must finish");
    assert!(matches!(outcome, Outcome::Success { .. }));
    assert_eq!(outcome.attempts(), 2);
    assert_eq!(drops.get(), 2);
}

#[test]
fn sync_retry_sleep_propagates_inherited_deadline_owner() {
    use neotales_resilience::{Delay, RetryPolicy};
    let clock = Arc::new(ManualClock::new());
    let fallbacks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = fallbacks.clone();
    let pipeline = Pipeline::<(), ()>::new([
        Policy::timeout(Duration::from_secs(1)),
        Policy::fallback(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }),
        Policy::timeout(Duration::from_secs(10)),
        Policy::retry(RetryPolicy::new(2, Delay::fixed(Duration::from_millis(1))).unwrap()),
    ]);
    let exec = Exec::new().idempotent().clock(ManualClock::handle(&clock));
    let outcome = pipeline.execute(
        |_| Err(()),
        &exec,
        |_| Class::Handled,
        |_| {},
        || 0,
        |_| clock.advance(Duration::from_secs(2)),
    );
    assert!(matches!(outcome, Outcome::TimedOut { .. }));
    assert_eq!(fallbacks.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn competing_nested_async_timers_classify_at_most_once() {
    let timer = Gate::default();
    let pipeline = Pipeline::<(), ()>::new([
        Policy::timeout(Duration::from_secs(1)),
        Policy::timeout(Duration::from_secs(10)),
    ]);
    let calls = Cell::new(0);
    let exec = Exec::new();
    let mut run = pin!(pipeline.execute_async(
        |_| pending::<Result<(), ()>>(),
        &exec,
        |_| {
            calls.set(calls.get() + 1);
            Class::Handled
        },
        |_| {},
        || 0,
        |_| timer.wait(),
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut cx).is_pending());
    timer.open();
    assert!(matches!(
        run.as_mut().poll(&mut cx),
        Poll::Ready(Outcome::TimedOut { .. })
    ));
    assert!(
        calls.get() <= 1,
        "ancestor interruption owns classification"
    );
}

#[test]
fn inherited_timer_blocks_new_hedge_and_bulkhead_wake_ties() {
    for queued in [false, true] {
        let bulkhead = Bulkhead::new(1, 1);
        let held = bulkhead.try_acquire().unwrap();
        let pipeline = Pipeline::<(), ()>::new([
            Policy::timeout(Duration::from_secs(1)),
            if queued {
                Policy::bulkhead(bulkhead.clone())
            } else {
                Policy::hedge(2, Duration::from_millis(1)).unwrap()
            },
        ]);
        let timers = Gate::default();
        let starts = Cell::new(0);
        let exec = Exec::new().idempotent();
        let mut run = pin!(pipeline.execute_async(
            |_| {
                starts.set(starts.get() + 1);
                let extra = starts.get() > 1;
                poll_fn(move |_| {
                    if extra {
                        Poll::Ready(Ok(()))
                    } else {
                        Poll::Pending
                    }
                })
            },
            &exec,
            |_| Class::Handled,
            |_| {},
            || 0,
            |_| timers.wait(),
        ));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(run.as_mut().poll(&mut cx).is_pending());
        assert_eq!(starts.get(), u32::from(!queued));
        timers.open();
        drop(held);
        assert!(matches!(
            run.as_mut().poll(&mut cx),
            Poll::Ready(Outcome::TimedOut { .. })
        ));
        assert_eq!(starts.get(), u32::from(!queued));
        assert!(bulkhead.try_acquire().is_some());
    }
}

#[test]
fn cancellation_scans_past_first_error_for_second_ready_success() {
    let cancel = Cancellation::new();
    let exec = Exec::new().idempotent().cancellation(&cancel);
    let pipeline = Pipeline::<(), ()>::new([Policy::hedge(2, Duration::ZERO).unwrap()]);
    let gate = Gate::default();
    let starts = Cell::new(0);
    let drops = Rc::new(Cell::new(0));
    let at_terminal = Cell::new(None);
    let mut run = pin!(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            let success = starts.get() == 2;
            let wait = gate.wait();
            let guard = DropCount(drops.clone());
            async move {
                let _guard = guard;
                wait.await;
                if success { Ok(()) } else { Err(()) }
            }
        },
        &exec,
        |_| Class::Handled,
        |event| if event.reason == Reason::Completed {
            at_terminal.set(Some(drops.get()));
        },
        || 0,
        |_| ready(()),
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(run.as_mut().poll(&mut cx).is_pending());
    assert_eq!(starts.get(), 2);
    gate.open();
    cancel.cancel();
    assert!(matches!(
        run.as_mut().poll(&mut cx),
        Poll::Ready(Outcome::Success { .. })
    ));
    assert_eq!(starts.get(), 2);
    assert_eq!(drops.get(), 2);
    assert_eq!(at_terminal.get(), Some(2));
}

#[test]
fn cancellation_inside_an_error_poll_preserves_other_started_success() {
    let cancel = Cancellation::new();
    let exec = Exec::new().idempotent().cancellation(&cancel);
    let pipeline = Pipeline::<(), ()>::new([Policy::hedge(2, Duration::ZERO).unwrap()]);
    let released = Cell::new(false);
    let starts = Cell::new(0);
    let mut run = pin!(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            let success = starts.get() == 2;
            let released = &released;
            let cancel = &cancel;
            poll_fn(move |cx| {
                if released.get() {
                    if !success {
                        cancel.cancel();
                    }
                    Poll::Ready(if success { Ok(()) } else { Err(()) })
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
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
    released.set(true);
    let mut result = None;
    for _ in 0..3 {
        if let Poll::Ready(outcome) = run.as_mut().poll(&mut cx) {
            result = Some(outcome);
            break;
        }
    }
    assert!(matches!(result, Some(Outcome::Success { .. })));
    assert_eq!(starts.get(), 2);
}

#[test]
fn nested_timeout_credit_belongs_to_effective_owner_in_both_drivers() {
    for asynchronous in [false, true] {
        for outer_short in [false, true] {
            let clock = Arc::new(ManualClock::new());
            let exec = Exec::new().clock(ManualClock::handle(&clock));
            let pipeline = Pipeline::<(), ()>::new([
                Policy::timeout(Duration::from_secs(if outer_short { 1 } else { 10 })),
                Policy::fallback(|| Ok(())),
                Policy::timeout(Duration::from_secs(if outer_short { 10 } else { 1 })),
            ]);
            let classes = RefCell::new(Vec::new());
            let classify = |item: Classified<'_, ()>| {
                classes
                    .borrow_mut()
                    .push(matches!(item, Classified::TimedOut));
                Class::Handled
            };
            let operation = |flag: &neotales_resilience::CancelFlag<'_>| {
                clock.advance(Duration::from_secs(2));
                assert!(flag.is_timed_out());
                Err(())
            };
            let result = if asynchronous {
                let mut run = pin!(pipeline.execute_async(
                    |flag| ready(operation(flag)),
                    &exec,
                    classify,
                    |_| {},
                    || 0,
                    |_| pending::<()>(),
                ));
                let Poll::Ready(result) =
                    run.as_mut().poll(&mut Context::from_waker(Waker::noop()))
                else {
                    panic!("ready operation must finish");
                };
                result
            } else {
                pipeline.execute(operation, &exec, classify, |_| {}, || 0, |_| {})
            };
            assert_eq!(
                result.kind(),
                if outer_short {
                    OutcomeKind::TimedOut
                } else {
                    OutcomeKind::Success
                }
            );
            assert_eq!(
                *classes.borrow(),
                [true],
                "only the owning timeout classifies"
            );
        }
    }
}

#[test]
fn breaker_transition_and_terminal_sequences_match_in_both_drivers() {
    use OutcomeKind::{Failure, Rejected, Success, Transition};
    use Reason::{BreakerClosed, BreakerHalfOpen, BreakerOpen, Completed, HandledFailure};
    for asynchronous in [false, true] {
        let clock = Arc::new(ManualClock::new());
        let breaker =
            CircuitBreaker::with_clock(1, Duration::from_secs(1), ManualClock::handle(&clock))
                .unwrap();
        let pipeline = Pipeline::<(), ()>::new([Policy::breaker(breaker)]);
        let exec = Exec::new();
        let events = RefCell::new(Vec::new());
        for (advance, success) in [(false, false), (false, false), (true, false), (true, true)] {
            if advance {
                clock.advance(Duration::from_secs(1));
            }
            let observer = |event: &neotales_resilience::Event| {
                events.borrow_mut().push((event.outcome, event.reason));
            };
            if asynchronous {
                let mut run = pin!(pipeline.execute_async(
                    |_| ready(if success { Ok(()) } else { Err(()) }),
                    &exec,
                    |_| Class::Handled,
                    observer,
                    || 0,
                    |_| pending::<()>(),
                ));
                assert!(
                    run.as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_ready()
                );
            } else {
                let _ = pipeline.execute(
                    |_| if success { Ok(()) } else { Err(()) },
                    &exec,
                    |_| Class::Handled,
                    observer,
                    || 0,
                    |_| {},
                );
            }
        }
        assert_eq!(
            *events.borrow(),
            [
                (Transition, BreakerOpen),
                (Failure, HandledFailure),
                (Rejected, BreakerOpen),
                (Transition, BreakerHalfOpen),
                (Transition, BreakerOpen),
                (Failure, HandledFailure),
                (Transition, BreakerHalfOpen),
                (Transition, BreakerClosed),
                (Success, Completed),
            ]
        );
    }
}

#[test]
fn timer_becoming_ready_inside_first_leaf_poll_also_blocks_new_hedges() {
    let timer = Gate::default();
    let starts = Cell::new(0);
    let pipeline = Pipeline::<(), ()>::new([
        Policy::timeout(Duration::from_secs(1)),
        Policy::hedge(2, Duration::ZERO).unwrap(),
    ]);
    let exec = Exec::new().idempotent();
    let mut run = pin!(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            let extra = starts.get() > 1;
            let timer = timer.clone();
            poll_fn(move |_| {
                timer.open();
                if extra {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            })
        },
        &exec,
        |_| Class::Handled,
        |_| {},
        || 0,
        |delay| {
            let wait = timer.wait();
            async move {
                if !delay.is_zero() {
                    wait.await;
                }
            }
        },
    ));
    assert!(matches!(
        run.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Outcome::TimedOut { .. })
    ));
    assert_eq!(starts.get(), 1);
}

#[test]
fn nested_async_timers_classify_only_the_fired_owner_before_fallback() {
    for outer_short in [false, true] {
        let fired = Gate::default();
        let pending_timer = Gate::default();
        let pipeline = Pipeline::<(), ()>::new([
            Policy::timeout(Duration::from_secs(if outer_short { 1 } else { 10 })),
            Policy::fallback(|| Ok(())),
            Policy::timeout(Duration::from_secs(if outer_short { 10 } else { 1 })),
        ]);
        let timeouts = Cell::new(0);
        let exec = Exec::new();
        let mut run = pin!(pipeline.execute_async(
            |_| {
                fired.open();
                ready(Err(()))
            },
            &exec,
            |item| {
                if matches!(item, Classified::TimedOut) {
                    timeouts.set(timeouts.get() + 1);
                }
                Class::Handled
            },
            |_| {},
            || 0,
            |duration| if duration == Duration::from_secs(1) {
                fired.wait()
            } else {
                pending_timer.wait()
            },
        ));
        let Poll::Ready(outcome) = run.as_mut().poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("ready error/timer must settle");
        };
        assert_eq!(
            outcome.kind(),
            if outer_short {
                OutcomeKind::TimedOut
            } else {
                OutcomeKind::Success
            }
        );
        assert_eq!(
            timeouts.get(),
            1,
            "an inner timer cannot borrow ancestor credit"
        );
    }
}

#[test]
fn sustained_self_waking_hedges_bound_launches_ready_polls_and_cancel_scan() {
    const COUNT: u32 = 128;
    let pipeline = Pipeline::<(), ()>::new([Policy::hedge(COUNT, Duration::ZERO).unwrap()]);
    let cancel = Cancellation::new();
    let exec = Exec::new().idempotent().cancellation(&cancel);
    let starts = Cell::new(0);
    let polls = Cell::new(0);
    let drops = Rc::new(Cell::new(0));
    let released = Cell::new(false);
    let mut run = pin!(pipeline.execute_async(
        |_| {
            starts.set(starts.get() + 1);
            let winner = starts.get() == COUNT;
            let guard = DropCount(drops.clone());
            let ready = &released;
            let polls = &polls;
            async move {
                let _guard = guard;
                poll_fn(move |cx| {
                    polls.set(polls.get() + 1);
                    if ready.get() {
                        Poll::Ready(if winner { Ok(()) } else { Err(()) })
                    } else {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                })
                .await
            }
        },
        &exec,
        |_| Class::Handled,
        |_| {},
        || 0,
        |_| ready(()),
    ));
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..8 {
        let previous_starts = starts.get();
        let previous_polls = polls.get();
        assert!(run.as_mut().poll(&mut cx).is_pending());
        assert!(starts.get() - previous_starts <= 32);
        assert!(polls.get() - previous_polls <= 64);
        if previous_starts == COUNT {
            assert!(polls.get() - previous_polls <= 32);
        }
    }
    assert_eq!(starts.get(), COUNT);
    released.set(true);
    cancel.cancel();
    let mut outcome = None;
    for _ in 0..4 {
        let previous = polls.get();
        let polled = run.as_mut().poll(&mut cx);
        assert!(
            polls.get() - previous <= 32,
            "interruption scans also yield"
        );
        if let Poll::Ready(result) = polled {
            outcome = Some(result);
            break;
        }
    }
    assert!(matches!(outcome, Some(Outcome::Success { .. })));
    assert_eq!(starts.get(), COUNT);
    assert_eq!(drops.get(), COUNT);
}

//! One circuit breaker. The caller owns any map of partitions.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::{clock::Clock, invalid::InvalidPolicy, outcome::Reason, sync_util::lock};

/// Closed, open, or half-open.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BreakerState {
    /// Calls are admitted. Consecutive handled failures are counted.
    Closed,
    /// Calls are rejected and the operation is not invoked.
    Open,
    /// One probe is in flight or about to be admitted.
    HalfOpen,
}

#[derive(Debug)]
struct Inner {
    phase: Phase,
    consecutive: u32,
    opened_at: Option<Instant>,
    probe: bool,
    generation: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Closed,
    Open,
    HalfOpen,
}

impl Inner {
    const fn closed() -> Self {
        Self {
            phase: Phase::Closed,
            consecutive: 0,
            opened_at: None,
            probe: false,
            generation: 0,
        }
    }
}

/// A consecutive-failure circuit breaker.
///
/// Shared state is [`std::sync`]. One value is one breaker. The crate does not
/// grow a map of keys; the caller owns partitions and keeps that map bounded.
///
/// An open breaker returns [`crate::Outcome::Rejected`] and does not call the operation.
/// After the break duration, one half-open probe is admitted. A successful probe
/// closes the breaker. A handled failure on that probe opens it again. Caller
/// cancellation is not a failure and does not open the breaker.
#[derive(Clone)]
pub struct CircuitBreaker {
    inner: Arc<Mutex<Inner>>,
    clock: Arc<dyn Clock>,
    threshold: u32,
    break_for: Duration,
}

impl std::fmt::Debug for CircuitBreaker {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        output
            .debug_struct("CircuitBreaker")
            .field("state", &self.state())
            .field("threshold", &self.threshold)
            .field("break_for", &self.break_for)
            .finish_non_exhaustive()
    }
}

impl CircuitBreaker {
    /// Builds a breaker that opens after `threshold` consecutive handled failures
    /// and stays open for `break_for`.
    ///
    /// The clock is [`crate::SystemClock`].
    ///
    /// # Errors
    ///
    /// Returns [`InvalidPolicy::ZeroThreshold`] when `threshold` is zero.
    pub fn new(threshold: u32, break_for: Duration) -> Result<Self, InvalidPolicy> {
        Self::with_clock(threshold, break_for, Arc::new(crate::clock::SystemClock))
    }

    /// Like [`CircuitBreaker::new`], with a caller-supplied clock.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidPolicy::ZeroThreshold`] when `threshold` is zero.
    pub fn with_clock(
        threshold: u32,
        break_for: Duration,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, InvalidPolicy> {
        if threshold == 0 {
            return Err(InvalidPolicy::ZeroThreshold);
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(Inner::closed())),
            clock,
            threshold,
            break_for,
        })
    }

    /// Returns the current phase. A probe in flight is [`BreakerState::HalfOpen`].
    #[must_use]
    pub fn state(&self) -> BreakerState {
        match lock(&self.inner).phase {
            Phase::Closed => BreakerState::Closed,
            Phase::Open => BreakerState::Open,
            Phase::HalfOpen => BreakerState::HalfOpen,
        }
    }

    /// Admits an owned, non-cloneable call permit, or rejects while open/busy.
    /// Transition events are captured atomically with the state change.
    ///
    /// # Errors
    /// Returns [`BreakerRejected`] when no call may be admitted.
    pub fn try_admit(&self) -> Result<BreakerPermit, BreakerRejected> {
        let now = self.clock.now();
        let mut inner = lock(&self.inner);
        match inner.phase {
            Phase::Closed => Ok(self.guard(false, inner.generation, None)),
            Phase::Open => {
                let elapsed = inner
                    .opened_at
                    .is_some_and(|opened| now.saturating_duration_since(opened) >= self.break_for);
                if elapsed && !inner.probe {
                    inner.phase = Phase::HalfOpen;
                    inner.probe = true;
                    Ok(self.guard(true, inner.generation, Some(Reason::BreakerHalfOpen)))
                } else {
                    Err(BreakerRejected)
                }
            }
            Phase::HalfOpen => {
                if inner.probe {
                    Err(BreakerRejected)
                } else {
                    inner.probe = true;
                    Ok(self.guard(true, inner.generation, None))
                }
            }
        }
    }

    fn settle(&self, guard: &mut BreakerPermit, success: bool) -> Option<Reason> {
        let now = self.clock.now();
        guard.settled = true;
        let mut inner = lock(&self.inner);
        if guard.generation != inner.generation {
            return None;
        }
        if guard.probe {
            if inner.phase != Phase::HalfOpen {
                return None;
            }
            inner.probe = false;
        }
        if success {
            inner.consecutive = 0;
            if guard.probe {
                inner.phase = Phase::Closed;
                inner.opened_at = None;
                return Some(Reason::BreakerClosed);
            }
            return None;
        }
        inner.consecutive = inner.consecutive.saturating_add(1);
        if guard.probe || inner.consecutive >= self.threshold {
            inner.phase = Phase::Open;
            inner.opened_at = Some(now);
            inner.consecutive = 0;
            inner.generation = inner
                .generation
                .checked_add(1)
                .expect("breaker generation exhausted");
            return Some(Reason::BreakerOpen);
        }
        None
    }

    fn guard(&self, probe: bool, generation: u64, transition: Option<Reason>) -> BreakerPermit {
        BreakerPermit {
            breaker: self.clone(),
            probe,
            settled: false,
            generation,
            transition,
        }
    }
}

/// The breaker is open, or its half-open probe is already in flight.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub struct BreakerRejected;

impl std::fmt::Display for BreakerRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("circuit breaker rejected admission")
    }
}
impl std::error::Error for BreakerRejected {}

/// Owned admission. Settle once, or drop/ignore to release a probe neutrally.
///
/// Admission cannot be duplicated:
///
/// ```compile_fail
/// use neotales_resilience::CircuitBreaker;
/// use std::time::Duration;
/// let breaker = CircuitBreaker::new(1, Duration::ZERO).unwrap();
/// let permit = breaker.try_admit().unwrap();
/// let duplicate = permit.clone();
/// ```
#[derive(Debug)]
#[must_use = "settle the admission or drop it for neutral release"]
pub struct BreakerPermit {
    breaker: CircuitBreaker,
    probe: bool,
    settled: bool,
    generation: u64,
    transition: Option<Reason>,
}

impl BreakerPermit {
    /// Transition caused by this admission, not a later state snapshot.
    #[must_use]
    pub const fn transition(&self) -> Option<Reason> {
        self.transition
    }
    /// Whether this admission owns the half-open probe.
    #[must_use]
    pub const fn is_probe(&self) -> bool {
        self.probe
    }
    /// Settles a success; stale admissions have no effect.
    #[must_use]
    pub fn success(mut self) -> Option<Reason> {
        self.breaker.clone().settle(&mut self, true)
    }
    /// Settles a handled failure; stale admissions have no effect.
    #[must_use]
    pub fn failure(mut self) -> Option<Reason> {
        self.breaker.clone().settle(&mut self, false)
    }
    /// Releases neutrally, without counting a failure or emitting a transition.
    pub fn ignore(self) {}
}

impl Drop for BreakerPermit {
    fn drop(&mut self) {
        if self.probe && !self.settled {
            let mut inner = lock(&self.breaker.inner);
            if self.generation == inner.generation {
                inner.probe = false;
            }
        }
    }
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<BreakerPermit>();
};

#[cfg(test)]
mod tests {
    // An ancient probe cannot be kept alive through public consuming settlement;
    // construct it privately to exercise the generation defense in Drop itself.
    use super::*;
    #[test]
    fn stale_probe_drop_cannot_release_active_probe() {
        let breaker = CircuitBreaker::new(1, Duration::ZERO).unwrap();
        let _ = breaker.try_admit().unwrap().failure();
        let mut stale = breaker.try_admit().unwrap();
        // Retain the obsolete guard as if another epoch had already superseded it.
        stale.settled = true;
        assert_eq!(breaker.settle(&mut stale, false), Some(Reason::BreakerOpen));
        stale.settled = false;
        let active = breaker.try_admit().unwrap();
        drop(stale);
        assert!(breaker.try_admit().is_err());
        assert_eq!(active.success(), Some(Reason::BreakerClosed));
    }

    struct ReentrantClock {
        state: Mutex<Option<std::sync::Weak<Mutex<Inner>>>>,
        now: Instant,
    }
    impl Clock for ReentrantClock {
        fn now(&self) -> Instant {
            if let Some(state) = lock(&self.state)
                .as_ref()
                .and_then(std::sync::Weak::upgrade)
            {
                assert!(
                    state.try_lock().is_ok(),
                    "injected clock called under breaker lock"
                );
            }
            self.now
        }
    }
    #[test]
    fn admission_and_settlement_sample_injected_clock_outside_lock() {
        let clock = Arc::new(ReentrantClock {
            state: Mutex::new(None),
            now: Instant::now(),
        });
        let breaker = CircuitBreaker::with_clock(1, Duration::ZERO, clock.clone()).unwrap();
        *lock(&clock.state) = Some(Arc::downgrade(&breaker.inner));
        let _ = breaker.try_admit().unwrap().failure();
        let _ = breaker.try_admit().unwrap().success();
    }
}

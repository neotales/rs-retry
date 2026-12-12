//! An ordered list of policies. The first policy is the outermost.

use std::{fmt, future::Future, sync::Arc, time::Duration};

use neotales_retry::RetryPolicy;

use crate::{
    breaker::CircuitBreaker,
    bulkhead::Bulkhead,
    cancel::{CancelFlag, Cancellation},
    clock::{Clock, SystemClock},
    invalid::InvalidPolicy,
    limit::RateLimiter,
    outcome::{Class, Classified, Event, Outcome},
};

/// How an execution may differ from the defaults.
///
/// The default is not idempotent, not cancelled, and uses [`SystemClock`]. Retry
/// and hedging reject a call that is not marked idempotent, without starting the
/// operation.
#[derive(Clone)]
#[must_use]
pub struct Exec<'a> {
    idempotent: bool,
    cancellation: Option<&'a Cancellation>,
    clock: Arc<dyn Clock>,
}

impl Exec<'static> {
    /// A non-idempotent call on the system clock, with no caller cancellation.
    pub fn new() -> Self {
        Self {
            idempotent: false,
            cancellation: None,
            clock: Arc::new(SystemClock),
        }
    }
}

impl Default for Exec<'static> {
    fn default() -> Self {
        Self::new()
    }
}

impl Exec<'_> {
    /// Reports whether the caller has requested cancellation.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancellation_flag().is_cancelled()
    }

    /// Opts in to retry and hedging. Without this, those policies reject the call.
    pub fn idempotent(mut self) -> Self {
        self.idempotent = true;
        self
    }

    /// Replaces the clock. Breakers and rate limiters built with their own clock
    /// keep that clock; this one is what sync timeouts read.
    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Attaches a caller cancellation flag.
    ///
    /// A flag that is already set produces [`Outcome::Cancelled`] and does not
    /// start the operation. Cancellation is not a handled failure.
    pub fn cancellation(self, cancellation: &Cancellation) -> Exec<'_> {
        Exec {
            idempotent: self.idempotent,
            cancellation: Some(cancellation),
            clock: self.clock,
        }
    }

    pub(crate) fn is_idempotent(&self) -> bool {
        self.idempotent
    }

    pub(crate) fn cancellation_flag(&self) -> &Cancellation {
        self.cancellation.unwrap_or(&NEVER)
    }

    pub(crate) fn cancellation_option(&self) -> Option<&Cancellation> {
        self.cancellation
    }

    pub(crate) fn clock_ref(&self) -> &dyn Clock {
        self.clock.as_ref()
    }
}

impl fmt::Debug for Exec<'_> {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output
            .debug_struct("Exec")
            .field("idempotent", &self.idempotent)
            .field("cancelled", &self.cancellation_flag().is_cancelled())
            .finish_non_exhaustive()
    }
}

static NEVER: Cancellation = Cancellation::new();

/// One policy in a [`Pipeline`].
///
/// Build values with the constructors. The list order is the execution order:
/// the first policy is the outermost.
#[non_exhaustive]
#[must_use]
pub enum Policy<T, E> {
    /// Retry handled failures using a [`RetryPolicy`].
    Retry(RetryPolicy),
    /// A deadline. See [`Pipeline`] for which composition this participates in.
    Timeout(Duration),
    /// A consecutive-failure breaker. One value, not a map of keys.
    Breaker(CircuitBreaker),
    /// A concurrency limit with a bounded queue.
    Bulkhead(Bulkhead),
    /// A token bucket or a fixed window.
    RateLimit(RateLimiter),
    /// Async hedging. The synchronous API rejects this variant.
    Hedge(Hedge),
    /// A factory consulted once for a handled failure.
    Fallback(Fallback<T, E>),
}

/// Maximum number of hedge attempts, including the first, and the delay between them.
///
/// Constructed by [`Policy::hedge`]. The maximum is caller-supplied.
#[derive(Clone, Copy, Debug)]
pub struct Hedge {
    pub(crate) max: u32,
    pub(crate) delay: Duration,
}

type Factory<T, E> = Arc<dyn Fn() -> Result<T, E> + Send + Sync>;

/// Runs its factory once for a handled outcome. The factory receives no error;
/// its `Err` is not fed through this fallback again.
///
/// Factories are shared, non-blocking `Fn` callbacks. Executions may call the
/// same factory concurrently or reentrantly; the driver holds no factory lock.
pub struct Fallback<T, E> {
    pub(crate) factory: Factory<T, E>,
}

impl<T, E> Clone for Policy<T, E> {
    fn clone(&self) -> Self {
        match self {
            Self::Retry(value) => Self::Retry(*value),
            Self::Timeout(value) => Self::Timeout(*value),
            Self::Breaker(value) => Self::Breaker(value.clone()),
            Self::Bulkhead(value) => Self::Bulkhead(value.clone()),
            Self::RateLimit(value) => Self::RateLimit(value.clone()),
            Self::Hedge(value) => Self::Hedge(*value),
            Self::Fallback(value) => Self::Fallback(value.clone()),
        }
    }
}

impl<T, E> Clone for Fallback<T, E> {
    fn clone(&self) -> Self {
        Self {
            factory: std::sync::Arc::clone(&self.factory),
        }
    }
}

impl<T, E> fmt::Debug for Fallback<T, E> {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output.write_str("Fallback")
    }
}

impl<T, E> fmt::Debug for Policy<T, E> {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Retry(policy) => output.debug_tuple("Retry").field(policy).finish(),
            Self::Timeout(limit) => output.debug_tuple("Timeout").field(limit).finish(),
            Self::Breaker(breaker) => output.debug_tuple("Breaker").field(breaker).finish(),
            Self::Bulkhead(bulkhead) => output.debug_tuple("Bulkhead").field(bulkhead).finish(),
            Self::RateLimit(limiter) => output.debug_tuple("RateLimit").field(limiter).finish(),
            Self::Hedge(hedge) => output.debug_tuple("Hedge").field(hedge).finish(),
            Self::Fallback(fallback) => output.debug_tuple("Fallback").field(fallback).finish(),
        }
    }
}

impl<T, E> Policy<T, E> {
    /// Retries handled failures with `policy`.
    ///
    /// The call must be marked idempotent. Otherwise the policy rejects it and
    /// does not start the operation. Delays go through the sleeper passed to
    /// [`Pipeline::execute`] or [`Pipeline::execute_async`].
    pub fn retry(policy: RetryPolicy) -> Self {
        Self::Retry(policy)
    }

    /// A deadline of `limit`.
    ///
    /// On the async path the caller-supplied sleeper is the timer. When that
    /// sleeper finishes, the operation future is dropped, and that drop is the
    /// cancel. The outcome is [`Outcome::TimedOut`].
    ///
    /// On the sync path the policy does not kill a thread. It passes a
    /// [`CancelFlag`]. A blocking closure that ignores the flag runs to completion.
    /// An enclosing timeout prevents retry attempts after its deadline, but does
    /// not interrupt a caller-supplied retry sleeper.
    ///
    /// If the clock cannot represent `now + limit`, the deadline is immediately
    /// expired (fail closed), on both drivers. It is never silently disabled.
    pub fn timeout(limit: Duration) -> Self {
        Self::Timeout(limit)
    }

    /// Admits calls through `breaker`.
    pub fn breaker(breaker: CircuitBreaker) -> Self {
        Self::Breaker(breaker)
    }

    /// Admits calls through `bulkhead`.
    pub fn bulkhead(bulkhead: Bulkhead) -> Self {
        Self::Bulkhead(bulkhead)
    }

    /// Admits calls through `limiter`.
    pub fn rate_limit(limiter: RateLimiter) -> Self {
        Self::RateLimit(limiter)
    }

    /// Races up to `max_hedges` caller-built futures, including the first.
    ///
    /// Hedging is async only. A synchronous execution rejects it. An async
    /// execution rejects a call that was not marked idempotent, with zero attempts.
    /// The crate does not spawn threads. Losers are dropped when the first success
    /// wins.
    /// Launch work is bounded across the whole pipeline to 32 hedge branches per
    /// executor poll. Nested hedge layers are refused at pipeline construction;
    /// at most 1024 branches can be retained. Rejections stop the race; only
    /// handled failures/timeouts permit further branches.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidPolicy::ZeroHedges`] when `max_hedges` is zero, or
    /// [`InvalidPolicy::TooManyHedges`] above the resource bound of 1024.
    pub fn hedge(max_hedges: u32, delay: Duration) -> Result<Self, InvalidPolicy> {
        if max_hedges == 0 {
            return Err(InvalidPolicy::ZeroHedges);
        }
        if max_hedges > 1024 {
            return Err(InvalidPolicy::TooManyHedges);
        }
        Ok(Self::Hedge(Hedge {
            max: max_hedges,
            delay,
        }))
    }

    /// On a handled failure, calls `factory` once.
    /// A handled admission rejection may be replaced with zero leaf starts.
    /// Ordering matters: inside retry this sees each attempt; outside retry it
    /// sees only final exhaustion. An ancestor's observed deadline is not handled
    /// until it reaches its owning timeout.
    ///
    /// A successful factory result becomes success. A factory error stays a
    /// failure and is not passed through this fallback again. Unwinding observer
    /// panics are isolated as documented on [`Event`].
    pub fn fallback(factory: impl Fn() -> Result<T, E> + Send + Sync + 'static) -> Self {
        Self::Fallback(Fallback {
            factory: Arc::new(factory),
        })
    }
}

/// Policies applied from outermost to innermost.
///
/// The list is the composition. There is no fluent builder.
///
/// `[timeout, retry]` is `timeout(retry(operation))`: one deadline across every
/// retry. The async timeout drops the retry future when its sleeper finishes, so
/// a later attempt does not start.
///
/// `[retry, timeout]` is `retry(timeout(operation))`: each attempt gets its own
/// deadline. A timed-out attempt can be retried until the attempt cap is spent.
///
/// Execution rejects more than 64 policies with [`crate::Reason::PolicyDepthExceeded`]
/// before any admission or operation start, keeping recursive poll stacks bounded.
#[must_use]
pub struct Pipeline<T, E> {
    policies: Vec<Policy<T, E>>,
}

impl<T, E> Clone for Pipeline<T, E> {
    fn clone(&self) -> Self {
        Self {
            policies: self.policies.clone(),
        }
    }
}

impl<T, E> fmt::Debug for Pipeline<T, E> {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output
            .debug_struct("Pipeline")
            .field("policies", &self.policies)
            .finish()
    }
}

impl<T, E> Pipeline<T, E> {
    /// Runs with the system clock, no cancellation, no observer, randomized
    /// jitter and real thread sleeps. Retry/hedge still require explicit
    /// idempotency through [`Self::execute_sync_with`].
    pub fn execute_sync(
        &self,
        operation: impl FnMut(&CancelFlag<'_>) -> Result<T, E>,
        classifier: impl FnMut(Classified<'_, E>) -> Class,
    ) -> Outcome<T, E> {
        self.execute_sync_with(&Exec::default(), operation, classifier)
    }

    /// Runs with execution options and production sync defaults.
    pub fn execute_sync_with(
        &self,
        exec: &Exec<'_>,
        operation: impl FnMut(&CancelFlag<'_>) -> Result<T, E>,
        classifier: impl FnMut(Classified<'_, E>) -> Class,
    ) -> Outcome<T, E> {
        self.execute(
            operation,
            exec,
            classifier,
            |_| {},
            random_source(),
            std::thread::sleep,
        )
    }

    /// Runs async work with default execution options and the caller's timer.
    ///
    /// No timer is fabricated. Use [`Self::execute_async_with`] to opt in to
    /// idempotency, cancellation or a custom clock.
    /// The returned future is local (`!Send`). As with [`Self::execute_async`],
    /// already-started ready success wins interruption ties; completion or
    /// dropping the future drops all in-flight work and hedge losers.
    pub async fn execute_async_default<Fut, SleepFut>(
        &self,
        operation: impl FnMut(&CancelFlag<'_>) -> Fut,
        classifier: impl FnMut(Classified<'_, E>) -> Class,
        sleep: impl FnMut(Duration) -> SleepFut,
    ) -> Outcome<T, E>
    where
        Fut: Future<Output = Result<T, E>>,
        SleepFut: Future<Output = ()>,
    {
        self.execute_async_with(&Exec::default(), operation, classifier, sleep)
            .await
    }

    /// Runs with execution options, no observer and randomized jitter.
    ///
    /// The caller must supply a real async timer; no runtime or no-op timer is
    /// invented. Use [`Self::execute_async`] for custom telemetry and jitter.
    /// The returned future is local (`!Send`). As with [`Self::execute_async`],
    /// already-started ready success wins interruption ties; completion or
    /// dropping the future drops all in-flight work and hedge losers.
    pub async fn execute_async_with<Fut, SleepFut>(
        &self,
        exec: &Exec<'_>,
        operation: impl FnMut(&CancelFlag<'_>) -> Fut,
        classifier: impl FnMut(Classified<'_, E>) -> Class,
        sleep: impl FnMut(Duration) -> SleepFut,
    ) -> Outcome<T, E>
    where
        Fut: Future<Output = Result<T, E>>,
        SleepFut: Future<Output = ()>,
    {
        self.execute_async(operation, exec, classifier, |_| {}, random_source(), sleep)
            .await
    }

    /// Builds a pipeline. An empty list runs the operation once.
    ///
    /// # Panics
    /// Panics with [`InvalidPolicy::NestedHedge`] for multiple hedge layers.
    /// Use [`Self::try_new`] to handle invalid composition without unwinding.
    pub fn new(policies: impl IntoIterator<Item = Policy<T, E>>) -> Self {
        match Self::try_new(policies) {
            Ok(pipeline) => pipeline,
            Err(error) => std::panic::panic_any(error),
        }
    }
    /// Builds a validated pipeline without panicking.
    ///
    /// # Errors
    /// Returns [`InvalidPolicy::NestedHedge`] if more than one hedge layer exists.
    pub fn try_new(
        policies: impl IntoIterator<Item = Policy<T, E>>,
    ) -> Result<Self, InvalidPolicy> {
        let policies: Vec<_> = policies.into_iter().collect();
        if policies
            .iter()
            .filter(|policy| matches!(policy, Policy::Hedge(_)))
            .count()
            > 1
        {
            return Err(InvalidPolicy::NestedHedge);
        }
        Ok(Self { policies })
    }

    /// Reports whether hedging or fallback could bypass a single delivery result.
    #[must_use]
    pub fn contains_hedge_or_fallback(&self) -> bool {
        self.policies
            .iter()
            .any(|policy| matches!(policy, Policy::Hedge(_) | Policy::Fallback(_)))
    }

    /// Runs `operation` through the policies on this thread.
    ///
    /// `sleep` receives each retry or hedge delay. It is not a timeout timer: sync
    /// timeout only sets a [`CancelFlag`]. Pass [`std::thread::sleep`] for a real
    /// blocking wait. A sleeper that returns at once does not sleep, which is what
    /// tests use.
    ///
    /// `random` is consulted only by a jittered retry. `observer` is called with
    /// [`Event`] values. Unwinding observer panics are isolated, except for
    /// panicking panic-payload destructors; `panic = "abort"` cannot be caught.
    pub fn execute(
        &self,
        operation: impl FnMut(&CancelFlag<'_>) -> Result<T, E>,
        exec: &Exec<'_>,
        classifier: impl FnMut(Classified<'_, E>) -> Class,
        observer: impl FnMut(&Event),
        random: impl FnMut() -> u64,
        sleep: impl FnMut(Duration),
    ) -> Outcome<T, E> {
        crate::exec::run_sync(
            &self.policies,
            operation,
            exec,
            classifier,
            observer,
            random,
            sleep,
        )
    }

    /// Runs `operation` through the policies without blocking a thread.
    /// Returns a local, non-`Send` future. On interruption, already-started ready
    /// success wins, then caller cancellation, then timeout. No new work starts
    /// across a ready inherited timer barrier. Losers drop before final telemetry.
    ///
    /// `operation` is called once per attempt and must return a future the caller
    /// built. Hedging races those futures and drops the losers. It does not spawn
    /// threads.
    ///
    /// `sleep` is the timer for retry delays, hedge delays, and async timeouts.
    /// When a timeout's sleeper finishes, the in-flight operation future is
    /// dropped. That drop is the cancel, and the outcome is [`Outcome::TimedOut`]
    /// unless the caller already cancelled.
    pub async fn execute_async<Fut, SleepFut>(
        &self,
        operation: impl FnMut(&CancelFlag<'_>) -> Fut,
        exec: &Exec<'_>,
        classifier: impl FnMut(Classified<'_, E>) -> Class,
        observer: impl FnMut(&Event),
        random: impl FnMut() -> u64,
        sleep: impl FnMut(Duration) -> SleepFut,
    ) -> Outcome<T, E>
    where
        Fut: Future<Output = Result<T, E>>,
        SleepFut: Future<Output = ()>,
    {
        crate::exec::run_async(
            &self.policies,
            operation,
            exec,
            classifier,
            observer,
            random,
            sleep,
        )
        .await
    }
}

fn random_source() -> impl FnMut() -> u64 {
    use std::hash::BuildHasher;
    let seed = std::collections::hash_map::RandomState::new();
    let mut counter = 0_u64;
    move || {
        counter = counter.wrapping_add(1);
        seed.hash_one(counter)
    }
}

#[cfg(test)]
mod inspection_tests {
    use super::{Pipeline, Policy};
    use std::time::Duration;

    #[test]
    fn identifies_hedges_and_fallbacks_without_exposing_factories() {
        let empty = Pipeline::<(), ()>::new([]);
        assert!(!empty.contains_hedge_or_fallback());
        let timeout = Pipeline::<(), ()>::new([Policy::timeout(Duration::from_secs(1))]);
        assert!(!timeout.contains_hedge_or_fallback());
        let hedge = Pipeline::<(), ()>::new([Policy::hedge(2, Duration::ZERO).unwrap()]);
        assert!(hedge.contains_hedge_or_fallback());
        let fallback = Pipeline::<(), ()>::new([Policy::fallback(|| Ok(()))]);
        assert!(fallback.contains_hedge_or_fallback());
    }
}

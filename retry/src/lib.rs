//! An immutable retry policy with fixed, exponential, and jittered delays.
#![doc = include_str!("../README.md")]

use std::{
    error::Error,
    fmt,
    future::Future,
    panic::{self, AssertUnwindSafe},
    thread,
    time::{Duration, Instant},
};

/// How a retry policy spaces its waits.
///
/// The shape is chosen when the policy is built and never changes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Delay {
    /// Wait the same duration before every retry.
    Fixed(Duration),
    /// Start at `base` and double the wait after every retry, up to `max`.
    #[non_exhaustive]
    Exponential {
        /// The wait before the first retry.
        base: Duration,
        /// The longest wait the policy will ask for.
        max: Duration,
    },
    /// Decorrelated jitter: `min(max, random_between(base, previous * 3))`.
    ///
    /// The upper bound grows with the previous wait, which spreads retries from
    /// concurrent callers over time instead of synchronising them into a herd.
    /// The first wait is drawn from `base..=base * 3`.
    #[non_exhaustive]
    JitteredExponential {
        /// The floor of the first wait and of every later wait.
        base: Duration,
        /// The longest wait the policy will ask for.
        max: Duration,
    },
    /// Approximately uniform jitter from zero through the capped exponential ceiling.
    /// One-draw scaling cannot reach every point in ranges wider than 64 bits.
    #[non_exhaustive]
    FullJitter {
        /// The first ceiling.
        base: Duration,
        /// The maximum ceiling.
        max: Duration,
    },
}

impl Delay {
    /// A constant wait.
    #[must_use]
    pub const fn fixed(wait: Duration) -> Self {
        Self::Fixed(wait)
    }
    /// Doubling waits capped at `max`.
    #[must_use]
    pub const fn exponential(base: Duration, max: Duration) -> Self {
        Self::Exponential { base, max }
    }
    /// Decorrelated jitter, using one caller-provided random draw per wait.
    /// Scaling is approximate: ranges wider than 64 bits have unreachable points.
    /// Supply entropy in production; deterministic draws synchronize callers.
    #[must_use]
    pub const fn decorrelated_jitter(base: Duration, max: Duration) -> Self {
        Self::JitteredExponential { base, max }
    }
    /// Jitter from zero through the capped exponential ceiling, with the same
    /// one-draw approximate scaling as [`Self::decorrelated_jitter`].
    #[must_use]
    pub const fn full_jitter(base: Duration, max: Duration) -> Self {
        Self::FullJitter { base, max }
    }
    /// Computes the next wait from the previous one and the caller's random source.
    fn wait(self, previous: Option<Duration>, random: &mut impl FnMut() -> u64) -> Duration {
        match self {
            Self::Fixed(wait) => wait,
            Self::Exponential { base, max, .. } => {
                let wait = previous.map_or(base, |last| last.saturating_mul(2));
                wait.min(max)
            }
            Self::JitteredExponential { base, max, .. } => {
                let ceiling =
                    previous.map_or(base.saturating_mul(3), |last| last.saturating_mul(3));
                between(base, ceiling, random).min(max)
            }
            Self::FullJitter { .. } => unreachable!("full jitter uses independent ceiling state"),
        }
    }
}

/// Picks a duration in `low..=high` using `random`.
///
/// `low` is returned when the range is empty or inverted, so a caller-supplied
/// random source cannot make a wait shorter than the floor.
fn between(low: Duration, high: Duration, random: &mut impl FnMut() -> u64) -> Duration {
    let floor = low.as_nanos();
    let ceiling = high.as_nanos();
    if ceiling <= floor {
        return low;
    }
    // Split the product to avoid overflowing u128 for Duration's 94-bit range.
    // Multiply-high scaling avoids remainder bias. For ranges wider than the
    // source, at most 2^64 distinct points are reachable; preserve the upper
    // endpoint explicitly (the lower endpoint already maps exactly).
    let width = ceiling - floor + 1;
    let draw = u128::from(random());
    let offset = if draw == u128::from(u64::MAX) {
        width - 1
    } else {
        (width >> 64) * draw + (((width & u128::from(u64::MAX)) * draw) >> 64)
    };
    from_nanos(floor + offset)
}

/// Builds a duration from nanoseconds, clamping a count that will not fit.
fn from_nanos(nanos: u128) -> Duration {
    let nanos = nanos.min(Duration::MAX.as_nanos());
    Duration::new(
        u64::try_from(nanos / 1_000_000_000).expect("clamped seconds"),
        u32::try_from(nanos % 1_000_000_000).expect("subsecond nanos"),
    )
}

/// Isolates ordinary unwinding observer panics, not abort builds or panicking
/// payload destructors.
fn observe(on_retry: &mut impl FnMut(u32, Duration), attempt: u32, wait: Duration) {
    let _ = panic::catch_unwind(AssertUnwindSafe(|| on_retry(attempt, wait)));
}

fn default_random() -> u64 {
    use std::hash::BuildHasher;
    std::collections::hash_map::RandomState::new().hash_one(())
}

/// An immutable retry policy: an attempt cap, a delay shape, and an optional
/// elapsed budget.
///
/// The policy holds no state, no clock and no random source, so it is `Copy` and
/// cheap to clone. [`RetryPolicy::run_simple`] supplies randomized jitter;
/// injected runners take the operation, decisions, and effects per call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub struct RetryPolicy {
    max_attempts: u32,
    delay: Delay,
    budget: Option<Duration>,
}

/// Reusable backoff state, independent of any server-specified minimum wait.
#[derive(Clone, Debug, Eq, PartialEq)]
#[must_use]
pub struct DelaySequence {
    delay: Delay,
    previous: Option<Duration>,
}

impl DelaySequence {
    /// Computes the next delay, consulting the source only for jitter.
    pub fn next_delay(&mut self, mut random: impl FnMut() -> u64) -> Duration {
        if let Delay::FullJitter { base, max, .. } = self.delay {
            let ceiling = self
                .previous
                .map_or(base, |last| last.saturating_mul(2))
                .min(max);
            self.previous = Some(ceiling);
            between(Duration::ZERO, ceiling, &mut random)
        } else {
            let wait = self.delay.wait(self.previous, &mut random);
            self.previous = Some(wait);
            wait
        }
    }
}

/// Per-failure decision, subordinate to the attempt cap and elapsed budget.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub enum RetryDecision {
    /// Return this error immediately.
    Stop,
    /// Use the computed policy delay.
    Retry,
    /// Wait at least this long, without changing the backoff state.
    RetryAfter(Duration),
}

/// The outcome and number of attempts of an execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub struct RetryReport<T> {
    /// The operation's final outcome, returned intact.
    pub outcome: T,
    /// Number of started attempts, including the first.
    pub attempts: u32,
}

/// Per-call effects. Defaults to thread sleeping, no observer, and randomized draws.
///
/// The default uses the standard library's randomly seeded hasher (not a
/// cryptographic promise). Inject draws with [`Self::with_random`] for reproducible
/// tests or a stronger randomness contract.
#[derive(Clone, Debug)]
#[must_use]
pub struct RetryOptions<R = fn() -> u64, S = fn(Duration), O = fn(u32, Duration)> {
    random: R,
    sleep: S,
    observer: O,
}

impl Default for RetryOptions {
    fn default() -> Self {
        Self {
            random: default_random,
            sleep: thread::sleep,
            observer: |_, _| {},
        }
    }
}

impl<R, S, O> RetryOptions<R, S, O> {
    /// Replaces the random source.
    pub fn with_random<N>(self, random: N) -> RetryOptions<N, S, O> {
        RetryOptions {
            random,
            sleep: self.sleep,
            observer: self.observer,
        }
    }

    /// Replaces the sleeper (which may return a future for async runs).
    pub fn with_sleeper<N>(self, sleep: N) -> RetryOptions<R, N, O> {
        RetryOptions {
            random: self.random,
            sleep,
            observer: self.observer,
        }
    }

    /// Replaces the retry observer. An event means a wait was scheduled, not that
    /// the next attempt started. Panic hooks still run for caught unwinding panics.
    pub fn with_observer<N>(self, observer: N) -> RetryOptions<R, S, N> {
        RetryOptions {
            random: self.random,
            sleep: self.sleep,
            observer,
        }
    }
}

// The same decision state drives synchronous and asynchronous executions.
struct Cursor {
    policy: RetryPolicy,
    started: Option<Instant>,
    attempts: u32,
    delays: DelaySequence,
}

impl Cursor {
    fn new(policy: RetryPolicy) -> Self {
        Self {
            policy,
            started: policy.budget.map(|_| Instant::now()),
            attempts: 0,
            delays: policy.delays(),
        }
    }

    fn spent(&self) -> bool {
        self.started
            .is_some_and(|started| self.policy.budget_spent(started))
    }

    fn start_attempt(&mut self) {
        self.attempts += 1;
    }

    fn wait<E>(
        &mut self,
        error: &E,
        retry_if: &mut impl FnMut(&E) -> bool,
        random: &mut impl FnMut() -> u64,
    ) -> Option<Duration> {
        if self.attempts >= self.policy.max_attempts || !retry_if(error) || self.spent() {
            return None;
        }
        let wait = self.delays.next_delay(random);
        self.fits(wait).then_some(wait)
    }

    fn fits(&self, wait: Duration) -> bool {
        self.policy.budget.is_none_or(|budget| {
            self.started
                .expect("budget has a start")
                .elapsed()
                .saturating_add(wait)
                < budget
        })
    }

    fn decide<E>(
        &mut self,
        error: &E,
        decision: &mut impl FnMut(&E, u32, Duration) -> RetryDecision,
        random: &mut impl FnMut() -> u64,
    ) -> Option<Duration> {
        if self.attempts >= self.policy.max_attempts || self.spent() {
            return None;
        }
        let delay = self.delays.next_delay(random);
        let wait = match decision(error, self.attempts, delay) {
            RetryDecision::Stop => return None,
            RetryDecision::Retry => delay,
            RetryDecision::RetryAfter(minimum) => delay.max(minimum),
        };
        self.fits(wait).then_some(wait)
    }
}

/// A policy was built with a value that cannot be used.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RetryPolicyError {
    /// An execution must allow its initial attempt.
    ZeroAttempts,
    /// A capped schedule cannot have a maximum below its base.
    #[non_exhaustive]
    MaxBelowBase {
        /// Configured base.
        base: Duration,
        /// Configured maximum.
        max: Duration,
    },
}

impl fmt::Display for RetryPolicyError {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroAttempts => output.write_str("retry policy needs at least one attempt"),
            Self::MaxBelowBase { .. } => output.write_str("retry maximum must not be below base"),
        }
    }
}

impl Error for RetryPolicyError {}

impl RetryPolicy {
    /// Builds a policy that makes at most `max_attempts` attempts, counting the
    /// first try.
    ///
    /// `1` means the operation is tried once and never retried.
    ///
    /// # Errors
    ///
    /// Returns [`RetryPolicyError`] for zero attempts or a maximum below base.
    pub fn new(max_attempts: u32, delay: Delay) -> Result<Self, RetryPolicyError> {
        if max_attempts == 0 {
            return Err(RetryPolicyError::ZeroAttempts);
        }
        match delay {
            Delay::Exponential { base, max, .. }
            | Delay::JitteredExponential { base, max, .. }
            | Delay::FullJitter { base, max, .. }
                if max < base =>
            {
                return Err(RetryPolicyError::MaxBelowBase { base, max });
            }
            _ => {}
        }
        Ok(Self {
            max_attempts,
            delay,
            budget: None,
        })
    }

    /// Starts independent backoff state for this validated policy.
    pub fn delays(&self) -> DelaySequence {
        DelaySequence {
            delay: self.delay,
            previous: None,
        }
    }

    /// Short synchronous entry point with thread sleeping and no observer.
    ///
    /// Uses randomized, non-cryptographic jitter. Inject a source for deterministic
    /// tests or stronger entropy requirements.
    ///
    /// # Errors
    /// Returns the operation's final error unchanged.
    pub fn run_simple<T, E>(
        &self,
        operation: impl FnMut() -> Result<T, E>,
        retry_if: impl FnMut(&E) -> bool,
    ) -> Result<T, E> {
        self.run(operation, retry_if, default_random)
    }

    /// Runs with named effects and reports the final outcome and attempt count.
    pub fn run_report<T, E, R, S, O>(
        &self,
        operation: impl FnMut() -> Result<T, E>,
        decision: impl FnMut(&E, u32, Duration) -> RetryDecision,
        options: RetryOptions<R, S, O>,
    ) -> RetryReport<Result<T, E>>
    where
        R: FnMut() -> u64,
        S: FnMut(Duration),
        O: FnMut(u32, Duration),
    {
        self.run_with_decision(
            operation,
            decision,
            options.random,
            options.sleep,
            options.observer,
        )
    }

    /// Async counterpart of [`Self::run_report`], with a future-returning sleeper.
    pub async fn run_async_report<T, E, R, S, O, Attempt, Waiting>(
        &self,
        operation: impl FnMut() -> Attempt,
        decision: impl FnMut(&E, u32, Duration) -> RetryDecision,
        options: RetryOptions<R, S, O>,
    ) -> RetryReport<Result<T, E>>
    where
        R: FnMut() -> u64,
        S: FnMut(Duration) -> Waiting,
        O: FnMut(u32, Duration),
        Attempt: Future<Output = Result<T, E>>,
        Waiting: Future<Output = ()>,
    {
        self.run_async_with_decision(
            operation,
            decision,
            options.random,
            options.sleep,
            options.observer,
        )
        .await
    }

    /// Runs with injected effects and a per-error decision, reporting attempts.
    ///
    /// The hook receives the borrowed error, failed 1-based attempt, and policy
    /// delay. Server minimums do not feed back into backoff state. Observers
    /// isolate ordinary unwinding panics, not aborts or panicking destructors.
    pub fn run_with_decision<T, E>(
        &self,
        mut operation: impl FnMut() -> Result<T, E>,
        mut decision: impl FnMut(&E, u32, Duration) -> RetryDecision,
        mut random: impl FnMut() -> u64,
        mut sleep: impl FnMut(Duration),
        mut observer: impl FnMut(u32, Duration),
    ) -> RetryReport<Result<T, E>> {
        let mut cursor = Cursor::new(*self);
        let outcome = loop {
            cursor.start_attempt();
            match operation() {
                Ok(value) => break Ok(value),
                Err(error) => {
                    let Some(wait) = cursor.decide(&error, &mut decision, &mut random) else {
                        break Err(error);
                    };
                    observe(&mut observer, cursor.attempts, wait);
                    sleep(wait);
                    if cursor.spent() {
                        break Err(error);
                    }
                }
            }
        };
        RetryReport {
            outcome,
            attempts: cursor.attempts,
        }
    }

    /// Async decision runner with the same rules as [`Self::run_with_decision`].
    /// Dropping the future cancels waiting; no work is spawned.
    pub async fn run_async_with_decision<T, E, Attempt, Waiting>(
        &self,
        mut operation: impl FnMut() -> Attempt,
        mut decision: impl FnMut(&E, u32, Duration) -> RetryDecision,
        mut random: impl FnMut() -> u64,
        mut sleep: impl FnMut(Duration) -> Waiting,
        mut observer: impl FnMut(u32, Duration),
    ) -> RetryReport<Result<T, E>>
    where
        Attempt: Future<Output = Result<T, E>>,
        Waiting: Future<Output = ()>,
    {
        let mut cursor = Cursor::new(*self);
        let outcome = loop {
            cursor.start_attempt();
            match operation().await {
                Ok(value) => break Ok(value),
                Err(error) => {
                    let Some(wait) = cursor.decide(&error, &mut decision, &mut random) else {
                        break Err(error);
                    };
                    observe(&mut observer, cursor.attempts, wait);
                    sleep(wait).await;
                    if cursor.spent() {
                        break Err(error);
                    }
                }
            }
        };
        RetryReport {
            outcome,
            attempts: cursor.attempts,
        }
    }

    /// Sets an elapsed-time budget, measured from the start of a run.
    ///
    /// The budget is monotonic elapsed time read from [`std::time::Instant`], so it does
    /// not depend on the sleeper. A sleeper that returns without waiting still
    /// spends real time, and one that waits longer than asked spends that longer
    /// time too. The first attempt always starts, even when the budget is zero;
    /// the budget only refuses later attempts.
    ///
    /// Once the budget is gone the policy returns the last error instead of
    /// starting another attempt or scheduling another wait. It never cancels a
    /// wait or an attempt already in flight.
    pub const fn with_budget(mut self, budget: Duration) -> Self {
        self.budget = Some(budget);
        self
    }

    /// Runs `operation`, retrying while `retry_if` accepts the error.
    ///
    /// The operation is called at most `max_attempts` times. When `retry_if`
    /// returns `false`, or the attempt cap or elapsed budget is spent, the
    /// operation's last error is returned unchanged rather than wrapped.
    ///
    /// `random` is consulted only by jittered schedules, once per
    /// wait. The returned `u64` is treated as uniform over `0..=u64::MAX` and
    /// scaled into the chosen range, so a caller cannot shape the
    /// distribution beyond choosing the source. A fixed or exponential policy
    /// ignores the value entirely and never calls the closure, but the argument is
    /// still required so the signature does not depend on the delay shape.
    ///
    /// Waits go through [`std::thread::sleep`]. Use
    /// [`RetryPolicy::run_with_sleeper`] to record or replace them.
    ///
    /// # Errors
    ///
    /// Returns the operation's own error: the first refused error, or the last
    /// error once the attempt cap or the budget is spent.
    pub fn run<T, E>(
        &self,
        operation: impl FnMut() -> Result<T, E>,
        retry_if: impl FnMut(&E) -> bool,
        random: impl FnMut() -> u64,
    ) -> Result<T, E> {
        self.run_with_sleeper_and_observer(operation, retry_if, random, thread::sleep, |_, _| {})
    }

    /// Like [`RetryPolicy::run`], but calls `on_retry` before each wait.
    ///
    /// The observer receives the number of the attempt that just failed, where
    /// the first try is `1`, and the wait about to start. It runs after the
    /// error has been accepted for another attempt and before the wait begins,
    /// so it is not called for a successful attempt, a refused error, or the
    /// final attempt.
    ///
    /// An ordinary unwinding panic (not aborts or panicking payload destructors)
    /// from `on_retry` is caught and discarded; it does not change the
    /// result and does not stop the retry.
    ///
    /// # Errors
    ///
    /// Returns the operation's own error, exactly as [`RetryPolicy::run`] does.
    pub fn run_with_observer<T, E>(
        &self,
        operation: impl FnMut() -> Result<T, E>,
        retry_if: impl FnMut(&E) -> bool,
        random: impl FnMut() -> u64,
        on_retry: impl FnMut(u32, Duration),
    ) -> Result<T, E> {
        self.run_with_sleeper_and_observer(operation, retry_if, random, thread::sleep, on_retry)
    }

    /// Like [`RetryPolicy::run`], but with a caller-supplied sleeper.
    ///
    /// The sleeper receives each wait the policy has chosen. It is not called
    /// for a successful attempt, a refused error, or the final attempt.
    ///
    /// # Errors
    ///
    /// Returns the operation's own error, exactly as [`RetryPolicy::run`] does.
    pub fn run_with_sleeper<T, E>(
        &self,
        operation: impl FnMut() -> Result<T, E>,
        retry_if: impl FnMut(&E) -> bool,
        random: impl FnMut() -> u64,
        sleep: impl FnMut(Duration),
    ) -> Result<T, E> {
        self.run_with_sleeper_and_observer(operation, retry_if, random, sleep, |_, _| {})
    }

    /// Like [`RetryPolicy::run_with_sleeper`], but calls `on_retry` before each
    /// wait.
    ///
    /// The observer receives the number of the attempt that just failed, where
    /// the first try is `1`, and the wait about to start. It is called before
    /// the sleeper, and only when another attempt will follow.
    ///
    /// An ordinary unwinding panic (not aborts or panicking payload destructors)
    /// from `on_retry` is caught and discarded; it does not change the
    /// result, skip the wait, or stop the retry.
    ///
    /// # Errors
    ///
    /// Returns the operation's own error, exactly as [`RetryPolicy::run`] does.
    pub fn run_with_sleeper_and_observer<T, E>(
        &self,
        mut operation: impl FnMut() -> Result<T, E>,
        mut retry_if: impl FnMut(&E) -> bool,
        mut random: impl FnMut() -> u64,
        mut sleep: impl FnMut(Duration),
        mut on_retry: impl FnMut(u32, Duration),
    ) -> Result<T, E> {
        let mut cursor = Cursor::new(*self);
        let mut waiting_on = None;
        loop {
            // A wait that crossed the deadline must not be followed by another
            // attempt, even though the wait itself was allowed to finish.
            if let Some(error) = waiting_on.take()
                && cursor.spent()
            {
                return Err(error);
            }
            cursor.start_attempt();
            match operation() {
                Ok(value) => return Ok(value),
                Err(error) => {
                    let Some(wait) = cursor.wait(&error, &mut retry_if, &mut random) else {
                        return Err(error);
                    };
                    waiting_on = Some(error);
                    observe(&mut on_retry, cursor.attempts, wait);
                    sleep(wait);
                }
            }
        }
    }

    /// Runs an asynchronous `operation`, retrying like [`RetryPolicy::run`].
    ///
    /// The crate has no runtime: `operation` and `sleep` return whatever futures
    /// the caller's executor drives. `sleep` is called with each chosen wait and
    /// the returned future is awaited. Nothing is spawned, so dropping the future
    /// returned by this method is how a caller stops waiting.
    ///
    /// # Errors
    ///
    /// Returns the operation's own error, exactly as [`RetryPolicy::run`] does.
    pub async fn run_async<T, E, Operation, Attempt, Retry, Random, Sleep, Waiting>(
        &self,
        operation: Operation,
        retry_if: Retry,
        random: Random,
        sleep: Sleep,
    ) -> Result<T, E>
    where
        Operation: FnMut() -> Attempt,
        Attempt: Future<Output = Result<T, E>>,
        Retry: FnMut(&E) -> bool,
        Random: FnMut() -> u64,
        Sleep: FnMut(Duration) -> Waiting,
        Waiting: Future<Output = ()>,
    {
        self.run_async_with_observer(operation, retry_if, random, sleep, |_, _| {})
            .await
    }

    /// Like [`RetryPolicy::run_async`], but calls `on_retry` before each wait.
    ///
    /// The observer receives the number of the attempt that just failed, where
    /// the first try is `1`, and the wait about to start. It is called before
    /// the sleeper future is created, and only when another attempt will follow.
    ///
    /// An ordinary unwinding panic (not aborts or panicking payload destructors)
    /// from `on_retry` is caught and discarded; it does not change the
    /// result, skip the wait, or stop the retry.
    ///
    /// # Errors
    ///
    /// Returns the operation's own error, exactly as [`RetryPolicy::run`] does.
    pub async fn run_async_with_observer<
        T,
        E,
        Operation,
        Attempt,
        Retry,
        Random,
        Sleep,
        Waiting,
        Observer,
    >(
        &self,
        operation: Operation,
        retry_if: Retry,
        random: Random,
        sleep: Sleep,
        on_retry: Observer,
    ) -> Result<T, E>
    where
        Operation: FnMut() -> Attempt,
        Attempt: Future<Output = Result<T, E>>,
        Retry: FnMut(&E) -> bool,
        Random: FnMut() -> u64,
        Sleep: FnMut(Duration) -> Waiting,
        Waiting: Future<Output = ()>,
        Observer: FnMut(u32, Duration),
    {
        self.run_async_with_checkpoint(operation, retry_if, random, sleep, on_retry, || {
            std::future::ready(())
        })
        .await
    }

    /// Like [`RetryPolicy::run_async_with_observer`], but awaits `checkpoint`
    /// after every retry wait and before considering the next attempt.
    ///
    /// A checkpoint can yield to an enclosing cancellation or deadline race.
    /// This is a supported advanced API for sibling and custom runners.
    /// It is not called before the first attempt, and a pending checkpoint is
    /// dropped when the returned future is dropped.
    ///
    /// # Errors
    ///
    /// Returns the operation's error with the same semantics as
    /// [`RetryPolicy::run_async`].
    pub async fn run_async_with_checkpoint<
        T,
        E,
        Operation,
        Attempt,
        Retry,
        Random,
        Sleep,
        Waiting,
        Observer,
        Checkpoint,
        CheckpointFuture,
    >(
        &self,
        mut operation: Operation,
        mut retry_if: Retry,
        mut random: Random,
        mut sleep: Sleep,
        mut on_retry: Observer,
        mut checkpoint: Checkpoint,
    ) -> Result<T, E>
    where
        Operation: FnMut() -> Attempt,
        Attempt: Future<Output = Result<T, E>>,
        Retry: FnMut(&E) -> bool,
        Random: FnMut() -> u64,
        Sleep: FnMut(Duration) -> Waiting,
        Waiting: Future<Output = ()>,
        Observer: FnMut(u32, Duration),
        Checkpoint: FnMut() -> CheckpointFuture,
        CheckpointFuture: Future<Output = ()>,
    {
        let mut cursor = Cursor::new(*self);
        let mut waiting_on = None;
        loop {
            // A wait that crossed the deadline must not be followed by another
            // attempt, even though the wait itself was allowed to finish.
            if let Some(error) = waiting_on.take()
                && cursor.spent()
            {
                return Err(error);
            }
            cursor.start_attempt();
            match operation().await {
                Ok(value) => return Ok(value),
                Err(error) => {
                    let Some(wait) = cursor.wait(&error, &mut retry_if, &mut random) else {
                        return Err(error);
                    };
                    waiting_on = Some(error);
                    observe(&mut on_retry, cursor.attempts, wait);
                    sleep(wait).await;
                    checkpoint().await;
                }
            }
        }
    }

    /// Reports whether the elapsed budget has run out.
    fn budget_spent(&self, started: Instant) -> bool {
        self.budget
            .is_some_and(|budget| started.elapsed() >= budget)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::{Cell, RefCell},
        future::Future,
        pin::pin,
        task::{Context, Poll, Waker},
        time::Duration,
    };

    use super::{Delay, RetryPolicy, RetryPolicyError};

    const ONE_MS: Duration = Duration::from_millis(1);

    /// An error that proves the policy returns the exact value it was given.
    #[derive(Debug, Eq, PartialEq)]
    struct AttemptError(u32);

    fn policy(attempts: u32, delay: Delay) -> RetryPolicy {
        RetryPolicy::new(attempts, delay).expect("a policy with attempts")
    }

    #[test]
    fn zero_attempts_is_rejected_by_the_constructor() {
        assert_eq!(
            RetryPolicy::new(0, Delay::fixed(ONE_MS)),
            Err(RetryPolicyError::ZeroAttempts)
        );
        assert!(RetryPolicy::new(1, Delay::fixed(ONE_MS)).is_ok());
    }

    #[test]
    fn a_first_try_success_does_not_sleep() {
        let attempts = Cell::new(0_u32);
        let waits = RefCell::new(Vec::new());
        let result: Result<&str, &str> = policy(3, Delay::fixed(ONE_MS)).run_with_sleeper(
            || {
                attempts.set(attempts.get() + 1);
                Ok("done")
            },
            |_| true,
            || 0,
            |wait| waits.borrow_mut().push(wait),
        );
        assert_eq!(result, Ok("done"));
        assert_eq!(attempts.get(), 1);
        assert!(waits.borrow().is_empty());
    }

    #[test]
    fn a_retry_then_success_sleeps_the_expected_delays() {
        let attempts = Cell::new(0_u32);
        let waits = RefCell::new(Vec::new());
        let result: Result<&str, AttemptError> = policy(3, Delay::fixed(Duration::from_millis(10)))
            .run_with_sleeper(
                || {
                    attempts.set(attempts.get() + 1);
                    let attempt = attempts.get();
                    if attempt < 3 {
                        Err(AttemptError(attempt))
                    } else {
                        Ok("done")
                    }
                },
                |_| true,
                || 0,
                |wait| waits.borrow_mut().push(wait),
            );
        assert_eq!(result, Ok("done"));
        assert_eq!(attempts.get(), 3);
        assert_eq!(*waits.borrow(), [Duration::from_millis(10); 2]);
    }

    #[test]
    fn the_observer_sees_each_retry_before_the_sleeper() {
        let attempts = Cell::new(0_u32);
        let sleeps = Cell::new(0_u32);
        let observations = RefCell::new(Vec::new());
        let result: Result<&str, AttemptError> = policy(
            4,
            Delay::exponential(Duration::from_millis(10), Duration::from_millis(100)),
        )
        .run_with_sleeper_and_observer(
            || {
                attempts.set(attempts.get() + 1);
                let attempt = attempts.get();
                if attempt < 3 {
                    Err(AttemptError(attempt))
                } else {
                    Ok("done")
                }
            },
            |_| true,
            || 0,
            |_| sleeps.set(sleeps.get() + 1),
            // Record how many waits had started, so the assertions show the
            // observer ran before the sleeper rather than only at some point.
            |attempt, wait| {
                observations
                    .borrow_mut()
                    .push((attempt, wait, sleeps.get()));
            },
        );
        assert_eq!(result, Ok("done"));
        assert_eq!(attempts.get(), 3);
        assert_eq!(
            *observations.borrow(),
            [
                (1, Duration::from_millis(10), 0),
                (2, Duration::from_millis(20), 1),
            ]
        );
        assert_eq!(sleeps.get(), 2);
    }

    #[test]
    fn a_panicking_observer_does_not_change_the_result() {
        let attempts = Cell::new(0_u32);
        let waits = RefCell::new(Vec::new());
        let result: Result<&str, AttemptError> = policy(3, Delay::fixed(ONE_MS))
            .run_with_sleeper_and_observer(
                || {
                    attempts.set(attempts.get() + 1);
                    let attempt = attempts.get();
                    if attempt < 2 {
                        Err(AttemptError(attempt))
                    } else {
                        Ok("done")
                    }
                },
                |_| true,
                || 0,
                |wait| waits.borrow_mut().push(wait),
                |_, _| panic!("an observer must not change the result"),
            );
        assert_eq!(result, Ok("done"));
        assert_eq!(attempts.get(), 2);
        assert_eq!(*waits.borrow(), [ONE_MS]);
    }

    #[test]
    fn a_refused_error_does_not_sleep() {
        let attempts = Cell::new(0_u32);
        let waits = RefCell::new(Vec::new());
        let result: Result<(), &str> = policy(5, Delay::fixed(ONE_MS)).run_with_sleeper(
            || {
                attempts.set(attempts.get() + 1);
                Err("refused")
            },
            |error| *error != "refused",
            || 0,
            |wait| waits.borrow_mut().push(wait),
        );
        assert_eq!(result, Err("refused"));
        assert_eq!(attempts.get(), 1);
        assert!(waits.borrow().is_empty());
    }

    #[test]
    fn the_attempt_cap_returns_the_last_error_unchanged() {
        let attempts = Cell::new(0_u32);
        let waits = RefCell::new(Vec::new());
        let result = policy(3, Delay::fixed(ONE_MS)).run_with_sleeper(
            || {
                attempts.set(attempts.get() + 1);
                Err::<(), _>(AttemptError(attempts.get()))
            },
            |_| true,
            || 0,
            |wait| waits.borrow_mut().push(wait),
        );
        assert_eq!(result, Err(AttemptError(3)));
        assert_eq!(attempts.get(), 3);
        assert_eq!(waits.borrow().len(), 2);
    }

    #[test]
    fn an_exhausted_budget_refuses_another_attempt() {
        let attempts = Cell::new(0_u32);
        let waits = RefCell::new(Vec::new());
        let result = policy(5, Delay::fixed(ONE_MS))
            .with_budget(Duration::ZERO)
            .run_with_sleeper(
                || {
                    attempts.set(attempts.get() + 1);
                    Err::<(), _>(AttemptError(attempts.get()))
                },
                |_| true,
                || 0,
                |wait| waits.borrow_mut().push(wait),
            );
        assert_eq!(result, Err(AttemptError(1)));
        assert_eq!(attempts.get(), 1);
        assert!(waits.borrow().is_empty());
    }

    #[test]
    fn exponential_delays_double_and_cap() {
        let attempts = Cell::new(0_u32);
        let waits = RefCell::new(Vec::new());
        let result = policy(
            6,
            Delay::exponential(Duration::from_millis(10), Duration::from_millis(50)),
        )
        .run_with_sleeper(
            || {
                attempts.set(attempts.get() + 1);
                Err::<(), _>(AttemptError(attempts.get()))
            },
            |_| true,
            || 0,
            |wait| waits.borrow_mut().push(wait),
        );
        assert!(result.is_err());
        assert_eq!(
            *waits.borrow(),
            [
                Duration::from_millis(10),
                Duration::from_millis(20),
                Duration::from_millis(40),
                Duration::from_millis(50),
                Duration::from_millis(50),
            ]
        );
    }

    #[test]
    fn jitter_waits_use_the_supplied_function_within_the_cap() {
        // A zero draw picks the lower bound, so each wait equals `base`.
        let zero_calls = Cell::new(0_u32);
        let zero_waits = RefCell::new(Vec::new());
        let result = policy(
            3,
            Delay::decorrelated_jitter(Duration::from_millis(10), Duration::from_millis(100)),
        )
        .run_with_sleeper(
            || Err::<(), _>(AttemptError(1)),
            |_| true,
            || {
                zero_calls.set(zero_calls.get() + 1);
                0
            },
            |wait| zero_waits.borrow_mut().push(wait),
        );
        assert!(result.is_err());
        assert_eq!(zero_calls.get(), 2, "one draw per wait");
        assert_eq!(*zero_waits.borrow(), [Duration::from_millis(10); 2]);

        // Any draw is clamped to the cap.
        let cap = Duration::from_secs(1);
        let capped_waits = RefCell::new(Vec::new());
        let _ = policy(3, Delay::decorrelated_jitter(cap, cap)).run_with_sleeper(
            || Err::<(), _>(AttemptError(1)),
            |_| true,
            || u64::MAX,
            |wait| capped_waits.borrow_mut().push(wait),
        );
        assert_eq!(*capped_waits.borrow(), [cap; 2]);
    }

    #[test]
    fn async_retries_once_with_an_immediate_sleeper() {
        let attempts = Cell::new(0_u32);
        let waits = RefCell::new(Vec::new());
        let result = block_on(policy(3, Delay::fixed(ONE_MS)).run_async(
            || {
                attempts.set(attempts.get() + 1);
                let attempt = attempts.get();
                let outcome: Result<&str, AttemptError> = if attempt == 1 {
                    Err(AttemptError(attempt))
                } else {
                    Ok("done")
                };
                std::future::ready(outcome)
            },
            |_| true,
            || 0,
            |wait| {
                waits.borrow_mut().push(wait);
                std::future::ready(())
            },
        ));
        assert_eq!(result, Ok("done"));
        assert_eq!(attempts.get(), 2);
        assert_eq!(*waits.borrow(), [ONE_MS]);
    }

    /// Drives a future that is ready on the first poll.
    ///
    /// The test futures never pend, so this needs no runtime and no
    /// dev-dependency. A pending future would spin here rather than sleep, which
    /// is why the helper is not used for waiting futures.
    fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(output) => return output,
                Poll::Pending => std::hint::spin_loop(),
            }
        }
    }
}

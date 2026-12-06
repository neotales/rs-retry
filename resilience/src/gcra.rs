//! Distributed-capable Generic Cell Rate Algorithm (GCRA) rate limiting with compare-and-swap
//! storage backends, compound limits with automatic give-back, and pluggable clocks/sleepers.

use std::{
    collections::HashMap,
    error::Error,
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::{invalid::InvalidPolicy, sync_util::lock};

/// Boxed `Send` future returned by [`RateLimitStore`] and [`RateLimitSleeper`] implementations.
pub type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

const CAS_MAX_TRIES: u32 = 100;
const MEMORY_GC_THRESHOLD: usize = 1024;
static FALLBACK_ENTROPY: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);

/// Wall-clock source in Unix-epoch nanoseconds for [`GcraRateLimiter`] and [`InMemoryRateLimitStore`].
pub trait WallClock: Send + Sync + fmt::Debug {
    /// Returns the current timestamp in nanoseconds since `UNIX_EPOCH`.
    fn now_nanos(&self) -> u64;
}

/// System wall-clock backed by [`SystemTime::now`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemWallClock;

impl WallClock for SystemWallClock {
    fn now_nanos(&self) -> u64 {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
    }
}

/// Deterministic manual wall-clock for unit tests (starts at a non-zero epoch so buckets look
/// distinct from unset `0`).
#[derive(Debug)]
pub struct ManualWallClock {
    now_nanos: AtomicU64,
}

impl ManualWallClock {
    /// Creates a manual wall-clock initialized to `1_700_000_000s` (safe Unix baseline).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            now_nanos: AtomicU64::new(1_700_000_000_000_000_000),
        }
    }

    /// Advances the clock forward by `by`.
    pub fn advance(&self, by: Duration) {
        let delta = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
        self.now_nanos.fetch_add(delta, Ordering::Relaxed);
    }
}

impl Default for ManualWallClock {
    fn default() -> Self {
        Self::new()
    }
}

impl WallClock for ManualWallClock {
    fn now_nanos(&self) -> u64 {
        self.now_nanos.load(Ordering::Relaxed)
    }
}

/// Runtime-independent async sleeper used between CAS contention retries.
pub trait RateLimitSleeper: Send + Sync + fmt::Debug {
    /// Pauses the current task for `duration`.
    fn sleep(&self, duration: Duration) -> StoreFuture<'_, ()>;
}

/// Default zero-dependency cooperative sleeper that yields once per contention retry.
///
/// Async runtimes (such as `vaelx-laravel-resilience` with Tokio) can supply a timer-backed
/// sleeper via [`GcraRateLimiter::with_sleeper`].
#[derive(Clone, Copy, Debug, Default)]
pub struct YieldSleeper;

impl RateLimitSleeper for YieldSleeper {
    fn sleep(&self, _duration: Duration) -> StoreFuture<'_, ()> {
        struct YieldOnce(bool);
        impl Future for YieldOnce {
            type Output = ();
            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
                if self.0 {
                    Poll::Ready(())
                } else {
                    self.0 = true;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
        }
        Box::pin(YieldOnce(false))
    }
}

/// A number of allowed attempts within a time span (e.g. 60 per minute).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RateLimit {
    max: u32,
    span: Duration,
}

impl RateLimit {
    /// Allows `max` attempts per second.
    ///
    /// # Errors
    /// Returns [`InvalidPolicy::ZeroThreshold`] if `max` is zero.
    pub const fn per_second(max: u32) -> Result<Self, InvalidPolicy> {
        Self::per(max, Duration::from_secs(1))
    }

    /// Allows `max` attempts per minute.
    ///
    /// # Errors
    /// Returns [`InvalidPolicy::ZeroThreshold`] if `max` is zero.
    pub const fn per_minute(max: u32) -> Result<Self, InvalidPolicy> {
        Self::per(max, Duration::from_secs(60))
    }

    /// Allows `max` attempts per hour.
    ///
    /// # Errors
    /// Returns [`InvalidPolicy::ZeroThreshold`] if `max` is zero.
    pub const fn per_hour(max: u32) -> Result<Self, InvalidPolicy> {
        Self::per(max, Duration::from_secs(3_600))
    }

    /// Allows `max` attempts per day.
    ///
    /// # Errors
    /// Returns [`InvalidPolicy::ZeroThreshold`] if `max` is zero.
    pub const fn per_day(max: u32) -> Result<Self, InvalidPolicy> {
        Self::per(max, Duration::from_hours(24))
    }

    /// Allows `max` attempts over `span` (must be at least 1 millisecond).
    ///
    /// # Errors
    /// Returns [`InvalidPolicy::ZeroThreshold`] if `max == 0`, or [`InvalidPolicy::ZeroInterval`]
    /// if `span` is shorter than 1 millisecond.
    pub const fn per(max: u32, span: Duration) -> Result<Self, InvalidPolicy> {
        if max == 0 {
            return Err(InvalidPolicy::ZeroThreshold);
        }
        if span.as_millis() == 0 {
            return Err(InvalidPolicy::ZeroInterval);
        }
        Ok(Self { max, span })
    }

    /// Maximum burst/attempts permitted per span.
    #[must_use]
    pub const fn max(self) -> u32 {
        self.max
    }

    /// Window span for filling an empty bucket.
    #[must_use]
    pub const fn span(self) -> Duration {
        self.span
    }

    fn rate(self) -> GcraRate {
        let span_nanos = u64::try_from(self.span.as_nanos()).unwrap_or(u64::MAX);
        let interval = (span_nanos / u64::from(self.max)).max(1);
        GcraRate {
            max: self.max,
            interval,
            span: span_nanos,
        }
    }
}

/// Remaining capacity for a [`RateLimit`] after an attempt or check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Quota {
    limit: u32,
    remaining: u32,
    reset_after: Duration,
}

impl Quota {
    /// Total attempts allowed by the limit.
    #[must_use]
    pub const fn limit(&self) -> u32 {
        self.limit
    }

    /// Attempts currently remaining in the bucket.
    #[must_use]
    pub const fn remaining(&self) -> u32 {
        self.remaining
    }

    /// Time until the bucket refills back to full capacity.
    #[must_use]
    pub const fn reset_after(&self) -> Duration {
        self.reset_after
    }
}

/// Rejection returned when a [`RateLimit`] is exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TooManyAttempts {
    limit: u32,
    retry_after: Duration,
}

impl TooManyAttempts {
    /// Maximum attempts permitted by the violated limit.
    #[must_use]
    pub const fn limit(&self) -> u32 {
        self.limit
    }

    /// Minimum wait duration before the next attempt is allowed.
    #[must_use]
    pub const fn retry_after(&self) -> Duration {
        self.retry_after
    }
}

impl fmt::Display for TooManyAttempts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "too many attempts (limit {}, retry after {}s)",
            self.limit,
            self.retry_after.as_secs().max(1)
        )
    }
}

impl Error for TooManyAttempts {}

/// Storage failure returned by a [`RateLimitStore`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RateLimitStoreError {
    message: String,
}

impl RateLimitStoreError {
    /// Creates a store error with a human-readable diagnostic message.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for RateLimitStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for RateLimitStoreError {}

/// Failure executing a [`GcraRateLimiter`] operation (storage error or repeated CAS contention).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RateLimitError {
    /// Underlying store failed to read, swap, or delete state.
    Store(RateLimitStoreError),
    /// Compare-and-swap failed repeatedly under extreme contention on `key`.
    ContentionExceeded {
        /// Partition key whose CAS loop exhausted retries.
        key: String,
    },
}

impl fmt::Display for RateLimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(err) => write!(f, "rate limit store error: {err}"),
            Self::ContentionExceeded { key } => {
                write!(f, "rate limit bucket `{key}` exceeded CAS retry budget")
            }
        }
    }
}

impl Error for RateLimitError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Store(err) => Some(err),
            Self::ContentionExceeded { .. } => None,
        }
    }
}

impl From<RateLimitStoreError> for RateLimitError {
    fn from(value: RateLimitStoreError) -> Self {
        Self::Store(value)
    }
}

/// Atomic compare-and-swap persistence backend for [`GcraRateLimiter`].
pub trait RateLimitStore: Send + Sync + fmt::Debug {
    /// Reads the stored serialized bucket timestamp for `key`, or `None` if missing or expired.
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>>;

    /// Atomically updates `key` to `new` (expiring after `ttl`) only if the current stored value
    /// matches `current`. Returns `true` if swapped, `false` if another caller modified `key`.
    fn compare_and_swap<'a>(
        &'a self,
        key: &'a str,
        current: Option<&'a str>,
        new: String,
        ttl: Duration,
    ) -> StoreFuture<'a, Result<bool, RateLimitStoreError>>;

    /// Deletes stored state for `key`.
    fn forget<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>>;
}

impl<S: RateLimitStore + ?Sized> RateLimitStore for Arc<S> {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>> {
        (**self).get(key)
    }

    fn compare_and_swap<'a>(
        &'a self,
        key: &'a str,
        current: Option<&'a str>,
        new: String,
        ttl: Duration,
    ) -> StoreFuture<'a, Result<bool, RateLimitStoreError>> {
        (**self).compare_and_swap(key, current, new, ttl)
    }

    fn forget<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>> {
        (**self).forget(key)
    }
}

#[derive(Clone, Debug)]
struct MemoryEntry {
    value: String,
    expires_at_nanos: u64,
}

/// Thread-safe in-memory [`RateLimitStore`] backed by a synchronized map and injected [`WallClock`].
#[derive(Clone, Debug)]
pub struct InMemoryRateLimitStore {
    clock: Arc<dyn WallClock>,
    entries: Arc<Mutex<HashMap<String, MemoryEntry>>>,
}

impl Default for InMemoryRateLimitStore {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryRateLimitStore {
    /// Creates an in-memory store using [`SystemWallClock`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_clock(Arc::new(SystemWallClock))
    }

    /// Creates an in-memory store using a custom [`WallClock`] (e.g., [`ManualWallClock`]).
    #[must_use]
    pub fn with_clock(clock: Arc<dyn WallClock>) -> Self {
        Self {
            clock,
            entries: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Removes all expired entries immediately.
    pub fn prune_expired(&self) {
        let now = self.clock.now_nanos();
        let mut guard = lock(&self.entries);
        guard.retain(|_, entry| entry.expires_at_nanos > now);
    }
}

impl RateLimitStore for InMemoryRateLimitStore {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>> {
        let now = self.clock.now_nanos();
        let mut guard = lock(&self.entries);
        if let Some(entry) = guard.get(key) {
            if entry.expires_at_nanos > now {
                let value = entry.value.clone();
                return Box::pin(async move { Ok(Some(value)) });
            }
            guard.remove(key);
        }
        Box::pin(async { Ok(None) })
    }

    fn compare_and_swap<'a>(
        &'a self,
        key: &'a str,
        current: Option<&'a str>,
        new: String,
        ttl: Duration,
    ) -> StoreFuture<'a, Result<bool, RateLimitStoreError>> {
        let now = self.clock.now_nanos();
        let ttl_nanos = u64::try_from(ttl.as_nanos()).unwrap_or(u64::MAX);
        let expires_at_nanos = now.saturating_add(ttl_nanos.max(1));

        let mut guard = lock(&self.entries);
        if guard.len() >= MEMORY_GC_THRESHOLD {
            guard.retain(|_, entry| entry.expires_at_nanos > now);
        }
        let existing = guard.get(key).and_then(|entry| {
            if entry.expires_at_nanos > now {
                Some(entry.value.as_str())
            } else {
                None
            }
        });
        if existing != current {
            return Box::pin(async { Ok(false) });
        }
        guard.insert(
            key.to_owned(),
            MemoryEntry {
                value: new,
                expires_at_nanos,
            },
        );
        Box::pin(async { Ok(true) })
    }

    fn forget<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>> {
        let mut guard = lock(&self.entries);
        guard.remove(key);
        Box::pin(async { Ok(()) })
    }
}

/// Generic Cell Rate Algorithm (GCRA) rate limiter over any [`RateLimitStore`].
///
/// Mirrors `laravel::rate_limit` (`attempt`, `check`, `hit`, `clear`, `give_back`) plus atomic
/// multi-limit `attempt_all` with automatic give-back on partial rejection, while remaining
/// completely runtime-agnostic and `#![forbid(unsafe_code)]`.
#[derive(Clone, Debug)]
pub struct GcraRateLimiter<S> {
    store: S,
    clock: Arc<dyn WallClock>,
    sleeper: Arc<dyn RateLimitSleeper>,
}

impl<S: RateLimitStore> GcraRateLimiter<S> {
    /// Builds a limiter using [`SystemWallClock`] and [`YieldSleeper`].
    #[must_use]
    pub fn new(store: S) -> Self {
        Self {
            store,
            clock: Arc::new(SystemWallClock),
            sleeper: Arc::new(YieldSleeper),
        }
    }

    /// Replaces the wall-clock source (useful for deterministic [`ManualWallClock`] tests).
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn WallClock>) -> Self {
        self.clock = clock;
        self
    }

    /// Replaces the contention backoff sleeper (e.g., a Tokio timer sleeper).
    #[must_use]
    pub fn with_sleeper(mut self, sleeper: Arc<dyn RateLimitSleeper>) -> Self {
        self.sleeper = sleeper;
        self
    }

    /// Returns a reference to the underlying store.
    #[must_use]
    pub const fn store(&self) -> &S {
        &self.store
    }

    /// Consumes one attempt if within `limit`, returning remaining [`Quota`] or [`TooManyAttempts`].
    ///
    /// # Errors
    /// Returns [`RateLimitError`] if the store fails or CAS contention exceeds retries.
    pub async fn attempt(
        &self,
        key: &str,
        limit: RateLimit,
    ) -> Result<Result<Quota, TooManyAttempts>, RateLimitError> {
        self.take(key, limit, TakeMode::IfAllowed).await
    }

    /// Checks whether an attempt for `key` would succeed right now without consuming quota.
    ///
    /// # Errors
    /// Returns [`RateLimitError`] if reading the store fails.
    pub async fn check(
        &self,
        key: &str,
        limit: RateLimit,
    ) -> Result<Result<Quota, TooManyAttempts>, RateLimitError> {
        self.take(key, limit, TakeMode::Never).await
    }

    /// Unconditionally consumes an attempt for `key` (even if already over limit).
    ///
    /// # Errors
    /// Returns [`RateLimitError`] if the store fails or CAS contention exceeds retries.
    pub async fn hit(&self, key: &str, limit: RateLimit) -> Result<(), RateLimitError> {
        let _ = self.take(key, limit, TakeMode::Always).await?;
        Ok(())
    }

    /// Clears all recorded attempts for `key`.
    ///
    /// # Errors
    /// Returns [`RateLimitError`] if deleting from the store fails.
    pub async fn clear(&self, key: &str) -> Result<(), RateLimitError> {
        self.store.forget(key).await?;
        Ok(())
    }

    /// Returns one previously taken attempt back to `key`'s bucket.
    ///
    /// # Errors
    /// Returns [`RateLimitError`] if the store fails or CAS contention exceeds retries.
    pub async fn give_back(&self, key: &str, limit: RateLimit) -> Result<(), RateLimitError> {
        let rate = limit.rate();
        self.update(key, |stored, now| {
            let next = stored.map(|s| s.saturating_sub(rate.interval).max(now));
            (next, ())
        })
        .await
    }

    /// Evaluates multiple `(key, limit)` constraints together.
    ///
    /// If any limit denies the attempt, previously taken attempts in earlier limits are
    /// automatically refunded via [`Self::give_back`]. On success, returns the [`Quota`] with the
    /// fewest remaining attempts.
    ///
    /// # Errors
    /// Returns [`RateLimitError`] if a store operation fails.
    pub async fn attempt_all(
        &self,
        checks: &[(&str, RateLimit)],
    ) -> Result<Result<Quota, TooManyAttempts>, RateLimitError> {
        if checks.is_empty() {
            return Ok(Ok(Quota {
                limit: u32::MAX,
                remaining: u32::MAX,
                reset_after: Duration::ZERO,
            }));
        }

        let mut taken: Vec<(&str, RateLimit)> = Vec::with_capacity(checks.len());
        let mut fewest: Option<Quota> = None;

        for &(key, limit) in checks {
            match self.attempt(key, limit).await? {
                Ok(quota) => {
                    taken.push((key, limit));
                    if fewest.is_none_or(|best| quota.remaining() < best.remaining()) {
                        fewest = Some(quota);
                    }
                }
                Err(too_many) => {
                    for (prev_key, prev_limit) in taken.into_iter().rev() {
                        let _ = self.give_back(prev_key, prev_limit).await;
                    }
                    return Ok(Err(too_many));
                }
            }
        }

        Ok(Ok(fewest.unwrap_or(Quota {
            limit: u32::MAX,
            remaining: u32::MAX,
            reset_after: Duration::ZERO,
        })))
    }

    async fn take(
        &self,
        key: &str,
        limit: RateLimit,
        mode: TakeMode,
    ) -> Result<Result<Quota, TooManyAttempts>, RateLimitError> {
        let rate = limit.rate();
        self.update(key, |stored, now| {
            let decision = rate.decide(stored, now);
            let should_take = match mode {
                TakeMode::IfAllowed => decision.is_ok(),
                TakeMode::Never => false,
                TakeMode::Always => true,
            };
            let full_at = should_take.then(|| rate.after_taking(stored, now));
            let outcome = match decision {
                Ok(()) => Ok(rate.quota(full_at.or(stored), now)),
                Err(wait_nanos) => Err(TooManyAttempts {
                    limit: rate.max,
                    retry_after: Duration::from_nanos(wait_nanos),
                }),
            };
            (full_at, outcome)
        })
        .await
    }

    async fn update<T>(
        &self,
        key: &str,
        mut change: impl FnMut(Option<u64>, u64) -> (Option<u64>, T),
    ) -> Result<T, RateLimitError> {
        for lost in 0..CAS_MAX_TRIES {
            let now = self.clock.now_nanos();
            let raw = self.store.get(key).await?;
            let stored = raw.as_deref().and_then(|s| s.trim().parse::<u64>().ok());
            let (next_full_at, outcome) = change(stored, now);
            let Some(full_at) = next_full_at else {
                return Ok(outcome);
            };

            let new_val = full_at.to_string();
            let ttl =
                Duration::from_nanos(full_at.saturating_sub(now)).max(Duration::from_millis(1));
            if self
                .store
                .compare_and_swap(key, raw.as_deref(), new_val, ttl)
                .await?
            {
                return Ok(outcome);
            }

            let cap_ms = 1_u64 << lost.min(6);
            let delay_ms = next_jitter_u64() % cap_ms.max(1);
            self.sleeper.sleep(Duration::from_millis(delay_ms)).await;
        }

        Err(RateLimitError::ContentionExceeded {
            key: key.to_owned(),
        })
    }
}

#[derive(Clone, Copy)]
enum TakeMode {
    IfAllowed,
    Never,
    Always,
}

#[derive(Clone, Copy)]
struct GcraRate {
    max: u32,
    interval: u64,
    span: u64,
}

impl GcraRate {
    fn after_taking(self, stored: Option<u64>, now: u64) -> u64 {
        stored.unwrap_or(0).max(now).saturating_add(self.interval)
    }

    fn decide(self, stored: Option<u64>, now: u64) -> Result<(), u64> {
        let full_at = self.after_taking(stored, now);
        let latest = now.saturating_add(self.span);
        if full_at <= latest {
            Ok(())
        } else {
            Err(full_at - latest)
        }
    }

    fn quota(self, stored: Option<u64>, now: u64) -> Quota {
        let used = stored.unwrap_or(0).saturating_sub(now);
        let left = self.span.saturating_sub(used) / self.interval;
        Quota {
            limit: self.max,
            remaining: u32::try_from(left).unwrap_or(u32::MAX).min(self.max),
            reset_after: Duration::from_nanos(used),
        }
    }
}

fn next_jitter_u64() -> u64 {
    let prev = FALLBACK_ENTROPY.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
    let mut x = prev;
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        pin::pin,
        sync::Arc,
        task::{Context, Poll, Waker},
        time::Duration,
    };

    use super::*;

    fn block_on<F: Future>(fut: F) -> F::Output {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut pinned = pin!(fut);
        loop {
            match pinned.as_mut().poll(&mut cx) {
                Poll::Ready(out) => return out,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    #[test]
    fn rate_limit_rejects_zero_threshold_and_sub_millisecond_span() {
        assert_eq!(RateLimit::per_second(0), Err(InvalidPolicy::ZeroThreshold));
        assert_eq!(
            RateLimit::per(5, Duration::from_micros(500)),
            Err(InvalidPolicy::ZeroInterval)
        );
        assert!(RateLimit::per(5, Duration::from_millis(10)).is_ok());
    }

    #[test]
    fn gcra_burst_refill_and_non_dividing_limits_match_spec() {
        let clock = Arc::new(ManualWallClock::new());
        let store = InMemoryRateLimitStore::with_clock(clock.clone());
        let limiter = GcraRateLimiter::new(store).with_clock(clock.clone());
        let limit = RateLimit::per_minute(60).unwrap();

        block_on(async {
            for expected_left in (0..60).rev() {
                let q = limiter.attempt("user:1", limit).await.unwrap().unwrap();
                assert_eq!(q.limit(), 60);
                assert_eq!(q.remaining(), expected_left);
            }

            let err = limiter.attempt("user:1", limit).await.unwrap().unwrap_err();
            assert_eq!(err.limit(), 60);
            assert!(err.retry_after() >= Duration::from_millis(900));

            clock.advance(Duration::from_secs(1));
            let q = limiter.attempt("user:1", limit).await.unwrap().unwrap();
            assert_eq!(q.remaining(), 0);

            clock.advance(Duration::from_secs(62));
            let q = limiter.check("user:1", limit).await.unwrap().unwrap();
            assert_eq!(q.remaining(), 60);
        });

        for max in [1_u32, 3, 7, 1_000] {
            let store = InMemoryRateLimitStore::with_clock(clock.clone());
            let lim = GcraRateLimiter::new(store).with_clock(clock.clone());
            let spec = RateLimit::per_second(max).unwrap();
            block_on(async {
                let mut ok = 0_u32;
                while lim.attempt("k", spec).await.unwrap().is_ok() {
                    ok += 1;
                }
                assert_eq!(ok, max);
            });
        }
    }

    #[test]
    fn compound_attempt_all_rolls_back_earlier_buckets_and_clear_resets() {
        let clock = Arc::new(ManualWallClock::new());
        let store = InMemoryRateLimitStore::with_clock(clock.clone());
        let limiter = GcraRateLimiter::new(store).with_clock(clock);
        let fast = RateLimit::per_minute(5).unwrap();
        let tight = RateLimit::per_day(2).unwrap();

        block_on(async {
            let q1 = limiter
                .attempt_all(&[("k:min", fast), ("k:day", tight)])
                .await
                .unwrap()
                .unwrap();
            assert_eq!(q1.limit(), 2);
            assert_eq!(q1.remaining(), 1);

            let q2 = limiter
                .attempt_all(&[("k:min", fast), ("k:day", tight)])
                .await
                .unwrap()
                .unwrap();
            assert_eq!(q2.remaining(), 0);

            // 3rd call hits tight daily limit; fast minute bucket must be refunded!
            assert!(
                limiter
                    .attempt_all(&[("k:min", fast), ("k:day", tight)])
                    .await
                    .unwrap()
                    .is_err()
            );
            let fast_quota = limiter.check("k:min", fast).await.unwrap().unwrap();
            assert_eq!(fast_quota.remaining(), 3);

            limiter.hit("k:day", tight).await.unwrap();
            assert!(limiter.check("k:day", tight).await.unwrap().is_err());

            limiter.clear("k:day").await.unwrap();
            assert_eq!(
                limiter
                    .check("k:day", tight)
                    .await
                    .unwrap()
                    .unwrap()
                    .remaining(),
                2
            );
        });
    }
}

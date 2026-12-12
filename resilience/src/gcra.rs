//! Integer GCRA with bounded CAS retries and best-effort sequential compensation.

use crate::{invalid::InvalidPolicy, sync_util::lock};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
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

/// Boxed runtime-independent `Send` store or sleeper future.
pub type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Unix-epoch nanoseconds. A limiter and its store must use the same time domain.
pub trait WallClock: Send + Sync + fmt::Debug {
    /// Samples the clock.
    fn now_nanos(&self) -> u64;
}
/// System wall clock, clamped to the u64 nanosecond range.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemWallClock;
impl WallClock for SystemWallClock {
    fn now_nanos(&self) -> u64 {
        u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
        )
        .unwrap_or(u64::MAX)
    }
}
/// Deterministic wall clock starting at 1,700,000,000 Unix seconds.
#[derive(Debug)]
pub struct ManualWallClock {
    now_nanos: AtomicU64,
}
impl ManualWallClock {
    /// Creates the clock at its fixed baseline.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            now_nanos: AtomicU64::new(1_700_000_000_000_000_000),
        }
    }
    /// Advances with saturation, never wrapping backward.
    pub fn advance(&self, by: Duration) {
        let delta = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
        let mut old = self.now_nanos.load(Ordering::Relaxed);
        loop {
            match self.now_nanos.compare_exchange_weak(
                old,
                old.saturating_add(delta),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(seen) => old = seen,
            }
        }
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

/// Runtime-independent contention sleeper.
pub trait RateLimitSleeper: Send + Sync + fmt::Debug {
    /// Pauses/yields before another CAS attempt.
    fn sleep(&self, duration: Duration) -> StoreFuture<'_, ()>;
}
/// Default sleeper yields once; it does not implement a wall-clock timer.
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

/// Burst capacity `max`, using conservative interval `ceil(span_ns / max)`.
///
/// The effective refill period is interval * max, possibly slightly longer
/// than the requested span. No floating-point rounding can enlarge the burst.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[must_use]
pub struct GcraLimit {
    max: u32,
    span: Duration,
    interval: u64,
    horizon: u64,
}
impl GcraLimit {
    /// Creates a per-second limit.
    ///
    /// # Errors
    /// Returns a GCRA configuration error for zero or unrepresentable rates.
    pub const fn per_second(max: u32) -> Result<Self, InvalidPolicy> {
        Self::per(max, Duration::from_secs(1))
    }
    /// Creates a per-minute limit.
    ///
    /// # Errors
    /// Returns a GCRA configuration error for zero or unrepresentable rates.
    pub const fn per_minute(max: u32) -> Result<Self, InvalidPolicy> {
        Self::per(max, Duration::from_secs(60))
    }
    /// Creates a per-hour limit.
    ///
    /// # Errors
    /// Returns a GCRA configuration error for zero or unrepresentable rates.
    pub const fn per_hour(max: u32) -> Result<Self, InvalidPolicy> {
        Self::per(max, Duration::from_secs(3_600))
    }
    /// Creates a per-day limit.
    ///
    /// # Errors
    /// Returns a GCRA configuration error for zero or unrepresentable rates.
    pub const fn per_day(max: u32) -> Result<Self, InvalidPolicy> {
        Self::per(max, Duration::from_hours(24))
    }
    /// Creates a limit with nanosecond resolution.
    ///
    /// # Errors
    /// Rejects zero capacity, zero span, sub-nanosecond cells, and spans or
    /// conservative horizons exceeding u64 nanoseconds.
    pub const fn per(max: u32, span: Duration) -> Result<Self, InvalidPolicy> {
        if max == 0 {
            return Err(InvalidPolicy::ZeroGcraMax);
        }
        let nanos = span.as_nanos();
        if nanos == 0 {
            return Err(InvalidPolicy::ZeroInterval);
        }
        if nanos < max as u128 {
            return Err(InvalidPolicy::GcraResolution);
        }
        let interval = (nanos - 1) / max as u128 + 1;
        let horizon = interval * max as u128;
        if nanos > u64::MAX as u128 || horizon > u64::MAX as u128 {
            return Err(InvalidPolicy::GcraOutOfRange);
        }
        // Bounds were checked above (const TryFrom is not available).
        #[allow(clippy::cast_possible_truncation)]
        Ok(Self {
            max,
            span,
            interval: interval as u64,
            horizon: horizon as u64,
        })
    }
    /// Maximum burst.
    #[must_use]
    pub const fn max(self) -> u32 {
        self.max
    }
    /// Requested span, before conservative rounding.
    #[must_use]
    pub const fn span(self) -> Duration {
        self.span
    }

    fn next(self, stored: Option<u64>, now: u64) -> Result<(u64, u64), RateLimitError> {
        let next = u128::from(stored.unwrap_or(now).max(now)) + u128::from(self.interval);
        let latest = u128::from(now) + u128::from(self.horizon);
        Ok((
            u64::try_from(next).map_err(|_| RateLimitError::ClockOutOfRange)?,
            u64::try_from(latest).map_err(|_| RateLimitError::ClockOutOfRange)?,
        ))
    }
    fn quota(self, stored: Option<u64>, now: u64) -> Quota {
        let used = stored.unwrap_or(now).saturating_sub(now);
        Quota {
            limit: self.max,
            remaining: u32::try_from(self.horizon.saturating_sub(used) / self.interval)
                .expect("bounded by max"),
            reset_after: Duration::from_nanos(used),
        }
    }
}

/// A capacity snapshot, not a reservation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub struct Quota {
    limit: u32,
    remaining: u32,
    reset_after: Duration,
}
impl Quota {
    /// Configured burst capacity.
    #[must_use]
    pub const fn limit(&self) -> u32 {
        self.limit
    }
    /// Cells remaining at the sampled time.
    #[must_use]
    pub const fn remaining(&self) -> u32 {
        self.remaining
    }
    /// Time until full refill.
    #[must_use]
    pub const fn reset_after(&self) -> Duration {
        self.reset_after
    }
}
/// A denied admission and its exact minimum wait.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub struct TooManyAttempts {
    limit: u32,
    retry_after: Duration,
}
impl TooManyAttempts {
    /// Configured burst capacity.
    #[must_use]
    pub const fn limit(&self) -> u32 {
        self.limit
    }
    /// Minimum delay before admission.
    #[must_use]
    pub const fn retry_after(&self) -> Duration {
        self.retry_after
    }
}
impl fmt::Display for TooManyAttempts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "too many attempts (limit {}, retry after {:?})",
            self.limit, self.retry_after
        )
    }
}
impl Error for TooManyAttempts {}
/// Outcome of a single admission/check.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub enum RateLimitDecision {
    /// Admission allowed.
    Allowed(Quota),
    /// Admission denied without consuming a cell.
    Denied(TooManyAttempts),
}

/// Storage failures. Backend diagnostics must not include keys or values.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub enum RateLimitStoreError {
    /// Backend-specific diagnostic.
    Backend(String),
    /// No room for another live key.
    CapacityExceeded,
    /// Key exceeds the configured byte limit.
    KeyTooLarge,
    /// Value exceeds the configured byte limit.
    ValueTooLarge,
}
impl RateLimitStoreError {
    /// Creates a backend diagnostic. Callers must redact sensitive inputs.
    pub fn new(message: impl Into<String>) -> Self {
        Self::Backend(message.into())
    }
}
impl fmt::Display for RateLimitStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Backend(message) => f.write_str(message),
            Self::CapacityExceeded => f.write_str("rate limit store capacity exceeded"),
            Self::KeyTooLarge => f.write_str("rate limit store key exceeds byte limit"),
            Self::ValueTooLarge => f.write_str("rate limit store value exceeds byte limit"),
        }
    }
}
impl Error for RateLimitStoreError {}
/// Failure executing an operation. No partition key is retained in errors.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub enum RateLimitError {
    /// Store operation failed.
    Store(RateLimitStoreError),
    /// CAS retry budget exhausted.
    ContentionExceeded {
        /// Number of attempted CAS operations.
        attempts: u32,
    },
    /// Timestamp plus debt/horizon cannot be represented.
    ClockOutOfRange,
    /// Stored state was not an unsigned decimal integer timestamp.
    CorruptState,
    /// Sequential input repeated a key; nothing was written.
    DuplicateKey,
}
impl fmt::Display for RateLimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(e) => write!(f, "rate limit store error: {e}"),
            Self::ContentionExceeded { attempts } => write!(
                f,
                "rate limit CAS retry budget exhausted after {attempts} attempts"
            ),
            Self::ClockOutOfRange => f.write_str("rate limit clock or debt is out of range"),
            Self::CorruptState => f.write_str("rate limit stored timestamp is corrupt"),
            Self::DuplicateKey => {
                f.write_str("sequential rate limit input contains a duplicate key")
            }
        }
    }
}
impl Error for RateLimitError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        if let Self::Store(e) = self {
            Some(e)
        } else {
            None
        }
    }
}
impl From<RateLimitStoreError> for RateLimitError {
    fn from(e: RateLimitStoreError) -> Self {
        Self::Store(e)
    }
}

/// A typed local update's previous/written timestamps, or no write.
#[doc(hidden)]
pub type LocalApplyOutcome = Result<Option<(Option<u64>, u64)>, RateLimitError>;

/// Atomic CAS persistence. Expired values behave as missing. Implementations
/// must compare and write atomically, and must not expose keys in diagnostics.
pub trait RateLimitStore: Send + Sync + fmt::Debug {
    /// Optional synchronous typed update. Only compatible local clocks may
    /// bypass persistence. Returning `None` must not call `change` or mutate
    /// state. Returning `Some` must apply `change` exactly once after reading
    /// live state and sampling the clock, atomically under the store lock.
    /// Bounds, expiry, corruption and errors must match the CAS path.
    #[doc(hidden)]
    fn try_local_apply(
        &self,
        _key: &str,
        _clock: &Arc<dyn WallClock>,
        _change: &mut dyn FnMut(Option<u64>, u64) -> Result<Option<u64>, RateLimitError>,
    ) -> Option<LocalApplyOutcome> {
        None
    }
    /// Reads a timestamp, or missing/expired state.
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>>;
    /// Writes only if the live value equals `current`, with a relative TTL.
    fn compare_and_swap<'a>(
        &'a self,
        key: &'a str,
        current: Option<&'a str>,
        new: String,
        ttl: Duration,
    ) -> StoreFuture<'a, Result<bool, RateLimitStoreError>>;
    /// Unconditionally deletes state (administrative operation).
    fn forget<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>>;
}
impl<S: RateLimitStore + ?Sized> RateLimitStore for Arc<S> {
    fn try_local_apply(
        &self,
        key: &str,
        clock: &Arc<dyn WallClock>,
        change: &mut dyn FnMut(Option<u64>, u64) -> Result<Option<u64>, RateLimitError>,
    ) -> Option<LocalApplyOutcome> {
        (**self).try_local_apply(key, clock, change)
    }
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

/// Finite memory bounds. Zero entries disables insertion; updates remain valid.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InMemoryStoreLimits {
    /// Maximum live keys (default 10,000).
    pub max_entries: usize,
    /// Maximum key UTF-8 byte length (default 256).
    pub max_key_bytes: usize,
    /// Maximum serialized value byte length (default 64).
    pub max_value_bytes: usize,
}
impl Default for InMemoryStoreLimits {
    fn default() -> Self {
        Self {
            max_entries: 10_000,
            max_key_bytes: 256,
            max_value_bytes: 64,
        }
    }
}
enum StoredValue {
    Numeric(u64),
    Raw(String),
}
impl StoredValue {
    fn from_string(value: String) -> Self {
        if let Ok(number) = value.parse::<u64>()
            && canonical_numeric(&value, number)
        {
            return Self::Numeric(number);
        }
        Self::Raw(value)
    }
    fn matches(&self, value: &str) -> bool {
        match self {
            Self::Numeric(number) => canonical_numeric(value, *number),
            Self::Raw(raw) => raw == value,
        }
    }
    fn serialized(&self) -> String {
        match self {
            Self::Numeric(number) => number.to_string(),
            Self::Raw(raw) => raw.clone(),
        }
    }
    fn timestamp(&self) -> Result<u64, RateLimitError> {
        match self {
            Self::Numeric(number) => Ok(*number),
            Self::Raw(raw) => parse_timestamp(raw),
        }
    }
}
fn canonical_numeric(value: &str, number: u64) -> bool {
    !value.is_empty()
        && (value.len() == 1 || !value.starts_with('0'))
        && value.bytes().all(|byte| byte.is_ascii_digit())
        && value.parse::<u64>() == Ok(number)
}
fn parse_timestamp(value: &str) -> Result<u64, RateLimitError> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(RateLimitError::CorruptState);
    }
    value.parse().map_err(|_| RateLimitError::CorruptState)
}
struct MemoryEntry {
    value: StoredValue,
    expires: u128,
    id: u64,
}
#[derive(Default)]
struct Memory {
    entries: HashMap<Arc<str>, MemoryEntry>,
    // Exactly one expiry record per live key, including on replacement.
    expiry: BTreeSet<(u128, u64, Arc<str>)>,
    next_id: u64,
}
impl Memory {
    fn remove(&mut self, key: &str) {
        if let Some((key, old)) = self.entries.remove_entry(key) {
            self.expiry.remove(&(old.expires, old.id, key));
        }
    }
    fn write(&mut self, key: &str, value: StoredValue, expires: u128) {
        if let Some((owned, entry)) = self.entries.get_key_value(key) {
            let owned = owned.clone();
            let old = (entry.expires, entry.id, owned.clone());
            if entry.expires != expires {
                // Insert before removing so a one-key tree retains its node.
                self.expiry.insert((expires, entry.id, owned));
                self.expiry.remove(&old);
            }
            let entry = self.entries.get_mut(key).expect("existing key");
            entry.value = value;
            entry.expires = expires;
        } else {
            let owned: Arc<str> = Arc::from(key);
            let id = self.next_id;
            self.next_id = self.next_id.wrapping_add(1);
            self.expiry.insert((expires, id, owned.clone()));
            self.entries
                .insert(owned, MemoryEntry { value, expires, id });
        }
    }
    fn prune(&mut self, now: u64) -> usize {
        let mut count = 0;
        while self
            .expiry
            .first()
            .is_some_and(|(expires, _, _)| *expires <= u128::from(now))
        {
            let (_, _, key) = self.expiry.pop_first().expect("first exists");
            self.entries.remove(&key);
            count += 1;
        }
        if self.entries.capacity() > self.entries.len().saturating_mul(4).max(64) {
            self.entries.shrink_to_fit();
        }
        count
    }
}
/// Bounded local store. Active debt is never evicted to admit another key.
#[derive(Clone)]
pub struct InMemoryRateLimitStore {
    clock: Arc<dyn WallClock>,
    limits: InMemoryStoreLimits,
    memory: Arc<Mutex<Memory>>,
}
impl fmt::Debug for InMemoryRateLimitStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InMemoryRateLimitStore")
            .field("entries", &lock(&self.memory).entries.len())
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}
impl Default for InMemoryRateLimitStore {
    fn default() -> Self {
        Self::new()
    }
}
impl InMemoryRateLimitStore {
    /// Uses the system clock and default finite bounds.
    #[must_use]
    pub fn new() -> Self {
        Self::with_clock(Arc::new(SystemWallClock))
    }
    /// Uses a supplied clock and default finite bounds.
    #[must_use]
    pub fn with_clock(clock: Arc<dyn WallClock>) -> Self {
        Self::with_clock_and_limits(clock, InMemoryStoreLimits::default())
    }
    /// Uses the system clock and explicit bounds.
    #[must_use]
    pub fn with_limits(limits: InMemoryStoreLimits) -> Self {
        Self::with_clock_and_limits(Arc::new(SystemWallClock), limits)
    }
    /// Uses explicit bounds and a supplied clock in the limiter's time domain.
    #[must_use]
    pub fn with_clock_and_limits(clock: Arc<dyn WallClock>, limits: InMemoryStoreLimits) -> Self {
        Self {
            clock,
            limits,
            memory: Arc::new(Mutex::new(Memory::default())),
        }
    }
    /// Removes only expired entries via the ordered index; returns removal count.
    #[must_use]
    pub fn prune_expired(&self) -> usize {
        let now = self.clock.now_nanos();
        lock(&self.memory).prune(now)
    }
    fn validate_key(&self, key: &str) -> Result<(), RateLimitStoreError> {
        if key.len() > self.limits.max_key_bytes {
            Err(RateLimitStoreError::KeyTooLarge)
        } else {
            Ok(())
        }
    }
}
impl RateLimitStore for InMemoryRateLimitStore {
    fn try_local_apply(
        &self,
        key: &str,
        clock: &Arc<dyn WallClock>,
        change: &mut dyn FnMut(Option<u64>, u64) -> Result<Option<u64>, RateLimitError>,
    ) -> Option<LocalApplyOutcome> {
        if !Arc::ptr_eq(clock, &self.clock) {
            return None;
        }
        Some((|| {
            self.validate_key(key)?;
            let mut memory = lock(&self.memory);
            let now = clock.now_nanos();
            memory.prune(now);
            let stored = memory
                .entries
                .get(key)
                .map(|e| e.value.timestamp())
                .transpose()?;
            let Some(next) = change(stored, now)? else {
                return Ok(None);
            };
            let digits = if next == 0 {
                1
            } else {
                next.ilog10() as usize + 1
            };
            if digits > self.limits.max_value_bytes {
                return Err(RateLimitStoreError::ValueTooLarge.into());
            }
            if !memory.entries.contains_key(key) && memory.entries.len() >= self.limits.max_entries
            {
                return Err(RateLimitStoreError::CapacityExceeded.into());
            }
            let expires = u128::from(now) + u128::from(next.saturating_sub(now).max(1));
            memory.write(key, StoredValue::Numeric(next), expires);
            Ok(Some((stored, next)))
        })())
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>> {
        Box::pin(async move {
            self.validate_key(key)?;
            let now = self.clock.now_nanos();
            let mut memory = lock(&self.memory);
            if memory
                .entries
                .get(key)
                .is_some_and(|e| e.expires <= u128::from(now))
            {
                memory.remove(key);
            }
            Ok(memory.entries.get(key).map(|e| e.value.serialized()))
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
            self.validate_key(key)?;
            if new.len() > self.limits.max_value_bytes {
                return Err(RateLimitStoreError::ValueTooLarge);
            }
            let now = self.clock.now_nanos();
            let expires = u128::from(now) + ttl.as_nanos().max(1);
            let mut memory = lock(&self.memory);
            memory.prune(now);
            if !match (memory.entries.get(key), current) {
                (None, None) => true,
                (Some(entry), Some(current)) => entry.value.matches(current),
                _ => false,
            } {
                return Ok(false);
            }
            if !memory.entries.contains_key(key) && memory.entries.len() >= self.limits.max_entries
            {
                return Err(RateLimitStoreError::CapacityExceeded);
            }
            memory.write(key, StoredValue::from_string(new), expires);
            Ok(true)
        })
    }
    fn forget<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>> {
        Box::pin(async move {
            self.validate_key(key)?;
            lock(&self.memory).remove(key);
            Ok(())
        })
    }
}

/// Bounded CAS retry settings; no sleep occurs after the final conflict.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CasRetryPolicy {
    max_attempts: u32,
    delay: Duration,
}
impl CasRetryPolicy {
    /// Sets a finite attempt budget and fixed delay between conflicts.
    ///
    /// # Errors
    /// Returns [`InvalidPolicy::ZeroCasAttempts`] for zero attempts.
    pub const fn new(max_attempts: u32, delay: Duration) -> Result<Self, InvalidPolicy> {
        if max_attempts == 0 {
            return Err(InvalidPolicy::ZeroCasAttempts);
        }
        Ok(Self {
            max_attempts,
            delay,
        })
    }
    /// Maximum CAS attempts.
    #[must_use]
    pub const fn max_attempts(self) -> u32 {
        self.max_attempts
    }
}
impl Default for CasRetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 100,
            delay: Duration::from_millis(1),
        }
    }
}

/// Why best-effort sequential admission stopped.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub enum SequentialCause {
    /// A later constraint denied admission.
    Denied(TooManyAttempts),
    /// A later read/write failed.
    Error(RateLimitError),
}
/// A compensation that could not be applied. `key` is available for recovery,
/// but deliberately redacted from Debug.
#[derive(Clone, Eq, PartialEq)]
#[must_use]
pub struct RollbackFailure {
    /// Partition requiring inspection/recovery. Treat as sensitive.
    pub key: String,
    /// Store error, or `None` if a concurrent write defeated the conditional CAS.
    pub error: Option<RateLimitStoreError>,
}
impl fmt::Debug for RollbackFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RollbackFailure")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}
/// Sequential, non-atomic admission result. Cancellation/drop of the future
/// can leave completed writes; this is not a transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub enum SequentialDecision {
    /// Every constraint admitted (empty input produces an empty vector).
    Allowed(Vec<Quota>),
    /// Stopped at `failed_index` and attempted conditional compensation.
    Incomplete {
        /// Snapshots for steps admitted before compensation.
        completed: Vec<Quota>,
        /// Index of the denied/failed constraint.
        failed_index: usize,
        /// Original denial/error (never hidden by compensation failures).
        cause: SequentialCause,
        /// Keys whose still-matching writes could not be compensated.
        uncompensated: Vec<RollbackFailure>,
    },
}

struct Write {
    previous_tat: Option<u64>,
    written_tat: u64,
    limit: GcraLimit,
}
struct Step<'a> {
    key: &'a str,
    write: Write,
}

/// Runtime-independent integer GCRA over CAS persistence.
///
/// Debug deliberately omits the backend and clock: a custom implementation may
/// retain sensitive keys. Multi-key admission is sequential, never atomic.
#[derive(Clone)]
pub struct GcraRateLimiter<S> {
    store: S,
    clock: Arc<dyn WallClock>,
    sleeper: Arc<dyn RateLimitSleeper>,
    retry: CasRetryPolicy,
}
impl<S> fmt::Debug for GcraRateLimiter<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GcraRateLimiter")
            .field("retry", &self.retry)
            .finish_non_exhaustive()
    }
}
impl GcraRateLimiter<InMemoryRateLimitStore> {
    /// Creates a bounded local limiter/store sharing one system clock instance.
    #[must_use]
    pub fn in_memory() -> Self {
        Self::in_memory_with_clock(Arc::new(SystemWallClock), InMemoryStoreLimits::default())
    }
    /// Creates a bounded local limiter/store sharing the supplied clock instance.
    #[must_use]
    pub fn in_memory_with_clock(clock: Arc<dyn WallClock>, limits: InMemoryStoreLimits) -> Self {
        Self::new(InMemoryRateLimitStore::with_clock_and_limits(
            clock.clone(),
            limits,
        ))
        .with_clock(clock)
    }
}
impl<S: RateLimitStore> GcraRateLimiter<S> {
    /// Uses the system clock and default bounded CAS retries.
    #[must_use]
    pub fn new(store: S) -> Self {
        Self {
            store,
            clock: Arc::new(SystemWallClock),
            sleeper: Arc::new(YieldSleeper),
            retry: CasRetryPolicy::default(),
        }
    }
    /// Replaces the clock. The backend must use the same time domain.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn WallClock>) -> Self {
        self.clock = clock;
        self
    }
    /// Replaces the contention sleeper.
    #[must_use]
    pub fn with_sleeper(mut self, sleeper: Arc<dyn RateLimitSleeper>) -> Self {
        self.sleeper = sleeper;
        self
    }
    /// Configures bounded CAS retries.
    #[must_use]
    pub const fn with_cas_retry_policy(mut self, retry: CasRetryPolicy) -> Self {
        self.retry = retry;
        self
    }
    /// Accesses the persistence backend.
    #[must_use]
    pub const fn store(&self) -> &S {
        &self.store
    }
    /// Consumes one cell only when allowed.
    ///
    /// # Errors
    /// Reports storage, corruption, clock range, or contention failures.
    pub async fn attempt(
        &self,
        key: &str,
        limit: GcraLimit,
    ) -> Result<RateLimitDecision, RateLimitError> {
        self.take(key, limit, TakeMode::IfAllowed)
            .await
            .map(|(decision, _)| decision)
    }
    /// Checks without writing or reserving quota.
    ///
    /// # Errors
    /// Reports storage, corruption, or clock range failures.
    pub async fn check(
        &self,
        key: &str,
        limit: GcraLimit,
    ) -> Result<RateLimitDecision, RateLimitError> {
        self.take(key, limit, TakeMode::Never)
            .await
            .map(|(decision, _)| decision)
    }
    /// Administratively consumes a cell even if denied.
    ///
    /// # Errors
    /// Reports storage, corruption, clock range, or contention failures.
    pub async fn hit(&self, key: &str, limit: GcraLimit) -> Result<(), RateLimitError> {
        let _ = self.take(key, limit, TakeMode::Always).await?;
        Ok(())
    }
    /// Administratively deletes all debt for a key, without conditional CAS.
    ///
    /// # Errors
    /// Reports backend deletion failures.
    pub async fn clear(&self, key: &str) -> Result<(), RateLimitError> {
        self.store.forget(key).await?;
        Ok(())
    }
    /// Administrative adjustment, not a concurrency-safe refund of a particular
    /// admission. Sequential compensation uses exact-value CAS instead.
    ///
    /// # Errors
    /// Reports storage, corruption, clock range, or contention failures.
    pub async fn give_back(&self, key: &str, limit: GcraLimit) -> Result<(), RateLimitError> {
        self.update(key, |stored, now| {
            limit.next(stored, now)?;
            Ok((
                stored.map(|tat| tat.saturating_sub(limit.interval).max(now)),
                (),
            ))
        })
        .await
        .map(|_| ())
    }
    /// Best-effort sequential admission, with conditional rollback on denial OR
    /// error. Other tasks may observe partial writes. Compensation only rewrites
    /// still-matching timestamps; it never blindly refunds concurrent work.
    /// Dropping this future does not run async compensation.
    ///
    /// # Errors
    /// Duplicate input keys are rejected before any store access. Later errors
    /// are returned inside `Incomplete` with progress/compensation diagnostics.
    pub async fn attempt_sequential(
        &self,
        checks: &[(&str, GcraLimit)],
    ) -> Result<SequentialDecision, RateLimitError> {
        let mut unique = HashSet::with_capacity(checks.len());
        if checks.iter().any(|(key, _)| !unique.insert(*key)) {
            return Err(RateLimitError::DuplicateKey);
        }
        let mut steps = Vec::with_capacity(checks.len());
        let mut completed = Vec::with_capacity(checks.len());
        for (failed_index, &(key, limit)) in checks.iter().enumerate() {
            let cause = match self.take(key, limit, TakeMode::IfAllowed).await {
                Ok((RateLimitDecision::Allowed(quota), Some(write))) => {
                    completed.push(quota);
                    steps.push(Step { key, write });
                    continue;
                }
                Ok((RateLimitDecision::Denied(denied), _)) => SequentialCause::Denied(denied),
                Err(error) => SequentialCause::Error(error),
                Ok((RateLimitDecision::Allowed(_), None)) => {
                    unreachable!("allowed attempt always writes")
                }
            };
            let uncompensated = self.rollback(steps).await;
            return Ok(SequentialDecision::Incomplete {
                completed,
                failed_index,
                cause,
                uncompensated,
            });
        }
        Ok(SequentialDecision::Allowed(completed))
    }
    async fn rollback(&self, steps: Vec<Step<'_>>) -> Vec<RollbackFailure> {
        let mut failures = Vec::new();
        for step in steps.into_iter().rev() {
            let now = self.clock.now_nanos();
            let Write {
                previous_tat,
                written_tat,
                limit: _limit,
            } = step.write;
            let previous = previous_tat.unwrap_or(now);
            let current = written_tat.to_string();
            let ttl = Duration::from_nanos(previous.saturating_sub(now).max(1));
            match self
                .store
                .compare_and_swap(step.key, Some(&current), previous.to_string(), ttl)
                .await
            {
                Ok(true) => {}
                result => failures.push(RollbackFailure {
                    key: step.key.to_owned(),
                    error: result.err(),
                }),
            }
        }
        failures
    }
    async fn take(
        &self,
        key: &str,
        limit: GcraLimit,
        mode: TakeMode,
    ) -> Result<(RateLimitDecision, Option<Write>), RateLimitError> {
        let (decision, write) = self
            .update(key, |stored, now| {
                let (next, latest) = limit.next(stored, now)?;
                let allowed = next <= latest;
                let should_write = match mode {
                    TakeMode::IfAllowed => allowed,
                    TakeMode::Never => false,
                    TakeMode::Always => true,
                };
                let write = should_write.then_some(next);
                let decision = if allowed {
                    RateLimitDecision::Allowed(limit.quota(write.or(stored), now))
                } else {
                    RateLimitDecision::Denied(TooManyAttempts {
                        limit: limit.max,
                        retry_after: Duration::from_nanos(next - latest),
                    })
                };
                Ok((write, decision))
            })
            .await?;
        Ok((
            decision,
            write.map(|(previous_tat, written_tat)| Write {
                previous_tat,
                written_tat,
                limit,
            }),
        ))
    }
    async fn update<T>(
        &self,
        key: &str,
        mut change: impl FnMut(Option<u64>, u64) -> Result<(Option<u64>, T), RateLimitError>,
    ) -> Result<(T, Option<(Option<u64>, u64)>), RateLimitError> {
        let mut outcome = None;
        if let Some(result) = self
            .store
            .try_local_apply(key, &self.clock, &mut |stored, now| {
                let (next, result) = change(stored, now)?;
                outcome = Some(result);
                Ok(next)
            })
        {
            let write = result?;
            return Ok((outcome.expect("local update called change"), write));
        }
        for attempt in 1..=self.retry.max_attempts {
            let raw = self.store.get(key).await?;
            // Async reads may have taken time: never spend a pre-read timestamp.
            let now = self.clock.now_nanos();
            let stored = raw.as_deref().map(parse_timestamp).transpose()?;
            let (next, outcome) = change(stored, now)?;
            let Some(next) = next else {
                return Ok((outcome, None));
            };
            let ttl = Duration::from_nanos(next.saturating_sub(now).max(1));
            if self
                .store
                .compare_and_swap(key, raw.as_deref(), next.to_string(), ttl)
                .await?
            {
                return Ok((outcome, Some((stored, next))));
            }
            if attempt < self.retry.max_attempts {
                self.sleeper.sleep(self.retry.delay).await;
            }
        }
        Err(RateLimitError::ContentionExceeded {
            attempts: self.retry.max_attempts,
        })
    }
}
#[derive(Clone, Copy)]
enum TakeMode {
    IfAllowed,
    Never,
    Always,
}

#[cfg(test)]
mod tests {
    // The one-record-per-live-key invariant is private; API tests cannot inspect
    // stale expiry-index growth when the same key is repeatedly overwritten.
    use super::*;
    fn run<F: Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("memory store should complete immediately"),
        }
    }
    #[test]
    fn replacing_and_expiring_keys_keeps_expiry_index_exactly_bounded() {
        let clock = Arc::new(ManualWallClock::new());
        let store = InMemoryRateLimitStore::with_clock(clock.clone());
        for i in 0..10_000 {
            let current = run(store.get("same")).unwrap();
            assert!(
                run(store.compare_and_swap(
                    "same",
                    current.as_deref(),
                    i.to_string(),
                    Duration::from_secs(1)
                ))
                .unwrap()
            );
            let memory = lock(&store.memory);
            assert_eq!(memory.expiry.len(), 1);
            assert_eq!(memory.entries.len(), 1);
        }
        clock.advance(Duration::from_secs(1));
        assert_eq!(store.prune_expired(), 1);
        assert_eq!(lock(&store.memory).expiry.len(), 0);
        assert_eq!(lock(&store.memory).entries.len(), 0);
    }

    #[derive(Debug)]
    struct CasOnly(InMemoryRateLimitStore);
    impl RateLimitStore for CasOnly {
        fn get<'a>(
            &'a self,
            key: &'a str,
        ) -> StoreFuture<'a, Result<Option<String>, RateLimitStoreError>> {
            self.0.get(key)
        }
        fn compare_and_swap<'a>(
            &'a self,
            key: &'a str,
            current: Option<&'a str>,
            new: String,
            ttl: Duration,
        ) -> StoreFuture<'a, Result<bool, RateLimitStoreError>> {
            self.0.compare_and_swap(key, current, new, ttl)
        }
        fn forget<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<(), RateLimitStoreError>> {
            self.0.forget(key)
        }
    }

    #[test]
    fn typed_local_and_default_object_safe_cas_paths_have_identical_results() {
        let clock = Arc::new(ManualWallClock::new());
        let limits = InMemoryStoreLimits {
            max_entries: 2,
            ..InMemoryStoreLimits::default()
        };
        let local = GcraRateLimiter::in_memory_with_clock(clock.clone(), limits);
        let remote: Arc<dyn RateLimitStore> = Arc::new(CasOnly(
            InMemoryRateLimitStore::with_clock_and_limits(clock.clone(), limits),
        ));
        let cas = GcraRateLimiter::new(remote).with_clock(clock.clone());
        let limit = GcraLimit::per_second(3).unwrap();
        for i in 0..100 {
            let key = ["one", "two", "three"][i % 3];
            assert_eq!(run(local.attempt(key, limit)), run(cas.attempt(key, limit)));
            assert_eq!(run(local.hit(key, limit)), run(cas.hit(key, limit)));
            assert_eq!(run(local.check(key, limit)), run(cas.check(key, limit)));
            assert_eq!(
                run(local.give_back(key, limit)),
                run(cas.give_back(key, limit))
            );
            assert_eq!(run(local.store.get(key)), run(cas.store.get(key)));
            if i % 7 == 0 {
                assert_eq!(run(local.clear(key)), run(cas.clear(key)));
            }
            clock.advance(Duration::from_millis(250));
        }
        let checks = [("one", limit), ("two", limit), ("three", limit)];
        assert_eq!(
            run(local.attempt_sequential(&checks)),
            run(cas.attempt_sequential(&checks))
        );
    }

    #[test]
    fn typed_values_preserve_exact_cas_strings_and_corruption_checks() {
        let limiter = GcraRateLimiter::in_memory_with_clock(
            Arc::new(ManualWallClock::new()),
            InMemoryStoreLimits::default(),
        );
        let store = limiter.store();
        for value in [
            "0",
            "00",
            "+1",
            "1",
            "01",
            "18446744073709551615",
            "18446744073709551616",
            "secret",
        ] {
            run(store.forget("key")).unwrap();
            assert!(
                run(store.compare_and_swap("key", None, value.into(), Duration::from_secs(60)))
                    .unwrap()
            );
            assert_eq!(run(store.get("key")).unwrap().as_deref(), Some(value));
            if value == "0" {
                assert!(
                    !run(store.compare_and_swap(
                        "key",
                        Some("00"),
                        "1".into(),
                        Duration::from_secs(60)
                    ))
                    .unwrap()
                );
            }
            let limit = GcraLimit::per_second(1).unwrap();
            let result = run(limiter.check("key", limit));
            if matches!(value, "+1" | "18446744073709551616" | "secret") {
                assert_eq!(result, Err(RateLimitError::CorruptState));
            } else {
                assert_ne!(result, Err(RateLimitError::CorruptState));
            }
            assert!(
                run(store.compare_and_swap(
                    "key",
                    Some(value),
                    "2".into(),
                    Duration::from_secs(60)
                ))
                .unwrap()
            );
        }
    }

    #[test]
    fn incompatible_local_clock_declines_without_calling_change() {
        let store = InMemoryRateLimitStore::new();
        let other: Arc<dyn WallClock> = Arc::new(ManualWallClock::new());
        assert!(
            store
                .try_local_apply("key", &other, &mut |_, _| panic!("incompatible clock"))
                .is_none()
        );
    }
}

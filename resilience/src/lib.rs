//! A policy pipeline for timeouts, retries, circuit breakers, and load shedding.
// Keep API examples here independent of release/marketing README revisions.
// Public extensible variants must be matched with `..`.
//!
//! ```
//! use neotales_resilience::{Class, Outcome, Pipeline};
//! let pipeline = Pipeline::<u32, ()>::new([]);
//! let outcome = pipeline.execute_sync(|_| Ok(42), |_| Class::Unhandled);
//! assert!(matches!(outcome, Outcome::Success { value: 42, .. }));
//! assert_eq!(outcome.attempts(), 1);
//! ```

mod breaker;
mod bulkhead;
mod cancel;
mod clock;
mod exec;
mod gcra;
mod invalid;
mod limit;
mod outcome;
mod pipeline;
mod send_retry;
mod sync_util;

pub use breaker::{BreakerPermit, BreakerRejected, BreakerState, CircuitBreaker};
pub use bulkhead::{Bulkhead, BulkheadAcquire, BulkheadAcquireError, Permit};
pub use cancel::{CancelFlag, Cancellation};
pub use clock::{Clock, ManualClock, SystemClock};
#[doc(hidden)]
pub use gcra::LocalApplyOutcome;
pub use gcra::{
    CasRetryPolicy, GcraLimit, GcraRateLimiter, InMemoryRateLimitStore, InMemoryStoreLimits,
    ManualWallClock, Quota, RateLimitDecision, RateLimitError, RateLimitSleeper, RateLimitStore,
    RateLimitStoreError, RollbackFailure, SequentialCause, SequentialDecision, StoreFuture,
    SystemWallClock, TooManyAttempts, WallClock, YieldSleeper,
};
pub use invalid::InvalidPolicy;
pub use limit::RateLimiter;
pub use neotales_retry::{Delay, RetryPolicy, RetryPolicyError};
pub use outcome::{Class, Classified, Event, Outcome, OutcomeKind, Reason};
pub use pipeline::{Exec, Pipeline, Policy};
pub use send_retry::{RetryOutcome, execute_idempotent_retry};

#[cfg(test)]
mod conformance;

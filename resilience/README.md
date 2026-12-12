# neotales-resilience

An ordered policy pipeline for timeouts, retries, circuit breakers, and load shedding.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-retry)

[![crates.io](https://img.shields.io/crates/v/neotales-resilience.svg)](https://crates.io/crates/neotales-resilience) [![docs.rs](https://docs.rs/neotales-resilience/badge.svg)](https://docs.rs/neotales-resilience) [![CI](https://github.com/neotales/rs-retry/actions/workflows/ci.yml/badge.svg)](https://github.com/neotales/rs-retry/actions/workflows/ci.yml)

By [x0craft](https://github.com/x0craft).

## Install

```sh
cargo add neotales-resilience
```

## What you can do

**Retry handled failures.** 🔁 Policies run outermost first. `Exec::idempotent` opts in to repeatable work, and the sync API uses thread sleeping.

```rust
use std::time::Duration;
use neotales_resilience::{Class, Classified, Delay, Exec, Outcome, Pipeline, Policy, RetryPolicy};

let retry = RetryPolicy::new(2, Delay::fixed(Duration::from_millis(1))).unwrap();
let pipeline = Pipeline::new([Policy::retry(retry)]);
let mut replies = [Err("busy"), Ok("done")].into_iter();
let outcome = pipeline.execute_sync_with(
	&Exec::new().idempotent(),
	|_| replies.next().unwrap(),
	|failure| match failure {
		Classified::Failure(&"busy") => Class::Handled,
		_ => Class::Unhandled,
	},
);
assert!(matches!(outcome, Outcome::Success { value: "done", .. }));
assert_eq!(outcome.attempts(), 2);
```

Downstream matches on `#[non_exhaustive]` enums need a wildcard arm, and extensible variant fields need `..`.
For a single call without retries, use [`execute_sync`](https://docs.rs/neotales-resilience/latest/neotales_resilience/struct.Pipeline.html#method.execute_sync).

**Settle circuit-breaker admission.** Record the final result once, after all retries.

```rust
use std::time::Duration;
use neotales_resilience::{BreakerState, CircuitBreaker};

let breaker = CircuitBreaker::new(3, Duration::from_secs(5)).unwrap();
let admission = breaker.try_admit().expect("breaker admits this call");
let _ = admission.success();
assert_eq!(breaker.state(), BreakerState::Closed);
```

For `Send` work, combine standalone admission with
[`execute_idempotent_retry`](https://docs.rs/neotales-resilience/latest/neotales_resilience/fn.execute_idempotent_retry.html).
Hold a [`Bulkhead::acquire_async`](https://docs.rs/neotales-resilience/latest/neotales_resilience/struct.Bulkhead.html#method.acquire_async)
permit across retries. Retry only repeatable work, never an unknown commit outcome.
[`execute_async`](https://docs.rs/neotales-resilience/latest/neotales_resilience/struct.Pipeline.html#method.execute_async)
supports the full pipeline with local, non-`Send` futures.

**Bound per-key admission with GCRA.** `in_memory` limits storage to 10,000 retained entries, 256 bytes per key, and 64 bytes per value.
Store errors return `Err`, separately from quota denial. This test polls an uncontended local check to completion.

```rust
use std::{future::Future, pin::pin, task::{Context, Poll, Waker}};
use neotales_resilience::{GcraLimit, GcraRateLimiter, RateLimitDecision};

let limiter = GcraRateLimiter::in_memory();
let limit = GcraLimit::per_second(2).unwrap();
let mut check = pin!(limiter.attempt("account-42", limit));
let Poll::Ready(result) = check.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
	panic!("uncontended in-memory admission must be ready");
};
match result.unwrap() {
	RateLimitDecision::Allowed(quota) => assert_eq!(quota.remaining(), 1),
	RateLimitDecision::Denied(_) => panic!("fresh key must have capacity"),
	_ => panic!("unexpected admission decision"),
}
```

## Licence

[MIT](https://github.com/neotales/rs-retry/blob/dev/LICENSE.md)

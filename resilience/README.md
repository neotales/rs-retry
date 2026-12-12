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

let retry = RetryPolicy::new(2, Delay::Fixed(Duration::from_millis(1))).unwrap();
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

**Compose admission with a `Send` retry future.** Hold the bulkhead slot across retries and settle the breaker once for the final outcome.
Calling `execute_idempotent_retry` asserts that the work is safe to repeat. Refuse errors with unknown commit outcomes.

```rust
use std::{future::{Future, pending, ready}, pin::pin, task::{Context, Poll, Waker}, time::Duration};
use neotales_resilience::{
	Bulkhead, Cancellation, CircuitBreaker, Delay, RetryOutcome, RetryPolicy, execute_idempotent_retry,
};

let breaker = CircuitBreaker::new(3, Duration::from_secs(5)).unwrap();
let bulkhead = Bulkhead::new(8, 16);
let cancel = Cancellation::new();
let work = async {
	let admission = breaker.try_admit().expect("breaker admits this call");
	let _slot = bulkhead.acquire_async().await.expect("capacity available");
	let policy = RetryPolicy::new(2, Delay::Fixed(Duration::ZERO)).unwrap();
	let outcome = execute_idempotent_retry(
		policy, &cancel, pending(), || ready(Ok::<_, &str>("done")),
		|error| *error == "busy", || 0, |_| ready(()),
	).await;
	match outcome {
		RetryOutcome::Success { value, .. } => {
			let _ = admission.success();
			assert_eq!(value, "done");
		}
		RetryOutcome::Failure { .. } => { let _ = admission.failure(); }
		_ => admission.ignore(),
	}
};
fn require_send(_: &impl Send) {}
require_send(&work);
let mut work = pin!(work);
assert!(matches!(
	work.as_mut().poll(&mut Context::from_waker(Waker::noop())),
	Poll::Ready(())
));
```

This test uses ready work, no deadline, and a zero-delay sleeper. For production, supply your executor's timer for waits and deadlines.
The zero random draw is a deterministic test input, unused by `Delay::Fixed`.
Unlike this retry-only function, [`execute_async`](https://docs.rs/neotales-resilience/latest/neotales_resilience/struct.Pipeline.html#method.execute_async)
supports the full pipeline but returns a local, non-`Send` future.

**Bound per-key admission with GCRA.** `in_memory` limits storage to 10,000 live keys, 256 bytes per key, and 64 bytes per value.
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

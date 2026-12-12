# neotales-retry

An immutable retry policy with fixed, exponential, and jittered backoff.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-retry)

[![crates.io](https://img.shields.io/crates/v/neotales-retry.svg)](https://crates.io/crates/neotales-retry) [![docs.rs](https://docs.rs/neotales-retry/badge.svg)](https://docs.rs/neotales-retry) [![CI](https://github.com/neotales/rs-retry/actions/workflows/ci.yml/badge.svg)](https://github.com/neotales/rs-retry/actions/workflows/ci.yml)

By [x0craft](https://github.com/x0craft).

## Install

```sh
cargo add neotales-retry
```

## What you can do

**Retry a transient failure.** 🔁 `run_simple` sleeps on the current thread. The attempt cap includes the first call.

```rust
use std::time::Duration;
use neotales_retry::{Delay, RetryPolicy};

let policy = RetryPolicy::new(3, Delay::Fixed(Duration::from_millis(1))).unwrap();
let mut replies = [Err("busy"), Ok("done")].into_iter();
let result = policy.run_simple(|| replies.next().unwrap(), |error| *error == "busy");
assert_eq!(result, Ok("done"));
```

**Respect a server's minimum wait.** `RetryAfter` takes the larger of the policy delay and the server minimum without changing backoff state.
This test records waits instead of sleeping. `RetryOptions::default()` uses thread sleeping.

```rust
use std::time::Duration;
use neotales_retry::{Delay, RetryDecision, RetryOptions, RetryPolicy};

let ms = Duration::from_millis;
let policy = RetryPolicy::new(3, Delay::Exponential { base: ms(10), max: ms(100) }).unwrap();
let mut waits = Vec::new();
let report = policy.run_report(
	|| Err::<(), _>("busy"),
	|_, attempt, _| {
		if attempt == 1 { RetryDecision::RetryAfter(ms(80)) } else { RetryDecision::Retry }
	},
	RetryOptions::default().with_sleeper(|wait| waits.push(wait)),
);
assert_eq!(waits, [ms(80), ms(20)]);
assert_eq!(report.outcome, Err("busy"));
assert_eq!(report.attempts, 3);
```

**Inspect full-jitter delays.** Supply uniform `u64` draws in production. These deterministic test inputs select each ceiling.

```rust
use std::time::Duration;
use neotales_retry::{Delay, RetryPolicy};

let ms = Duration::from_millis;
let policy = RetryPolicy::new(3, Delay::FullJitter { base: ms(10), max: ms(100) }).unwrap();
let mut delays = policy.delays();
assert_eq!(delays.next_delay(|| u64::MAX), ms(10));
assert_eq!(delays.next_delay(|| u64::MAX), ms(20));
```

**Drive an async retry.** Your executor polls the future and your timer supplies the waits.
This test uses ready futures and polls to completion without a runtime. Dropping the future stops waiting, not external side effects.

```rust
use std::{future::{Future, ready}, pin::pin, task::{Context, Poll, Waker}, time::Duration};
use neotales_retry::{Delay, RetryDecision, RetryOptions, RetryPolicy};

let policy = RetryPolicy::new(2, Delay::Fixed(Duration::ZERO)).unwrap();
let mut replies = [Err("busy"), Ok("done")].into_iter();
let mut future = pin!(policy.run_async_report(
	|| ready(replies.next().unwrap()),
	|_, _, _| RetryDecision::Retry,
	RetryOptions::default().with_sleeper(|_| ready(())),
));
let mut cx = Context::from_waker(Waker::noop());
let Poll::Ready(report) = future.as_mut().poll(&mut cx) else {
	panic!("test futures must complete on this poll");
};
assert_eq!(report.outcome, Ok("done"));
assert_eq!(report.attempts, 2);
```

## Licence

[MIT](https://github.com/neotales/rs-retry/blob/dev/LICENSE.md)

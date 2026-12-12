# neotales-resilience-http

HTTP classification and replay checks for a retry decision.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-retry)

[![crates.io](https://img.shields.io/crates/v/neotales-resilience-http.svg)](https://crates.io/crates/neotales-resilience-http) [![docs.rs](https://docs.rs/neotales-resilience-http/badge.svg)](https://docs.rs/neotales-resilience-http) [![CI](https://github.com/neotales/rs-retry/actions/workflows/ci.yml/badge.svg)](https://github.com/neotales/rs-retry/actions/workflows/ci.yml)

By [x0craft](https://github.com/x0craft).

## Install

```sh
cargo add neotales-resilience-http http@1
```

## What you can do

**Classify a response status.** 🌐 `408`, `429`, and every `5xx` are retryable.
Retryable status, method idempotency, and body rewindability are separate checks.

```rust
use http::StatusCode;
use neotales_resilience_http::retry_status;

assert!(retry_status(StatusCode::TOO_MANY_REQUESTS));
assert!(retry_status(StatusCode::SERVICE_UNAVAILABLE));
assert!(!retry_status(StatusCode::BAD_REQUEST));
assert!(!retry_status(StatusCode::NOT_FOUND));
```

**Cap a server's requested wait.** `retry_after` accepts delta-seconds or an HTTP-date and caps the wait at `max`.
Missing or invalid headers return `None`. The caller supplies the current time.

```rust
use std::time::{Duration, SystemTime};

use http::HeaderValue;
use neotales_resilience_http::retry_after;

let wait = retry_after(
	Some(&HeaderValue::from_static("120")),
	SystemTime::now(),
	Duration::from_secs(30),
);
assert_eq!(wait, Some(Duration::from_secs(30)));
// Combine the server minimum with your policy's next backoff.
let policy_wait = Duration::from_millis(100);
let retry_wait = policy_wait.max(wait.unwrap_or(Duration::ZERO));
assert_eq!(retry_wait, Duration::from_secs(30));
```

**Check method and body replay safety.** `may_retry_method` accepts `GET`, `HEAD`, `OPTIONS`, `TRACE`, `PUT`, and `DELETE` only with a rewindable body.
`POST`, `PATCH`, `CONNECT`, and unknown methods return `false`. You supply the body's rewindability.

```rust
use http::Method;
use neotales_resilience_http::may_retry_method;

let body_rewindable = true;
assert!(may_retry_method(&Method::GET, body_rewindable));
assert!(!may_retry_method(&Method::GET, false));
assert!(!may_retry_method(&Method::POST, body_rewindable));
```

The crate sends no request and owns no retry loop. Use status and replay checks to decide whether to retry.
Pass the parsed duration into your wait decision, such as `neotales_retry::RetryDecision::RetryAfter`, not a Boolean predicate.

## Licence

[MIT](https://github.com/neotales/rs-retry/blob/dev/LICENSE.md)

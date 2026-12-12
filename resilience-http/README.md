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
```

**Check method and body replay safety.** `may_retry_method` accepts `GET`, `HEAD`, `OPTIONS`, `TRACE`, `PUT`, and `DELETE` only with a rewindable body.
`POST`, `PATCH`, `CONNECT`, and unknown methods return `false`. You supply the body's rewindability.

```rust
use http::Method;
use neotales_resilience_http::may_retry_method;

assert!(may_retry_method(&Method::GET, true));
assert!(!may_retry_method(&Method::GET, false));
assert!(!may_retry_method(&Method::POST, true));
```

The crate sends no request and owns no retry loop. Pass its answers into the predicate of a retry policy such as `neotales-retry`.

## Licence

[MIT](https://github.com/neotales/rs-retry/blob/dev/LICENSE.md)

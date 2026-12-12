# rs-retry

A Cargo workspace for retry policies, resilience pipelines, and independent HTTP retry checks.

[![Neotales](https://github.com/neotales/brand/raw/main/assets/logo.png)](https://github.com/neotales/rs-retry)

[![CI](https://github.com/neotales/rs-retry/actions/workflows/ci.yml/badge.svg)](https://github.com/neotales/rs-retry/actions/workflows/ci.yml)

By [x0craft](https://github.com/x0craft).

| Crate | Directory | Package | API |
| --- | --- | --- | --- |
| `neotales-retry` | [retry/](https://github.com/neotales/rs-retry/tree/dev/retry) | [crates.io](https://crates.io/crates/neotales-retry) | [docs.rs](https://docs.rs/neotales-retry) |
| `neotales-resilience` | [resilience/](https://github.com/neotales/rs-retry/tree/dev/resilience) | [crates.io](https://crates.io/crates/neotales-resilience) | [docs.rs](https://docs.rs/neotales-resilience) |
| `neotales-resilience-http` | [resilience-http/](https://github.com/neotales/rs-retry/tree/dev/resilience-http) | [crates.io](https://crates.io/crates/neotales-resilience-http) | [docs.rs](https://docs.rs/neotales-resilience-http) |

`neotales-resilience` depends on `neotales-retry`, not `neotales-resilience-http`.
The HTTP crate is independent and depends only on `http`. None of these crates starts a runtime or spawns tasks.

## Install

Add the retry crate to your application, not the workspace name.

```sh
cargo add neotales-retry
```

## What you can do

**Retry a transient failure.** 🔁 The attempt cap includes the first call. `run_simple` uses thread sleeping.

```rust
use std::time::Duration;
use neotales_retry::{Delay, RetryPolicy};

let policy = RetryPolicy::new(3, Delay::fixed(Duration::from_millis(1))).unwrap();
let mut replies = [Err("busy"), Ok("done")].into_iter();
let result = policy.run_simple(|| replies.next().unwrap(), |error| *error == "busy");
assert_eq!(result, Ok("done"));
```

## Develop

Use Rust 1.100.0. From the workspace root, run the formatting, Clippy, test, doctest, and documentation checks.
Install `vjs` and set `TMPDIR` to a writable scratch directory for the release-gate fixtures.

```sh
./tools/gates.sh
```

See the [release guide](https://github.com/neotales/rs-retry/blob/dev/RELEASE.md) for publishing.

## Licence

[MIT](https://github.com/neotales/rs-retry/blob/dev/LICENSE.md)

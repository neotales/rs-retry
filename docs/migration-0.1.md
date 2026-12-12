# Migrate from 0.0.0-alpha.2 to 0.1.0

These source and behavior changes prepare the `0.0.0-alpha.2` development line
for `0.1.0`. The manifests remain at the alpha version until release preparation.

- Construct delays with `Delay::fixed(wait)`, `Delay::exponential(base, max)`,
  `Delay::decorrelated_jitter(base, max)`, or `Delay::full_jitter(base, max)`.
  Struct variants are non-exhaustive. Match fields with `..`, and classify unknown
  variants conservatively rather than retrying an unknown outcome.

  ```rust
  use neotales_retry::Delay;
  fn exponential_bounds(delay: Delay) -> Option<(std::time::Duration, std::time::Duration)> {
      match delay {
          Delay::Exponential { base, max, .. } => Some((base, max)),
          _ => None,
      }
  }
  ```

- Match `RetryPolicyError` with a wildcard arm. Match extensible fields such as
  `RetryPolicyError::MaxBelowBase { .. }` with `..`; do not construct those variants.
- Replace raw rate-limit arguments with validated `GcraLimit` values. Handle
  `RateLimitDecision::Allowed` and `Denied` separately from store errors and
  retain a conservative wildcard arm for future decisions.
- Use `attempt_sequential` for ordered multi-key admission, not atomic
  all-or-nothing acquisition.
- `Policy::fallback` callbacks must implement `Fn + Send + Sync`, not `FnMut`.
  Put shared mutable state behind synchronization rather than capturing a mutable borrow.

- `SequentialDecision::Incomplete` now reports `acquired`, `failed_index`, and
  `cause`. All acquired charges remain consumed. There is no automatic timestamp
  rollback: equal decimal TAT values cannot identify a reservation after deletion
  and recreation. `RollbackFailure` is removed. On a store error, inspect the
  failed step separately: its write may have committed. Dropping a future may
  retain earlier charges and an in-progress ambiguous write.
- `RateLimitStore` has only three persistence operations: `get`,
  `compare_and_swap`, and `delete` (renamed from alpha's `forget`). The public
  `try_local_apply` hook and `LocalApplyOutcome` alias are removed.
  Only `GcraRateLimiter::in_memory*` selects the private typed optimization;
  `new(store)` always uses generic CAS, including for an in-memory store.
- Build `InMemoryStoreLimits` with `Default` and the `with_max_entries`,
  `with_max_key_bytes`, and `with_max_value_bytes` methods. The shape is
  non-exhaustive. Automatic expiry removes the expired target plus at most 16
  expired head entries per store call; only explicit `prune_expired` fully drains
  and shrinks storage. No live debt is evicted to admit another key.
- Multiple hedge layers are no longer supported. `Pipeline::new` refuses them
  with an `InvalidPolicy::NestedHedge` panic payload; `Pipeline::try_new` returns
  that error without unwinding. At most 1024 branch slots are retained, with 32
  launches and 32 existing-branch polls per execution tick. Interruption scans
  yield across ticks rather than discarding a later ready success.
- Breaker state changes emit `OutcomeKind::Transition`, distinct from actual
  admission rejection and final success/failure. Concurrent callback delivery
  order is unspecified; caught observer panics still invoke the panic hook.
- Retry convenience defaults now randomize jitter using standard-library random
  hasher seeds (not a cryptographic guarantee). Inject entropy explicitly for a
  stronger contract, or inject deterministic draws for tests. A retry event means
  a wait was scheduled, not that the next attempt necessarily started.

## Execution invariants

Every effective cooperative deadline carries a monotonic scope owner ID. An
observation records that ID; descendants cannot classify an ancestor's deadline
or let a middle fallback swallow it. Real inner deadlines remain handleable
outside their own scope.

Async timers are cached, fused, subtree-local barriers sampled before new
dispatch, admission resumption, leaf creation, and hedge launch. Already-started
ready success wins interruption; caller cancellation then precedes timeout.
Forced hedge scans neither launch work nor apply fallback and scan past
non-successes. Primary wakers are captured only after launch-budget admission.

## Store time and encoding

The supplied `WallClock` is authoritative, including for local expiry. Forward
wall-clock steps can expire debt early in elapsed time; backward steps retain
it longer. Participants need a common time domain and bounded clock skew.
Use one policy and encoding namespace per key, and round coarse backend TTLs up.
CAS `false` is a definite no-write conflict, unlike an ambiguous transport error.
Sampling injected clocks happens outside the memory mutex.

Use a fresh namespace when changing alpha decimal TAT encoding or policy. Reuse
requires identical encoding, policy, and clock domain with no incompatible
writers. Integer intervals use `ceil(span_ns / max)`: 600,000 cells per 1 ms
therefore have a 1.2 ms effective period, not exactly 1 ms.

## Regression evidence

The execution fixtures in `resilience/tests/wave_a.rs` reproduce the baseline's
deadline launch, cancellation success, timeout ownership, and breaker event
failures. The GCRA fixtures reproduce frozen-clock ABA refunding, loss of
retained charges after an ambiguous write, and injected-clock reentrancy deadlock
(bounded by a watchdog). Cleanup assertions are outside observer callbacks.

#!/usr/bin/env bash
# The gates CI runs, in the same order, from the repository root.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo fmt --all -- --check
for features in --all-features --no-default-features; do
  cargo clippy --workspace --all-targets "$features" --locked -- -D warnings
  cargo test --workspace --all-targets "$features" --locked
  cargo test --workspace --doc "$features" --locked
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace "$features" --no-deps --locked
done

if command -v vjs >/dev/null; then
  vjs .github/scripts/check-action-pins.vts
fi

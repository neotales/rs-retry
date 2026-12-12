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

command -v vjs >/dev/null || { echo "vjs is required for release-gate checks" >&2; exit 1; }
vjs .github/scripts/check-action-pins.vts
fixtures=$(mktemp -d "${TMPDIR:?set TMPDIR for gate fixtures}/rs-retry-gates.XXXXXX")
trap 'rm -rf "$fixtures"' EXIT
cargo metadata --no-deps --format-version 1 --locked > "$fixtures/meta.json"
METADATA_PATH="$fixtures/meta.json" vjs .github/scripts/check-msrv.vts
TMPDIR="$fixtures" vjs .github/scripts/test-release-gates.vts

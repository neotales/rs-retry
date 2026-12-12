# Working in rs-retry

Follow the workspace guidance in [`../AGENTS.md`](../AGENTS.md).

- The root is a virtual Cargo workspace, not a package. Its three published
  crates are `retry/`, `resilience/`, and `resilience-http/`.
- Rust is pinned to `1.100.0`; every crate declares MSRV `1.100`.
- Run `./tools/gates.sh` from the repository root for local verification.
- CI checks in `.github/scripts/*.vts` run with pinned VaelJS, installed by
  `.github/actions/setup-vjs`. They use synchronous Node-compatible built-ins.
  Alpha.15 rejects trailing CLI arguments; use `ACTION_PINS_ROOT`,
  `METADATA_PATH`, or `MANIFEST_ROOT` for fixture paths until that is fixed.
- See [`RELEASE.md`](RELEASE.md) for shared versions, tag validation, dry runs,
  and the ordered trusted-publishing process.

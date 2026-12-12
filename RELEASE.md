# Releasing

Releases build from annotated `vX.Y.Z` tags, never a working tree or branch.
All three crates share a version. Publish order is `neotales-retry`,
`neotales-resilience`, then `neotales-resilience-http`.
Resilience depends only on the exact sibling retry version. The HTTP crate
depends on `http`, not either sibling.

## Prepare and publish a release

1. Set the same explicit `version = "X.Y.Z"` under `[package]` in
   `retry/Cargo.toml`, `resilience/Cargo.toml`, and `resilience-http/Cargo.toml`.
   Set resilience's retry dependency to `version = "=X.Y.Z"`, retaining
   `path = "../retry"`.
2. Update and check the lockfile:

   Set `TMPDIR` to a writable scratch directory before running these commands.

   ```sh
   cargo build --workspace
   cargo metadata --no-deps --format-version 1 --locked > "$TMPDIR/metadata.json"
   METADATA_PATH="$TMPDIR/metadata.json" TAG=vX.Y.Z vjs .github/scripts/check-tag-version.vts
   ./tools/gates.sh
   cargo deny check
   ```

3. Commit the manifests and `Cargo.lock`. Leave the checkout clean, then run
   the packaging dry runs:

   ```sh
   cargo publish -p neotales-retry --dry-run --locked
   cargo publish -p neotales-resilience-http --dry-run --locked
   cargo publish -p neotales-resilience --dry-run --locked
   ```

   Only resilience's exact missing requirement
   `neotales-retry = "=X.Y.Z"` is an accepted pre-index failure. Other
   resolution errors, compile failures, and packaging errors block release.
   The workflow checks this exact diagnostic, not loose crate-name matches.
4. Create an annotated tag on that clean commit and push:

   ```sh
   git tag -a vX.Y.Z -m "Release X.Y.Z"
   git push origin dev
   git push origin vX.Y.Z
   ```

5. Check the release workflow. The `version` job installs pinned Rust 1.100.0
   without caching and validates locked Cargo metadata: exact workspace members,
   shared versions, literal package versions, exact retry dependency, and HTTP
   sibling independence. The tag must equal `v` plus that version.
   The publish job requires both version validation and pre-publish checks.
   It uploads retry first and retries publication through index lag.
6. After publication, confirm the docs.rs pages include the new APIs, including
   `Pipeline::execute_sync`, and check the published README links.

`workflow_dispatch` runs checks and dry runs only, even on a tag.
Only a tag **push** can run `version` and `publish`.

## Bootstrap a new crate

Trusted publishing cannot create a crate. Its first version must be
`0.0.0-alpha.0` and must be uploaded manually from a clean committed checkout
through `~/work/rs/publish.sh <directory>`, dependency first. That script
handles the credential; never put a token on the command line or in this repo.
Stop if the crate name belongs to someone else.

After the first upload, configure each crate's trusted publisher on crates.io:
owner `neotales`, repository `rs-retry`, workflow `release.yml`, empty environment.
The publish job deliberately has no GitHub environment. These fields must match
for OIDC exchange. Switch each crate to Trusted Publishing Only mode after setup.

An annotated first-version tag can record provenance. If pushed after publisher
setup, its release run skips existing uploads only after the checksum checks
below succeed. It does not fail merely because the first version exists.
Later releases use the procedure above, not the manual upload script.

## Resume a partial release

Re-run the workflow on the same immutable tag. Do not move or delete a published
tag and do not manually republish an uploaded version.

Both the pre-publish existence check and Cargo's `already uploaded` recovery path
must verify artifact identity before skipping:

1. Build the local archive with `cargo package -p "$package" --locked --no-verify`
   on the clean tag checkout and calculate its SHA-256.
2. Fetch `https://index.crates.io/ne/ot/<package>` and locate exactly one record
   with the validated version.
3. Require the matching package name, `yanked: false`, and a `cksum` identical
   to the local archive digest.

Missing or malformed index records, network failures, yanked versions, and
checksum mismatches fail explicitly. They never count as a successful skip.
If the index has not propagated, wait for propagation before resuming.
If bytes differ, investigate provenance; do not bypass the gate.

## Publishing boundaries

The workflow exchanges OIDC for a short-lived crates.io token. There is no
long-lived `CARGO_REGISTRY_TOKEN` secret in GitHub. Do not add
`pull_request_target`, `workflow_run`, or a fallback publishing credential.
OIDC failures require checking publisher configuration, not widening permissions.

Repository-level automation and this guide are not shipped inside the three
crate directories. The package READMEs are included and compiled as doctests
with and without default features.

# dbpulse contributor guide

dbpulse is a Rust 2024 CLI and library for synthetic read/write monitoring of
PostgreSQL, MySQL, MariaDB, and Valkey. It runs on Tokio, emits JSON pulse
records, serves Prometheus metrics at `/metrics`, and can send its own metrics
directly to a Remote Write 1.0 receiver when enabled.
The GitHub repository is `dbpulse-io/dbpulse`.

## Working agreement

- Follow [AI_POLICY.md](AI_POLICY.md). Preserve changes already in the checkout
  and leave contributions ready for human review.
- Prepare code and release changes on `sandbox`. Use plain imperative commit
  subjects without Conventional Commit prefixes. Sign commits destined for
  release branches. Omit AI co-author trailers, attribution notes, and PR credits.
- When the user requests delegation in Herdr, open the agent in its own tab in
  `dbpulse-agents` and keep the caller's pane intact. Limit read-only reviewers
  to the tools they need to inspect the checkout.

## Code map and conventions

| Work | Entry points |
| --- | --- |
| Binary entry and CLI contract | [Binary](src/bin/dbpulse.rs), [CLI](src/cli.rs), [usage](README.md) |
| Monitor lifecycle, shutdown, and `/metrics` | [Monitor](src/pulse.rs), [binary signal handling](src/bin/dbpulse.rs) |
| Probe scheduling, result metrics, and JSON records | [Probe loop](src/pulse/probe.rs), [probe metrics](src/pulse/probe/metrics.rs), [pulse record](src/pulse/record.rs) |
| Database checks and connection policy | [Drivers](src/queries.rs), [TLS policy and certificate cache](src/tls.rs) |
| Metrics, dashboards, and alert rules | [Metric registry](src/metrics.rs), [Grafana](grafana/), [dashboard guide](grafana/README.md) |
| Remote write | [CLI](src/cli/remote.rs), [configuration](src/remote_write/config.rs), [sender](src/remote_write/sender.rs), [credentials](src/remote_write/sender/auth.rs), [retry state](src/remote_write/retry.rs), [spool](src/remote_write/spool.rs), [file I/O](src/remote_write/spool/storage.rs) |
| Integration fixtures and packaging | [Just recipes](.justfile), [TLS fixtures](TLS_TESTING.md), [CI](.github/workflows/build.yml), [Dockerfile](Dockerfile) |

- Keep the binary focused on CLI startup and process signals. Put monitoring
  behavior in the library. When changing flags, DSNs, or defaults, check CLI
  help and the examples in the README together.
- Keep each module focused on one responsibility. Treat file length as a signal
  to review its boundaries. Move growing unit test groups into adjacent
  `#[cfg(test)]` submodules. Split production code along existing ownership
  boundaries and preserve public API paths when moving code. Extract a crate
  only when it has an independent purpose and a clear dependency boundary.
- Use concise module docs to explain responsibility and key invariants. Document
  non-obvious behavior at the owning function, especially protocol transitions,
  disk commit ordering, and credential handling. Update operator docs when
  behavior or defaults change.
- Use the lints in [Cargo.toml](Cargo.toml). Avoid `unwrap`, `expect`, `panic!`,
  unchecked indexing, and holding a lock across `.await` in production paths.
- Use `mysql` as the driver and metric identity for both MySQL and MariaDB.
  Treat emitted samples as authoritative. Update affected dashboard queries,
  alert rules, and docs together when metrics or labels change.
- Keep the advisory exceptions in [.cargo/audit.toml](.cargo/audit.toml) and
  [deny.toml](deny.toml) aligned. The reusable test workflow is called by
  [Test & Build](.github/workflows/build.yml).

Give each Rust module a focused responsibility and a short `//!` description
of its purpose and relevant invariants. Prefer `foo.rs` with children under
`foo/`. Use `mod.rs` where a directory entry is intentional, as in
`tests/common/mod.rs`. Keep visibility as narrow as callers allow.

| Default size guardrail | Lines |
| --- | ---: |
| Production code per file | 500 |
| Dedicated test file | 800 |
| Inline tests per file | 200 |
| Function | 100 |

Split along responsibility boundaries. Move larger inline test suites to a
dedicated file. `just fmt-check` verifies module filenames, descriptions, and
dedicated test file lengths. Document justified exceptions and avoid growing
them. The remote-write sender keeps its retry and cancellation decisions in one loop.
The Valkey authentication fixture keeps one container's full lifecycle in a
single test.

## Remote write invariants

- Keep remote write opt-in. Without a receiver URL, the monitor serves its
  probes and `/metrics` without starting a spool worker.
- Keep remote-write flags in `dbpulse remote` and preserve the
  `DBPULSE_REMOTE_WRITE_*` environment configuration for service deployments.
- Persist snapshots before sending. Keep outage buffering on disk within the
  configured quota, keep the newest samples at quota, and persist acknowledgement
  progress before reclaiming a delivered batch. Preserve probe scheduling if
  delivery or storage stalls.
- Keep healthy sending free of additional retry-state writes. Preserve recovery
  pacing, restart backoff, and credential pause behavior when editing retries.
  Keep credential values out of logs and spool control files. Tenant authorization
  belongs to the receiver or authenticated gateway and uses verified identity.

## Local validation

- Run `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets --all-features`,
  and `cargo test --locked` for focused development checks. Use
  `cargo test --locked --test timeout_regression_test` for loopback and timeout
  regressions.
- Run `just test` for the full local gate. It runs the Rust checks and release
  regression scripts, then exercises the Podman integration, TLS, and Valkey
  fixtures. Run `just test-failover` separately. Run the fixture suites
  sequentially because they reuse container names and host ports. PostgreSQL
  fixtures use version 19, including the Alpine TLS image.
- Run `just coverage` with `grcov` and the Rust LLVM tools to measure the same
  unit, database, failover, and receiver suites as CI. The LCOV report is
  written to `target/coverage.lcov`.
- Run `just metrics` to build the container image and start the local Podman
  dashboard stack. Check PostgreSQL, MariaDB, and Valkey under **Instance** in
  [Grafana](http://127.0.0.1:3002/). [Prometheus](http://127.0.0.1:9092/)
  scrapes the probes and loads the alert rules. The dashboard reloads JSON
  edits. Run `just metrics-stop` to remove the disposable pod and data, then
  start again after changing Rust code. See the [dashboard guide](grafana/README.md#local-dashboard-development).
- Run `just test-dashboard` after editing the dashboard. It replays incidents
  through the dashboard's own queries and also runs in CI. Run
  `just test-sqlx-regression` to compare real builds on SQLx 0.9.0 and the
  locked version. See the [dashboard tests](grafana/README.md#test-the-dashboard).
- For a bug fix, add a focused regression test and verify that it fails on the
  old behavior and passes with the fix. Use the real CLI for checks that cross
  a process, filesystem, or receiver boundary. For persistence changes, cover
  the relevant restart, retry, and ownership transitions.
- For remote-write changes, use `just test-remote-write` for the real receiver
  matrix and `just test-remote-write-faults` for crash, outage, and disk recovery.
  Use `just bench-remote-write` for performance changes. Record the workload,
  sample interval, CPU, peak RSS, disk writes, and replay time when comparing
  native delivery with pull-only dbpulse or a vmagent sidecar. Report which
  checks ran, their outcomes, and any checks that were skipped or blocked.
- The scratch image consumes staged static binaries under
  `bin/<architecture>/dbpulse`. Use `cargo build --release --locked` for a
  native build or `just build-musl` for the local x86-64 musl build. Release CI
  also builds ARM64 musl and Apple Silicon macOS. Keep the release asset list,
  package metadata, and image paths aligned.

## Releases

Use [.justfiles/release.just](.justfiles/release.just),
[Test & Build](.github/workflows/build.yml), and
[Release](.github/workflows/release.yml) as the executable release reference.
See [RELEASING.md](RELEASING.md) for operator commands and recovery.

1. Sync `sandbox` with the release branches. Prepare fixes at the currently
   published version and put pending notes under `## Unreleased` in
   [CHANGELOG.md](CHANGELOG.md). Qualify the preparation commit with
   **CI OK** on `sandbox`.
2. From a clean `sandbox`, run the requested bump recipe once (`just bump`,
   `just bump-minor`, or `just bump-major`). It tests the checkout and the
   candidate, updates the version, lockfile, and changelog, then signs the
   candidate. Review the diff before pushing. If a release already has a
   candidate, resume it before considering another bump.
3. Record the full candidate SHA and inspect the commit message with
   `git log -1 --format=%B`. Push the candidate to `sandbox` and wait for
   **CI OK** on that SHA. Verify the remote tip, fast-forward `develop` to
   the same SHA, and wait for that branch's **CI OK**. A new SHA needs its
   own checks. Use regular pushes for promotion.
4. Verify crates.io Trusted Publishing for `dbpulse-io/dbpulse` with workflow
   `release.yml` and an empty environment field. With explicit publication
   authorization, verify the remote `develop` SHA and run `just release`.
   The workflow creates the release tag and publishes the artifacts.
   The recipe advances `main` after success. After an interruption, inspect
   the existing run and tag before resuming.
5. Verify the tag and `main` SHA, GitHub assets, crate checksum, and digest
   for `ghcr.io/dbpulse-io/dbpulse`. For the first image, check its visibility
   and verify an anonymous pull.

<h1>
  <a href="https://dbpulse.io/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset=".github/brand/dbpulse-wordmark-dark.svg">
      <img src=".github/brand/dbpulse-wordmark-light.svg" alt="dbpulse" width="200">
    </picture>
  </a>
</h1>

[![Build Status](https://github.com/dbpulse-io/dbpulse/actions/workflows/build.yml/badge.svg)](https://github.com/dbpulse-io/dbpulse/actions/workflows/build.yml)
[![Code coverage](https://codecov.io/gh/dbpulse-io/dbpulse/graph/badge.svg?token=59W2GV86DD)](https://codecov.io/gh/dbpulse-io/dbpulse)
[![Crates.io](https://img.shields.io/crates/v/dbpulse.svg)](https://crates.io/crates/dbpulse)
[![License](https://img.shields.io/crates/l/dbpulse.svg)](https://github.com/dbpulse-io/dbpulse/blob/main/LICENSE)

**Can a new client connect, write a row and read it back right now?** dbpulse
checks PostgreSQL, MySQL, MariaDB and Valkey every 30 seconds by default. Every
check opens a fresh connection and verifies a write. SQL checks also test
transaction rollback.

A server can answer queries while rejecting writes. A driver upgrade can also
make connections slower while the database looks healthy. dbpulse measures
each step from the client and exports [Prometheus metrics](#metrics) and
[JSON logs](#json-logs).

[Project website](https://dbpulse.io/) · [Quick start](#quick-start) · [How it works](#how-it-works) · [Query sequence](#query-sequence) · [Investigate latency](#investigate-latency) · [Grafana](grafana/README.md) · [Deployment](#deployment)

## Quick start

Install from crates.io with a current stable Rust toolchain.

```sh
cargo install dbpulse --locked
```

To install from this checkout, run `cargo install --path . --locked`.
Run `dbpulse --version` to identify the installed build.
Each [GitHub release](https://github.com/dbpulse-io/dbpulse/releases) also
provides static binaries and DEB and RPM packages for Linux (x86-64 and ARM64),
a binary for macOS (Apple Silicon), and a `SHA256SUMS` file.

For SQL engines, use a dedicated monitoring database and a user with
[permission to manage the probe table](#database-permissions). dbpulse writes
to `dbpulse_rw` and periodically drops and recreates it. For authenticated
Valkey, see the [endpoint and ACL setup](#valkey).

Choose an endpoint and replace the example credentials where applicable.

```sh
# PostgreSQL
dbpulse --dsn "postgres://user:password@tcp(localhost:5432)/dbpulse"

# MySQL or MariaDB
dbpulse --dsn "mysql://user:password@tcp(localhost:3306)/dbpulse"

# Local Valkey without authentication
dbpulse --dsn "valkey://tcp(localhost:6379)/0"
```

In a second terminal, check the latest result.

```sh
curl -fsS http://localhost:9300/metrics | grep '^dbpulse_pulse '
```

| Result | Meaning |
|---|---|
| `dbpulse_pulse 1` | The last read/write check passed. |
| `dbpulse_pulse 0` | The check failed, the backend is read-only, or the first check is still pending. |
| Scrape fails | Check the monitor process, listen address and network path. |

## How it works

![Each check opens a new connection, runs SELECT 1 and checks writability. A verified read-back and rollback produce pulse 1. A failed check or read-only server produces pulse 0.](.github/diagrams/pulse.svg)

1. **Connect.** Start a new session, including authentication and any configured
   TLS negotiation. The full connection path runs on every pulse.
2. **Measure a round trip.** Run `SELECT 1` on that session, configure session
   timeouts and read the server version, host, uptime and replication state.
   A read-only backend returns a failed write check without attempting a write.
3. **Verify writes.** Upsert a timestamp and UUID, then read the row back. In a
   separate transaction, update a row, roll back and verify the change is gone.
   [Concurrent writers](#shared-probe-table) can share the table.
4. **Report.** Collect optional metadata, close the session and emit the result.
   Prometheus scrapes read the recorded metrics without triggering a database check.

One deadline covers the check, including setup. It is the larger of five
seconds and `--interval`. The session requests a five-second statement timeout
and a two-second lock timeout. Each check uses the remaining interval for
sleep. An overrun gets a one-second pause before the next attempt.

The CLI samples table and database sizes every five minutes by default and
after recovery or a backend change. Failed size queries retire the affected
series until the next sample. The library keeps sampling on every writable
check. Row estimates refresh on writable checks.
PostgreSQL creates the cleanup index only when it is missing. See
the [query sequence](#query-sequence) for the SQL behind each timing and
[table cleanup](#table-cleanup) for the occasional DDL check.

### Valkey

Give dbpulse one TCP endpoint, such as a service address or an HAProxy VIP.
The operator routes that endpoint to the writable server. Use the DNS name
on the certificate for `sslmode=verify-full`.

```sh
export DBPULSE_DSN='valkey://monitor:password@tcp(cache.example.com:6379)/0?sslmode=verify-full'
dbpulse --detailed
```

Every pulse opens a fresh connection, authenticates if configured and times
`PING`. It creates a unique `dbpulse:*` key with `SET NX EX 60`, checks the
exact value with `GET`, then attempts `DEL`. A failed cleanup is timed and
recorded separately. Keys left behind expire within 60 seconds.

Omit the credentials for an anonymous fixture, such as
`valkey://tcp(127.0.0.1:6379)/0`. Grant the monitor
`+ping +set +get +del ~dbpulse:*` after clearing its other
commands and key patterns. For a database index other than 0, also allow
`SELECT`. Use a dedicated ACL user. Valkey probes skip SQL tables, transactions
and size metrics.

To also report the server version and uptime, add `+info`. To report its
address, add `+client|info`. Both are optional. Without them the values stay
empty and the pulse stays healthy, but the server logs the refused commands in
`ACL LOG`. The address is the one that accepted the connection on the server.
Behind a proxy it names the backend only if the proxy forwards `CLIENT INFO`.
For TLS, dbpulse reads certificate metadata from the connection used for the
check.

## Investigate latency

Compare `connect`, the time to establish a new session, with `ping`, the time
to run `SELECT 1` or Valkey `PING` on that same session. A change in one timing helps narrow
the investigation. Confirm the cause with a controlled comparison.

![If only connect rises, inspect client versions, DNS, TLS and authentication. If ping rises too, compare network and backend load. For slow writes, inspect locks, replication and storage.](.github/diagrams/latency.svg)

A [SQLx connection regression](https://github.com/transact-rs/sqlx/pull/4336#issuecomment-5503876280)
illustrates why fresh connections matter. In a separate local MariaDB 12
test, changing only Rustls from 0.23.46 to 0.23.49 moved the median TLS
connection time from **1.75 ms to 3.57 ms** across 18 samples per build.
These numbers describe one fixture. Compare your deployment with its own baseline.

- Import [dashboard.json](grafana/dashboard.json) and select a job and instance.
  Find the operation that moved in **Operation Duration Breakdown**, then check
  the build and server annotations around the time of the change.
- Check failed attempts and sample counts alongside successful latency.
  An operation that times out drops out of the success histogram.
- Use `--detailed` to inspect an individual pulse. The [Grafana guide](grafana/README.md)
  explains the optional [regression alert](grafana/alerts.yml) and how to
  [compare releases](grafana/README.md#compare-releases) on test fixtures.

### TLS and certificate timing

The SQLx session reports the negotiated TLS version and cipher. A separate
short-lived connection inspects the certificate because SQLx does not expose
the peer certificate. This probe measures TCP setup and Rustls negotiation
separately and runs no SQL.

Only certificate metadata is cached, keyed by host and port. The default
TTL is one hour. Set `DBPULSE_TLS_CERT_CACHE_TTL=0` to probe on every TLS
check. Cache hits add no handshake samples. The probe has a three-second
budget and skips work with less than 250 ms left in the check.

The probe follows the DSN verification mode. `verify-ca` checks the certificate
chain, `verify-full` also checks the hostname, and `require` encrypts without
verifying the certificate. Probe failures increment
`dbpulse_tls_cert_probe_errors_total`. MySQL and MariaDB can also report
expiry through `Ssl_server_not_after`.

### JSON logs

Each completed check writes one JSON record to stdout. A writable check and
a read-only check might produce these lines.

```jsonl
{"runtime_ms":42,"time":"2026-12-30T09:08:52+00:00","version":"18.4","uptime_seconds":3600}
{"runtime_ms":8,"time":"2026-12-30T09:09:22+00:00","version":"18.4","read_only":true,"read_only_reason":"Transaction read-only mode enabled"}
```

With `--detailed`, the record includes an `operations` array. Each entry looks
like `{"operation":"connect","status":"success","duration_ms":5.42}`.
Retries produce separate entries. The transaction test includes begin and
rollback, so adding the durations can exceed the overall runtime. A timeout
during rollback can count against both operations. Use
`dbpulse_iterations_total` to count whole checks.

## Usage

```
dbpulse [OPTIONS] --dsn <DSN>
```

### Required option

| Option | Environment Variable | Description |
|--------|---------------------|-------------|
| `-d, --dsn <DSN>` | `DBPULSE_DSN` | Database connection string (see DSN Format below) |

### Optional settings

| Option | Environment Variable | Default | Description |
|--------|---------------------|---------|-------------|
| `-i, --interval <SECONDS>` | `DBPULSE_INTERVAL` | `30` | Seconds between health checks (minimum `1`) |
| `-p, --port <PORT>` | `DBPULSE_PORT` | `9300` | HTTP port for `/metrics` endpoint |
| `-l, --listen <IP>` | `DBPULSE_LISTEN` | `[::]` | IP address to bind to (supports IPv4 and IPv6) |
| `-r, --range <RANGE>` | `DBPULSE_RANGE` | `100` | Upper limit for random ID generation, minimum `1` |
| `--detailed` | `DBPULSE_DETAILED` | `false` | Include per-operation outcomes and elapsed milliseconds in JSON |
| `--jitter <SECONDS>` | `DBPULSE_JITTER` | `0` | Random delay before the first check, capped at one interval |
| `--size-interval <SECONDS>` | `DBPULSE_SIZE_INTERVAL` | `300` | Minimum time between table and database size queries, `0` for every check |
| N/A | `DBPULSE_TLS_CERT_CACHE_TTL` | `3600` | TLS certificate cache TTL in seconds (0 to disable caching) |

### DSN format

Use a connection string in the following form.

```
<driver>://<user>:<password>@tcp(<host>:<port>)/<database>[?param1=value1&param2=value2]
```

Use `postgres` or `postgresql` for PostgreSQL and `mysql` for MySQL or MariaDB.

PostgreSQL 14 or newer is supported. Automated
integration tests run against PostgreSQL 19.

#### Examples

```sh
# PostgreSQL
postgres://dbuser:secret@tcp(localhost:5432)/dbpulse

# MySQL/MariaDB
mysql://root:password@tcp(db.example.com:3306)/dbpulse

# With custom port
postgres://admin:pass@tcp(10.0.1.50:5433)/dbpulse

# Unix socket (PostgreSQL)
postgres://user:pass@unix(/var/run/postgresql)/dbpulse
```

#### TLS parameters

Set TLS options in the DSN query string.

| Parameter | Values | Description |
|-----------|--------|-------------|
| `sslmode` or `ssl-mode` | `disable`, `require`, `verify-ca`, `verify-full` | TLS mode (default: `disable`) |
| `sslrootcert`, `sslca` or `ssl-ca` | `/path/to/ca.crt` | CA certificate for server verification |
| `sslcert` or `ssl-cert` | `/path/to/client.crt` | Client certificate (mutual TLS) |
| `sslkey` or `ssl-key` | `/path/to/client.key` | Client private key (mutual TLS) |

- `disable` - No encryption (plaintext)
- `require` - Encrypted connection, no certificate verification
- `verify-ca` - Verify server certificate against CA
- `verify-full` - Verify certificate and hostname match

#### TLS examples

```sh
# PostgreSQL with TLS required
dbpulse --dsn "postgres://user:pass@tcp(db.example.com:5432)/dbpulse?sslmode=require"

# PostgreSQL with full certificate verification
dbpulse --dsn "postgres://user:pass@tcp(db.example.com:5432)/dbpulse?sslmode=verify-full&sslrootcert=/etc/ssl/certs/ca.crt"

# MySQL with CA verification
dbpulse --dsn "mysql://user:pass@tcp(db.example.com:3306)/dbpulse?sslmode=verify-ca&sslca=/etc/ssl/ca.crt"

# Mutual TLS (client certificates)
dbpulse --dsn "postgres://user:pass@tcp(db.example.com:5432)/dbpulse?sslmode=verify-full&sslrootcert=/etc/ssl/ca.crt&sslcert=/etc/ssl/client.crt&sslkey=/etc/ssl/client.key"
```

### Prometheus remote write

Remote write is off by default. Use `dbpulse remote` with a full Remote Write
1.0 receiver URL, a persistent queue directory and an instance name unique
within the destination. Run `dbpulse remote --help` for configuration examples.
dbpulse samples its registry directly at the probe interval
(30 seconds by default) and delivers to the receiver itself. You can use this
mode without a separate scraper for dbpulse. The local `/metrics` endpoint is
available in either mode. For outbound-only monitoring, bind it with
`--listen 127.0.0.1`.

```sh
dbpulse remote --dsn 'valkey://tcp(cache.example.com:6379)/0?sslmode=verify-full' \
  --listen 127.0.0.1 --url https://metrics.example.com/insert/42/prometheus/api/v1/write \
  --instance west-valkey --queue-dir /var/lib/dbpulse/west-valkey
```

Prometheus uses `/api/v1/write` with `--web.enable-remote-write-receiver`.
VictoriaMetrics Cluster accepts writes at vminsert as shown above. Cortex uses
`/api/v1/push`; a trusted deployment can set `X-Scope-OrgID: <tenant>` in a
file passed to `--headers-file`. An authenticated gateway can set tenant routing.
Use `--job` (default `dbpulse`) and optional `--client-id` to group installations
in queries.

#### Authentication

For HTTPS, `--ca-file` adds PEM roots to the platform trust store.
For Basic authentication, set `--username` and either
`--password-file` or `DBPULSE_REMOTE_WRITE_PASSWORD`. For Bearer
authentication, use `--bearer-token-file` or
`DBPULSE_REMOTE_WRITE_BEARER_TOKEN`.

For OAuth 2.0 client credentials, set `--oauth-token-url`,
`--oauth-client-id`, and `--oauth-client-secret-file`
(or `DBPULSE_REMOTE_WRITE_OAUTH_CLIENT_SECRET`). Use
`--oauth-scope` for a space-separated list of scopes and
`--oauth-ca-file` to override the additional roots for the token
endpoint. For example, a Permesi machine can request `metrics:write` and
authenticate to its configured HTTPS token endpoint via `client_secret_basic`.
dbpulse obtains and renews Bearer tokens, rereads the secret file at renewal and
keeps queued samples on disk during token service outages. Use atomic file
replacement for rotating credentials. OAuth token requests use HTTPS, and
authenticated writes use HTTPS outside loopback. Each option has a corresponding
`DBPULSE_REMOTE_WRITE_*` environment variable. To configure remote write through
the environment alone, set `DBPULSE_REMOTE_WRITE_URL`,
`DBPULSE_REMOTE_WRITE_INSTANCE`, and `DBPULSE_REMOTE_WRITE_QUEUE_DIR` before
starting either `dbpulse` or `dbpulse remote`.

#### Queue limits and monitoring

| Option | Default |
|---|---:|
| `--queue-max-bytes` | 268435456 (256 MiB) |
| `--sample-interval` | Probe interval in seconds |
| `--batch-samples` | 1000 |
| `--requests-per-second` | 4 |
| `--timeout` | 10 seconds |
| `--drain-timeout` | 2 seconds |

Give each installation its own writable directory on a persistent local volume.
For the packaged container, give UID/GID 65534 access to that volume. With the
systemd template, a per-instance `StateDirectory=dbpulse/%i` provides a
directory for the service user. Leave room for filesystem allocation rounding
and metadata in addition to queue bytes. Size the quota from measured queue
growth in bytes per second multiplied by the outage window you want to buffer.

Each segment contains a captured snapshot split into requests of up to 1 MiB
uncompressed. dbpulse syncs the file and directory before offering the data for
delivery and persists acknowledgement progress before reclaiming it. A directory
lock gives one sender ownership of the queue. The sender replays intact data in
order after restart and reports checksum failures as discards. A damaged
acknowledgement cursor can cause replay of a retained segment. Filesystem and
storage devices must honor sync operations for power-loss durability. An ambiguous
acknowledgement can cause duplicate deliveries. Receiver age limits still
apply to historical samples. At quota dbpulse evicts the oldest queued data and
counts the drops. A snapshot that cannot fit the segment limit is counted and
discarded. Keep the original queue to recover pending data after an endpoint,
routing header, or series identity change, and use a separate directory for
the new settings. Rotate credentials within the same destination tenant.

Temporary transport errors, HTTP `429`, and `5xx` keep pending batches on
disk. The sender backs off and honors `Retry-After`. It saves the retry
deadline in the queue directory so a restart cannot reset it. Before the
first outbound attempt and before each retry, it saves a restart guard of at
least 10 seconds. Attempts after an authorization denial keep a longer guard.
The configured request-per-second limit applies during backlog replay.

Repeated OAuth authentication failures and token endpoint denials back off
from five minutes to one hour. The first OAuth `401` allows a prompt token
renewal even after a temporary receiver error. A running sender with a rejected
static credential (`401` or `403`) checks for a changed credential locally. A
restart observes the saved cooldown. Redirects and HTTP `404`, `405`, `413`,
and `415` pause delivery
until restart and also save a cooldown. Other terminal `4xx` responses, such
as `400` and `409`, discard the rejected batch, increment
`dbpulse_remote_write_dropped_samples_total{reason="rejected"}`, and advance
the queue.

After a backward clock correction, the sender holds queued batches dated in
the future until the local clock reaches their timestamps. New snapshots resume
when the clock passes the timestamp of the last durable snapshot, including
across a restart. Earlier queued batches can still be delivered and database
probes continue during the pause. Samples the receiver already accepted keep
their original timestamps. Check
`dbpulse_remote_write_last_snapshot_ahead_seconds` on the local `/metrics`
endpoint to see how far the last snapshot is ahead of the clock. For a large
clock correction that makes waiting impractical, use a new instance label and
queue directory to start a separate series. Keep the original queue for
recovery.

Check `dbpulse_remote_write_queue_available`, `dbpulse_remote_write_queue_bytes`,
`dbpulse_remote_write_pending_samples`,
`dbpulse_remote_write_oldest_pending_age_seconds`, and
`dbpulse_remote_write_last_success_timestamp_seconds` for delivery health.
`dbpulse_remote_write_dropped_samples_total` counts known discarded samples
and `dbpulse_remote_write_discard_events_total` includes events whose sample
counts are unavailable. Segment commit and request latency histograms,
failure reasons, and retries are available on `/metrics`.
`dbpulse_remote_write_retry_not_before_timestamp_seconds` exposes the saved
cooldown deadline. The probes continue while writing or delivering is blocked.
Shutdown gives the sender a bounded opportunity to drain the existing queue.

Run `just test-remote-write` to query samples written to disposable Prometheus,
VictoriaMetrics Cluster, and Cortex receivers. The VictoriaMetrics suite checks
restart-safe suspension and recovery against a local OAuth endpoint with an
OpenSSL-generated certificate. It also checks tenant isolation after replay.
On x86-64 Linux, run
`just test-remote-write-faults` to check restart-safe backoff, credential
rejection and rotation, HTTP throttling, a receiver outage past queue capacity,
corruption recovery, and real disk and permission failures on a disposable
filesystem. On Linux, `just bench-remote-write` compares pull-only dbpulse,
native remote write, and dbpulse with vmagent at the default cadence. It then
measures both senders during a 15-minute outage and replay against the same
VictoriaMetrics cluster at a one-second cadence. It reports CPU, peak RSS,
disk writes, probe gaps, time to the first replayed sample, and the replay
rate from samples received by the cluster. Use `just bench-remote-write 31 90`
for a shorter run.

### Environment variables

All options also accept environment variables. For example, to spread
monitor starts over ten seconds and log operation timings, run

```sh
export DBPULSE_DSN="postgres://monitor:secret@tcp(db.example.com:5432)/dbpulse?sslmode=verify-full"
export DBPULSE_JITTER=10
export DBPULSE_DETAILED=true
dbpulse
```

The metrics listener starts immediately, even when the first check is delayed.

## Metrics

dbpulse exposes comprehensive Prometheus-compatible metrics on the `/metrics` endpoint.

### Core Health Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `dbpulse_build_info` | Gauge | Client version, SQLx, redis-rs, Rustls, aws-lc-rs, Tokio and build target from the locked build |
| `dbpulse_pulse` | Gauge | Binary health status (1=healthy, 0=unhealthy) |
| `dbpulse_runtime` | Histogram | Total health check duration (seconds) |
| `dbpulse_runtime_last_milliseconds` | Gauge | Duration of the most recent check, in milliseconds |
| `dbpulse_iterations_total` | Counter | Total checks by status (`success`, `read_only`, `error`) |
| `dbpulse_last_success_timestamp_seconds` | Gauge | Unix timestamp of last successful check |
| `dbpulse_database_readonly` | Gauge | Read-only mode indicator (1=read-only, 0=read-write) |
| `dbpulse_database_host_info` | Gauge | Server address or hostname (labels: `database`, `host`). PostgreSQL reports the local address that accepted the connection, or `local` for Unix sockets. Valkey reports the local address that accepted the connection. A floating IP can stay the same through a failover. |
| `dbpulse_database_version_info` | Gauge | Server version as a label (labels: `database`, `version`) |
| `dbpulse_database_uptime_seconds` | Gauge | Server uptime in seconds |

### Performance Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `dbpulse_operation_duration_seconds` | Histogram | Successful attempts by database and operation |
| `dbpulse_operation_attempts_total` | Counter | Attempts by database, operation and status (`success`, `error`, `timeout`, and `read_only` for a Valkey replica that refuses `SET`) |
| `dbpulse_operation_failure_duration_seconds` | Histogram | Elapsed time until error or timeout, including cancellation at the check deadline |
| `dbpulse_connection_duration_seconds` | Histogram | Time between successful connection and close |

### Database Operations

| Metric | Type | Description |
|--------|------|-------------|
| `dbpulse_rows_affected_total` | Counter | Total rows affected by operation type (insert, delete) |
| `dbpulse_table_size_bytes` | Gauge | Monitoring table size in bytes |
| `dbpulse_table_rows` | Gauge | Approximate row count in monitoring table |
| `dbpulse_database_size_bytes` | Gauge | Total database size in bytes |

### Replication & Blocking

| Metric | Type | Description |
|--------|------|-------------|
| `dbpulse_replication_lag_seconds` | Gauge | Replication lag in seconds for replica databases |
| `dbpulse_blocked_sessions` | Gauge | Number of sessions currently waiting on a lock |

### Error Tracking

| Metric | Type | Description |
|--------|------|-------------|
| `dbpulse_errors_total` | Counter | Total errors by type (authentication, timeout, connection, transaction, query) |
| `dbpulse_table_recreated_total` | Counter | Times the monitoring table vanished mid-check and was recreated |
| `dbpulse_table_maintenance_errors_total` | Counter | Failed cleanup, index creation, hourly count or drop by database and operation |
| `dbpulse_rw_row_contention_total` | Counter | Times the probe row was missing or appeared overwritten at read-back |
| `dbpulse_panics_recovered_total` | Counter | Total panics recovered from |

### TLS/SSL Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `dbpulse_tls_probe_tcp_connect_duration_seconds` | Histogram | Certificate probe TCP connect time including address resolution |
| `dbpulse_tls_handshake_duration_seconds` | Histogram | Rustls handshake on a certificate cache miss |
| `dbpulse_tls_connection_errors_total` | Counter | TLS-specific connection errors |
| `dbpulse_tls_info` | Gauge | TLS version and cipher suite (labels: `database`, `version`, `cipher`) |
| `dbpulse_tls_cert_expiry_days` | Gauge | Days until TLS certificate expiration (negative if expired) |
| `dbpulse_tls_cert_probe_errors_total` | Counter | Failed certificate probes by stage (labels: `database`, `error_type`) |

The pulse and alert counters exist from the first scrape. Most series carry
`database="postgres"`, `database="mysql"` or `database="valkey"`. MySQL and
MariaDB share the `mysql` label. The pulse, total runtime,
connection hold time and panic count are process-wide. Current server gauges
disappear when the backend becomes unreachable. A missing replication lag
can mean a primary server or unavailable replication data.

### PromQL examples

```promql
# Database health
dbpulse_pulse

# Success rate
rate(dbpulse_iterations_total{status="success"}[5m]) /
  ignoring(status) sum without(status) (rate(dbpulse_iterations_total{status!="read_only"}[5m])) * 100

# P99 latency
histogram_quantile(0.99, rate(dbpulse_runtime_bucket[1h]))

# Error rate by type
rate(dbpulse_errors_total[5m])

# Connection time
rate(dbpulse_operation_duration_seconds_sum{operation="connect"}[5m]) /
  rate(dbpulse_operation_duration_seconds_count{operation="connect"}[5m])

# TLS certificate expiry (days remaining)
dbpulse_tls_cert_expiry_days

# Server address or hostname (use in table/stat panel)
dbpulse_database_host_info

# Certificates expiring within 30 days
dbpulse_tls_cert_expiry_days < 30 and dbpulse_tls_cert_expiry_days >= 0
```

### Example alerts

```yaml
- alert: DatabaseDown
  # A read-only replica also reports 0. Drop `unless` to alert on it too.
  expr: dbpulse_pulse == 0 unless on (job, instance) dbpulse_database_readonly == 1
  for: 2m
  labels:
    severity: critical

- alert: HighErrorRate
  expr: rate(dbpulse_errors_total[5m]) > 0.1
  for: 5m
  labels:
    severity: warning

- alert: NoRecentSuccess
  # A read-only replica never completes a write check.
  expr: time() - dbpulse_last_success_timestamp_seconds > 300 unless on (job, instance) dbpulse_database_readonly == 1
  for: 1m
  labels:
    severity: critical

- alert: TLSCertificateExpiringSoon
  expr: dbpulse_tls_cert_expiry_days < 30 and dbpulse_tls_cert_expiry_days >= 0
  for: 1h
  labels:
    severity: warning
  annotations:
    summary: "TLS certificate expires in {{ $value }} days"
    description: "Database {{ $labels.database }} TLS certificate will expire soon"

- alert: TLSCertificateExpired
  expr: dbpulse_tls_cert_expiry_days < 0
  for: 5m
  labels:
    severity: critical
  annotations:
    summary: "TLS certificate has expired"
    description: "Database {{ $labels.database }} TLS certificate expired {{ $value | abs }} days ago"
```

## Query sequence

Run with `--detailed` to match each operation to its duration and outcome.
Start with `connect` and `ping`. If only `connect` slows down, the extra time
was spent establishing the session, before dbpulse sent `SELECT 1`.

![dbpulse opens a fresh connection and runs SELECT 1, sets timeouts and checks server mode. Read-only servers skip writes. Writable servers run an upsert, read-back, rollback test and cleanup. Both paths finish with TLS checks and reporting.](.github/diagrams/queries.svg)

### What changes by engine

The diagram abbreviates the SQL for the default table, `dbpulse_rw`. Each
operation can cover several statements. The column headings link to the
table and server queries.

| Operation | [PostgreSQL](src/queries/postgres/) | [MariaDB and MySQL](src/queries/mysql/) |
|---|---|---|
| `session_setup` | [Set `statement_timeout` and `lock_timeout`](src/queries/postgres.rs) | [Try `max_execution_time`, then `max_statement_time` if needed. Set `innodb_lock_wait_timeout`](src/queries/mysql.rs) |
| `server_info` | Read `current_setting('transaction_read_only')` and check for the cleanup index with `to_regclass` | Read `VERSION()` and `CAST(@@read_only AS CHAR)` |
| `replication` | Check `pg_is_in_recovery()`, WAL receive and replay positions, and replay time | Run `SHOW REPLICA STATUS`, falling back to `SHOW SLAVE STATUS` on a syntax error |
| `blocked_sessions` | Count active lock waits in `pg_stat_activity` | Count lock waits in `information_schema.processlist` |
| `insert` | `INSERT … ON CONFLICT (id) DO UPDATE` | `INSERT … ON DUPLICATE KEY UPDATE` |
| `table_rows` | Read `pg_class.reltuples` | Read `information_schema.TABLES.table_rows` with a `COUNT(*)` fallback |
| `table_size`, `database_size` | Call `pg_total_relation_size` and `pg_database_size` | Sum data and index lengths in `information_schema.TABLES` |
| `tls_info` | Read this session from `pg_stat_ssl` | Run `SHOW STATUS LIKE 'Ssl%'` |

If the database is missing, dbpulse attempts `CREATE DATABASE` and reconnects.
If another monitor drops the table mid-check, dbpulse retries the write and
rollback sequence once. The separate [certificate probe](#tls-and-certificate-timing)
runs no SQL.

## Database permissions

Set up a dedicated database and user. Replace the example password and restrict the MySQL account host to your monitor where possible.

### PostgreSQL

```sql
-- Create monitoring database
CREATE DATABASE dbpulse;

-- Create monitoring user
CREATE USER dbpulse WITH PASSWORD 'secret';

-- Grant database access
GRANT CONNECT ON DATABASE dbpulse TO dbpulse;

-- Grant schema access
\c dbpulse
GRANT USAGE ON SCHEMA public TO dbpulse;
GRANT CREATE ON SCHEMA public TO dbpulse;
```

### MySQL and MariaDB

```sql
-- Create monitoring database
CREATE DATABASE dbpulse;

-- Create monitoring user
CREATE USER 'dbpulse'@'%' IDENTIFIED BY 'secret';

-- Grant specific permissions (recommended)
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP ON dbpulse.* TO 'dbpulse'@'%';

-- Optional metadata permissions depend on the server and version.
-- GRANT REPLICATION CLIENT ON *.* TO 'dbpulse'@'%';  -- MySQL replication status
-- GRANT REPLICA MONITOR ON *.* TO 'dbpulse'@'%';    -- MariaDB 12 replication status
-- GRANT PROCESS ON *.* TO 'dbpulse'@'%';            -- Other sessions
```

The monitor always issues `CREATE TABLE IF NOT EXISTS`. Allow it to manage
its own table even if you pre-create it. On PostgreSQL, the role that owns the
table can create its index and perform periodic drops. Replication and blocked
session queries can require additional privileges. See the [MariaDB replication status reference](https://mariadb.com/docs/server/reference/sql-statements/administrative-sql-statements/show/show-replica-status) for version-specific grants.

## Monitoring table

dbpulse creates and manages a table named `dbpulse_rw` with this schema:

### PostgreSQL schema

```sql
CREATE TABLE IF NOT EXISTS dbpulse_rw (
    id INT NOT NULL PRIMARY KEY,
    t1 BIGINT NOT NULL,
    t2 TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    uuid UUID NOT NULL,
    CONSTRAINT dbpulse_rw_uuid_unique UNIQUE (uuid)
);
CREATE INDEX IF NOT EXISTS idx_dbpulse_rw_t2 ON dbpulse_rw(t2);
```

### MySQL and MariaDB schema

```sql
CREATE TABLE IF NOT EXISTS dbpulse_rw (
    id INT NOT NULL,
    t1 BIGINT NOT NULL,
    t2 TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    uuid CHAR(36) CHARACTER SET ascii,
    PRIMARY KEY(id),
    UNIQUE KEY(uuid),
    INDEX idx_t2 (t2)
) ENGINE=InnoDB;
```

### Table cleanup

Every writable check removes up to 10,000 rows older than an hour. The upsert
refreshes `t2` so active rows remain eligible for read-back.

During minute zero of each hour, a random ID below five triggers an exact
count. If the table contains fewer than 100,000 rows, dbpulse drops it and
recreates it on the next writable check. This exercises DDL and can reveal
lock waits or Galera stalls. At the defaults, two checks per hour each have
a 5% chance of triggering the count. An interval that always misses minute
zero skips the drop entirely.

Failed index creation, cleanup, count and drop operations increment
`dbpulse_table_maintenance_errors_total`. These steps are best effort.
Exhausting the overall deadline still fails the pulse.

### Shared probe table

All monitors on the same database share `dbpulse_rw`. Each chooses a random
row ID from zero up to, but excluding, `--range`. A larger range reduces
collisions. The ranges always overlap.

- A missing row or an overwrite with an equal or newer timestamp increments
  `dbpulse_rw_row_contention_total`. An older timestamp fails the check.
- If another monitor drops the table during the read/write cycle, dbpulse
  recreates it and retries once. Watch `dbpulse_table_recreated_total` for
  these recoveries.

## Deployment

### Container image

Container releases use `ghcr.io/dbpulse-io/dbpulse`. Pull the latest image with
Podman, or use a version tag to control upgrades.
```sh
podman pull ghcr.io/dbpulse-io/dbpulse:latest
```

Use one of these examples with your database endpoint.
```sh
# PostgreSQL
podman run -d \
  --name dbpulse \
  -p 9300:9300 \
  -e DBPULSE_DSN="postgres://user:password@tcp(host.containers.internal:5432)/dbpulse" \
  ghcr.io/dbpulse-io/dbpulse:latest

# MySQL/MariaDB with TLS
docker run -d \
  --name dbpulse \
  -p 9300:9300 \
  -v /etc/ssl/certs:/etc/ssl/certs:ro \
  -e DBPULSE_DSN="mysql://user:pass@tcp(db.example.com:3306)/dbpulse?sslmode=verify-ca&sslca=/etc/ssl/certs/ca.crt" \
  -e DBPULSE_INTERVAL=60 \
  ghcr.io/dbpulse-io/dbpulse:latest
```

The image supports both Linux architectures.
- `linux/amd64` - x86_64 architecture
- `linux/arm64` - ARM64 architecture (AWS Graviton, Apple Silicon, Raspberry Pi)

To monitor multiple databases on one host, give each container its own name,
DSN and published host port. For example, name them `dbpulse-postgres` and
`dbpulse-valkey` and publish `-p 9300:9300` and `-p 9301:9300`, respectively.
Both containers listen on port 9300 internally. See
[Scrape multiple instances](#scrape-multiple-instances).

### Systemd service

For the DEB or RPM package, create a system user and group named `dbpulse`
before starting the service. The packages install the binary at `/usr/bin/dbpulse`.

Save this template as `/etc/systemd/system/dbpulse@.service`.

```ini
[Unit]
Description=Database Pulse Monitor (%i)
After=network.target

[Service]
Type=simple
User=dbpulse
Group=dbpulse
EnvironmentFile=/etc/dbpulse/%i.env
ExecStart=/usr/bin/dbpulse
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

#### Running multiple instances

Create one root-owned file with mode `0600` in `/etc/dbpulse` per database.
The file name before `.env` is the name after `dbpulse@` in the service unit.
Choose a distinct `DBPULSE_PORT` for each instance on the same listen address.

Save the PostgreSQL settings in `/etc/dbpulse/postgres.env`.

```ini
DBPULSE_DSN="postgres://monitor:replace-me@tcp(127.0.0.1:5432)/dbpulse"
DBPULSE_LISTEN=127.0.0.1
DBPULSE_PORT=9300
```

Save the Valkey settings in `/etc/dbpulse/valkey.env`.

```ini
DBPULSE_DSN="valkey://tcp(127.0.0.1:6379)/0"
DBPULSE_LISTEN=127.0.0.1
DBPULSE_PORT=9301
```

Set the DSNs for your databases, including any [TLS settings](#tls-parameters).
If you are replacing an existing `dbpulse.service`, disable and stop it before
starting a template instance on the same port.

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now dbpulse@postgres.service dbpulse@valkey.service
sudo systemctl status dbpulse@postgres.service dbpulse@valkey.service
```

After changing `valkey.env`, run `sudo systemctl restart dbpulse@valkey.service`.
To follow its logs, run
`sudo journalctl -u dbpulse@valkey.service -f`.

### Scrape multiple instances

Use the [example Prometheus configuration](grafana/prometheus.yml) to scrape
both metrics ports under one `dbpulse` job. Each endpoint has a distinct
`instance` label. The example uses loopback addresses for Prometheus running
directly on the host. If Prometheus runs in a container or on another host,
bind each monitor to an address Prometheus can reach and update the scrape targets.

Query `up{job="dbpulse"}` to check that Prometheus can scrape both instances.
Query `dbpulse_pulse{job="dbpulse"}` to see the database check result for each
instance. In the [Grafana dashboard](grafana/README.md), select `dbpulse` under
**Job**, then `postgres` or `valkey` under **Instance**.

## Development

Run `just metrics` to start the local Podman stack and open the provisioned
Grafana dashboard at [127.0.0.1:3002](http://127.0.0.1:3002/). Run
`just metrics-stop` to remove it. See the [Grafana development guide](grafana/README.md#local-dashboard-development)
for prerequisites and dashboard controls. Run `just test-dashboard` after
changing the dashboard, and `just test-sqlx-regression` to see it catch a real
driver regression.

### Testing

Run the full suite with Podman installed.
```bash
just test
```

Run individual suites with these commands.
```bash
just unit-test         # Unit tests only
just test-integration  # Integration tests (non-TLS)
just test-tls          # TLS integration tests
just test-valkey       # Valkey integration tests
just test-failover     # PostgreSQL and MariaDB stop/start tests
```

See the testing guides for more detail.
- [TLS_TESTING.md](TLS_TESTING.md) - TLS testing guide
- [scripts/README.md](scripts/README.md) - Script documentation

### Test Valkey

Run `just test-valkey` with Podman and OpenSSL installed. The recipe uses an
existing Podman socket or starts a temporary one. Set `DOCKER_HOST` to use
another local Docker-compatible socket. Testcontainers starts each Valkey
fixture on its own port and removes the container after the test. The recipe
generates its TLS files in a temporary directory.

### Edit the diagrams

Edit the [pulse](.github/diagrams/pulse.d2), [query sequence](.github/diagrams/queries.d2)
or [latency](.github/diagrams/latency.d2)
source and regenerate the SVGs with [D2](https://d2lang.com/).

```sh
d2 --layout elk --pad 22 .github/diagrams/pulse.d2 .github/diagrams/pulse.svg
d2 --pad 22 .github/diagrams/queries.d2 .github/diagrams/queries.svg
d2 --pad 22 .github/diagrams/latency.d2 .github/diagrams/latency.svg
```

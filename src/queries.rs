//! Database-specific probes and shared validation and read-back rules.

pub mod mysql;
pub mod postgres;
pub(crate) mod valkey;

use crate::{
    metrics::REPLICATION_LAG,
    tls::{TlsMetadata, probe::CHECK_DEADLINE},
};
use anyhow::{Result, anyhow};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use time::OffsetDateTime;
use tokio::time::{Instant, timeout_at};

const LIBRARY_CHECK_TIMEOUT: Duration = Duration::from_secs(30);

// Bound the shared SQL probe's hourly DDL exercise to small tables.
const HOURLY_DROP_ROW_LIMIT: i64 = 100_000;

fn hourly_drop_candidate(now: OffsetDateTime, id: u32) -> bool {
    now.minute() == 0 && id < 5
}

/// Bound direct calls while letting the monitor's interval control its own deadline.
async fn with_check_deadline<T>(check: impl Future<Output = Result<T>>) -> Result<T> {
    if CHECK_DEADLINE.try_with(|_| ()).is_ok() {
        return check.await;
    }

    let deadline = Instant::now() + LIBRARY_CHECK_TIMEOUT;
    CHECK_DEADLINE
        .scope(deadline, timeout_at(deadline, check))
        .await?
}

/// Convert the caller's clock reading into UTC calendar fields.
///
/// Drivers accept `impl Into<SystemTime>` so any clock type converts for free;
/// this is the one place that reading becomes the Unix seconds, microseconds
/// and minute the checks use. A reading outside the range `time` can
/// represent is an error rather than a panic.
pub(crate) fn utc_from_system_time(now: SystemTime) -> Result<OffsetDateTime> {
    match now.duration_since(UNIX_EPOCH) {
        Ok(after) => OffsetDateTime::UNIX_EPOCH.checked_add(after.try_into()?),
        Err(before) => OffsetDateTime::UNIX_EPOCH.checked_sub(before.duration().try_into()?),
    }
    .ok_or_else(|| anyhow!("clock reading is outside the supported date range"))
}

/// Classify a certificate-probe failure for `dbpulse_tls_cert_probe_errors_total`.
///
/// Renders the error once, through `{:#}` so the whole `.context()` chain is
/// considered rather than only the outermost layer, and shares one ordering
/// between both drivers instead of two hand-copied ladders.
///
/// Order matters and is deliberate: an unreachable host is a reachability
/// problem even when the OS phrases it as "Connection timed out", while the
/// probe's own deadline is a timeout even though its message names TLS. The
/// previous ladder tested `contains("TLS")` for "handshake" before it tested
/// for a timeout, so every probe timeout would have been filed as a handshake
/// failure.
pub(crate) fn classify_cert_probe_error(error: &anyhow::Error) -> &'static str {
    let rendered = format!("{error:#}");

    if rendered.contains("connect") || rendered.contains("Connection") {
        "connection"
    } else if rendered.contains("timed out") || rendered.contains("timeout") {
        "timeout"
    } else if rendered.contains("handshake") {
        "handshake"
    } else if rendered.contains("parse") || rendered.contains("certificate") {
        "parse"
    } else {
        "unknown"
    }
}

/// Publish a gauge sample, or retire the series when there is no value.
///
/// A gauge that stops being written keeps its last sample forever, so a
/// best-effort collector that starts failing goes on reporting a stale reading
/// as though it were current. Every such collector funnels through here so the
/// "absent beats stale" rule cannot be forgotten at a new call site.
pub(crate) fn set_or_retire(gauge: &prometheus::IntGaugeVec, labels: &[&str], value: Option<i64>) {
    match value {
        Some(v) => gauge.with_label_values(labels).set(v),
        None => {
            let _ = gauge.remove_label_values(labels);
        }
    }
}

/// Record replication lag, or drop the series when there is nothing to report.
///
/// `dbpulse_replication_lag_seconds` is a gauge, so an un-updated series keeps
/// its last value forever. Leaving a stale sample behind after a promotion or a
/// stopped replica is worse than reporting nothing: the metric would claim a
/// healthy lag for a node that is no longer replicating at all, and
/// `... > 30` style alerts would never fire. Removing the child makes the
/// series absent, which `absent()` and `unless` can both detect.
pub(crate) fn record_replication_lag(database: &str, lag_seconds: Option<i64>) {
    match lag_seconds {
        Some(seconds) if seconds >= 0 => {
            REPLICATION_LAG.with_label_values(&[database]).set(seconds);
        }
        _ => {
            let _ = REPLICATION_LAG.remove_label_values(&[database]);
        }
    }
}

/// Result from database health check including TLS metadata
#[derive(Debug, Clone)]
pub struct HealthCheckResult {
    /// Database version string
    pub version: String,
    /// Database host currently serving the connection (if available)
    pub db_host: Option<String>,
    /// Database uptime in seconds (if available)
    pub uptime_seconds: Option<i64>,
    /// TLS metadata (if TLS is enabled)
    pub tls_metadata: Option<TlsMetadata>,
    /// Whether the server reported that it is in read-only mode.
    ///
    /// Carried as a flag rather than encoded into `version`: the version string
    /// is used as a Prometheus label, and mixing volatile state into a label
    /// churns the series every time the database flips read-only.
    pub read_only: bool,
    /// Why the server is read-only, when it is (recovery mode, transaction
    /// read-only, ...). Reported in the JSON pulse line for operators; never
    /// used as a metric label.
    pub read_only_reason: Option<String>,
}

/// Outcome of reading back the row the read/write check just wrote.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReadBack {
    /// Exactly what was written came back.
    Match,
    /// A different instance overwrote the row between the write and the read.
    ///
    /// Not a database fault. Instances share one table and `--range` does not
    /// partition the ID space (every range starts at zero), so two monitors
    /// eventually pick the same ID. The row carries a timestamp at or after
    /// ours, which is what a later writer looks like.
    ConcurrentOverwrite,
    /// The row came back with data older than what was written, which no
    /// concurrent writer can explain: the write was lost, or the read was
    /// served stale. This is the condition the check exists to catch.
    Mismatch,
}

/// Classify the row read back after the upsert.
///
/// Comparing for exact equality alone made a second dbpulse instance look like
/// data corruption. Distinguishing the two matters because they demand opposite
/// responses: a concurrent overwrite is expected on a shared table, whereas a
/// stale or lost write means the database is not honouring its own writes.
pub(crate) fn classify_read_back(
    written_t1: i64,
    written_uuid: &str,
    read_t1: i64,
    read_uuid: &str,
) -> ReadBack {
    if written_t1 == read_t1 && written_uuid == read_uuid {
        ReadBack::Match
    } else if read_t1 >= written_t1 {
        ReadBack::ConcurrentOverwrite
    } else {
        ReadBack::Mismatch
    }
}

/// Reject anything that is not a plain SQL identifier.
///
/// The read/write check builds its DDL with `format!` and hands the result to
/// `AssertSqlSafe`, which -- despite the name -- performs no escaping
/// whatsoever: it is an assertion by the caller, not a check. In the binary the
/// table name is the hardcoded literal `dbpulse_rw`, so nothing is exploitable
/// today, but `test_rw_with_table` is a public API and the next caller has no
/// way to know that the string it passes is spliced directly into `DROP TABLE`.
///
/// Validating instead of quoting keeps this engine-agnostic: the accepted set
/// is unquoted-safe in both PostgreSQL and MySQL, and the only name production
/// uses is already within it.
pub(crate) fn validate_identifier(kind: &str, name: &str) -> anyhow::Result<()> {
    if name.is_empty() {
        anyhow::bail!("{kind} must not be empty");
    }

    // 63 is PostgreSQL's NAMEDATALEN-1 limit; MySQL allows 64. Hold both to the
    // stricter one: PostgreSQL silently *truncates* a longer name rather than
    // erroring, so a 64-character name would be accepted here and then refer to
    // a different object than the one asked for.
    if name.len() > 63 {
        anyhow::bail!("{kind} `{name}` is longer than 63 characters");
    }

    if name.starts_with(|c: char| c.is_ascii_digit()) {
        anyhow::bail!("{kind} `{name}` must not start with a digit");
    }

    if let Some(bad) = name
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || *c == '_'))
    {
        anyhow::bail!("{kind} `{name}` contains an unsupported character `{bad}`");
    }

    Ok(())
}

/// Bound the id space the read/write check samples from.
///
/// `random_range(0..0)` panics, and both schemas store the id in a signed
/// `INT`, so values above `i32::MAX` cannot be written at all. The CLI
/// rejects both at parse time; this keeps the public
/// [`mysql::test_rw_with_table`] / [`postgres::test_rw_with_table`] entry
/// points from panicking -- or failing roughly every other iteration -- for
/// library callers.
pub(crate) fn validate_range(range: u32) -> anyhow::Result<()> {
    if range == 0 {
        anyhow::bail!("range must be at least 1");
    }
    if i64::from(range) > i64::from(i32::MAX) {
        anyhow::bail!(
            "range {range} exceeds the signed INT column maximum of {}",
            i32::MAX
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests;

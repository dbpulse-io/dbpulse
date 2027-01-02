//! Report probe results and retire labels when the current server stops reporting them.
#[cfg(test)]
mod tests;

use super::{LoopLabels, Pulse};
use crate::{
    metrics::{
        self, DATABASE_HOST_INFO, DATABASE_UPTIME_SECONDS, DATABASE_VERSION_INFO, DB_ERRORS,
        DB_READONLY, ITERATIONS_TOTAL, LAST_SUCCESS, PULSE, TLS_CERT_EXPIRY_DAYS,
        TLS_CONNECTION_ERRORS, TLS_INFO,
    },
    queries::HealthCheckResult,
    timing,
    tls::TlsConfig,
};
use ::time::OffsetDateTime;

/// Check if an error is TLS-related
#[inline]
fn is_tls_error(error: &anyhow::Error) -> bool {
    let error_str = format!("{error:#}");
    // Both cases are matched explicitly rather than lowercasing the string,
    // which would mean a second allocation on top of the rendering above.
    error_str.contains("ssl")
        || error_str.contains("SSL")
        || error_str.contains("tls")
        || error_str.contains("TLS")
        || error_str.contains("certificate")
        || error_str.contains("Certificate")
}

#[inline]
fn update_database_version_metric(
    database: &str,
    version: &str,
    last_version: &mut Option<String>,
) {
    if let Some(previous_version) = last_version.as_deref()
        && previous_version != version
    {
        let _ = DATABASE_VERSION_INFO.remove_label_values(&[database, previous_version]);
    }

    if version.is_empty() {
        *last_version = None;
    } else {
        DATABASE_VERSION_INFO
            .with_label_values(&[database, version])
            .set(1);
        *last_version = Some(version.to_string());
    }
}

#[inline]
fn update_database_host_metric(database: &str, host: Option<&str>, last_host: &mut Option<String>) {
    if let Some(previous_host) = last_host.as_deref()
        && Some(previous_host) != host
    {
        let _ = DATABASE_HOST_INFO.remove_label_values(&[database, previous_host]);
    }

    if let Some(current_host) = host {
        DATABASE_HOST_INFO
            .with_label_values(&[database, current_host])
            .set(1);
        *last_host = Some(current_host.to_string());
    } else {
        *last_host = None;
    }
}

/// Update `dbpulse_tls_info`, retiring the previous version/cipher series.
///
/// The TLS version and cipher are label values, so a renegotiated cipher or an
/// upgraded server would otherwise leave the old combination stuck at 1
/// forever and `dbpulse_tls_info{database="..."}` would match several rows at
/// once. Same treatment the version and host labels already get.
#[inline]
fn update_tls_info_metric(
    database: &str,
    current: Option<(&str, &str)>,
    last_tls_label: &mut Option<(String, String)>,
) {
    if let Some((previous_version, previous_cipher)) = last_tls_label.as_ref()
        && current != Some((previous_version.as_str(), previous_cipher.as_str()))
    {
        let _ = TLS_INFO.remove_label_values(&[database, previous_version, previous_cipher]);
    }

    if let Some((version, cipher)) = current {
        TLS_INFO
            .with_label_values(&[database, version, cipher])
            .set(1);
        *last_tls_label = Some((version.to_string(), cipher.to_string()));
    } else {
        *last_tls_label = None;
    }
}

/// Retire the TLS series when the connection they described no longer exists.
///
/// Shared by the success path (probe returned nothing this time) and the error
/// path (there was no usable connection at all). Applies the same rule in both:
/// absent beats stale, because a frozen `dbpulse_tls_cert_expiry_days` reports
/// a comfortable expiry for a certificate nobody has managed to read since.
fn clear_tls_metrics(database: &str, labels: &mut LoopLabels) {
    update_tls_info_metric(database, None, &mut labels.tls);
    let _ = TLS_CERT_EXPIRY_DAYS.remove_label_values(&[database]);
}

fn apply_tls_metrics(
    database: &str,
    pulse: &mut Pulse,
    result: &HealthCheckResult,
    labels: &mut LoopLabels,
) {
    let metadata = result.tls_metadata.as_ref();

    pulse.tls_version = metadata.and_then(|m| m.version.clone());
    pulse.tls_cipher = metadata.and_then(|m| m.cipher.clone());

    let tls_label = metadata.and_then(|m| match (m.version.as_deref(), m.cipher.as_deref()) {
        (Some(version), Some(cipher)) => Some((version, cipher)),
        _ => None,
    });
    update_tls_info_metric(database, tls_label, &mut labels.tls);

    // Absent beats stale: if the probe stops returning an expiry (the server
    // stopped accepting probe connections, the certificate no longer parses),
    // keeping the last value would report a comfortable expiry for a
    // certificate nobody has been able to read since.
    match metadata.and_then(|m| m.cert_expiry_days) {
        Some(days) => {
            TLS_CERT_EXPIRY_DAYS
                .with_label_values(&[database])
                .set(days);
        }
        None => {
            let _ = TLS_CERT_EXPIRY_DAYS.remove_label_values(&[database]);
        }
    }
}
fn clear_write_metrics(database: &str, labels: &mut LoopLabels) {
    labels.last_size_check = None;
    let _ = metrics::BLOCKED_SESSIONS.remove_label_values(&[database]);
    let _ = metrics::DATABASE_SIZE_BYTES.remove_label_values(&[database]);
    let _ = metrics::TABLE_ROWS.remove_label_values(&[database, "dbpulse_rw"]);
    let _ = metrics::TABLE_SIZE_BYTES.remove_label_values(&[database, "dbpulse_rw"]);
}

pub(super) fn clear_database_metrics(database: &str, labels: &mut LoopLabels) {
    clear_write_metrics(database, labels);
    clear_tls_metrics(database, labels);
    update_database_host_metric(database, None, &mut labels.host);
    if let Some(version) = labels.version.take() {
        let _ = DATABASE_VERSION_INFO.remove_label_values(&[database, &version]);
    }
    let _ = DATABASE_UPTIME_SECONDS.remove_label_values(&[database]);
    let _ = DB_READONLY.remove_label_values(&[database]);
    let _ = metrics::REPLICATION_LAG.remove_label_values(&[database]);
}

pub(super) fn record_success(
    database: &str,
    now: OffsetDateTime,
    pulse: &mut Pulse,
    result: &HealthCheckResult,
    labels: &mut LoopLabels,
) {
    result.version.clone_into(&mut pulse.version);
    pulse.uptime_seconds = result.uptime_seconds;
    pulse.read_only = result.read_only;
    pulse.read_only_reason.clone_from(&result.read_only_reason);

    update_database_version_metric(database, result.version.as_str(), &mut labels.version);
    update_database_host_metric(database, result.db_host.as_deref(), &mut labels.host);
    // Absent beats stale: if the server stops reporting uptime, retire the
    // series instead of leaving the last reading to age silently.
    match result.uptime_seconds {
        Some(uptime) => DATABASE_UPTIME_SECONDS
            .with_label_values(&[database])
            .set(uptime),
        None => {
            let _ = DATABASE_UPTIME_SECONDS.remove_label_values(&[database]);
        }
    }

    if result.read_only {
        clear_write_metrics(database, labels);
        DB_READONLY.with_label_values(&[database]).set(1);
        PULSE.set(0);
        // A replica refusing writes is an answer, not a fault. It gets its own
        // status and no error, so success rates and error alerts skip it.
        ITERATIONS_TOTAL
            .with_label_values(&[database, "read_only"])
            .inc();
    } else {
        // Pulse first: a scrape between the two must not see a promoted replica
        // as writable and failing.
        PULSE.set(1);
        DB_READONLY.with_label_values(&[database]).set(0);
        ITERATIONS_TOTAL
            .with_label_values(&[database, "success"])
            .inc();
        LAST_SUCCESS
            .with_label_values(&[database])
            .set(now.unix_timestamp());
    }

    apply_tls_metrics(database, pulse, result, labels);
}

fn classify_error_type(database: &str, error: &anyhow::Error) -> &'static str {
    if let Some(kind) = timing::driver_error_type(error) {
        return kind;
    }
    let error_str = format!("{error:#}");
    if error_str.contains("authentication")
        || error_str.contains("password")
        || (database == "mysql" && error_str.contains("Access denied"))
    {
        "authentication"
    } else if error_str.contains("timeout") {
        "timeout"
    } else if error_str.contains("connection") || error_str.contains("refused") {
        "connection"
    } else if error_str.contains("transaction") {
        "transaction"
    } else {
        "query"
    }
}

pub(super) fn record_error(
    database: &str,
    error: &anyhow::Error,
    error_type: Option<&'static str>,
    tls: &TlsConfig,
    labels: &mut LoopLabels,
) {
    PULSE.set(0);
    eprintln!("{error}");
    clear_database_metrics(database, labels);
    ITERATIONS_TOTAL
        .with_label_values(&[database, "error"])
        .inc();
    // A known cause is passed in directly rather than round-tripped through
    // message matching.
    let error_type = error_type.unwrap_or_else(|| classify_error_type(database, error));
    DB_ERRORS.with_label_values(&[database, error_type]).inc();

    if tls.mode.is_enabled() && is_tls_error(error) {
        TLS_CONNECTION_ERRORS
            .with_label_values(&[database, "handshake"])
            .inc();
    }
}

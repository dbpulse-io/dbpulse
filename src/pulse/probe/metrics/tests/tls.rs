//! Verify TLS error detection and certificate metric handling.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{super::*, health_result};
use anyhow::anyhow;
use std::time::Instant;

#[test]
fn test_is_tls_error_lowercase_ssl() {
    let error = anyhow!("Connection failed: ssl handshake error");
    assert!(is_tls_error(&error));
}

#[test]
fn test_is_tls_error_uppercase_ssl() {
    let error = anyhow!("Connection failed: SSL handshake error");
    assert!(is_tls_error(&error));
}

#[test]
fn test_is_tls_error_lowercase_tls() {
    let error = anyhow!("tls connection refused");
    assert!(is_tls_error(&error));
}

#[test]
fn test_is_tls_error_uppercase_tls() {
    let error = anyhow!("TLS connection refused");
    assert!(is_tls_error(&error));
}

#[test]
fn test_is_tls_error_lowercase_certificate() {
    let error = anyhow!("Invalid certificate chain");
    assert!(is_tls_error(&error));
}

#[test]
fn test_is_tls_error_uppercase_certificate() {
    let error = anyhow!("Certificate verification failed");
    assert!(is_tls_error(&error));
}

#[test]
fn test_is_not_tls_error() {
    let error = anyhow!("Connection timeout");
    assert!(!is_tls_error(&error));

    let error = anyhow!("Authentication failed");
    assert!(!is_tls_error(&error));

    let error = anyhow!("Database not found");
    assert!(!is_tls_error(&error));
}

#[test]
fn test_is_tls_error_mixed_case() {
    // "SSL error" contains both "SSL" and "ssl"
    let error = anyhow!("Connection failed: SSL error in ssl handshake");
    assert!(is_tls_error(&error));

    // "TLS" uppercase is detected
    let error = anyhow!("Connection failed: TLS connection refused");
    assert!(is_tls_error(&error));

    // "Certificate" with capital C is detected
    let error = anyhow!("Invalid Certificate chain");
    assert!(is_tls_error(&error));
}

#[test]
fn test_is_tls_error_multiple_keywords() {
    let error = anyhow!("SSL/TLS certificate verification failed");
    assert!(is_tls_error(&error));

    let error = anyhow!("TLS handshake failed: invalid certificate");
    assert!(is_tls_error(&error));
}

#[test]
fn test_is_tls_error_embedded_keywords() {
    let error = anyhow!("Error in sslconnect: handshake failed");
    assert!(is_tls_error(&error));

    let error = anyhow!("certificate_verify_failed in TLS setup");
    assert!(is_tls_error(&error));
}

/// Count the series of `metric_name` carrying `database`.
fn series_count(metric_name: &str, database: &str) -> usize {
    crate::metrics::REGISTRY
        .gather()
        .into_iter()
        .find(|family| family.name() == metric_name)
        .map_or(0, |family| {
            family
                .get_metric()
                .iter()
                .filter(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .any(|lp| lp.name() == "database" && lp.value() == database)
                })
                .count()
        })
}

fn tls_result(
    version: Option<&str>,
    cipher: Option<&str>,
    expiry_days: Option<i64>,
) -> HealthCheckResult {
    HealthCheckResult {
        version: "TestDB 1.0".to_string(),
        db_host: None,
        uptime_seconds: None,
        tls_metadata: Some(crate::tls::TlsMetadata {
            version: version.map(ToString::to_string),
            cipher: cipher.map(ToString::to_string),
            cert_subject: None,
            cert_issuer: None,
            cert_expiry_days: expiry_days,
        }),
        read_only: false,
        read_only_reason: None,
    }
}

/// Regression: `dbpulse_tls_info` encodes the version and cipher as label
/// values, so a renegotiated cipher must retire the previous series
/// instead of leaving it pinned at 1 forever.
#[test]
fn tls_info_retires_the_previous_version_and_cipher() {
    let database = "test-tls-info-churn";
    let mut labels = LoopLabels::default();

    update_tls_info_metric(
        database,
        Some(("TLSv1.2", "ECDHE-RSA-AES128-GCM-SHA256")),
        &mut labels.tls,
    );
    assert_eq!(series_count("dbpulse_tls_info", database), 1);

    update_tls_info_metric(
        database,
        Some(("TLSv1.3", "TLS_AES_256_GCM_SHA384")),
        &mut labels.tls,
    );
    assert_eq!(
        series_count("dbpulse_tls_info", database),
        1,
        "the superseded version/cipher combination must not linger"
    );
    assert_eq!(
        labels.tls,
        Some(("TLSv1.3".to_string(), "TLS_AES_256_GCM_SHA384".to_string()))
    );
}

/// Regression: when TLS stops being reported the series must disappear
/// rather than keep asserting a connection that is no longer encrypted.
#[test]
fn tls_info_series_is_dropped_when_tls_is_no_longer_reported() {
    let database = "test-tls-info-absent";
    let mut labels = LoopLabels::default();

    update_tls_info_metric(
        database,
        Some(("TLSv1.3", "TLS_AES_256_GCM_SHA384")),
        &mut labels.tls,
    );
    assert_eq!(series_count("dbpulse_tls_info", database), 1);

    update_tls_info_metric(database, None, &mut labels.tls);
    assert_eq!(series_count("dbpulse_tls_info", database), 0);
    assert!(labels.tls.is_none());
}

#[test]
fn read_only_and_failed_checks_retire_stale_gauges() {
    let db = "test-stale-gauges";
    let mut labels = LoopLabels {
        last_size_check: Some(Instant::now()),
        ..LoopLabels::default()
    };
    let mut pulse = Pulse::default();
    metrics::DATABASE_SIZE_BYTES
        .with_label_values(&[db])
        .set(42);
    metrics::BLOCKED_SESSIONS.with_label_values(&[db]).set(3);
    metrics::TABLE_ROWS
        .with_label_values(&[db, "dbpulse_rw"])
        .set(7);
    metrics::TABLE_SIZE_BYTES
        .with_label_values(&[db, "dbpulse_rw"])
        .set(123);
    metrics::REPLICATION_LAG.with_label_values(&[db]).set(2);
    record_success(
        db,
        OffsetDateTime::now_utc(),
        &mut pulse,
        &health_result("18", true),
        &mut labels,
    );
    assert!(labels.last_size_check.is_none());
    for name in [
        "dbpulse_database_size_bytes",
        "dbpulse_blocked_sessions",
        "dbpulse_table_rows",
        "dbpulse_table_size_bytes",
    ] {
        assert_eq!(series_count(name, db), 0, "{name}");
    }
    let observed = [
        "dbpulse_database_readonly",
        "dbpulse_database_version_info",
        "dbpulse_replication_lag_seconds",
    ];
    for name in observed {
        assert_eq!(series_count(name, db), 1, "{name}");
    }
    record_error(
        db,
        &anyhow::anyhow!("connection refused"),
        None,
        &TlsConfig::default(),
        &mut labels,
    );
    for name in observed {
        assert_eq!(series_count(name, db), 0, "{name}");
    }
}

/// Regression: a *failed* check must retire the TLS series too.
///
/// `record_error` cleared the host label but left `dbpulse_tls_info` and
/// `dbpulse_tls_cert_expiry_days` untouched, so a database that had been
/// unreachable for hours went on advertising an active cipher suite and a
/// comfortable certificate expiry. The success path already applied
/// "absent beats stale"; the error path did not.
#[test]
fn failed_check_retires_tls_series() {
    let database = "test-tls-cleared-on-error";
    let mut labels = LoopLabels::default();
    let mut pulse = Pulse::default();

    apply_tls_metrics(
        database,
        &mut pulse,
        &tls_result(Some("TLSv1.3"), Some("TLS_AES_256_GCM_SHA384"), Some(90)),
        &mut labels,
    );
    assert_eq!(series_count("dbpulse_tls_info", database), 1);
    assert_eq!(series_count("dbpulse_tls_cert_expiry_days", database), 1);

    let tls = TlsConfig {
        mode: crate::tls::TlsMode::Require,
        ..TlsConfig::default()
    };
    record_error(
        database,
        &anyhow::anyhow!("connection refused"),
        None,
        &tls,
        &mut labels,
    );

    assert_eq!(
        series_count("dbpulse_tls_info", database),
        0,
        "a cipher suite for a connection that failed must not stay exported"
    );
    assert_eq!(
        series_count("dbpulse_tls_cert_expiry_days", database),
        0,
        "a stale expiry outlives the connection it described and hides an expiring cert"
    );
}

/// Regression: a certificate expiry that can no longer be probed must go
/// absent. Keeping the last value would report a comfortable expiry for a
/// certificate nobody has managed to read since, which is precisely the
/// alert an operator most needs to fire.
#[test]
fn cert_expiry_is_dropped_when_the_probe_stops_reporting() {
    let database = "test-cert-expiry-stale";
    let mut labels = LoopLabels::default();
    let mut pulse = Pulse::default();

    apply_tls_metrics(
        database,
        &mut pulse,
        &tls_result(Some("TLSv1.3"), Some("TLS_AES_256_GCM_SHA384"), Some(30)),
        &mut labels,
    );
    assert_eq!(series_count("dbpulse_tls_cert_expiry_days", database), 1);

    apply_tls_metrics(
        database,
        &mut pulse,
        &tls_result(Some("TLSv1.3"), Some("TLS_AES_256_GCM_SHA384"), None),
        &mut labels,
    );
    assert_eq!(
        series_count("dbpulse_tls_cert_expiry_days", database),
        0,
        "a probe that stopped returning an expiry must not leave a stale value"
    );
}

/// The pulse line must forget TLS details once they stop being reported,
/// instead of repeating the last successful handshake's values.
#[test]
fn pulse_line_clears_tls_fields_when_tls_is_absent() {
    let database = "test-pulse-tls-fields";
    let mut labels = LoopLabels::default();
    let mut pulse = Pulse::default();

    apply_tls_metrics(
        database,
        &mut pulse,
        &tls_result(Some("TLSv1.3"), Some("TLS_AES_256_GCM_SHA384"), Some(10)),
        &mut labels,
    );
    assert_eq!(pulse.tls_version.as_deref(), Some("TLSv1.3"));

    let plaintext = HealthCheckResult {
        version: "TestDB 1.0".to_string(),
        db_host: None,
        uptime_seconds: None,
        tls_metadata: None,
        read_only: false,
        read_only_reason: None,
    };
    apply_tls_metrics(database, &mut pulse, &plaintext, &mut labels);

    assert!(pulse.tls_version.is_none());
    assert!(pulse.tls_cipher.is_none());
}

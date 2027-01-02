//! Verify probe result labels, optional series, and read-only output.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{super::*, health_result};

#[test]
fn test_read_only_reason_reaches_the_pulse_line() {
    // Regression: read-only used to be conveyed by appending the reason to
    // the version string, so it showed up in the JSON line operators read.
    // Moving read-only into a flag dropped it from stdout entirely -- the
    // reason was captured into HealthCheckResult and never read again. The
    // old test only asserted `pulse.version`, the field the data had just
    // moved out of, so nothing caught it.
    let mut labels = LoopLabels::default();
    let mut pulse = Pulse::default();

    record_success(
        "readonly_json_db",
        OffsetDateTime::now_utc(),
        &mut pulse,
        &health_result("PostgreSQL 16.0", true),
        &mut labels,
    );

    assert!(pulse.read_only);
    assert_eq!(
        pulse.read_only_reason.as_deref(),
        Some("Database is in recovery mode")
    );

    let json = serde_json::to_string(&pulse).unwrap();
    assert!(
        json.contains(r#""read_only":true"#),
        "read-only state missing from the pulse line: {json}"
    );
    assert!(
        json.contains("Database is in recovery mode"),
        "read-only reason missing from the pulse line: {json}"
    );
}

#[test]
fn test_writable_pulse_line_omits_read_only_fields() {
    // A healthy database should not gain noise in its pulse line.
    let mut labels = LoopLabels::default();
    let mut pulse = Pulse::default();

    record_success(
        "writable_json_db",
        OffsetDateTime::now_utc(),
        &mut pulse,
        &health_result("PostgreSQL 16.0", false),
        &mut labels,
    );

    let json = serde_json::to_string(&pulse).unwrap();
    assert!(!json.contains("read_only"), "unexpected noise: {json}");
}

fn uptime_metric_exists(database: &str) -> bool {
    crate::metrics::REGISTRY.gather().into_iter().any(|family| {
        family.name() == "dbpulse_database_uptime_seconds"
            && family.get_metric().iter().any(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.name() == "database" && l.value() == database)
            })
    })
}

/// Regression: a gauge that stops being written keeps its last sample
/// forever. When the server stopped reporting uptime, the previous reading
/// stayed on `/metrics` and aged silently, indistinguishable from a live
/// one. Absent beats stale.
#[test]
fn uptime_series_is_retired_when_the_server_stops_reporting_it() {
    let database = "uptime_retire_db";
    let mut labels = LoopLabels::default();
    let mut pulse = Pulse::default();

    let mut with_uptime = health_result("PostgreSQL 16.0", false);
    with_uptime.uptime_seconds = Some(4_242);
    record_success(
        database,
        OffsetDateTime::now_utc(),
        &mut pulse,
        &with_uptime,
        &mut labels,
    );
    assert!(
        uptime_metric_exists(database),
        "a reported uptime should be published"
    );

    let without = health_result("PostgreSQL 16.0", false);
    assert!(without.uptime_seconds.is_none());
    record_success(
        database,
        OffsetDateTime::now_utc(),
        &mut pulse,
        &without,
        &mut labels,
    );
    assert!(
        !uptime_metric_exists(database),
        "the series must be retired, not left at its last value"
    );
}

#[test]
fn test_read_only_flag_drives_the_readonly_metric() {
    // Asserts only on the per-database labelled series: PULSE is a process
    // -wide gauge that other tests in this binary mutate concurrently.
    let database = "readonly_flag_db";
    let mut labels = LoopLabels::default();
    let mut pulse = Pulse::default();

    record_success(
        database,
        OffsetDateTime::now_utc(),
        &mut pulse,
        &health_result("PostgreSQL 16.0", true),
        &mut labels,
    );
    assert_eq!(DB_READONLY.with_label_values(&[database]).get(), 1);
    let checks = |status| {
        ITERATIONS_TOTAL
            .with_label_values(&[database, status])
            .get()
    };
    assert_eq!(
        (checks("read_only"), checks("error"), checks("success")),
        (1, 0, 0)
    );
    for error_type in crate::metrics::ERROR_TYPES {
        assert_eq!(
            DB_ERRORS.with_label_values(&[database, error_type]).get(),
            0,
            "a read-only answer is not a {error_type} error"
        );
    }

    record_success(
        database,
        OffsetDateTime::now_utc(),
        &mut pulse,
        &health_result("PostgreSQL 16.0", false),
        &mut labels,
    );
    assert_eq!(DB_READONLY.with_label_values(&[database]).get(), 0);
}

#[test]
fn test_read_only_state_never_leaks_into_the_version_label() {
    // Regression: read-only used to be signalled by appending text to the
    // version string, which is used as a Prometheus label. That churned the
    // series on every flip and mixed volatile state into an identity label.
    let database = "readonly_label_db";
    let version = "MariaDB 11.4.5";
    let mut labels = LoopLabels::default();
    let mut pulse = Pulse::default();

    record_success(
        database,
        OffsetDateTime::now_utc(),
        &mut pulse,
        &health_result(version, true),
        &mut labels,
    );

    assert!(version_metric_exists(database, version));
    assert_eq!(version_metric_count_for_database(database), 1);
    assert_eq!(pulse.version, version);
}

fn version_metric_exists(database: &str, version: &str) -> bool {
    crate::metrics::REGISTRY.gather().into_iter().any(|family| {
        family.name() == "dbpulse_database_version_info"
            && family.get_metric().iter().any(|metric| {
                let labels = metric.get_label();
                labels
                    .iter()
                    .any(|lp| lp.name() == "database" && lp.value() == database)
                    && labels
                        .iter()
                        .any(|lp| lp.name() == "version" && lp.value() == version)
            })
    })
}

fn version_metric_count_for_database(database: &str) -> usize {
    crate::metrics::REGISTRY
        .gather()
        .into_iter()
        .find(|family| family.name() == "dbpulse_database_version_info")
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

fn host_metric_exists(database: &str, host: &str) -> bool {
    crate::metrics::REGISTRY.gather().into_iter().any(|family| {
        family.name() == "dbpulse_database_host_info"
            && family.get_metric().iter().any(|metric| {
                let labels = metric.get_label();
                labels
                    .iter()
                    .any(|lp| lp.name() == "database" && lp.value() == database)
                    && labels
                        .iter()
                        .any(|lp| lp.name() == "host" && lp.value() == host)
            })
    })
}

fn host_metric_count_for_database(database: &str) -> usize {
    crate::metrics::REGISTRY
        .gather()
        .into_iter()
        .find(|family| family.name() == "dbpulse_database_host_info")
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

#[test]
fn test_update_database_version_metric_replaces_old_version_label() {
    let database = "test-version-transition";
    let v1 = "MariaDB 11.4.5 - Database is in read-only mode";
    let v2 = "MariaDB 11.4.5";
    let mut last_version = None;

    update_database_version_metric(database, v1, &mut last_version);
    assert!(version_metric_exists(database, v1));
    assert_eq!(version_metric_count_for_database(database), 1);

    update_database_version_metric(database, v2, &mut last_version);
    assert!(version_metric_exists(database, v2));
    assert!(!version_metric_exists(database, v1));
    assert_eq!(version_metric_count_for_database(database), 1);
}

#[test]
fn test_update_database_version_metric_same_version_keeps_single_series() {
    let database = "test-version-same";
    let version = "PostgreSQL 16.3";
    let mut last_version = None;

    update_database_version_metric(database, version, &mut last_version);
    update_database_version_metric(database, version, &mut last_version);

    assert!(version_metric_exists(database, version));
    assert_eq!(version_metric_count_for_database(database), 1);
}

#[test]
fn test_update_database_host_metric_replaces_old_host_label() {
    let database = "test-host-transition";
    let h1 = "db-a";
    let h2 = "db-b";
    let mut last_host = None;

    update_database_host_metric(database, Some(h1), &mut last_host);
    assert!(host_metric_exists(database, h1));
    assert_eq!(host_metric_count_for_database(database), 1);

    update_database_host_metric(database, Some(h2), &mut last_host);
    assert!(host_metric_exists(database, h2));
    assert!(!host_metric_exists(database, h1));
    assert_eq!(host_metric_count_for_database(database), 1);
}

#[test]
fn test_update_database_host_metric_same_host_keeps_single_series() {
    let database = "test-host-same";
    let host = "db-primary";
    let mut last_host = None;

    update_database_host_metric(database, Some(host), &mut last_host);
    update_database_host_metric(database, Some(host), &mut last_host);

    assert!(host_metric_exists(database, host));
    assert_eq!(host_metric_count_for_database(database), 1);
}

#[test]
fn test_update_database_host_metric_none_clears_previous_label() {
    let database = "test-host-clear";
    let host = "db-primary";
    let mut last_host = None;

    update_database_host_metric(database, Some(host), &mut last_host);
    assert!(host_metric_exists(database, host));

    update_database_host_metric(database, None, &mut last_host);
    assert!(!host_metric_exists(database, host));
    assert_eq!(host_metric_count_for_database(database), 0);
}

//! Report database identity, replication, and monitoring-table state.

use super::{REGISTRY, ResultExt};
use prometheus::{
    IntCounterVec, IntGaugeVec, opts, register_int_counter_vec_with_registry,
    register_int_gauge_vec_with_registry,
};
use std::sync::LazyLock;

pub static DATABASE_VERSION_INFO: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    register_int_gauge_vec_with_registry!(
        opts!(
            "dbpulse_database_version_info",
            "Database server version info (value is always 1)"
        ),
        &["database", "version"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

pub static DATABASE_HOST_INFO: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    register_int_gauge_vec_with_registry!(
        opts!(
            "dbpulse_database_host_info",
            "Server address or hostname (value is always 1)"
        ),
        &["database", "host"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

pub static DATABASE_UPTIME_SECONDS: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    register_int_gauge_vec_with_registry!(
        opts!(
            "dbpulse_database_uptime_seconds",
            "How long (in seconds) the database has been up"
        ),
        &["database"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

pub static ROWS_AFFECTED: LazyLock<IntCounterVec> = LazyLock::new(|| {
    register_int_counter_vec_with_registry!(
        opts!(
            "dbpulse_rows_affected_total",
            "Total rows affected by operations"
        ),
        &["database", "operation"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

pub static TABLE_SIZE_BYTES: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    register_int_gauge_vec_with_registry!(
        opts!(
            "dbpulse_table_size_bytes",
            "Approximate table size in bytes"
        ),
        &["database", "table"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

pub static TABLE_ROWS: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    register_int_gauge_vec_with_registry!(
        opts!("dbpulse_table_rows", "Approximate row count"),
        &["database", "table"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

pub static TABLE_RECREATED: LazyLock<IntCounterVec> = LazyLock::new(|| {
    register_int_counter_vec_with_registry!(
        opts!(
            "dbpulse_table_recreated_total",
            "Times the monitoring table vanished mid-check and was recreated"
        ),
        &["database"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

/// Times the read-back row had been overwritten by another dbpulse instance.
///
/// Instances share one table and `--range` does not partition the ID space, so
/// two monitors eventually choose the same row. That is expected on a
/// multi-instance deployment and is not a database fault, but it is worth
/// seeing: a high rate means `--range` is too small for the number of
/// instances, and a nonzero value on a single-instance deployment means
/// something else is writing to the table.
pub static RW_ROW_CONTENTION: LazyLock<IntCounterVec> = LazyLock::new(|| {
    register_int_counter_vec_with_registry!(
        opts!(
            "dbpulse_rw_row_contention_total",
            "Times the read/write check row was overwritten by another writer"
        ),
        &["database"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

/// Failures of best-effort table maintenance.
///
/// The `DROP TABLE` that keeps the monitoring table from growing without bound
/// is deliberately not fatal -- a monitor that stops reporting because it could
/// not tidy up is worse than one carrying a slightly large table. But
/// discarding the error entirely means a permission change or a lock that
/// blocks maintenance forever is invisible until the table has grown large
/// enough to cause a real outage. Count it so it can be alerted on.
pub static TABLE_MAINTENANCE_ERRORS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    register_int_counter_vec_with_registry!(
        opts!(
            "dbpulse_table_maintenance_errors_total",
            "Failures of the periodic monitoring-table maintenance, by operation"
        ),
        &["database", "operation"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

pub static DB_READONLY: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    register_int_gauge_vec_with_registry!(
        opts!(
            "dbpulse_database_readonly",
            "1 if database is in read-only mode"
        ),
        &["database"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

pub static REPLICATION_LAG: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    register_int_gauge_vec_with_registry!(
        opts!(
            "dbpulse_replication_lag_seconds",
            "Replication lag in seconds (for replicas)"
        ),
        &["database"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

/// Sessions currently *waiting* on a lock.
///
/// Named for what the query measures. It counts the victims of contention, not
/// the culprits: PostgreSQL selects `wait_event_type = 'Lock'` and MySQL
/// selects processlist states matching `lock`, both of which are sessions that
/// are stuck. A single blocking transaction can produce many blocked sessions,
/// so reading this as "queries blocking others" overstates the cause and
/// understates nothing.
pub static BLOCKED_SESSIONS: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    register_int_gauge_vec_with_registry!(
        opts!(
            "dbpulse_blocked_sessions",
            "Number of sessions currently waiting on a lock"
        ),
        &["database"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

pub static DATABASE_SIZE_BYTES: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    register_int_gauge_vec_with_registry!(
        opts!(
            "dbpulse_database_size_bytes",
            "Total database size in bytes"
        ),
        &["database"],
        &REGISTRY
    )
    .or_exit("metric can be created")
});

//! Set up PostgreSQL connections and orchestrate synthetic checks.

mod tables;
mod telemetry;

pub use telemetry::REPLICATION_LAG_SQL;

use super::{
    HealthCheckResult, record_replication_lag, utc_from_system_time, validate_identifier,
    validate_range, with_check_deadline,
};
use crate::{
    metrics::{CONNECTION_DURATION, TABLE_ROWS, TABLE_SIZE_BYTES},
    timing::{measure, sizes_due},
    tls::{TlsConfig, TlsMode, cache::CertCache, ensure_crypto_provider},
};
use anyhow::{Context, Result};
use dsn::DSN;
use sqlx::{
    AssertSqlSafe, ConnectOptions, Connection,
    postgres::{PgConnectOptions, PgSslMode},
};
use std::time::{Instant, SystemTime};
use tables::{
    ensure_postgres_index, maybe_drop_postgres_table_hourly, postgres_cleanup_old_records,
    postgres_read_write_cycle_resilient,
};
use telemetry::{
    fetch_postgres_health_info, fetch_postgres_replication_state, maybe_extract_postgres_tls,
    monitor_postgres_blocked_sessions, update_postgres_size_metrics,
    update_postgres_table_rows_metric,
};

/// Test read/write operations on the default table
///
/// Direct library calls have a 30-second deadline.
///
/// # Errors
///
/// Returns an error if database connection or operations fail
pub async fn test_rw(
    dsn: &DSN,
    now: impl Into<SystemTime>,
    range: u32,
    tls: &TlsConfig,
    cert_cache: &CertCache,
) -> Result<HealthCheckResult> {
    test_rw_with_table(dsn, now, range, tls, cert_cache, "dbpulse_rw").await
}

/// Test read/write operations on a specified table
///
/// Direct library calls have a 30-second deadline.
///
/// # Errors
///
/// Returns an error if database connection or operations fail
pub async fn test_rw_with_table(
    dsn: &DSN,
    now: impl Into<SystemTime>,
    range: u32,
    tls: &TlsConfig,
    cert_cache: &CertCache,
    table_name: &str,
) -> Result<HealthCheckResult> {
    with_check_deadline(check(dsn, now.into(), range, tls, cert_cache, table_name)).await
}

async fn check(
    dsn: &DSN,
    now: SystemTime,
    range: u32,
    tls: &TlsConfig,
    cert_cache: &CertCache,
    table_name: &str,
) -> Result<HealthCheckResult> {
    validate_identifier("table name", table_name)?;
    validate_range(range)?;
    let now = utc_from_system_time(now)?;
    ensure_crypto_provider();
    let options = postgres_connect_options(dsn, tls);
    let mut conn = connect_postgres(&options, dsn).await?;
    let conn_start = Instant::now();
    measure(
        "postgres",
        "ping",
        sqlx::raw_sql("SELECT 1").execute(&mut conn),
    )
    .await?;
    measure(
        "postgres",
        "session_setup",
        set_postgres_session_timeouts(&mut conn),
    )
    .await?;
    let health_info = measure(
        "postgres",
        "server_info",
        fetch_postgres_health_info(&mut conn, table_name),
    )
    .await?;

    // Fetch recovery state and lag together. These used to be two consecutive
    // queries even though the lag expression already called
    // `pg_is_in_recovery()`, adding a full network round trip to every check.
    // Keeping the primary's `NULL` lag result is important: it retires the
    // previous gauge when a standby is promoted instead of freezing it at its
    // last pre-promotion value.
    let replication_state = measure(
        "postgres",
        "replication",
        fetch_postgres_replication_state(&mut conn),
    )
    .await?;
    record_replication_lag("postgres", replication_state.lag_seconds);

    let read_only_reason = if replication_state.in_recovery {
        Some("Database is in recovery mode")
    } else {
        health_info
            .read_only
            .then_some("Transaction read-only mode enabled")
    };
    if read_only_reason.is_none() {
        monitor_postgres_blocked_sessions(&mut conn).await;
        let id = postgres_read_write_cycle_resilient(&mut conn, now, range, table_name).await?;
        if !health_info.index_exists {
            ensure_postgres_index(&mut conn, table_name).await;
        }
        postgres_cleanup_old_records(&mut conn, table_name).await;
        if maybe_drop_postgres_table_hourly(&mut conn, now, id, table_name).await {
            let _ = TABLE_ROWS.remove_label_values(&["postgres", table_name]);
            let _ = TABLE_SIZE_BYTES.remove_label_values(&["postgres", table_name]);
            crate::timing::invalidate_sizes();
        } else {
            update_postgres_table_rows_metric(&mut conn, table_name).await;
            if sizes_due(health_info.db_host.as_deref()) {
                update_postgres_size_metrics(&mut conn, table_name).await;
            }
        }
    }

    let tls_metadata = maybe_extract_postgres_tls(dsn, tls, &mut conn, cert_cache).await;
    let _ = measure("postgres", "close", conn.close()).await;
    CONNECTION_DURATION.observe(conn_start.elapsed().as_secs_f64());

    Ok(HealthCheckResult {
        version: health_info.version.context("Expected database version")?,
        db_host: health_info.db_host,
        uptime_seconds: health_info.uptime_seconds,
        tls_metadata,
        read_only: read_only_reason.is_some(),
        read_only_reason: read_only_reason.map(str::to_owned),
    })
}

fn postgres_connect_options(dsn: &DSN, tls: &TlsConfig) -> PgConnectOptions {
    let mut options = PgConnectOptions::new()
        .username(dsn.username.clone().unwrap_or_default().as_ref())
        .password(dsn.password.clone().unwrap_or_default().as_str())
        .database(dsn.database.clone().unwrap_or_default().as_ref());

    if let Some(host) = &dsn.host {
        options = options.host(host.as_str()).port(dsn.port.unwrap_or(5432));
    } else if let Some(socket) = &dsn.socket {
        options = options.socket(socket.as_str());
    }

    options = match tls.mode {
        TlsMode::Disable => options.ssl_mode(PgSslMode::Disable),
        TlsMode::Require => options.ssl_mode(PgSslMode::Require),
        TlsMode::VerifyCA => {
            let mut opts = options.ssl_mode(PgSslMode::VerifyCa);
            if let Some(ca_path) = &tls.ca {
                opts = opts.ssl_root_cert(ca_path);
            }
            opts
        }
        TlsMode::VerifyFull => {
            let mut opts = options.ssl_mode(PgSslMode::VerifyFull);
            if let Some(ca_path) = &tls.ca {
                opts = opts.ssl_root_cert(ca_path);
            }
            opts
        }
    };

    if let (Some(cert_path), Some(key_path)) = (&tls.cert, &tls.key) {
        options = options.ssl_client_cert(cert_path).ssl_client_key(key_path);
    }

    options
}

async fn connect_postgres(options: &PgConnectOptions, dsn: &DSN) -> Result<sqlx::PgConnection> {
    match measure("postgres", "connect", options.connect()).await {
        Err(error) if matches!(error.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::Database(db)) if db.code().as_deref() == Some("3D000")) =>
        {
            measure(
                "postgres",
                "create_database",
                create_postgres_database(options, dsn),
            )
            .await?;
            measure("postgres", "connect", options.connect()).await
        }
        result => result,
    }
}

async fn create_postgres_database(options: &PgConnectOptions, dsn: &DSN) -> Result<()> {
    // The name is interpolated unquoted, so hold it to the same identifier
    // rules as the table name: anything else used to fail with a bare syntax
    // error from the server.
    let database = dsn.database.clone().unwrap_or_default();
    validate_identifier("database name", &database)?;

    let tmp_options = options.clone().database("postgres");
    let mut tmp_conn = tmp_options.connect().await?;
    sqlx::query(AssertSqlSafe(format!("CREATE DATABASE {database}")))
        .execute(&mut tmp_conn)
        .await?;
    Ok(())
}

async fn set_postgres_session_timeouts(conn: &mut sqlx::PgConnection) -> Result<()> {
    sqlx::raw_sql("SET statement_timeout = '5s'; SET lock_timeout = '2s'")
        .execute(conn)
        .await
        .context("Failed to set PostgreSQL session timeouts")?;
    Ok(())
}

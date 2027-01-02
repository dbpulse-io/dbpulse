//! Set up MySQL and MariaDB connections and orchestrate synthetic checks.

mod tables;
mod telemetry;

use super::{
    HealthCheckResult, utc_from_system_time, validate_identifier, validate_range,
    with_check_deadline,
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
    mysql::{MySqlConnectOptions, MySqlConnection, MySqlDatabaseError, MySqlSslMode},
};
use std::time::{Instant, SystemTime};
use tables::{
    maybe_drop_mysql_table_hourly, mysql_cleanup_old_records, mysql_read_write_cycle_resilient,
};
use telemetry::{
    fetch_mysql_health_info, maybe_extract_mysql_tls, maybe_record_mysql_replication_lag,
    monitor_mysql_blocked_sessions, update_mysql_size_metrics, update_mysql_table_rows_metric,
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
    let options = mysql_connect_options(dsn, tls);
    let mut conn = connect_mysql(&options, dsn).await?;
    let conn_start = Instant::now();
    measure(
        "mysql",
        "ping",
        sqlx::raw_sql("SELECT 1").execute(&mut conn),
    )
    .await?;
    measure(
        "mysql",
        "session_setup",
        set_mysql_session_timeouts(&mut conn),
    )
    .await?;
    let health_info = measure("mysql", "server_info", fetch_mysql_health_info(&mut conn)).await?;

    // Recorded on every check rather than only while read-only: a gauge that
    // stops being written keeps its last value, so a replica promoted to
    // primary would otherwise report its final pre-promotion lag forever.
    maybe_record_mysql_replication_lag(&mut conn).await;

    let read_only_reason = health_info
        .read_only
        .then_some("Database is in read-only mode");
    if read_only_reason.is_none() {
        monitor_mysql_blocked_sessions(&mut conn).await;
        let id = mysql_read_write_cycle_resilient(&mut conn, now, range, table_name).await?;
        mysql_cleanup_old_records(&mut conn, table_name).await;
        if maybe_drop_mysql_table_hourly(&mut conn, now, id, table_name).await {
            let _ = TABLE_ROWS.remove_label_values(&["mysql", table_name]);
            let _ = TABLE_SIZE_BYTES.remove_label_values(&["mysql", table_name]);
            crate::timing::invalidate_sizes();
        } else {
            update_mysql_table_rows_metric(&mut conn, table_name).await;
            if sizes_due(health_info.db_host.as_deref()) {
                update_mysql_size_metrics(&mut conn, table_name).await;
            }
        }
    }

    let tls_metadata = maybe_extract_mysql_tls(dsn, tls, &mut conn, cert_cache).await;
    let _ = measure("mysql", "close", conn.close()).await;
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

fn mysql_error_number(error: &sqlx::Error) -> Option<u16> {
    error
        .as_database_error()?
        .try_downcast_ref::<MySqlDatabaseError>()
        .map(MySqlDatabaseError::number)
}

fn mysql_connect_options(dsn: &DSN, tls: &TlsConfig) -> MySqlConnectOptions {
    let mut options = MySqlConnectOptions::new()
        .username(dsn.username.clone().unwrap_or_default().as_ref())
        .password(dsn.password.clone().unwrap_or_default().as_str())
        .database(dsn.database.clone().unwrap_or_default().as_ref());

    if let Some(host) = &dsn.host {
        options = options.host(host.as_str()).port(dsn.port.unwrap_or(3306));
    } else if let Some(socket) = &dsn.socket {
        options = options.socket(socket.as_str());
    }

    options = match tls.mode {
        TlsMode::Disable => options.ssl_mode(MySqlSslMode::Disabled),
        TlsMode::Require => options.ssl_mode(MySqlSslMode::Required),
        TlsMode::VerifyCA => {
            let mut opts = options.ssl_mode(MySqlSslMode::VerifyCa);
            if let Some(ca_path) = &tls.ca {
                opts = opts.ssl_ca(ca_path);
            }
            opts
        }
        TlsMode::VerifyFull => {
            let mut opts = options.ssl_mode(MySqlSslMode::VerifyIdentity);
            if let Some(ca_path) = &tls.ca {
                opts = opts.ssl_ca(ca_path);
            }
            opts
        }
    };

    if let (Some(cert_path), Some(key_path)) = (&tls.cert, &tls.key) {
        options = options.ssl_client_cert(cert_path).ssl_client_key(key_path);
    }

    options
}

async fn connect_mysql(options: &MySqlConnectOptions, dsn: &DSN) -> Result<MySqlConnection> {
    match measure("mysql", "connect", options.connect()).await {
        Err(error)
            if error
                .downcast_ref::<sqlx::Error>()
                .and_then(mysql_error_number)
                == Some(1049) =>
        {
            measure(
                "mysql",
                "create_database",
                create_mysql_database(options, dsn),
            )
            .await?;
            measure("mysql", "connect", options.connect()).await
        }
        result => result,
    }
}

async fn create_mysql_database(options: &MySqlConnectOptions, dsn: &DSN) -> Result<()> {
    // The name is interpolated unquoted, so hold it to the same identifier
    // rules as the table name: anything else used to fail with a bare syntax
    // error from the server.
    let database = dsn.database.clone().unwrap_or_default();
    validate_identifier("database name", &database)?;

    let tmp_options = options.clone().database("mysql");
    let mut tmp_conn = tmp_options.connect().await?;
    sqlx::query(AssertSqlSafe(format!("CREATE DATABASE {database}")))
        .execute(&mut tmp_conn)
        .await?;
    Ok(())
}

async fn set_mysql_session_timeouts(conn: &mut MySqlConnection) -> Result<()> {
    if sqlx::query("SET SESSION max_execution_time = 5000")
        .execute(&mut *conn)
        .await
        .is_err()
    {
        let _ = sqlx::query("SET SESSION max_statement_time = 5")
            .execute(&mut *conn)
            .await;
    }

    sqlx::query("SET SESSION innodb_lock_wait_timeout = 2")
        .execute(&mut *conn)
        .await
        .context("Failed to set innodb_lock_wait_timeout")?;
    Ok(())
}

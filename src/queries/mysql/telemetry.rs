//! Collect MySQL and MariaDB health, replication, table size, and TLS metadata.

use super::mysql_error_number;
use crate::{
    metrics::{
        BLOCKED_SESSIONS, DATABASE_SIZE_BYTES, TABLE_ROWS, TABLE_SIZE_BYTES, TLS_CERT_PROBE_ERRORS,
    },
    queries::{classify_cert_probe_error, record_replication_lag, set_or_retire},
    timing::measure,
    tls::{
        TlsConfig, TlsMetadata, TlsProbeProtocol,
        cache::{CertCache, get_cert_metadata_cached},
        probe::expiry_days_from_remaining,
    },
};
use anyhow::{Context, Result};
use dsn::DSN;
use sqlx::{AssertSqlSafe, MySqlConnection, Row};
use time::{
    OffsetDateTime, PrimitiveDateTime, format_description::StaticFormatDescription,
    macros::format_description,
};

const MYSQL_SSL_DATE_FORMATS: [StaticFormatDescription; 2] = [
    format_description!(
        "[month repr:short case_sensitive:false] [day padding:space] [hour]:[minute]:[second] [year] GMT"
    ),
    format_description!("[year]-[month]-[day] [hour]:[minute]:[second]"),
];

pub(super) struct MySqlHealthInfo {
    pub(super) read_only: bool,
    pub(super) version: Option<String>,
    pub(super) db_host: Option<String>,
    pub(super) uptime_seconds: Option<i64>,
}

pub(super) async fn fetch_mysql_health_info(conn: &mut MySqlConnection) -> Result<MySqlHealthInfo> {
    // MariaDB 12 returns an enum (OFF, ON, NO_LOCK, ...), while MySQL
    // returns 0 or 1. A numeric cast maps MariaDB's ON to zero.
    let row = sqlx::query("SELECT VERSION(), CAST(@@read_only AS CHAR)")
        .fetch_one(&mut *conn)
        .await
        .context("Failed to fetch MySQL server information")?;
    let version = row.try_get(0)?;
    let mode: String = row.try_get(1)?;
    let read_only = mode != "0" && !mode.eq_ignore_ascii_case("OFF");
    let db_host = sqlx::query_scalar("SELECT @@hostname")
        .fetch_optional(&mut *conn)
        .await
        .ok()
        .flatten();
    let uptime_seconds = sqlx::query("SHOW GLOBAL STATUS LIKE 'Uptime'")
        .fetch_optional(&mut *conn)
        .await
        .ok()
        .flatten()
        .and_then(|row| {
            row.try_get::<String, _>("Value")
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
        });

    Ok(MySqlHealthInfo {
        read_only,
        version,
        db_host,
        uptime_seconds,
    })
}

/// Column reporting replica delay.
///
/// MySQL renamed this to `Seconds_Behind_Source` in 8.0.22; MariaDB added
/// `SHOW REPLICA STATUS` as an alias but kept the original column name, so
/// reading only the new name silently reports no lag on every MariaDB replica.
const REPLICA_LAG_COLUMNS: [&str; 2] = ["Seconds_Behind_Source", "Seconds_Behind_Master"];

/// MariaDB only learned `SHOW REPLICA STATUS` in 10.5, and MySQL deprecated
/// `SHOW SLAVE STATUS` in 8.0.22. Neither name covers every supported server,
/// so try the modern spelling first and fall back on the older one when the
/// server rejects it outright.
pub(super) async fn maybe_record_mysql_replication_lag(conn: &mut MySqlConnection) {
    // Both spellings serve one probe. Count its final outcome only.
    let status = measure("mysql", "replication", async {
        match sqlx::query("SHOW REPLICA STATUS")
            .fetch_optional(&mut *conn)
            .await
        {
            Err(error) if mysql_error_number(&error) == Some(1064) => {
                sqlx::query("SHOW SLAVE STATUS")
                    .fetch_optional(&mut *conn)
                    .await
            }
            result => result,
        }
    })
    .await;
    let lag = status.ok().flatten().and_then(|row| {
        REPLICA_LAG_COLUMNS
            .iter()
            .find_map(|column| row.try_get::<Option<i64>, _>(*column).ok().flatten())
    });

    // A NULL or absent value means replication is not running. Report nothing
    // rather than leaving the previous sample frozen in place, which would
    // describe a halted replica as healthy for as long as the process lives.
    record_replication_lag("mysql", lag);
}

pub(super) async fn monitor_mysql_blocked_sessions(conn: &mut MySqlConnection) {
    // Absent beats stale. Updating only on success left the gauge frozen at the
    // last good reading, so a server that stopped answering this query kept
    // reporting a reassuring 0 -- or, worse, held a spike forever after the
    // contention had cleared.
    //
    // `LIKE '%lock%'` is already case-insensitive under MySQL's default
    // collation, so the `'%Locked%'` alternative it was OR-ed with matched
    // nothing the first pattern had not matched already.
    match measure(
        "mysql",
        "blocked_sessions",
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM information_schema.processlist WHERE state LIKE '%lock%'",
        )
        .fetch_optional(&mut *conn),
    )
    .await
    {
        Ok(Some(blocked_count)) => {
            BLOCKED_SESSIONS
                .with_label_values(&["mysql"])
                .set(blocked_count);
        }
        _ => {
            let _ = BLOCKED_SESSIONS.remove_label_values(&["mysql"]);
        }
    }
}

pub(super) async fn update_mysql_table_rows_metric(conn: &mut MySqlConnection, table_name: &str) {
    let row_count_sql = format!(
        "SELECT CAST(table_rows AS SIGNED) FROM information_schema.TABLES WHERE table_schema = DATABASE() AND table_name = '{table_name}'"
    );
    match measure(
        "mysql",
        "table_rows",
        sqlx::query_scalar::<_, Option<i64>>(AssertSqlSafe(row_count_sql))
            .fetch_optional(&mut *conn),
    )
    .await
    {
        Ok(Some(Some(row_count))) => {
            TABLE_ROWS
                .with_label_values(&["mysql", table_name])
                .set(row_count);
        }
        Ok(Some(None) | None) => {
            // information_schema has no estimate (or no row at all, meaning the
            // table is gone). Fall back to an exact count, and retire the series
            // if even that yields nothing rather than leaving a stale figure.
            let count_sql = format!("SELECT COUNT(*) FROM {table_name}");
            let exact = measure(
                "mysql",
                "count",
                sqlx::query_scalar::<_, i64>(AssertSqlSafe(count_sql)).fetch_optional(&mut *conn),
            )
            .await
            .ok()
            .flatten();
            set_or_retire(&TABLE_ROWS, &["mysql", table_name], exact);
        }
        Err(e) => {
            eprintln!("Error querying table_rows for '{table_name}': {e}");
            set_or_retire(&TABLE_ROWS, &["mysql", table_name], None);
        }
    }
}

pub(super) async fn update_mysql_size_metrics(conn: &mut MySqlConnection, table_name: &str) {
    let size_sql = format!(
        "SELECT CAST(COALESCE(data_length, 0) + COALESCE(index_length, 0) AS SIGNED) FROM information_schema.TABLES WHERE table_schema = DATABASE() AND table_name = '{table_name}'"
    );
    match measure(
        "mysql",
        "table_size",
        sqlx::query_scalar::<_, i64>(AssertSqlSafe(size_sql)).fetch_optional(&mut *conn),
    )
    .await
    {
        Ok(Some(table_bytes)) => {
            TABLE_SIZE_BYTES
                .with_label_values(&["mysql", table_name])
                .set(table_bytes);
        }
        Ok(None) => {
            // The table is absent from information_schema, so it is gone --
            // and its size series must be too, matching the PostgreSQL path.
            // Reporting 0 would freeze a wrong-but-plausible value in place.
            let _ = TABLE_SIZE_BYTES.remove_label_values(&["mysql", table_name]);
        }
        Err(e) => {
            eprintln!("Error querying table size for '{table_name}': {e}");
            let _ = TABLE_SIZE_BYTES.remove_label_values(&["mysql", table_name]);
        }
    }

    match measure("mysql", "database_size", sqlx::query_scalar::<_, i64>(
        "SELECT CAST(SUM(COALESCE(data_length, 0) + COALESCE(index_length, 0)) AS SIGNED) FROM information_schema.TABLES WHERE table_schema = DATABASE()",
    )
    .fetch_optional(&mut *conn)
    ).await
    {
        Ok(Some(db_size)) => {
            DATABASE_SIZE_BYTES.with_label_values(&["mysql"]).set(db_size);
        }
        _ => {
            let _ = DATABASE_SIZE_BYTES.remove_label_values(&["mysql"]);
        }
    }
}

pub(super) async fn maybe_extract_mysql_tls(
    dsn: &DSN,
    tls: &TlsConfig,
    conn: &mut MySqlConnection,
    cert_cache: &CertCache,
) -> Option<TlsMetadata> {
    if tls.mode.is_enabled() {
        extract_tls_metadata(dsn, tls, conn, cert_cache).await.ok()
    } else {
        None
    }
}

/// Extract TLS metadata from `MySQL` connection
async fn extract_tls_metadata(
    dsn: &DSN,
    tls: &TlsConfig,
    conn: &mut sqlx::MySqlConnection,
    cert_cache: &CertCache,
) -> Result<TlsMetadata> {
    let mut cert_subject: Option<String> = None;
    let mut cert_issuer: Option<String> = None;
    let mut cert_expiry_days: Option<i64> = None;

    if tls.mode.is_enabled() {
        match get_cert_metadata_cached(dsn, 3306, TlsProbeProtocol::Mysql, tls, cert_cache).await {
            Ok(Some(probe_metadata)) => {
                cert_subject = probe_metadata.cert_subject;
                cert_issuer = probe_metadata.cert_issuer;
                cert_expiry_days = probe_metadata.cert_expiry_days;
            }
            Ok(None) => {}
            Err(err) => {
                eprintln!("failed to probe MySQL TLS certificate: {err}");
                TLS_CERT_PROBE_ERRORS
                    .with_label_values(&["mysql", classify_cert_probe_error(&err)])
                    .inc();
            }
        }
    }

    // Query SSL status variables
    let rows = measure(
        "mysql",
        "tls_info",
        sqlx::query("SHOW STATUS LIKE 'Ssl%'").fetch_all(conn),
    )
    .await?;

    let mut tls_version: Option<String> = None;
    let mut tls_cipher: Option<String> = None;

    for row in rows {
        let variable_name: String = row.try_get(0)?;
        let value: String = row.try_get(1)?;

        match variable_name.as_str() {
            "Ssl_version" if !value.is_empty() => {
                tls_version = Some(value);
            }
            "Ssl_cipher" if !value.is_empty() => {
                tls_cipher = Some(value);
            }
            "Ssl_server_not_after" => {
                if cert_expiry_days.is_none()
                    && let Some(days) = parse_mysql_ssl_expiry(&value)
                {
                    cert_expiry_days = Some(days);
                }
            }
            _ => {}
        }
    }

    Ok(TlsMetadata {
        version: tls_version,
        cipher: tls_cipher,
        cert_subject,
        cert_issuer,
        cert_expiry_days,
    })
}

fn parse_mysql_ssl_expiry(value: &str) -> Option<i64> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed == "0000-00-00 00:00:00" {
        return None;
    }

    for fmt in MYSQL_SSL_DATE_FORMATS {
        if let Ok(ts) = PrimitiveDateTime::parse(trimmed, fmt) {
            let expiry = ts.assume_utc();
            // Floored via the shared helper, exactly like the probe path:
            // `Duration::num_days` truncates toward zero, so a certificate
            // expired less than 24h ago reported `0`, which matches neither
            // the "expiring" alert (`< 30 and > 0`) nor the "expired" one
            // (`< 0`). This fallback is what unix-socket connections and
            // probe failures rely on.
            return Some(expiry_days_from_remaining(
                expiry - OffsetDateTime::now_utc(),
            ));
        }
    }

    None
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;

    const ISO_LIKE: StaticFormatDescription =
        format_description!("[year]-[month]-[day] [hour]:[minute]:[second]");

    #[test]
    fn test_parse_mysql_ssl_expiry_valid_formats() {
        assert!(parse_mysql_ssl_expiry("Jan  1 00:00:00 2100 GMT").is_some());
        assert!(parse_mysql_ssl_expiry("2100-01-01 00:00:00").is_some());
    }

    #[test]
    fn test_parse_mysql_ssl_expiry_invalid_formats() {
        assert_eq!(parse_mysql_ssl_expiry(""), None);
        assert_eq!(parse_mysql_ssl_expiry("0000-00-00 00:00:00"), None);
        assert_eq!(parse_mysql_ssl_expiry("not a date"), None);
    }

    /// Regression: this fallback used `Duration::num_days`, which truncates
    /// toward zero, so a certificate expired less than 24 hours ago reported
    /// `0` days -- matching neither the documented "expiring" alert
    /// (`< 30 and > 0`) nor the "expired" one (`< 0`). This is the path that
    /// feeds `dbpulse_tls_cert_expiry_days` when the probe returns nothing
    /// (unix-socket connections, probe failures).
    #[test]
    fn a_just_expired_certificate_reports_a_negative_day_count() {
        for hours_ago in [1, 6, 23] {
            let then = (OffsetDateTime::now_utc() - time::Duration::hours(hours_ago))
                .format(ISO_LIKE)
                .unwrap();
            let days =
                parse_mysql_ssl_expiry(&then).unwrap_or_else(|| panic!("failed to parse `{then}`"));
            assert!(
                days < 0,
                "expired {hours_ago}h ago must report a negative day count, got {days}"
            );
        }
    }

    /// The other half of the boundary: still valid, however briefly, must not
    /// be reported as expired.
    #[test]
    fn a_certificate_with_less_than_a_day_left_reports_zero() {
        let soon = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(ISO_LIKE)
            .unwrap();
        assert_eq!(
            parse_mysql_ssl_expiry(&soon),
            Some(0),
            "1h left must floor to 0"
        );
    }
}

//! Collect PostgreSQL health, replication, table size, and TLS metadata.

use crate::{
    metrics::{
        BLOCKED_SESSIONS, DATABASE_SIZE_BYTES, TABLE_ROWS, TABLE_SIZE_BYTES, TLS_CERT_PROBE_ERRORS,
    },
    queries::{classify_cert_probe_error, set_or_retire},
    timing::measure,
    tls::{
        TlsConfig, TlsMetadata, TlsProbeProtocol,
        cache::{CertCache, get_cert_metadata_cached},
    },
};
use anyhow::{Context, Result};
use dsn::DSN;
use sqlx::{AssertSqlSafe, Row};

pub(super) struct PostgresHealthInfo {
    pub(super) index_exists: bool,
    pub(super) read_only: bool,
    pub(super) version: Option<String>,
    pub(super) db_host: Option<String>,
    pub(super) uptime_seconds: Option<i64>,
}

pub(super) async fn fetch_postgres_health_info(
    conn: &mut sqlx::PgConnection,
    table_name: &str,
) -> Result<PostgresHealthInfo> {
    // Keep optional catalog reads separate from the required server mode.
    // A monitoring role can write its own table without permission to read
    // the postmaster start time or backend address.
    let row = sqlx::query(
        "SELECT current_setting('server_version'),
                current_setting('transaction_read_only') = 'on'",
    )
    .fetch_one(&mut *conn)
    .await
    .context("Failed to fetch PostgreSQL server information")?;
    let db_host = sqlx::query_scalar("SELECT COALESCE(host(inet_server_addr()), 'local')")
        .fetch_optional(&mut *conn)
        .await
        .ok()
        .flatten();
    let uptime_seconds =
        sqlx::query_scalar("SELECT EXTRACT(EPOCH FROM NOW() - pg_postmaster_start_time())::bigint")
            .fetch_optional(&mut *conn)
            .await
            .ok()
            .flatten();
    let index_exists = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(format!("idx_{table_name}_t2"))
        .fetch_one(conn)
        .await
        .unwrap_or(false);
    Ok(PostgresHealthInfo {
        version: row.try_get(0)?,
        read_only: row.try_get(1)?,
        db_host,
        uptime_seconds,
        index_exists,
    })
}

/// Recovery state and the distance a standby is behind its primary.
///
/// Returns `(in_recovery, lag_seconds)` in one row and one round trip. Lag is
/// `NULL` on a primary and on a standby that has never streamed. Exposed so the
/// regression test can substitute the volatile calls and assert the whole
/// truth table against a live server rather than a copy that can drift.
///
/// The walreceiver guard keys off **row existence**, not `status`. Verified
/// against a live streaming pair on PostgreSQL 18:
///
/// | state        | privilege    | rows | status      |
/// |--------------|--------------|------|-------------|
/// | streaming    | superuser    | 1    | `streaming` |
/// | streaming    | unprivileged | 1    | `NULL`      |
/// | disconnected | either       | 0    | --          |
///
/// `status` is privilege-restricted, so testing `status = 'streaming'` alone
/// would report a growing lag for a perfectly healthy standby whenever the
/// monitoring role is not a superuser -- which is the normal setup, and a
/// worse failure than the one being fixed. Accepting a visible row with a
/// `NULL` status keeps that case correct while still catching a receiver the
/// server reports as stopped.
pub const REPLICATION_LAG_SQL: &str = "WITH replication_state AS MATERIALIZED (
             SELECT pg_is_in_recovery() AS in_recovery,
                    pg_last_wal_receive_lsn() AS receive_lsn,
                    pg_last_wal_replay_lsn() AS replay_lsn,
                    pg_last_xact_replay_timestamp() AS replay_timestamp
         )
         SELECT in_recovery,
                CASE
             WHEN NOT in_recovery THEN NULL
             WHEN receive_lsn IS NULL AND replay_lsn IS NULL THEN NULL
             WHEN receive_lsn IS NOT DISTINCT FROM replay_lsn
                  AND EXISTS (
                      SELECT 1 FROM pg_stat_wal_receiver
                      WHERE status IS NULL OR status = 'streaming'
                  ) THEN 0
             ELSE GREATEST(
                 0,
                 CAST(EXTRACT(EPOCH FROM (NOW() - replay_timestamp)) AS BIGINT)
             )
         END
         FROM replication_state";

#[derive(Debug, PartialEq, Eq)]
pub(super) struct PostgresReplicationState {
    pub(super) in_recovery: bool,
    pub(super) lag_seconds: Option<i64>,
}

pub(super) async fn fetch_postgres_replication_state(
    conn: &mut sqlx::PgConnection,
) -> Result<PostgresReplicationState> {
    // Rounded server-side: the gauge is integer seconds, and doing the cast in
    // SQL avoids a lossy float -> int conversion in Rust.
    //
    // Decoded as Option<i64> on purpose: the expression is NULL on a primary
    // and on a replica that has never replayed, and asking for a bare i64 turns
    // that into a decode error that is indistinguishable from a real failure.
    //
    // The LSN comparison is what makes the number trustworthy. A time-only
    // `NOW() - pg_last_xact_replay_timestamp()` measures the age of the last
    // replayed transaction, not the distance behind the primary, so on an idle
    // primary a perfectly synchronised standby appears to fall further behind
    // with every passing second and pages someone at 3am for nothing. When the
    // received and replayed LSNs agree there is nothing left to apply, and the
    // lag is exactly zero regardless of how long ago that happened.
    //
    // Both LSNs NULL means the standby has never streamed: nothing has been
    // received or replayed, so there is no distance to measure. Report
    // nothing -- as a primary does -- rather than claiming a lag of exactly 0
    // for a replica in an unknown state.
    //
    // Equal LSNs only mean "caught up" while WAL is still arriving. A standby
    // whose primary died has both LSNs equal the moment replay drains, so
    // without the walreceiver check it reports a lag of exactly 0 forever
    // while serving increasingly stale data -- the one moment the metric has
    // to be believed.
    let (in_recovery, lag_seconds): (bool, Option<i64>) = sqlx::query_as(REPLICATION_LAG_SQL)
        .fetch_one(&mut *conn)
        .await
        .context("Failed to fetch PostgreSQL recovery state and replication lag")?;

    Ok(PostgresReplicationState {
        in_recovery,
        lag_seconds,
    })
}

pub(super) async fn monitor_postgres_blocked_sessions(conn: &mut sqlx::PgConnection) {
    // Absent beats stale. Updating only on success left the gauge frozen at the
    // last good reading, so a server that stopped answering this query kept
    // reporting a reassuring 0 -- or, worse, held a spike forever after the
    // contention had cleared.
    match measure("postgres", "blocked_sessions", sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND state = 'active'",
    )
    .fetch_optional(&mut *conn)
    ).await
    {
        Ok(Some(blocked_count)) => {
            BLOCKED_SESSIONS
                .with_label_values(&["postgres"])
                .set(blocked_count);
        }
        _ => {
            let _ = BLOCKED_SESSIONS.remove_label_values(&["postgres"]);
        }
    }
}

pub(super) async fn update_postgres_table_rows_metric(
    conn: &mut sqlx::PgConnection,
    table_name: &str,
) {
    let row_count_sql = format!(
        "SELECT c.reltuples::bigint FROM pg_class c \
         JOIN pg_namespace n ON c.relnamespace = n.oid \
         WHERE c.relname = '{table_name}' AND n.nspname = CURRENT_SCHEMA()"
    );
    // Absent beats stale: a dropped table or a failing query must retire the
    // series rather than leave the last count standing as though current.
    let row_count = measure(
        "postgres",
        "table_rows",
        sqlx::query_scalar::<_, i64>(AssertSqlSafe(row_count_sql)).fetch_optional(&mut *conn),
    )
    .await
    .ok()
    .flatten();
    set_or_retire(&TABLE_ROWS, &["postgres", table_name], row_count);
}

pub(super) async fn update_postgres_size_metrics(conn: &mut sqlx::PgConnection, table_name: &str) {
    // Absent beats stale for both of these: a size that can no longer be read
    // must stop being reported rather than pinning the last known value, which
    // would make a growing table look permanently stable.
    let size_sql = format!("SELECT pg_total_relation_size('{table_name}')");
    match measure(
        "postgres",
        "table_size",
        sqlx::query_scalar::<_, i64>(AssertSqlSafe(size_sql)).fetch_optional(&mut *conn),
    )
    .await
    {
        Ok(Some(table_bytes)) => {
            TABLE_SIZE_BYTES
                .with_label_values(&["postgres", table_name])
                .set(table_bytes);
        }
        _ => {
            let _ = TABLE_SIZE_BYTES.remove_label_values(&["postgres", table_name]);
        }
    }

    match measure(
        "postgres",
        "database_size",
        sqlx::query_scalar::<_, i64>("SELECT pg_database_size(current_database())")
            .fetch_optional(&mut *conn),
    )
    .await
    {
        Ok(Some(db_size)) => {
            DATABASE_SIZE_BYTES
                .with_label_values(&["postgres"])
                .set(db_size);
        }
        _ => {
            let _ = DATABASE_SIZE_BYTES.remove_label_values(&["postgres"]);
        }
    }
}

pub(super) async fn maybe_extract_postgres_tls(
    dsn: &DSN,
    tls: &TlsConfig,
    conn: &mut sqlx::PgConnection,
    cert_cache: &CertCache,
) -> Option<TlsMetadata> {
    if tls.mode.is_enabled() {
        extract_tls_metadata(dsn, tls, conn, cert_cache).await.ok()
    } else {
        None
    }
}

/// Extract TLS metadata from `PostgreSQL` connection
async fn extract_tls_metadata(
    dsn: &DSN,
    tls: &TlsConfig,
    conn: &mut sqlx::PgConnection,
    cert_cache: &CertCache,
) -> Result<TlsMetadata> {
    // Query pg_stat_ssl for TLS information
    let row = measure(
        "postgres",
        "tls_info",
        sqlx::query("SELECT version, cipher FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
            .fetch_optional(conn),
    )
    .await?;

    let mut metadata = row.map_or_else(TlsMetadata::default, |row| {
        let version: Option<String> = row.try_get(0).ok();
        let cipher: Option<String> = row.try_get(1).ok();

        TlsMetadata {
            version,
            cipher,
            ..Default::default()
        }
    });

    if tls.mode.is_enabled() {
        match get_cert_metadata_cached(dsn, 5432, TlsProbeProtocol::Postgres, tls, cert_cache).await
        {
            Ok(Some(probe_metadata)) => {
                // Merge probe metadata (subject, issuer, expiry) with connection metadata (version, cipher)
                metadata.cert_subject = probe_metadata.cert_subject;
                metadata.cert_issuer = probe_metadata.cert_issuer;
                metadata.cert_expiry_days = probe_metadata.cert_expiry_days;
            }
            Ok(None) => {}
            Err(err) => {
                eprintln!("failed to probe PostgreSQL TLS certificate: {err}");
                TLS_CERT_PROBE_ERRORS
                    .with_label_values(&["postgres", classify_cert_probe_error(&err)])
                    .inc();
            }
        }
    }

    Ok(metadata)
}

#[cfg(test)]
mod tests {
    use super::REPLICATION_LAG_SQL;

    /// Recovery detection and lag collection must stay in one SQL statement.
    ///
    /// The previous implementation executed the lag query and immediately
    /// followed it with `SELECT pg_is_in_recovery()`, even though the former
    /// had already evaluated that function. On a remote database that costs a
    /// full avoidable round trip on every health check.
    #[test]
    fn replication_state_query_combines_recovery_and_lag() {
        assert_eq!(
            REPLICATION_LAG_SQL.matches("pg_is_in_recovery()").count(),
            1,
            "recovery state should be evaluated once inside the materialized CTE"
        );
        assert!(
            REPLICATION_LAG_SQL.contains("SELECT in_recovery,\n                CASE"),
            "the single result row must return both recovery state and lag"
        );
        assert!(
            !REPLICATION_LAG_SQL.contains(';'),
            "the query constant must contain exactly one SQL statement"
        );
    }
}

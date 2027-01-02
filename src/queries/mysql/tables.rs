//! Exercise MySQL writes, rollback, and monitoring-table maintenance.

use super::mysql_error_number;
use crate::queries::{HOURLY_DROP_ROW_LIMIT, ReadBack, classify_read_back, hourly_drop_candidate};
use crate::{
    metrics::{ROWS_AFFECTED, RW_ROW_CONTENTION, TABLE_MAINTENANCE_ERRORS, TABLE_RECREATED},
    timing::measure,
};
use anyhow::{Context, Result, anyhow};
use rand::RngExt;
use sqlx::{AssertSqlSafe, Connection, Executor, MySqlConnection};
use time::OffsetDateTime;
use uuid::Uuid;

/// MySQL error 1146: the table referenced by the statement does not exist.
const MYSQL_ERR_NO_SUCH_TABLE: u16 = 1146;

/// Did this fail only because the monitoring table was not there?
fn is_missing_table_error(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<sqlx::Error>()
        .and_then(mysql_error_number)
        == Some(MYSQL_ERR_NO_SUCH_TABLE)
}

/// The write/read half of a check: create the table if needed, prove the server
/// accepts a write, read it back, and prove a transaction rolls back.
async fn mysql_read_write_cycle(
    conn: &mut MySqlConnection,
    now: OffsetDateTime,
    range: u32,
    table_name: &str,
) -> Result<u32> {
    ensure_mysql_table(conn, table_name).await?;
    let id = mysql_insert_and_verify(conn, now, range, table_name).await?;
    measure(
        "mysql",
        "transaction_test",
        mysql_transaction_rollback_test(conn, now, table_name),
    )
    .await?;
    Ok(id)
}

/// Run the read/write cycle, tolerating the table disappearing underneath it.
///
/// dbpulse drops its own table on the hour to exercise DDL (a Galera cluster
/// that stalls on DDL is exactly what this tool exists to catch). Instances
/// share one table, so a second instance can be mid-check when that DROP lands
/// and see "table doesn't exist" for a database that is perfectly healthy.
/// Recreating and retrying once keeps that from being reported as a fault,
/// while a genuine failure still surfaces on the retry. The recovery is counted
/// so it stays visible rather than silent.
pub(super) async fn mysql_read_write_cycle_resilient(
    conn: &mut MySqlConnection,
    now: OffsetDateTime,
    range: u32,
    table_name: &str,
) -> Result<u32> {
    match mysql_read_write_cycle(conn, now, range, table_name).await {
        Err(error) if is_missing_table_error(&error) => {
            TABLE_RECREATED.with_label_values(&["mysql"]).inc();
            mysql_read_write_cycle(conn, now, range, table_name).await
        }
        result => result,
    }
}

async fn ensure_mysql_table(conn: &mut MySqlConnection, table_name: &str) -> Result<()> {
    let create_table_sql = format!(
        r"
        CREATE TABLE IF NOT EXISTS {table_name} (
            id INT NOT NULL,
            t1 BIGINT NOT NULL,
            t2 TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
            uuid CHAR(36) CHARACTER SET ascii,
            PRIMARY KEY(id),
            UNIQUE KEY(uuid),
            INDEX idx_t2 (t2)
        ) ENGINE=InnoDB
        "
    );
    measure(
        "mysql",
        "create_table",
        conn.execute(AssertSqlSafe(create_table_sql)),
    )
    .await?;
    Ok(())
}

async fn mysql_insert_and_verify(
    conn: &mut MySqlConnection,
    now: OffsetDateTime,
    range: u32,
    table_name: &str,
) -> Result<u32> {
    let id: u32 = rand::rng().random_range(0..range);
    let uuid = Uuid::new_v4();

    let insert_sql = format!(
        r"
        INSERT INTO {table_name} (id, t1, uuid)
        VALUES (?, ?, ?)
        ON DUPLICATE KEY UPDATE
        t1 = VALUES(t1), uuid = VALUES(uuid)
        "
    );
    let insert_result = measure(
        "mysql",
        "insert",
        sqlx::query(AssertSqlSafe(insert_sql))
            .bind(id)
            .bind(now.unix_timestamp())
            .bind(uuid.to_string())
            .execute(&mut *conn),
    )
    .await?;
    ROWS_AFFECTED
        .with_label_values(&["mysql", "insert"])
        .inc_by(insert_result.rows_affected());

    let select_sql = format!(
        r"
        SELECT t1, uuid
        FROM {table_name}
        WHERE id = ?
        "
    );
    let row: Option<(i64, String)> = measure(
        "mysql",
        "select",
        sqlx::query_as(AssertSqlSafe(select_sql))
            .bind(id)
            .fetch_optional(&mut *conn),
    )
    .await
    .context("Failed to query the database")?;

    // The row just written is gone: another instance's cleanup or hourly drop
    // removed it between the upsert and the read-back (a drop surfaces as
    // error 1146 and takes the recovery path instead). Only dbpulse deletes
    // from this table, so like any other concurrent interference on the shared
    // table this is counted, not paged on.
    let Some((t1, v4)) = row else {
        RW_ROW_CONTENTION.with_label_values(&["mysql"]).inc();
        return Ok(id);
    };
    match classify_read_back(now.unix_timestamp(), &uuid.to_string(), t1, &v4) {
        ReadBack::Match => {}
        ReadBack::ConcurrentOverwrite => {
            RW_ROW_CONTENTION.with_label_values(&["mysql"]).inc();
        }
        ReadBack::Mismatch => {
            return Err(anyhow!(
                "Records don't match: expected ({}, {}), got ({}, {})",
                now.unix_timestamp(),
                uuid,
                t1,
                v4
            ));
        }
    }

    Ok(id)
}

async fn mysql_transaction_rollback_test(
    conn: &mut MySqlConnection,
    now: OffsetDateTime,
    table_name: &str,
) -> Result<()> {
    let rollback_seed = now
        .unix_timestamp_nanos()
        .div_euclid(1_000)
        .rem_euclid(i128::from(i32::MAX));
    let rollback_test_id =
        i32::try_from(rollback_seed).context("rollback test id out of range for MySQL INT")?;
    let rollback_uuid = Uuid::new_v4().to_string();

    let mut tx = measure("mysql", "begin", conn.begin()).await?;
    let insert_tx_sql = format!(
        "INSERT INTO {table_name} (id, t1, uuid) VALUES (?, 999, ?) ON DUPLICATE KEY UPDATE t1 = 999"
    );
    sqlx::query(AssertSqlSafe(insert_tx_sql))
        .bind(rollback_test_id)
        .bind(rollback_uuid)
        .execute(tx.as_mut())
        .await?;

    let update_tx_sql = format!("UPDATE {table_name} SET t1 = ? WHERE id = ?");
    sqlx::query(AssertSqlSafe(update_tx_sql))
        .bind(0)
        .bind(rollback_test_id)
        .execute(tx.as_mut())
        .await?;

    let select_tx_sql = format!("SELECT t1 FROM {table_name} WHERE id = ?");
    let updated_value: Option<i64> = sqlx::query_scalar(AssertSqlSafe(select_tx_sql))
        .bind(rollback_test_id)
        .fetch_optional(tx.as_mut())
        .await?;
    if updated_value != Some(0) {
        return Err(anyhow!(
            "Transaction update failed: expected 0, got {updated_value:?}"
        ));
    }
    measure("mysql", "rollback", tx.rollback()).await?;

    let select_rollback_sql = format!("SELECT t1 FROM {table_name} WHERE id = ?");
    let rolled_back_value: Option<i64> = sqlx::query_scalar(AssertSqlSafe(select_rollback_sql))
        .bind(rollback_test_id)
        .fetch_optional(&mut *conn)
        .await?;
    if rolled_back_value == Some(0) {
        return Err(anyhow!("Transaction rollback failed: value is still 0"));
    }

    Ok(())
}

pub(super) async fn mysql_cleanup_old_records(conn: &mut MySqlConnection, table_name: &str) {
    // Cutoff computed by the server. Binding an RFC3339 string here made MySQL
    // emit "Truncated incorrect datetime value" and silently drop the timezone
    // offset, so the window was interpreted in the session timezone and deleted
    // rows far newer than an hour old on any server not running in UTC.
    let delete_old_sql =
        format!("DELETE FROM {table_name} WHERE t2 < NOW() - INTERVAL 1 HOUR LIMIT 10000");
    match measure(
        "mysql",
        "cleanup",
        sqlx::query(AssertSqlSafe(delete_old_sql)).execute(&mut *conn),
    )
    .await
    {
        Ok(result) => ROWS_AFFECTED
            .with_label_values(&["mysql", "delete"])
            .inc_by(result.rows_affected()),
        Err(_) => TABLE_MAINTENANCE_ERRORS
            .with_label_values(&["mysql", "cleanup"])
            .inc(),
    }
}

pub(super) async fn maybe_drop_mysql_table_hourly(
    conn: &mut MySqlConnection,
    now: OffsetDateTime,
    id: u32,
    table_name: &str,
) -> bool {
    if !hourly_drop_candidate(now, id) {
        return false;
    }

    let count_sql = format!("SELECT COUNT(*) FROM {table_name}");
    let exact_count = match measure(
        "mysql",
        "count",
        sqlx::query_scalar::<_, i64>(AssertSqlSafe(count_sql)).fetch_optional(&mut *conn),
    )
    .await
    {
        Ok(Some(count)) => count,
        // No row means the table is gone; another instance already dropped it,
        // which is the outcome this function was trying to reach.
        Ok(None) => return true,
        Err(_) => {
            TABLE_MAINTENANCE_ERRORS
                .with_label_values(&["mysql", "count"])
                .inc();
            return false;
        }
    };

    if exact_count >= HOURLY_DROP_ROW_LIMIT {
        return false;
    }

    let drop_table_sql = format!("DROP TABLE IF EXISTS {table_name}");
    if measure(
        "mysql",
        "drop",
        sqlx::query(AssertSqlSafe(drop_table_sql)).execute(&mut *conn),
    )
    .await
    .is_err()
    {
        TABLE_MAINTENANCE_ERRORS
            .with_label_values(&["mysql", "drop"])
            .inc();
        return false;
    }
    true
}

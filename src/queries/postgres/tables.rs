//! Exercise PostgreSQL writes, rollback, and monitoring-table maintenance.

use crate::queries::{HOURLY_DROP_ROW_LIMIT, ReadBack, classify_read_back, hourly_drop_candidate};
use crate::{
    metrics::{ROWS_AFFECTED, RW_ROW_CONTENTION, TABLE_MAINTENANCE_ERRORS, TABLE_RECREATED},
    timing::measure,
};
use anyhow::{Context, Result, anyhow};
use rand::RngExt;
use sqlx::{AssertSqlSafe, Connection, postgres::PgDatabaseError};
use time::OffsetDateTime;
use uuid::Uuid;

/// `PostgreSQL` SQLSTATE 42P01: undefined table.
const POSTGRES_ERR_UNDEFINED_TABLE: &str = "42P01";

/// Did this fail only because the monitoring table was not there?
fn is_missing_table_error(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<sqlx::Error>()
        .and_then(|err| match err {
            sqlx::Error::Database(db_err) => db_err.as_error().downcast_ref::<PgDatabaseError>(),
            _ => None,
        })
        .is_some_and(|db_err| db_err.code() == POSTGRES_ERR_UNDEFINED_TABLE)
}

/// The write/read half of a check: create the table if needed, prove the server
/// accepts a write, read it back, and prove a transaction rolls back.
async fn postgres_read_write_cycle(
    conn: &mut sqlx::PgConnection,
    now: OffsetDateTime,
    range: u32,
    table_name: &str,
) -> Result<u32> {
    ensure_postgres_table(conn, table_name).await?;
    let id = postgres_insert_and_verify(conn, now, range, table_name).await?;
    measure(
        "postgres",
        "transaction_test",
        postgres_transaction_rollback_test(conn, now, table_name),
    )
    .await?;
    Ok(id)
}

/// Run the read/write cycle, tolerating the table disappearing underneath it.
///
/// dbpulse drops its own table on the hour to exercise DDL. Instances share one
/// table, so a second instance can be mid-check when that DROP lands and see
/// "relation does not exist" for a database that is perfectly healthy.
/// Recreating and retrying once keeps that from being reported as a fault,
/// while a genuine failure still surfaces on the retry. The recovery is counted
/// so it stays visible rather than silent.
pub(super) async fn postgres_read_write_cycle_resilient(
    conn: &mut sqlx::PgConnection,
    now: OffsetDateTime,
    range: u32,
    table_name: &str,
) -> Result<u32> {
    match postgres_read_write_cycle(conn, now, range, table_name).await {
        Err(error) if is_missing_table_error(&error) => {
            TABLE_RECREATED.with_label_values(&["postgres"]).inc();
            postgres_read_write_cycle(conn, now, range, table_name).await
        }
        result => result,
    }
}

/// Tolerate only the concurrent-creation race: two instances running
/// `CREATE TABLE` or `CREATE INDEX` at once lose the race in the system catalog,
/// not in the statement. Match the SQLSTATE (`42P07` `duplicate_table`,
/// `23505` from the `pg_class` unique index) and keep the message check as a
/// fallback for PostgreSQL-compatible servers that phrase the race
/// differently.
fn is_ignorable_postgres_create_error(error: &sqlx::Error) -> bool {
    if let sqlx::Error::Database(db_err) = error {
        let race_by_code = db_err
            .as_error()
            .downcast_ref::<PgDatabaseError>()
            .is_some_and(|e| matches!(e.code(), "42P07" | "23505"));
        race_by_code
            || db_err.message().contains("duplicate key")
            || db_err.message().contains("already exists")
    } else {
        false
    }
}

async fn ensure_postgres_table(conn: &mut sqlx::PgConnection, table_name: &str) -> Result<()> {
    let create_table_sql = format!(
        r"
        CREATE TABLE IF NOT EXISTS {table_name} (
            id INT NOT NULL PRIMARY KEY,
            t1 BIGINT NOT NULL,
            t2 TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
            uuid UUID NOT NULL,
            CONSTRAINT {table_name}_uuid_unique UNIQUE (uuid)
        )
        "
    );
    execute_postgres_create(conn, "create_table", create_table_sql).await
}

pub(super) async fn ensure_postgres_index(conn: &mut sqlx::PgConnection, table_name: &str) {
    let sql = format!("CREATE INDEX IF NOT EXISTS idx_{table_name}_t2 ON {table_name}(t2)");
    if execute_postgres_create(conn, "create_index", sql)
        .await
        .is_err()
    {
        TABLE_MAINTENANCE_ERRORS
            .with_label_values(&["postgres", "create_index"])
            .inc();
    }
}

async fn execute_postgres_create(
    conn: &mut sqlx::PgConnection,
    operation: &'static str,
    sql: String,
) -> Result<()> {
    measure("postgres", operation, async {
        match sqlx::query(AssertSqlSafe(sql)).execute(conn).await {
            Err(error) if is_ignorable_postgres_create_error(&error) => Ok(()),
            result => result.map(|_| ()),
        }
    })
    .await
}

async fn postgres_insert_and_verify(
    conn: &mut sqlx::PgConnection,
    now: OffsetDateTime,
    range: u32,
    table_name: &str,
) -> Result<u32> {
    let id: u32 = rand::rng().random_range(0..range);
    let id_i32 = i32::try_from(id).context("generated id out of range for PostgreSQL INT")?;
    let uuid = Uuid::new_v4();

    // t2 must move with every write. MySQL gets that from
    // `ON UPDATE CURRENT_TIMESTAMP`; PostgreSQL has no equivalent, so without
    // an explicit update a hot row keeps its original insert timestamp and the
    // hourly cleanup deletes it an hour after it was first created, while it
    // is still being written -- and a concurrent instance's cleanup can delete
    // it between this upsert and the read-back, failing a healthy check.
    let insert_sql = format!(
        r"
        INSERT INTO {table_name} (id, t1, uuid)
        VALUES ($1, $2, $3)
        ON CONFLICT (id)
        DO UPDATE SET t1 = EXCLUDED.t1, t2 = CURRENT_TIMESTAMP, uuid = EXCLUDED.uuid
        "
    );
    let insert_result = measure(
        "postgres",
        "insert",
        sqlx::query(AssertSqlSafe(insert_sql))
            .bind(id_i32)
            .bind(now.unix_timestamp())
            .bind(uuid)
            .execute(&mut *conn),
    )
    .await?;
    ROWS_AFFECTED
        .with_label_values(&["postgres", "insert"])
        .inc_by(insert_result.rows_affected());

    let select_sql = format!("SELECT t1, uuid FROM {table_name} WHERE id = $1");
    let row: Option<(i64, Uuid)> = measure(
        "postgres",
        "select",
        sqlx::query_as(AssertSqlSafe(select_sql))
            .bind(id_i32)
            .fetch_optional(&mut *conn),
    )
    .await?;

    // The row just written is gone: another instance's cleanup or hourly
    // drop removed it between the upsert and the read-back (a drop surfaces
    // as SQLSTATE 42P01 and takes the recovery path instead). Only dbpulse
    // deletes from this table, so like any other concurrent interference on
    // the shared table this is counted, not paged on.
    let Some((t1, v4)) = row else {
        RW_ROW_CONTENTION.with_label_values(&["postgres"]).inc();
        return Ok(id);
    };
    match classify_read_back(now.unix_timestamp(), &uuid.to_string(), t1, &v4.to_string()) {
        ReadBack::Match => {}
        ReadBack::ConcurrentOverwrite => {
            RW_ROW_CONTENTION.with_label_values(&["postgres"]).inc();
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

/// Prove the server honours a rollback.
///
/// The upsert refreshes `t2` like the main one does. Nothing here commits, so
/// it changes no behaviour today -- it keeps the two upserts identical so this
/// one cannot quietly reintroduce the stale-`t2` bug (cleanup deleting rows
/// that are being actively written) if it ever stops rolling back.
async fn postgres_transaction_rollback_test(
    conn: &mut sqlx::PgConnection,
    now: OffsetDateTime,
    table_name: &str,
) -> Result<()> {
    let rollback_seed = now
        .unix_timestamp_nanos()
        .div_euclid(1_000)
        .rem_euclid(i128::from(i32::MAX));
    let rollback_test_id =
        i32::try_from(rollback_seed).context("rollback test id out of range for PostgreSQL INT")?;
    let rollback_uuid = Uuid::new_v4();

    let mut tx = measure("postgres", "begin", conn.begin()).await?;
    let insert_tx_sql = format!(
        "INSERT INTO {table_name} (id, t1, uuid) VALUES ($1, 999, $2) \
         ON CONFLICT (id) DO UPDATE SET t1 = 999, t2 = CURRENT_TIMESTAMP"
    );
    sqlx::query(AssertSqlSafe(insert_tx_sql))
        .bind(rollback_test_id)
        .bind(rollback_uuid)
        .execute(tx.as_mut())
        .await?;

    let update_tx_sql = format!("UPDATE {table_name} SET t1 = $1 WHERE id = $2");
    sqlx::query(AssertSqlSafe(update_tx_sql))
        .bind(0)
        .bind(rollback_test_id)
        .execute(tx.as_mut())
        .await?;

    let select_tx_sql = format!("SELECT t1 FROM {table_name} WHERE id = $1");
    let updated_value: Option<i64> = sqlx::query_scalar(AssertSqlSafe(select_tx_sql))
        .bind(rollback_test_id)
        .fetch_optional(tx.as_mut())
        .await?;
    if updated_value != Some(0) {
        return Err(anyhow!(
            "Transaction update failed: expected 0, got {updated_value:?}"
        ));
    }
    measure("postgres", "rollback", tx.rollback()).await?;

    let select_rollback_sql = format!("SELECT t1 FROM {table_name} WHERE id = $1");
    let rolled_back_value: Option<i64> = sqlx::query_scalar(AssertSqlSafe(select_rollback_sql))
        .bind(rollback_test_id)
        .fetch_optional(&mut *conn)
        .await?;
    if rolled_back_value == Some(0) {
        return Err(anyhow!("Transaction rollback failed: value is still 0"));
    }

    Ok(())
}

pub(super) async fn postgres_cleanup_old_records(conn: &mut sqlx::PgConnection, table_name: &str) {
    let delete_old_sql = format!(
        "DELETE FROM {table_name} WHERE id IN (SELECT id FROM {table_name} WHERE t2 < NOW() - INTERVAL '1 hour' LIMIT 10000)"
    );
    match measure(
        "postgres",
        "cleanup",
        sqlx::query(AssertSqlSafe(delete_old_sql)).execute(&mut *conn),
    )
    .await
    {
        Ok(result) => ROWS_AFFECTED
            .with_label_values(&["postgres", "delete"])
            .inc_by(result.rows_affected()),
        Err(_) => TABLE_MAINTENANCE_ERRORS
            .with_label_values(&["postgres", "cleanup"])
            .inc(),
    }
}

pub(super) async fn maybe_drop_postgres_table_hourly(
    conn: &mut sqlx::PgConnection,
    now: OffsetDateTime,
    id: u32,
    table_name: &str,
) -> bool {
    if !hourly_drop_candidate(now, id) {
        return false;
    }

    let count_sql = format!("SELECT COUNT(*) FROM {table_name}");
    let exact_count = match measure(
        "postgres",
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
                .with_label_values(&["postgres", "count"])
                .inc();
            return false;
        }
    };

    if exact_count >= HOURLY_DROP_ROW_LIMIT {
        return false;
    }

    let drop_table_sql = format!("DROP TABLE IF EXISTS {table_name}");
    if measure(
        "postgres",
        "drop",
        sqlx::query(AssertSqlSafe(drop_table_sql)).execute(&mut *conn),
    )
    .await
    .is_err()
    {
        TABLE_MAINTENANCE_ERRORS
            .with_label_values(&["postgres", "drop"])
            .inc();
        return false;
    }
    true
}

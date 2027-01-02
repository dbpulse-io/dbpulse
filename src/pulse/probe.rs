//! Database probe scheduling, dispatch, and timeout handling.
mod metrics;
#[cfg(test)]
mod tests;

use super::{
    MonitorOptions,
    record::{Pulse, format_rfc3339},
};
use crate::{
    metrics::{LAST_RUNTIME_MS, PANICS_RECOVERED, PULSE, RUNTIME},
    queries::{HealthCheckResult, mysql, postgres, valkey},
    timing::{CHECK, CHECK_DEADLINE, Check},
    tls::{TlsConfig, cache::CertCache},
};
use ::time::{Duration, OffsetDateTime};
use dsn::DSN;
use futures_util::FutureExt;
use metrics::{clear_database_metrics, record_error, record_success};
use std::{sync::Arc, time::Instant};
use tokio::{sync::mpsc, time};

/// Smallest pause between iterations, however long the previous check took.
///
/// dbpulse is a pulse check, not a load test. If an iteration overruns the
/// configured interval the loop must still back off: without a floor it would
/// re-run continuously, hammering the database precisely when it is already
/// struggling, which is the opposite of what a health probe should do.
const MIN_SLEEP: time::Duration = time::Duration::from_secs(1);

/// Longest a single check may take before it is abandoned.
///
/// Tracks the interval, but never drops below the 5s server-side statement
/// timeout, so a legitimately slow statement gets the chance to fail on its own
/// terms first. For intervals under 5s that floor wins and a check can outlast
/// its own cycle; [`MIN_SLEEP`] then keeps the loop from running back-to-back.
#[inline]
fn check_timeout(every: u16) -> time::Duration {
    time::Duration::from_secs(u64::from(every).max(5))
}

/// How long to sleep before the next iteration.
///
/// Returns the remainder of the interval, or [`MIN_SLEEP`] when the check
/// consumed the whole interval (or longer).
#[inline]
fn remaining_sleep_duration(wait_time: Duration, runtime: Duration) -> time::Duration {
    wait_time
        .checked_sub(runtime)
        .and_then(|remaining| std::time::Duration::try_from(remaining).ok())
        .filter(|duration| !duration.is_zero())
        .unwrap_or(MIN_SLEEP)
}

#[derive(Default)]
struct LoopLabels {
    options: MonitorOptions,
    last_size_check: Option<Instant>,
    version: Option<String>,
    host: Option<String>,
    tls: Option<(String, String)>,
}

#[inline]
pub(super) fn metric_database(driver: &str) -> Option<&'static str> {
    match driver {
        "postgres" | "postgresql" => Some("postgres"),
        "mysql" => Some("mysql"),
        "valkey" => Some("valkey"),
        _ => None,
    }
}

async fn run_health_check(
    database: &str,
    dsn: &DSN,
    now: OffsetDateTime,
    range: u32,
    tls: &TlsConfig,
    cert_cache: &CertCache,
) -> anyhow::Result<HealthCheckResult> {
    match database {
        "postgres" => postgres::test_rw(dsn, now, range, tls, cert_cache).await,
        "mysql" => mysql::test_rw(dsn, now, range, tls, cert_cache).await,
        "valkey" => valkey::test_rw(dsn, tls).await,
        _ => unreachable!("unsupported database label"),
    }
}

async fn run_iteration(
    dsn: &DSN,
    every: u16,
    range: u32,
    tls: &TlsConfig,
    cert_cache: &CertCache,
    tx: &mpsc::UnboundedSender<()>,
    labels: &mut LoopLabels,
) {
    let mut pulse = Pulse::default();
    let started = Instant::now();
    let now = OffsetDateTime::now_utc();
    let wait_time = Duration::seconds(every.into());
    pulse.time = format_rfc3339(now);
    let timer = RUNTIME.start_timer();

    let Some(database) = metric_database(dsn.driver.as_str()) else {
        eprintln!("unsupported driver");
        let _ = tx.send(());
        return;
    };

    // Bound the whole check. The 5s statement / 2s lock timeouts are set with
    // SET SESSION and only apply once a connection exists: they cannot help if
    // the TCP connect or TLS handshake never completes. Without a deadline here
    // a wedged server (hung host, stuck proxy, failing-over VIP) stalls the
    // monitoring loop forever and no metric is ever updated again.
    let deadline = check_timeout(every);
    // Publish the deadline so best-effort work inside the check (the
    // certificate probe) can size its own budget against what is actually
    // left, instead of assuming a fixed slice that may no longer exist.
    let check_deadline = tokio::time::Instant::now() + deadline;
    let refresh_sizes = labels
        .last_size_check
        .is_none_or(|last| last.elapsed().as_secs() >= u64::from(labels.options.size_interval));
    let check = Check {
        samples: labels.options.detailed.then(Default::default),
        previous_host: labels.host.clone(),
        refresh_sizes,
        sizes_invalidated: std::cell::Cell::new(false),
    };
    let outcome = CHECK
        .scope(check, async {
            let result = CHECK_DEADLINE
                .scope(
                    check_deadline,
                    time::timeout_at(
                        check_deadline,
                        run_health_check(database, dsn, now, range, tls, cert_cache),
                    ),
                )
                .await;
            pulse.operations =
                CHECK.with(|check| check.samples.as_ref().map(std::cell::RefCell::take));
            if CHECK.with(|check| check.sizes_invalidated.get()) {
                labels.last_size_check = None;
            } else if let Ok(Ok(info)) = &result
                && (refresh_sizes || labels.host != info.db_host)
            {
                labels.last_size_check = Some(started);
            }
            result
        })
        .await;
    match outcome {
        Ok(Ok(result)) => {
            record_success(database, now, &mut pulse, &result, labels);
        }
        Ok(Err(error)) => record_error(database, &error, None, tls, labels),
        Err(_elapsed) => record_error(
            database,
            &anyhow::anyhow!("health check timed out after {}s", deadline.as_secs()),
            Some("timeout"),
            tls,
            labels,
        ),
    }

    timer.observe_duration();
    let runtime = Duration::try_from(started.elapsed()).unwrap_or(Duration::MAX);
    pulse.runtime_ms = i64::try_from(runtime.whole_milliseconds()).unwrap_or(i64::MAX);
    LAST_RUNTIME_MS
        .with_label_values(&[database])
        .set(pulse.runtime_ms);

    if let Ok(serialized) = serde_json::to_string(&pulse) {
        println!("{serialized}");
    }
    time::sleep(remaining_sleep_duration(wait_time, runtime)).await;
}

pub(super) async fn run_loop(
    dsn: DSN,
    every: u16,
    range: u32,
    tls: TlsConfig,
    cert_cache: Arc<CertCache>,
    tx: mpsc::UnboundedSender<()>,
    options: MonitorOptions,
) {
    let mut labels = LoopLabels {
        options,
        ..Default::default()
    };
    if options.jitter > 0 {
        let delay = rand::random_range(0..=u64::from(options.jitter.min(every)) * 1000);
        time::sleep(time::Duration::from_millis(delay)).await;
    }

    loop {
        let iteration_result = std::panic::AssertUnwindSafe(run_iteration(
            &dsn,
            every,
            range,
            &tls,
            cert_cache.as_ref(),
            &tx,
            &mut labels,
        ))
        .catch_unwind()
        .await;

        if let Err(panic_info) = iteration_result {
            eprintln!("Panic in monitoring loop iteration: {panic_info:?}");
            PULSE.set(0);
            if let Some(database) = metric_database(&dsn.driver) {
                clear_database_metrics(database, &mut labels);
            }
            PANICS_RECOVERED.inc();
            time::sleep(time::Duration::from_secs(every.into())).await;
        }
    }
}

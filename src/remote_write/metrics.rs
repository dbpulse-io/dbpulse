//! Report exporter health, disk queue state, and remote delivery outcomes.

use prometheus::{
    Gauge, Histogram, IntCounter, IntCounterVec, IntGauge, histogram_opts, opts,
    register_histogram_with_registry, register_int_counter_vec_with_registry,
    register_int_counter_with_registry, register_int_gauge_with_registry,
};
use prometheus::{
    core::{Collector, Desc},
    proto::MetricFamily,
};
use std::{
    sync::{
        LazyLock,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

static OLDEST_TIMESTAMP: AtomicI64 = AtomicI64::new(0);

struct QueueAge(Gauge);

impl Collector for QueueAge {
    fn desc(&self) -> Vec<&Desc> {
        self.0.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let oldest = OLDEST_TIMESTAMP.load(Ordering::Relaxed);
        let elapsed = if oldest == 0 {
            0
        } else {
            super::now_millis().saturating_sub(oldest).max(0)
        };
        self.0
            .set(Duration::from_millis(elapsed.unsigned_abs()).as_secs_f64());
        self.0.collect()
    }
}

static METRICS: LazyLock<Metrics> = LazyLock::new(|| {
    let registry = &crate::metrics::REGISTRY;
    let name = |suffix| format!("dbpulse_remote_write_{suffix}");
    required(registry.register(Box::new(QueueAge(required(Gauge::new(
        name("oldest_pending_age_seconds"),
        "Age of the oldest queued snapshot",
    ))))));
    Metrics {
        bytes: required(register_int_gauge_with_registry!(
            name("queue_bytes"),
            "Bytes occupied by remote write segments",
            registry
        )),
        pending: required(register_int_gauge_with_registry!(
            name("pending_samples"),
            "Durable samples waiting for acknowledgement",
            registry
        )),
        latency: required(register_histogram_with_registry!(
            histogram_opts!(
                name("request_duration_seconds"),
                "Elapsed time of remote write requests"
            ),
            registry
        )),
        sync: required(register_histogram_with_registry!(
            histogram_opts!(
                name("segment_commit_duration_seconds"),
                "Elapsed time to persist and publish a snapshot"
            ),
            registry
        )),
        retries: required(register_int_counter_with_registry!(
            name("retries_total"),
            "Remote write send retries",
            registry
        )),
        failures: required(register_int_counter_vec_with_registry!(
            opts!(name("failures_total"), "Remote write failures by reason"),
            &["reason"],
            registry
        )),
        drops: required(register_int_counter_vec_with_registry!(
            opts!(
                name("dropped_samples_total"),
                "Samples removed without acknowledgement by reason"
            ),
            &["reason"],
            registry
        )),
        events: required(register_int_counter_vec_with_registry!(
            opts!(
                name("discard_events_total"),
                "Discard events including unknown sample counts"
            ),
            &["reason"],
            registry
        )),
        last_success: required(register_int_gauge_with_registry!(
            name("last_success_timestamp_seconds"),
            "Unix time of the last receiver acknowledgement",
            registry
        )),
        cooldown: required(register_int_gauge_with_registry!(
            name("retry_not_before_timestamp_seconds"),
            "Unix time of the persisted remote write retry deadline",
            registry
        )),
        snapshot_ahead: required(register_int_gauge_with_registry!(
            name("last_snapshot_ahead_seconds"),
            "Seconds the last durable snapshot is ahead of the local clock",
            registry
        )),
        available: required(register_int_gauge_with_registry!(
            name("queue_available"),
            "Whether the remote write spool is available",
            registry
        )),
    }
});

struct Metrics {
    bytes: IntGauge,
    pending: IntGauge,
    latency: Histogram,
    sync: Histogram,
    retries: IntCounter,
    failures: IntCounterVec,
    drops: IntCounterVec,
    events: IntCounterVec,
    last_success: IntGauge,
    available: IntGauge,
    cooldown: IntGauge,
    snapshot_ahead: IntGauge,
}

fn required<T>(result: prometheus::Result<T>) -> T {
    match result {
        Ok(metric) => metric,
        Err(error) => {
            eprintln!("remote write metric registration failed: {error}");
            std::process::exit(1);
        }
    }
}

pub(super) fn init() {
    LazyLock::force(&METRICS);
}

pub(super) fn queue(bytes: u64, count: u64, oldest: i64) {
    METRICS.bytes.set(i64::try_from(bytes).unwrap_or(i64::MAX));
    METRICS
        .pending
        .set(i64::try_from(count).unwrap_or(i64::MAX));
    OLDEST_TIMESTAMP.store(oldest, Ordering::Relaxed);
}

pub(super) fn availability(available: bool) {
    METRICS.available.set(i64::from(available));
}

pub(super) fn disk_sync(elapsed: Duration) {
    METRICS.sync.observe(elapsed.as_secs_f64());
}

pub(super) fn delivery(elapsed: Duration) {
    METRICS.latency.observe(elapsed.as_secs_f64());
}

pub(super) fn retry() {
    METRICS.retries.inc();
}

pub(super) fn failure(reason: &'static str) {
    METRICS.failures.with_label_values(&[reason]).inc();
}

pub(super) fn drop_event(reason: &'static str, samples: u64) {
    METRICS.drops.with_label_values(&[reason]).inc_by(samples);
    METRICS.events.with_label_values(&[reason]).inc();
}

pub(super) fn success() {
    METRICS.last_success.set(super::now_millis() / 1_000);
}

pub(super) fn cooldown(deadline_ms: i64) {
    METRICS.cooldown.set(deadline_ms / 1000);
}

pub(super) fn snapshot_ahead(ahead_ms: i64) {
    let ahead_ms = ahead_ms.max(0);
    METRICS
        .snapshot_ahead
        .set(ahead_ms / 1000 + i64::from(ahead_ms % 1000 != 0));
}

//! Monitor lifecycle and local Prometheus endpoint.
mod probe;
mod record;

use crate::{
    metrics::{self, PULSE, encode_metrics},
    queries::valkey,
    tls::{TlsConfig, cache::CertCache},
};
use axum::{Router, http::StatusCode, response::IntoResponse, routing::get};
use dsn::DSN;
use futures_util::FutureExt;
use probe::{metric_database, run_loop};
use record::now_rfc3339_secs;
use std::{
    env::var,
    net::IpAddr,
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{net::TcpListener, sync::mpsc};

// Library entry points retain per-check size sampling. The CLI selects its own cadence.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct MonitorOptions {
    pub detailed: bool,
    pub jitter: u16,
    pub size_interval: u32,
}

pub(crate) struct MonitorControl {
    pub options: MonitorOptions,
    pub remote_write: Option<crate::remote_write::RemoteWriteConfig>,
    pub shutdown: std::pin::Pin<Box<dyn Future<Output = ()> + Send>>,
}

impl Default for MonitorControl {
    fn default() -> Self {
        Self {
            options: MonitorOptions::default(),
            remote_write: None,
            shutdown: Box::pin(std::future::pending()),
        }
    }
}

static MONITOR_ACTIVE: AtomicBool = AtomicBool::new(false);

// The public collectors share a process-wide registry.
struct ActiveMonitor;

impl ActiveMonitor {
    fn acquire() -> anyhow::Result<Self> {
        MONITOR_ACTIVE
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .map(|_| Self)
            .map_err(|_| anyhow::anyhow!("a dbpulse monitor is already running in this process"))
    }
}

impl Drop for ActiveMonitor {
    fn drop(&mut self) {
        MONITOR_ACTIVE.store(false, Ordering::Release);
    }
}

/// Start the monitoring service
///
/// The process-wide metrics registry supports one active monitor per process.
///
/// # Errors
///
/// Returns an error if a monitor is already active or the service fails.
pub async fn start(
    dsn: DSN,
    interval: u16,
    listen: Option<IpAddr>,
    port: u16,
    range: u32,
    tls: TlsConfig,
) -> anyhow::Result<()> {
    start_with_options(
        dsn,
        interval,
        listen,
        port,
        range,
        tls,
        MonitorControl::default(),
    )
    .await
}

pub(crate) async fn start_with_options(
    dsn: DSN,
    interval: u16,
    listen: Option<IpAddr>,
    port: u16,
    range: u32,
    tls: TlsConfig,
    control: MonitorControl,
) -> anyhow::Result<()> {
    let MonitorControl {
        options,
        remote_write,
        mut shutdown,
    } = control;
    // An unsupported driver used to be rejected only on the first check, once
    // the metrics listener was already bound and serving. Fail before any of
    // that is set up.
    let Some(database) = metric_database(dsn.driver.as_str()) else {
        anyhow::bail!(
            "unsupported database driver `{}` (expected `postgres`, `mysql`, or `valkey`)",
            dsn.driver
        );
    };
    if database == "valkey" {
        valkey::validate(&dsn, &tls)?;
    }
    let _active_monitor = ActiveMonitor::acquire()?;

    // Bind to socket with smart fallback
    let (listener, bind_addr) = tokio::select! {
        result = metrics_listener(listen, port) => result?,
        () = &mut shutdown => return Ok(()),
    };

    // Register every metric before serving the first scrape.
    metrics::init(Some(database));
    PULSE.set(0);
    let exporter = remote_write
        .map(crate::remote_write::RemoteWriteConfig::start)
        .transpose()?;
    let app = Router::new().route("/metrics", get(metrics_handler));

    println!(
        "{} {} - {} - Listening on {}, interval: {}",
        env!("CARGO_PKG_NAME"),
        env!("CARGO_PKG_VERSION"),
        now_rfc3339_secs(),
        bind_addr,
        interval
    );

    // Initialize TLS certificate cache with configurable TTL (default: 1 hour)
    let cert_cache_ttl_secs = var("DBPULSE_TLS_CERT_CACHE_TTL")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(3600); // Default: 1 hour
    let cert_cache = Arc::new(CertCache::new(std::time::Duration::from_secs(
        cert_cache_ttl_secs,
    )));

    println!(
        "{} - TLS certificate cache TTL: {}s",
        now_rfc3339_secs(),
        cert_cache_ttl_secs
    );

    // shutdown signal
    let (tx, mut rx) = mpsc::unbounded_channel();

    // Keep the loop inside this future so cancellation stops it before the
    // process can start another monitor using the same metrics.
    let monitor = Box::pin(
        AssertUnwindSafe(run_loop(dsn, interval, range, tls, cert_cache, tx, options))
            .catch_unwind(),
    );

    // Race between normal operation and monitoring task failure
    let server =
        axum::serve(listener, app.into_make_service()).with_graceful_shutdown(async move {
            rx.recv().await;
        });

    let result = tokio::select! {
        result = server => result.map_err(anyhow::Error::from),
        result = monitor => match result {
            Ok(()) => Err(anyhow::anyhow!("Monitoring loop stopped")),
            Err(error) => {
                eprintln!("Monitoring loop panicked: {error:?}");
                Err(anyhow::anyhow!("Monitoring loop panicked"))
            }
        },
        () = shutdown => Ok(()),
    };
    if let Some(exporter) = exporter {
        exporter.drain().await;
    }
    result
}

async fn metrics_listener(
    listen: Option<IpAddr>,
    port: u16,
) -> anyhow::Result<(TcpListener, String)> {
    let (listener, bind_addr) = match listen {
        Some(addr) => {
            // Explicit address specified - bind to it
            let socket_addr = format!("{addr}:{port}");
            let listener = TcpListener::bind(&socket_addr).await?;
            (listener, socket_addr)
        }
        None => {
            // Auto mode: try IPv6 first, fallback to IPv4
            if let Ok(l) = TcpListener::bind(format!("::0:{port}")).await {
                (l, format!("[::]:{port}"))
            } else {
                // Fallback to IPv4 if IPv6 fails
                let socket_addr = format!("0.0.0.0:{port}");
                (TcpListener::bind(&socket_addr).await?, socket_addr)
            }
        }
    };

    Ok((listener, bind_addr))
}

async fn metrics_handler() -> impl IntoResponse {
    match encode_metrics() {
        Ok(buffer) => (
            [(axum::http::header::CONTENT_TYPE, prometheus::TEXT_FORMAT)],
            buffer,
        )
            .into_response(),
        Err(e) => {
            eprintln!("{e}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::metrics::RUNTIME;

    #[tokio::test]
    async fn test_metrics_handler_success() {
        // Initialize metrics by accessing them
        let _ = &*PULSE;
        let _ = &*RUNTIME;

        let response = metrics_handler().await.into_response();
        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body_str = String::from_utf8(body.to_vec()).unwrap();

        // Verify metrics content
        assert!(body_str.contains("dbpulse_pulse"));
        assert!(body_str.contains("dbpulse_runtime"));
    }
}

//! End-to-end regression tests for the monitoring loop's failure handling.
//!
//! These drive the real binary, because both bugs they cover were invisible at
//! the unit level: they were about what a Prometheus scrape sees while the
//! database is unreachable.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

/// A TCP server that completes the accept and then never sends a byte.
///
/// This is what a wedged database looks like from the client side: a hung host,
/// a stuck proxy, or a VIP mid-failover. It is *not* a refused connection --
/// `connect()` succeeds, so anything without a deadline waits forever.
struct BlackHoleServer {
    port: u16,
}

impl BlackHoleServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        thread::spawn(move || {
            // Holding the streams is the entire point: dropping one would close
            // the connection and let the client fail fast instead of hanging.
            #[allow(clippy::collection_is_never_read)]
            let mut held = Vec::new();
            for stream in listener.incoming() {
                match stream {
                    // Hold the connection open and stay silent.
                    Ok(stream) => held.push(stream),
                    Err(_) => break,
                }
            }
        });

        Self { port }
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// Scrape /metrics over a raw socket, to avoid pulling in an HTTP client.
fn scrape(port: u16) -> Option<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .write_all(b"GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .ok()?;
    let mut body = String::new();
    stream.read_to_string(&mut body).ok()?;
    Some(body)
}

fn wait_for_metrics(port: u16, deadline: Duration) -> String {
    let start = Instant::now();
    while start.elapsed() < deadline {
        if let Some(body) = scrape(port)
            && body.contains("dbpulse_")
        {
            return body;
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!("dbpulse did not serve metrics within {deadline:?}");
}

struct Dbpulse(Child);

impl Drop for Dbpulse {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_dbpulse(database: &str, db_port: u16, metrics_port: u16, interval: &str) -> Dbpulse {
    let db = if database == "valkey" { "0" } else { "testdb" };
    let child = Command::new(env!("CARGO_BIN_EXE_dbpulse"))
        .args([
            "--dsn",
            &format!("{database}://user:pass@tcp(127.0.0.1:{db_port})/{db}"),
            "--interval",
            interval,
            "--port",
            &metrics_port.to_string(),
            "--listen",
            "127.0.0.1",
        ])
        .arg("--detailed")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("failed to spawn dbpulse");
    Dbpulse(child)
}

#[tokio::test]
async fn only_one_monitor_can_report_process_metrics_at_a_time() {
    use dbpulse::{pulse, tls::TlsConfig};
    use std::net::{IpAddr, Ipv4Addr};

    let database = BlackHoleServer::start();
    let dsn = dsn::parse(&format!(
        "postgres://user:pass@tcp(127.0.0.1:{})/testdb",
        database.port
    ))
    .unwrap();
    let listen = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let port = free_port();
    let first = tokio::spawn(pulse::start(
        dsn.clone(),
        30,
        listen,
        port,
        100,
        TlsConfig::default(),
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    let error = tokio::time::timeout(
        Duration::from_secs(1),
        pulse::start(dsn.clone(), 30, listen, 0, 100, TlsConfig::default()),
    )
    .await
    .expect("a second monitor should fail without starting")
    .unwrap_err();
    assert!(error.to_string().contains("monitor is already running"));

    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let occupied = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let error = pulse::start(
        dsn,
        30,
        listen,
        occupied.local_addr().unwrap().port(),
        100,
        TlsConfig::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::AddrInUse
    );
}

#[tokio::test(start_paused = true)]
async fn direct_sql_checks_time_out_during_database_handshake() {
    use dbpulse::{
        queries::{mysql, postgres},
        tls::{TlsConfig, cache::CertCache},
    };
    use std::time::SystemTime;

    let cache = CertCache::new(Duration::from_secs(60));
    let tls = TlsConfig::default();
    for driver in ["postgres", "mysql"] {
        let database = BlackHoleServer::start();
        let dsn = dsn::parse(&format!(
            "{driver}://user:pass@tcp(127.0.0.1:{})/testdb",
            database.port
        ))
        .unwrap();
        let check = async {
            if driver == "postgres" {
                postgres::test_rw(&dsn, SystemTime::now(), 100, &tls, &cache).await
            } else {
                mysql::test_rw(&dsn, SystemTime::now(), 100, &tls, &cache).await
            }
        };
        let error = tokio::time::timeout(Duration::from_secs(31), check)
            .await
            .expect("the library check should enforce its own timeout")
            .unwrap_err();
        assert!(
            error.is::<tokio::time::error::Elapsed>(),
            "{driver}: {error:#}"
        );
    }
}

/// Every metric must exist from the first scrape, before any check completes.
///
/// Regression: metrics are `LazyLock` and used to register only on first use,
/// so until an iteration finished `dbpulse_pulse` was *absent* rather than 0.
/// An alert written as `dbpulse_pulse == 0` silently never fires on an absent
/// series, which meant a database that was down from the start produced no
/// alert at all.
#[test]
fn metrics_are_registered_before_the_first_check_completes() {
    let db = BlackHoleServer::start();
    let metrics_port = free_port();
    let _dbpulse = spawn_dbpulse("mysql", db.port, metrics_port, "30");

    // The check against a black hole cannot complete, so anything visible here
    // is there because startup registered it.
    let body = wait_for_metrics(metrics_port, Duration::from_secs(20));
    assert!(
        body.lines()
            .any(|line| line.eq_ignore_ascii_case("content-type: text/plain; version=0.0.4"))
    );
    let info = body
        .lines()
        .find(|line| line.starts_with("dbpulse_build_info{"))
        .unwrap();
    assert!(info.contains(&format!("version=\"{}\"", env!("CARGO_PKG_VERSION"))));
    for label in [
        "tokio_version",
        "sqlx_version",
        "redis_version",
        "rustls_version",
        "aws_lc_rs_version",
        "target",
    ] {
        assert!(info.contains(&format!("{label}=\"")), "{info}");
    }

    // Whole sample lines, not bare metric names: a `# HELP dbpulse_errors_total`
    // header is emitted as soon as the collector is registered, so
    // `body.contains("dbpulse_errors_total")` passes even with no label child
    // at all. Alerts match on series, so the series is what must be pinned.
    for sample in [
        "dbpulse_pulse 0",
        "dbpulse_iterations_total{database=\"mysql\",status=\"success\"} 0",
        "dbpulse_iterations_total{database=\"mysql\",status=\"error\"} 0",
        "dbpulse_iterations_total{database=\"mysql\",status=\"read_only\"} 0",
        "dbpulse_tls_connection_errors_total{database=\"mysql\",error_type=\"handshake\"} 0",
        "dbpulse_tls_cert_probe_errors_total{database=\"mysql\",error_type=\"timeout\"} 0",
        "dbpulse_errors_total{database=\"mysql\",error_type=\"authentication\"} 0",
        "dbpulse_errors_total{database=\"mysql\",error_type=\"timeout\"} 0",
        "dbpulse_errors_total{database=\"mysql\",error_type=\"connection\"} 0",
        "dbpulse_errors_total{database=\"mysql\",error_type=\"transaction\"} 0",
        "dbpulse_errors_total{database=\"mysql\",error_type=\"query\"} 0",
        "dbpulse_last_success_timestamp_seconds{database=\"mysql\"} 0",
        "dbpulse_database_readonly{database=\"mysql\"} 0",
        "dbpulse_runtime_last_milliseconds{database=\"mysql\"} 0",
        "dbpulse_table_recreated_total{database=\"mysql\"} 0",
        "dbpulse_panics_recovered_total 0",
    ] {
        assert!(
            body.contains(sample),
            "`{sample}` missing from /metrics before the first check completed, got:\n{body}"
        );
    }
}

/// A wedged database must produce an error, not an indefinite stall.
///
/// Regression: nothing bounded the health check. The `SET SESSION` statement
/// and lock timeouts only apply once a connection exists, so a server that
/// accepts TCP and then goes silent stalled the loop forever -- no iteration,
/// no error metric, no output, indefinitely.
#[test]
fn wedged_database_times_out_and_is_recorded_as_an_error() {
    assert_connect_timeout("mysql");
}

#[test]
fn valkey_stalled_authentication_times_out() {
    assert_connect_timeout("valkey");
}

fn assert_connect_timeout(database: &str) {
    let db = BlackHoleServer::start();
    let metrics_port = free_port();
    // interval 1 => the check deadline floors at 5s (never below the server-side
    // statement timeout), so one full iteration must land well inside 30s.
    let mut dbpulse = spawn_dbpulse(database, db.port, metrics_port, "1");
    let stdout = dbpulse.0.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Ok(pulse) = serde_json::from_str::<serde_json::Value>(&line) {
                let _ = tx.send(pulse);
                break;
            }
        }
    });

    wait_for_metrics(metrics_port, Duration::from_secs(20));

    let start = Instant::now();
    let deadline = Duration::from_secs(30);
    let mut last = String::new();
    while start.elapsed() < deadline {
        last = scrape(metrics_port).unwrap_or_default();
        if last.contains(&format!(
            r#"dbpulse_iterations_total{{database="{database}",status="error"}} 1"#
        )) {
            let elapsed = start.elapsed();
            let pulse = rx
                .recv_timeout(Duration::from_secs(3))
                .expect("missing detailed JSON pulse");
            let connect = pulse.pointer("/operations/0").unwrap();
            assert_eq!(connect.get("operation").unwrap(), "connect");
            assert_eq!(connect.get("status").unwrap(), "timeout");
            assert!(connect.get("duration_ms").unwrap().as_f64().unwrap() >= 4900.0);
            assert!(
                last.contains(&format!(
                    r#"dbpulse_errors_total{{database="{database}",error_type="timeout"}} 1"#
                )),
                "the failure should be classified as a timeout, got:\n{last}"
            );
            assert!(last.contains(&format!(r#"dbpulse_operation_attempts_total{{database="{database}",operation="connect",status="timeout"}} 1"#)));
            assert!(last.contains(&format!(r#"dbpulse_operation_failure_duration_seconds_count{{database="{database}",operation="connect",status="timeout"}} 1"#)));
            assert!(
                last.contains("dbpulse_pulse 0"),
                "pulse should be 0 after a failed check, got:\n{last}"
            );
            assert!(
                elapsed < deadline,
                "iteration took {elapsed:?}, expected it to be bounded"
            );
            return;
        }
        thread::sleep(Duration::from_millis(200));
    }

    panic!("no failed iteration was recorded within {deadline:?}; last scrape:\n{last}");
}

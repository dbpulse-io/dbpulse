//! Valkey probes with scripted RESP and a disposable server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::*;
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// Exercise failures that cannot reliably be scheduled between commands on
// a real server. This peer still exchanges RESP with the production client.
async fn scripted_probe(read_back: Option<bool>) -> Result<()> {
    let (client, mut server) = tokio::io::duplex(4096);
    let exchange = async move {
        #[allow(
            clippy::default_trait_access,
            reason = "redis does not re-export the decoder type used by this parser"
        )]
        let mut decoder = Default::default();
        let command = redis::parse_redis_value_async(&mut decoder, &mut server)
            .await
            .unwrap();
        assert_eq!(
            redis::from_redis_value::<Vec<String>>(command).unwrap(),
            ["PING"]
        );
        server.write_all(b"+PONG\r\n").await.unwrap();
        let command = redis::parse_redis_value_async(&mut decoder, &mut server)
            .await
            .unwrap();
        let args = redis::from_redis_value::<Vec<String>>(command).unwrap();
        let args_view = args.iter().map(String::as_str).collect::<Vec<_>>();
        let ["SET", key, value, "NX", "EX", "60"] = args_view.as_slice() else {
            panic!("unexpected probe SET: {args:?}");
        };
        assert!(key.starts_with("dbpulse:"));
        server.write_all(b"+OK\r\n").await.unwrap();
        let command = redis::parse_redis_value_async(&mut decoder, &mut server)
            .await
            .unwrap();
        assert_eq!(
            redis::from_redis_value::<Vec<String>>(command).unwrap(),
            ["GET", *key]
        );
        match read_back {
            Some(true) => {
                let reply = format!("${}\r\n{value}\r\n", value.len());
                server.write_all(reply.as_bytes()).await.unwrap();
            }
            Some(false) => server.write_all(b"$5\r\nstale\r\n").await.unwrap(),
            None => server.write_all(b"$-1\r\n").await.unwrap(),
        }
        let command = redis::parse_redis_value_async(&mut decoder, &mut server)
            .await
            .unwrap();
        assert_eq!(
            redis::from_redis_value::<Vec<String>>(command).unwrap(),
            ["DEL", *key]
        );
        // For a verified read, leave DEL unanswered until its budget
        // expires. In every case the check owns the socket lifetime.
        if read_back != Some(true) {
            server.write_all(b":1\r\n").await.unwrap();
        }
        let mut remaining = Vec::new();
        server.read_to_end(&mut remaining).await.unwrap();
        assert_eq!(remaining, [] as [u8; 0]);
    };
    let check = async move {
        let settings = RedisConnectionInfo::default()
            .set_protocol(ProtocolVersion::RESP2)
            .set_skip_set_lib_name();
        let (mut connection, driver) = MultiplexedConnection::new(&settings, client).await?;
        tokio::select! {
            biased;
            result = probe(&mut connection) => result,
            () = driver => Err(anyhow::anyhow!("scripted connection closed")),
        }
    };
    timeout(Duration::from_secs(2), async {
        tokio::join!(check, exchange).0
    })
    .await
    .expect("scripted check finished")
}

#[test]
fn server_details_come_from_info_and_client_info() {
    let mut info = ServerInfo::default();
    info.read_server(
        "# Server\r\nredis_version:7.2.4\r\nserver_name:valkey\r\nvalkey_version:9.2.2\r\nuptime_in_seconds:42\r\n",
    );
    info.read_client("id=3 addr=10.0.0.9:51000 laddr=10.0.0.5:6379 fd=8 name= user=probe\n");
    assert_eq!(
        info,
        ServerInfo {
            version: "9.2.2".into(),
            uptime_seconds: Some(42),
            host: Some("10.0.0.5".into()),
        }
    );

    info.read_server("redis_version:7.4.1\r\n");
    info.read_client("id=3 addr=[::1]:51000 laddr=[::1]:6379 fd=8");
    assert_eq!(info.version, "7.4.1");
    assert_eq!(info.uptime_seconds, None);
    assert_eq!(info.host.as_deref(), Some("::1"));

    info.read_server(&format!(
        "valkey_version:{}\r\nuptime_in_seconds:-42\r\n",
        "9".repeat(4096)
    ));
    info.read_client("laddr=not-an-address:6379");
    assert_eq!(info, ServerInfo::default());

    info.read_server("");
    info.read_client("id=3 addr=10.0.0.9:51000 fd=8");
    assert_eq!(info, ServerInfo::default());
}

#[tokio::test]
async fn stalled_server_info_ends_within_its_budget() {
    // The peer stays open and never answers.
    let (client, _server) = tokio::io::duplex(4096);
    let settings = RedisConnectionInfo::default()
        .set_protocol(ProtocolVersion::RESP2)
        .set_skip_set_lib_name();
    let (mut connection, driver) = MultiplexedConnection::new(&settings, client).await.unwrap();
    let mut info = ServerInfo::default();
    timeout(SERVER_INFO_BUDGET * 4, async {
        tokio::select! {
            () = fetch_server_info(&mut connection, &mut info) => {}
            () = driver => panic!("the connection must outlive the request"),
        }
    })
    .await
    .expect("optional details are bounded");
    assert_eq!(info, ServerInfo::default());
}

#[tokio::test]
async fn missing_or_wrong_value_fails_the_probe() {
    for read_back in [None, Some(false)] {
        let error = scripted_probe(read_back)
            .await
            .expect_err("invalid read-back");
        assert!(error.to_string().contains("missing or mismatched"));
    }
}

#[tokio::test]
async fn stalled_cleanup_preserves_a_verified_probe() {
    let attempts =
        crate::metrics::OPERATION_ATTEMPTS.with_label_values(&[DATABASE, "cleanup", "timeout"]);
    let before = attempts.get();
    scripted_probe(Some(true))
        .await
        .expect("required operations passed");
    assert!(attempts.get() > before, "cleanup timeout must be recorded");
}

/// Exercise the production driver in a test process that exits normally
/// so LLVM records coverage. The CLI tests kill their long-running child.
#[tokio::test]
#[ignore = "requires a Docker-compatible Testcontainers socket"]
async fn valkey_driver_fixture() {
    let config = "/tmp/dbpulse-valkey.conf";
    let fixture = GenericImage::new("docker.io/valkey/valkey", "9.2.2")
        .with_exposed_port(6379.tcp())
        .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
        .with_copy_to(
            config,
            include_bytes!("../../../tests/fixtures/valkey.conf").to_vec(),
        )
        .with_cmd(["valkey-server", config])
        .start()
        .await
        .expect("start coverage fixture");
    let port = fixture.get_host_port_ipv4(6379.tcp()).await.unwrap();
    let tls = TlsConfig::default();
    for (credentials, expected_error) in [
        ("probe:fixture-secret", None),
        ("probe:wrong-password", Some("authentication")),
        ("no-write:fixture-secret", Some("query")),
        ("no-cleanup:fixture-secret", None),
        ("informed:fixture-secret", None),
    ] {
        let dsn = dsn::parse(&format!("valkey://{credentials}@tcp(127.0.0.1:{port})/0")).unwrap();
        validate(&dsn, &tls).unwrap();
        let result = timeout(Duration::from_secs(5), test_rw(&dsn, &tls))
            .await
            .expect("bounded driver probe");
        if let Some(kind) = expected_error {
            let error = result.expect_err("probe should fail");
            assert_eq!(crate::timing::driver_error_type(&error), Some(kind));
        } else {
            let health = result.expect("probe should succeed");
            assert!(!health.read_only);
            let informed = credentials.starts_with("informed");
            assert_eq!(health.version == "9.2.2", informed);
            assert_eq!(health.uptime_seconds.is_some(), informed);
            assert_eq!(health.db_host.is_some(), informed);
        }
    }
}

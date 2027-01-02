//! TLS probe framing, certificate loading, and timeout budgets.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::*;

#[tokio::test]
async fn certificate_pem_loads_and_is_not_accepted_as_a_private_key() {
    let certificate = Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/tls/testdata/ca.crt"
    ));
    assert_eq!(load_cert_chain(certificate).await.unwrap().len(), 1);
    let error = load_private_key(certificate).await.unwrap_err();
    assert!(error.to_string().contains("no private key found"));
}

#[test]
fn test_crypto_provider_init() {
    // Should not panic
    ensure_crypto_provider();
    ensure_crypto_provider(); // Second call should be idempotent
}

#[test]
fn test_server_name_from_hostname() {
    let result = server_name_from_host("example.com");
    assert!(result.is_ok());

    let result = server_name_from_host("db.example.com");
    assert!(result.is_ok());
}

#[test]
fn test_server_name_from_ipv4() {
    let result = server_name_from_host("127.0.0.1");
    assert!(result.is_ok());

    let result = server_name_from_host("192.168.1.100");
    assert!(result.is_ok());
}

#[test]
fn test_server_name_from_ipv6() {
    let result = server_name_from_host("::1");
    assert!(result.is_ok());

    let result = server_name_from_host("2001:db8::1");
    assert!(result.is_ok());
}

#[test]
fn test_server_name_invalid() {
    // Empty string should fail
    let result = server_name_from_host("");
    assert!(result.is_err());

    // Invalid characters should fail
    let result = server_name_from_host("invalid host name with spaces");
    assert!(result.is_err());
}

#[test]
fn test_parse_mysql_handshake_empty() {
    let result = parse_mysql_handshake(&[]);
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("empty"));
}

#[test]
fn test_parse_mysql_handshake_too_short() {
    // Protocol version only
    let payload = vec![10u8];
    let result = parse_mysql_handshake(&payload);
    assert!(result.is_err());
}

#[test]
fn test_parse_mysql_handshake_valid() {
    // Minimal valid MySQL handshake
    let mut payload = vec![10u8]; // protocol version
    payload.extend_from_slice(b"5.7.0\0"); // version string with null terminator
    payload.extend_from_slice(&[0u8; 4]); // connection id
    payload.extend_from_slice(&[0u8; 8]); // auth plugin data part 1
    payload.push(0); // filler

    // Add capabilities (2 bytes for lower part)
    payload.extend_from_slice(&0x0800u16.to_le_bytes()); // CLIENT_SSL capability

    let result = parse_mysql_handshake(&payload);
    assert!(result.is_ok());
    let (capabilities, _charset) = result.unwrap();
    assert!(capabilities & MYSQL_CLIENT_SSL != 0);
}

#[test]
fn test_no_verifier_debug() {
    let verifier = NoVerifier;
    let debug_str = format!("{verifier:?}");
    assert!(debug_str.contains("NoVerifier"));
}

#[test]
fn test_no_verifier_supported_schemes() {
    let verifier = NoVerifier;
    let schemes = verifier.supported_verify_schemes();
    assert_ne!(schemes, [] as [SignatureScheme; 0]);
    assert!(schemes.contains(&SignatureScheme::RSA_PKCS1_SHA256));
    assert!(schemes.contains(&SignatureScheme::ED25519));
}

#[test]
fn test_tls_probe_protocol_debug() {
    let proto = TlsProbeProtocol::Postgres;
    let debug_str = format!("{proto:?}");
    assert!(debug_str.contains("Postgres"));

    let proto = TlsProbeProtocol::Mysql;
    let debug_str = format!("{proto:?}");
    assert!(debug_str.contains("Mysql"));
}

/// Regression: an expired certificate must never report `0` days.
///
/// `Duration::num_days` truncates toward zero, so everything in the 24
/// hours *after* expiry rounded up to `0`. The documented alerts are
/// `< 30 and > 0` (expiring) and `< 0` (expired); `0` matches neither, so
/// a certificate that had just lapsed was invisible to both for a full day
/// -- precisely the window in which someone needs to be told.
#[test]
fn a_just_expired_certificate_reports_a_negative_day_count() {
    for hours_ago in [1, 6, 23] {
        let days = expiry_days_from_remaining(time::Duration::hours(-hours_ago));
        assert!(
            days < 0,
            "expired {hours_ago}h ago should be negative, got {days}"
        );
    }
    assert!(expiry_days_from_remaining(time::Duration::milliseconds(-500)) < 0);
}

/// The other half of the same boundary: still valid, however briefly, must
/// not be reported as expired.
#[test]
fn a_certificate_with_less_than_a_day_left_reports_zero() {
    for hours_left in [1, 6, 23] {
        let days = expiry_days_from_remaining(time::Duration::hours(hours_left));
        assert_eq!(days, 0, "{hours_left}h left should floor to 0, got {days}");
    }
}

/// Regression: the probe budget must shrink with the check deadline.
///
/// `PROBE_TIMEOUT` was applied as a flat 3s starting whenever the probe
/// happened to run. Because the deadline is consumed cumulatively, a check
/// that had already spent 4s of its 5s allowance would grant the probe 3s
/// more and blow the deadline -- failing a check whose required work had
/// already succeeded, purely to collect optional metadata.
#[tokio::test]
async fn probe_budget_is_capped_by_the_remaining_check_deadline() {
    let deadline = Instant::now() + Duration::from_millis(800);
    let budget = CHECK_DEADLINE
        .scope(deadline, async { remaining_probe_budget() })
        .await
        .expect("800ms is worth probing");

    assert!(
        budget <= Duration::from_millis(800),
        "budget {budget:?} must not exceed the time left in the check"
    );
    assert!(
        budget < PROBE_TIMEOUT,
        "budget must shrink below the ceiling"
    );
}

/// With plenty of deadline left the ceiling still applies.
#[tokio::test]
async fn probe_budget_is_capped_by_the_ceiling() {
    let deadline = Instant::now() + Duration::from_secs(600);
    let budget = CHECK_DEADLINE
        .scope(deadline, async { remaining_probe_budget() })
        .await
        .expect("plenty of time remains");

    assert_eq!(budget, PROBE_TIMEOUT);
}

/// With effectively no deadline left the probe is skipped rather than
/// started, so it cannot be the reason a healthy check is failed.
#[tokio::test]
async fn probe_is_skipped_when_the_deadline_is_nearly_spent() {
    let deadline = Instant::now() + Duration::from_millis(10);
    let budget = CHECK_DEADLINE
        .scope(deadline, async { remaining_probe_budget() })
        .await;

    assert!(budget.is_none(), "should skip, got {budget:?}");
}

/// Outside a check (unit tests, direct calls) the ceiling is used.
#[test]
fn probe_budget_falls_back_to_the_ceiling_without_a_deadline() {
    assert_eq!(remaining_probe_budget(), Some(PROBE_TIMEOUT));
}

#[test]
fn whole_day_counts_are_unchanged() {
    assert_eq!(expiry_days_from_remaining(time::Duration::days(30)), 30);
    assert_eq!(expiry_days_from_remaining(time::Duration::days(1)), 1);
    assert_eq!(expiry_days_from_remaining(time::Duration::ZERO), 0);
    assert_eq!(expiry_days_from_remaining(time::Duration::days(-1)), -1);
}

//! Validation and precedence of CLI and DSN options.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::*;

#[test]
fn conflicting_tls_modes_are_rejected() {
    for query in [
        "sslmode=verify-full&SSLMODE=disable",
        "ssl-mode=disable&sslmode=verify-full",
    ] {
        let error = tls_for("postgres", query).unwrap_err();
        assert_eq!(error.to_string(), "conflicting TLS modes in DSN");
    }
}

#[test]
fn equivalent_tls_mode_aliases_are_accepted() {
    let tls = tls_for("mysql", "sslmode=verify-full&SSL-MODE=VERIFY_IDENTITY").unwrap();
    assert_eq!(tls.mode, TlsMode::VerifyFull);
}
use crate::cli::commands;

#[test]
fn valkey_dsn_without_credentials() {
    let matches = commands::new()
        .try_get_matches_from([
            "dbpulse",
            "--dsn",
            "valkey://tcp(cache.example.com:6380)/0?sslmode=verify-full",
        ])
        .unwrap();
    let Action::Monitor { dsn, tls, .. } = dispatch(&matches).unwrap();
    assert_eq!(dsn.driver, "valkey");
    assert_eq!(dsn.host.as_deref(), Some("cache.example.com"));
    assert_eq!(dsn.port, Some(6380));
    assert!(dsn.username.is_none() && dsn.password.is_none());
    assert_eq!(tls.mode, TlsMode::VerifyFull);
}

#[test]
fn valkey_dsn_with_ipv6() {
    let dsn = parse_dsn("valkey://probe:s%40cret@tcp([::1]:6380)/0?sslmode=verify-full").unwrap();
    assert_eq!(dsn.host.as_deref(), Some("::1"));
    assert_eq!(dsn.port, Some(6380));
    assert_eq!(dsn.address, "[::1]:6380");
    assert_eq!(dsn.password.as_deref(), Some("s@cret"));
    assert_eq!(extract_tls_config(&dsn).unwrap().mode, TlsMode::VerifyFull);
    let anonymous = parse_dsn("valkey://tcp([::1])/0").unwrap();
    assert_eq!(anonymous.host.as_deref(), Some("::1"));
    assert_eq!(anonymous.port, None);
    assert!(parse_dsn("valkey://tcp([bad]:6380)/0").is_err());
}

#[test]
fn test_dispatch_valid_mysql() {
    let cmd = commands::new();
    let matches = cmd
        .try_get_matches_from(vec!["dbpulse", "--dsn", "mysql://user:pass@localhost/db"])
        .unwrap();

    let action = dispatch(&matches).unwrap();
    match action {
        Action::Monitor {
            dsn,
            interval,
            listen,
            port,
            range,
            tls,
        } => {
            assert_eq!(dsn.driver, "mysql");
            assert_eq!(interval, 30);
            assert_eq!(listen, None);
            assert_eq!(port, 9300);
            assert_eq!(range, 100);
            assert_eq!(tls.mode, TlsMode::Disable);
        }
    }
}

#[test]
fn monitor_cli_settings() {
    let args = ["dbpulse", "--dsn", "postgres://user:pass@localhost/db"];
    let defaults = monitor_options(&commands::new().try_get_matches_from(args).unwrap());
    assert_eq!(defaults.size_interval, 300);
    assert_eq!(defaults.jitter, 0);
    assert!(!defaults.detailed);
    let matches = commands::new()
        .try_get_matches_from(args.into_iter().chain([
            "--size-interval",
            "0",
            "--jitter",
            "12",
            "--detailed",
        ]))
        .unwrap();
    let options = monitor_options(&matches);
    assert_eq!(options.size_interval, 0);
    assert_eq!(options.jitter, 12);
    assert!(options.detailed);
}

#[test]
fn test_dispatch_valid_postgres() {
    let cmd = commands::new();
    let matches = cmd
        .try_get_matches_from(vec![
            "dbpulse",
            "--dsn",
            "postgres://user:pass@localhost/db",
            "--interval",
            "60",
            "--port",
            "8080",
            "--range",
            "500",
        ])
        .unwrap();

    let action = dispatch(&matches).unwrap();
    match action {
        Action::Monitor {
            dsn,
            interval,
            listen,
            port,
            range,
            tls,
        } => {
            assert_eq!(dsn.driver, "postgres");
            assert_eq!(interval, 60);
            assert_eq!(listen, None);
            assert_eq!(port, 8080);
            assert_eq!(range, 500);
            assert_eq!(tls.mode, TlsMode::Disable);
        }
    }
}

#[test]
fn test_dispatch_custom_values() {
    let cmd = commands::new();
    let matches = cmd
        .try_get_matches_from(vec![
            "dbpulse",
            "--dsn",
            "mysql://user:pass@localhost/db",
            "--interval",
            "45",
            "--port",
            "9999",
            "--range",
            "2000",
        ])
        .unwrap();

    let action = dispatch(&matches).unwrap();
    match action {
        Action::Monitor {
            dsn,
            interval,
            listen,
            port,
            range,
            tls,
        } => {
            assert_eq!(dsn.driver, "mysql");
            assert_eq!(interval, 45);
            assert_eq!(listen, None);
            assert_eq!(port, 9999);
            assert_eq!(range, 2000);
            assert_eq!(tls.mode, TlsMode::Disable);
        }
    }
}

#[test]
fn test_dispatch_with_listen() {
    let cmd = commands::new();
    let matches = cmd
        .try_get_matches_from(vec![
            "dbpulse",
            "--dsn",
            "postgres://user:pass@localhost/db",
            "--listen",
            "127.0.0.1",
            "--port",
            "9300",
        ])
        .unwrap();

    let action = dispatch(&matches).unwrap();
    match action {
        Action::Monitor {
            dsn,
            interval,
            listen,
            port,
            range,
            tls,
        } => {
            assert_eq!(dsn.driver, "postgres");
            assert_eq!(interval, 30);
            assert_eq!(listen, Some("127.0.0.1".parse().unwrap()));
            assert_eq!(port, 9300);
            assert_eq!(range, 100);
            assert_eq!(tls.mode, TlsMode::Disable);
        }
    }
}

#[test]
fn test_dispatch_with_ipv6_listen() {
    let cmd = commands::new();
    let matches = cmd
        .try_get_matches_from(vec![
            "dbpulse",
            "--dsn",
            "mysql://user:pass@localhost/db",
            "--listen",
            "::",
        ])
        .unwrap();

    let action = dispatch(&matches).unwrap();
    match action {
        Action::Monitor {
            dsn,
            interval,
            listen,
            port,
            range,
            tls,
        } => {
            assert_eq!(dsn.driver, "mysql");
            assert_eq!(interval, 30);
            assert_eq!(listen, Some("::".parse().unwrap()));
            assert_eq!(port, 9300);
            assert_eq!(range, 100);
            assert_eq!(tls.mode, TlsMode::Disable);
        }
    }
}

#[test]
fn test_dispatch_with_tls() {
    let cmd = commands::new();
    let matches = cmd
        .try_get_matches_from(vec![
            "dbpulse",
            "--dsn",
            "postgres://user:pass@tcp(localhost:5432)/db?sslmode=require",
        ])
        .unwrap();

    let action = dispatch(&matches).unwrap();
    match action {
        Action::Monitor {
            dsn,
            interval: _,
            listen: _,
            port: _,
            range: _,
            tls,
        } => {
            assert_eq!(dsn.driver, "postgres");
            assert_eq!(tls.mode, TlsMode::Require);
            assert!(tls.mode.is_enabled());
        }
    }
}

#[test]
fn test_dispatch_with_tls_full_config() {
    let cmd = commands::new();
    let matches = cmd
        .try_get_matches_from(vec![
            "dbpulse",
            "--dsn",
            "postgres://user:pass@tcp(localhost:5432)/db?sslmode=verify-full&sslrootcert=/path/to/ca.crt&sslcert=/path/to/client.crt&sslkey=/path/to/client.key",
        ])
        .unwrap();

    let action = dispatch(&matches).unwrap();
    match action {
        Action::Monitor {
            dsn,
            interval: _,
            listen: _,
            port: _,
            range: _,
            tls,
        } => {
            assert_eq!(dsn.driver, "postgres");
            assert_eq!(tls.mode, TlsMode::VerifyFull);
            assert_eq!(tls.ca, Some(PathBuf::from("/path/to/ca.crt")));
            assert_eq!(tls.cert, Some(PathBuf::from("/path/to/client.crt")));
            assert_eq!(tls.key, Some(PathBuf::from("/path/to/client.key")));
        }
    }
}

#[test]
fn test_dispatch_with_mysql_ssl_mode() {
    let cmd = commands::new();
    let matches = cmd
        .try_get_matches_from(vec![
            "dbpulse",
            "--dsn",
            "mysql://root:secret@tcp(localhost:3306)/db?ssl-mode=verify-ca&ssl-ca=/etc/ssl/ca.crt",
        ])
        .unwrap();

    let action = dispatch(&matches).unwrap();
    match action {
        Action::Monitor {
            dsn,
            interval: _,
            listen: _,
            port: _,
            range: _,
            tls,
        } => {
            assert_eq!(dsn.driver, "mysql");
            assert_eq!(tls.mode, TlsMode::VerifyCA);
            assert_eq!(tls.ca, Some(PathBuf::from("/etc/ssl/ca.crt")));
        }
    }
}

#[test]
fn test_dispatch_invalid_listen() {
    let cmd = commands::new();
    let matches = cmd
        .try_get_matches_from(vec![
            "dbpulse",
            "--dsn",
            "mysql://user:pass@localhost/db",
            "--listen",
            "not-an-ip",
        ])
        .unwrap();

    let result = dispatch(&matches);
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("Invalid IP address")
    );
}

/// Build a DSN without ever writing a literal `scheme://user:pass@host`.
///
/// The `tcp(host:port)` form is required: the `dsn` crate only parses the
/// database and query parameters when the address is wrapped in a
/// protocol, and every documented example uses it.
fn dsn_with(driver: &str, query: &str) -> String {
    format!("{driver}://u:p@tcp(localhost:5432)/db?{query}")
}

fn tls_for(driver: &str, query: &str) -> Result<TlsConfig> {
    let matches = commands::new()
        .try_get_matches_from(vec!["dbpulse", "--dsn", &dsn_with(driver, query)])
        .unwrap();

    match dispatch(&matches)? {
        Action::Monitor { tls, .. } => Ok(tls),
    }
}

/// Regression: a misspelled `sslmode` used to be swallowed by
/// `.ok().unwrap_or_default()`, and `TlsMode`'s default is `Disable`.
///
/// The operator asks for a verified TLS connection, gets plaintext, and is
/// told nothing -- the worst possible outcome for a flag whose only job is
/// to decide whether credentials cross the network in the clear. Startup
/// must abort instead.
#[test]
fn unknown_ssl_mode_aborts_instead_of_silently_using_plaintext() {
    for query in [
        "sslmode=verify-al",
        "sslmode=on",
        "ssl-mode=VERIFY_FULLY",
        "sslmode=prefer",
    ] {
        let err = tls_for("postgres", query)
            .expect_err("an unparseable TLS mode must abort startup, not fall back to plaintext");

        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("TLS mode"),
            "error should name the offending setting, got: {rendered}"
        );
    }
}

/// The DSN documentation advertises `ssl-mode` as a MySQL-style alias, and
/// dbpulse's own TLS workflow passes `ssl-mode=REQUIRED`. Those values only
/// parsed as "invalid" before, so the alias silently meant "no TLS".
#[test]
fn mysql_ssl_mode_spellings_enable_tls() {
    assert_eq!(
        tls_for("mysql", "ssl-mode=REQUIRED").unwrap().mode,
        TlsMode::Require
    );
    assert_eq!(
        tls_for("mysql", "ssl-mode=VERIFY_CA").unwrap().mode,
        TlsMode::VerifyCA
    );
    assert_eq!(
        tls_for("mysql", "ssl-mode=VERIFY_IDENTITY").unwrap().mode,
        TlsMode::VerifyFull
    );
    assert_eq!(
        tls_for("mysql", "ssl-mode=DISABLED").unwrap().mode,
        TlsMode::Disable
    );
}

/// A DSN that says nothing about TLS keeps the historical default.
#[test]
fn absent_ssl_mode_still_defaults_to_disable() {
    assert_eq!(
        tls_for("postgres", "connect_timeout=5").unwrap().mode,
        TlsMode::Disable
    );
}

/// Regression: the `dsn` crate stores parameter keys verbatim, so
/// `?SSLMODE=require` missed the case-sensitive `sslmode` lookup and
/// silently fell back to plaintext -- the fail-open this module must
/// never allow. Key case must not decide security posture.
#[test]
fn ssl_parameter_keys_are_case_insensitive() {
    assert_eq!(
        tls_for("postgres", "SSLMODE=REQUIRED").unwrap().mode,
        TlsMode::Require
    );
    assert_eq!(
        tls_for("mysql", "Ssl-Mode=Verify_Ca").unwrap().mode,
        TlsMode::VerifyCA
    );
    assert_eq!(
        tls_for("mysql", "SSLMODE=VERIFY_IDENTITY").unwrap().mode,
        TlsMode::VerifyFull
    );
    assert_eq!(
        tls_for("postgres", "SSLROOTCERT=/ca.crt").unwrap().ca,
        Some(PathBuf::from("/ca.crt"))
    );
}

/// A bad value under a differently-cased key must still fail closed.
#[test]
fn uppercase_sslmode_with_a_bad_value_aborts_startup() {
    let err = tls_for("postgres", "SSLMODE=definitely-not-a-mode")
        .expect_err("an invalid mode must fail closed regardless of key case");
    assert!(
        format!("{err:#}").contains("TLS mode"),
        "error should name the offending setting, got: {err:#}"
    );
}

//! Check the command-line contract through the compiled binary.

use std::{net::TcpListener, process::Command};

fn dbpulse() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dbpulse"));
    for (key, _) in std::env::vars_os() {
        if key.to_str().is_some_and(|key| key.starts_with("DBPULSE_")) {
            command.env_remove(key);
        }
    }
    command
}

#[test]
fn missing_dsn_is_reported_without_a_dsn_argument_or_environment_variable() -> anyhow::Result<()> {
    let output = dbpulse().output()?;
    let stderr = String::from_utf8(output.stderr)?;
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("required arguments"), "{stderr}");
    assert!(stderr.contains("--dsn"), "{stderr}");
    Ok(())
}

#[test]
fn help_places_remote_options_in_the_remote_subcommand() -> anyhow::Result<()> {
    let output = dbpulse().arg("--help").output()?;
    let help = String::from_utf8(output.stdout)?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(help.contains("remote"), "{help}");
    assert!(help.contains("db.example.com"), "{help}");
    assert!(
        !help.contains("--remote-write-") && !help.contains("--queue-dir"),
        "{help}"
    );

    let output = dbpulse().args(["remote", "--help"]).output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let help = String::from_utf8(output.stdout)?;
    for expected in [
        "--url",
        "--queue-dir",
        "--oauth-token-url",
        "https://metrics.example.com",
        "https://auth.example.com",
        "Examples:",
    ] {
        assert!(help.contains(expected), "missing {expected} in {help}");
    }
    let output = dbpulse().args(["remote", "-h"]).output()?;
    assert!(output.status.success());
    assert!(!String::from_utf8(output.stdout)?.contains("https://metrics.example.com"));
    Ok(())
}

#[test]
fn remote_requires_its_destination_and_queue_settings() -> anyhow::Result<()> {
    let output = dbpulse()
        .args(["remote", "--dsn", "valkey://tcp(cache.example.com:6379)/0"])
        .output()?;
    let stderr = String::from_utf8(output.stderr)?;
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    for flag in ["--url", "--instance", "--queue-dir"] {
        assert!(stderr.contains(flag), "missing {flag} in {stderr}");
    }
    Ok(())
}

#[test]
fn remote_write_environment_still_configures_both_cli_forms() -> anyhow::Result<()> {
    for args in [&[][..], &["remote"][..]] {
        let output = dbpulse()
            .args(args)
            .env("DBPULSE_DSN", "valkey://tcp(cache.example.com:6379)/0")
            .env("DBPULSE_REMOTE_WRITE_URL", "invalid-url")
            .env("DBPULSE_REMOTE_WRITE_QUEUE_DIR", "unused-queue")
            .env("DBPULSE_REMOTE_WRITE_INSTANCE", "cache")
            .output()?;
        let stderr = String::from_utf8(output.stderr)?;
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains("invalid remote write URL"), "{stderr}");
    }
    Ok(())
}

#[test]
fn incomplete_remote_write_environment_fails_before_monitor_startup() -> anyhow::Result<()> {
    // A held listener makes the old behavior exit promptly when it tries to
    // start the monitor after ignoring incomplete remote-write configuration.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port().to_string();
    let output = dbpulse()
        .args(["--listen", "127.0.0.1", "--port", &port])
        .env("DBPULSE_DSN", "valkey://tcp(cache.example.com:6379)/0")
        .env("DBPULSE_REMOTE_WRITE_QUEUE_DIR", "unused-queue")
        .env("DBPULSE_REMOTE_WRITE_INSTANCE", "cache")
        .output()?;
    let stderr = String::from_utf8(output.stderr)?;
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("--url"), "{stderr}");
    Ok(())
}

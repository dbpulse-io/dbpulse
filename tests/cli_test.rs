//! Check the command-line contract through the compiled binary.

use std::{
    fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::Command,
};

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

fn remote_write(url: &str) -> Command {
    let mut command = dbpulse();
    command.args([
        "remote",
        "--dsn",
        "valkey://tcp(cache.example.com:6379)/0",
        "--instance",
        "cache",
        "--queue-dir",
        "unused-queue",
        "--url",
        url,
    ]);
    command
}

fn assert_startup_error(command: &mut Command, expected: &str) -> anyhow::Result<String> {
    let output = command.output()?;
    let stderr = String::from_utf8(output.stderr)?;
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains(expected), "{stderr}");
    Ok(stderr)
}

fn assert_configuration_reaches_bind(command: &mut Command) -> anyhow::Result<()> {
    // Reserve a port so validated configurations stop before contacting a receiver.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port().to_string();
    assert_startup_error(
        command.args(["--listen", "127.0.0.1", "--port", &port]),
        "Address already in use",
    )?;
    Ok(())
}

#[test]
fn remote_write_rejects_misconfigured_destinations_and_labels() -> anyhow::Result<()> {
    for url in [
        "ftp://metrics.example.com/write",
        "https://user:fixture-password@metrics.example.com/write",
        "https://metrics.example.com/write#fragment",
    ] {
        let stderr = assert_startup_error(
            &mut remote_write(url),
            "remote write requires an HTTP(S) URL without user information or fragments",
        )?;
        assert!(!stderr.contains("fixture-password"), "{stderr}");
    }
    for label in [String::new(), "a".repeat(513)] {
        assert_startup_error(
            remote_write("https://metrics.example.com/write").args(["--client-id", &label]),
            "invalid remote write label length",
        )?;
    }
    Ok(())
}

#[test]
fn remote_write_requires_https_for_credentials_outside_loopback() -> anyhow::Result<()> {
    assert_startup_error(
        remote_write("http://metrics.example.com/write")
            .env("DBPULSE_REMOTE_WRITE_BEARER_TOKEN", "fixture-token"),
        "remote write authentication requires HTTPS outside loopback",
    )?;
    for receiver in [
        "http://127.0.0.1/write",
        "http://[::1]/write",
        "http://localhost/write",
        "https://metrics.example.com/write",
    ] {
        assert_configuration_reaches_bind(
            remote_write(receiver).env("DBPULSE_REMOTE_WRITE_BEARER_TOKEN", "fixture-token"),
        )?;
    }
    Ok(())
}

#[test]
fn remote_write_rejects_incomplete_or_mixed_credentials() -> anyhow::Result<()> {
    let receiver = "https://metrics.example.com/write";
    assert_startup_error(
        remote_write(receiver)
            .args(["--bearer-token-file", "unused-token-file"])
            .env("DBPULSE_REMOTE_WRITE_BEARER_TOKEN", "fixture-token"),
        "choose one credential source",
    )?;
    assert_startup_error(
        remote_write(receiver)
            .args(["--username", "monitor"])
            .env("DBPULSE_REMOTE_WRITE_PASSWORD", "fixture-password")
            .env("DBPULSE_REMOTE_WRITE_BEARER_TOKEN", "fixture-token"),
        "choose one complete remote write authentication method",
    )?;
    assert_startup_error(
        remote_write(receiver).args(["--oauth-token-url", "http://auth.example.com/oauth/token"]),
        "OAuth token endpoint requires HTTPS",
    )?;
    assert_startup_error(
        remote_write(receiver).args(["--oauth-token-url", "https://auth.example.com/oauth/token"]),
        "missing OAuth client ID",
    )?;
    assert_startup_error(
        remote_write(receiver).args([
            "--oauth-token-url",
            "https://auth.example.com/oauth/token",
            "--oauth-client-id",
            "dbpulse",
        ]),
        "missing OAuth client secret",
    )?;
    Ok(())
}

#[test]
fn remote_write_accepts_basic_and_oauth_over_https() -> anyhow::Result<()> {
    let receiver = "https://metrics.example.com/write";
    assert_configuration_reaches_bind(
        remote_write(receiver)
            .args(["--username", "monitor"])
            .env("DBPULSE_REMOTE_WRITE_PASSWORD", "fixture-password"),
    )?;
    let ca = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/tls/testdata/ca.crt");
    assert_configuration_reaches_bind(
        remote_write(receiver)
            .args([
                "--oauth-token-url",
                "https://auth.example.com/oauth/token",
                "--oauth-client-id",
                "dbpulse",
                "--oauth-scope",
                "metrics:write",
                "--ca-file",
            ])
            .arg(ca)
            .env("DBPULSE_REMOTE_WRITE_OAUTH_CLIENT_SECRET", "fixture-secret"),
    )?;
    Ok(())
}

#[test]
fn remote_write_validates_header_files() -> anyhow::Result<()> {
    let directory = ConfigDirectory::new()?;
    let headers = directory.0.join("headers");
    let receiver = "https://metrics.example.com/write";
    for (content, error) in [
        (
            "Authorization: Bearer fixture-token",
            "reserved remote write header name",
        ),
        (
            "X-Scope-OrgID: east\nx-scope-orgid: west",
            "duplicate remote write header name",
        ),
        ("X-Scope-OrgID east", "expected Name: Value in headers file"),
    ] {
        fs::write(&headers, content)?;
        assert_startup_error(
            remote_write(receiver).arg("--headers-file").arg(&headers),
            error,
        )?;
    }
    fs::write(&headers, vec![b'x'; 16_385])?;
    assert_startup_error(
        remote_write(receiver).arg("--headers-file").arg(&headers),
        "configuration file is too large",
    )?;
    Ok(())
}

struct ConfigDirectory(PathBuf);

impl ConfigDirectory {
    fn new() -> std::io::Result<Self> {
        let path =
            std::env::temp_dir().join(format!("dbpulse-cli-config-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for ConfigDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

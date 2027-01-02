//! Define the remote-write subcommand and retain environment-only configuration.

use crate::remote_write::RemoteWriteConfig;
use anyhow::Result;
use clap::{Arg, ArgMatches, Command, value_parser};
use std::path::PathBuf;

const EXAMPLES: &str = r"Examples:
  Send metrics to a VictoriaMetrics cluster:
    dbpulse remote --dsn 'valkey://tcp(cache.example.com:6379)/0?sslmode=verify-full' \
      --listen 127.0.0.1 --url https://metrics.example.com/insert/42/prometheus/api/v1/write \
      --instance west-cache --queue-dir /var/lib/dbpulse/west-cache

  Use OAuth client credentials with a receiver:
    dbpulse remote --dsn 'postgres://monitor:password@tcp(db.example.com:5432)/dbpulse?sslmode=verify-full' \
      --url https://metrics.example.com/api/v1/write --instance west-db \
      --queue-dir /var/lib/dbpulse/west-db --oauth-token-url https://auth.example.com/oauth/token \
      --oauth-client-id dbpulse --oauth-client-secret-file /etc/dbpulse/oauth-secret";

pub(super) fn command() -> Command {
    let command = Command::new("remote")
        .about("Send probe metrics directly to a Prometheus Remote Write receiver")
        .after_long_help(EXAMPLES)
        .next_help_heading("Receiver options")
        .arg(option("url", "URL", "Full remote-write receiver URL").required(true))
        .arg(option("instance", "NAME", "Stable source instance label").required(true))
        .arg(file("queue-dir", "DIR", "Dedicated persistent queue directory").required(true))
        .arg(option("job", "NAME", "Remote job label (default dbpulse)"))
        .arg(option("client-id", "ID", "Optional client grouping label"))
        .arg(file(
            "headers-file",
            "FILE",
            "Extra HTTP headers, one Name: Value per line",
        ))
        .next_help_heading("Authentication and TLS")
        .arg(file(
            "ca-file",
            "FILE",
            "Additional receiver CA certificates in PEM format",
        ))
        .arg(file("bearer-token-file", "FILE", "Bearer token file"))
        .arg(option("username", "NAME", "HTTP Basic username"))
        .arg(file("password-file", "FILE", "HTTP Basic password file"))
        .arg(option(
            "oauth-token-url",
            "URL",
            "OAuth client credentials token endpoint",
        ))
        .arg(option("oauth-client-id", "ID", "OAuth client identifier").requires("oauth-token-url"))
        .arg(
            option("oauth-scope", "SCOPES", "Space-delimited OAuth scopes")
                .requires("oauth-token-url"),
        )
        .arg(
            file(
                "oauth-client-secret-file",
                "FILE",
                "OAuth client secret file",
            )
            .requires("oauth-token-url"),
        )
        .arg(
            file(
                "oauth-ca-file",
                "FILE",
                "Additional token endpoint CA certificates in PEM format",
            )
            .requires("oauth-token-url"),
        );
    queue_options(command)
}

fn queue_options(mut command: Command) -> Command {
    command = command.next_help_heading("Queue and delivery limits");
    for (flag, value, help, min, max) in [
        (
            "queue-max-bytes",
            "BYTES",
            "Disk queue limit (default 256 MiB)",
            16_384,
            u64::MAX,
        ),
        (
            "batch-samples",
            "COUNT",
            "Maximum samples per HTTP request (default 1000)",
            1,
            10_000,
        ),
        (
            "sample-interval",
            "SECONDS",
            "Seconds between snapshots (default probe interval)",
            1,
            86_400,
        ),
        (
            "requests-per-second",
            "COUNT",
            "Maximum writes per second (default 4)",
            1,
            1_000,
        ),
        (
            "timeout",
            "SECONDS",
            "HTTP request deadline (default 10)",
            1,
            300,
        ),
        (
            "drain-timeout",
            "SECONDS",
            "Shutdown drain deadline (default 2)",
            0,
            300,
        ),
    ] {
        command = command
            .arg(option(flag, value, help).value_parser(value_parser!(u64).range(min..=max)));
    }
    command
}

fn option(flag: &'static str, value: &'static str, help: &'static str) -> Arg {
    let variable = format!(
        "DBPULSE_REMOTE_WRITE_{}",
        flag.replace('-', "_").to_ascii_uppercase()
    );
    Arg::new(flag)
        .long(flag)
        .value_name(value)
        .env(variable)
        .hide_env_values(true)
        .help(help)
}

fn file(flag: &'static str, value: &'static str, help: &'static str) -> Arg {
    option(flag, value, help).value_parser(value_parser!(PathBuf))
}

pub(super) fn config(
    matches: Option<&ArgMatches>,
    probe_interval: u16,
) -> Result<Option<RemoteWriteConfig>> {
    if let Some(matches) = matches {
        return RemoteWriteConfig::parse(matches, probe_interval).map(Some);
    }

    let command = command();
    // Apply required argument validation to partial environment settings too.
    if !command
        .get_arguments()
        .filter_map(Arg::get_env)
        .any(|variable| std::env::var_os(variable).is_some())
    {
        return Ok(None);
    }
    let matches = command
        .bin_name("dbpulse remote")
        .get_matches_from(["remote"]);
    RemoteWriteConfig::parse(&matches, probe_interval).map(Some)
}

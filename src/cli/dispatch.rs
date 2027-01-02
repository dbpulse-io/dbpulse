//! Validate parsed arguments and combine them with settings in the DSN.

use crate::{
    cli::actions::Action,
    tls::{TlsConfig, TlsMode},
};
use anyhow::{Context, Result};
use clap::ArgMatches;
use dsn::DSN;
use std::{
    net::{IpAddr, Ipv6Addr},
    path::PathBuf,
};

/// Look up a DSN query parameter by alias, case-insensitively.
///
/// The `dsn` crate stores parameter keys verbatim, so `?SSLMODE=require` does
/// not match a lookup for `sslmode`. Key case must not decide security
/// posture: missing `SSLMODE` would silently default to `TlsMode::Disable`
/// and ship the credentials in plaintext -- the same fail-open an
/// unrecognised value used to cause.
fn get_param<'a>(dsn: &'a DSN, aliases: &[&str]) -> Option<&'a str> {
    aliases.iter().find_map(|alias| {
        dsn.params
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(alias))
            .map(|(_, value)| value.as_str())
    })
}

/// Extract TLS configuration from DSN query parameters
///
/// Supports both PostgreSQL-style and MySQL-style parameter names:
/// - sslmode, ssl-mode: disable|require|verify-ca|verify-full
/// - sslrootcert, sslca, ssl-ca: Path to CA certificate
/// - sslcert, ssl-cert: Path to client certificate
/// - sslkey, ssl-key: Path to client private key
fn extract_tls_config(dsn: &DSN) -> Result<TlsConfig> {
    let mut mode = None;
    for (key, value) in &dsn.params {
        if key.eq_ignore_ascii_case("sslmode") || key.eq_ignore_ascii_case("ssl-mode") {
            let selected = value
                .parse::<TlsMode>()
                .map_err(anyhow::Error::msg)
                .context("invalid TLS mode in DSN")?;
            anyhow::ensure!(
                mode.is_none_or(|previous| previous == selected),
                "conflicting TLS modes in DSN"
            );
            mode = Some(selected);
        }
    }

    // Extract CA certificate path (try multiple parameter names)
    let ca = get_param(dsn, &["sslrootcert", "sslca", "ssl-ca"]).map(PathBuf::from);

    // Extract client certificate path
    let cert = get_param(dsn, &["sslcert", "ssl-cert"]).map(PathBuf::from);

    // Extract client key path
    let key = get_param(dsn, &["sslkey", "ssl-key"]).map(PathBuf::from);

    Ok(TlsConfig {
        mode: mode.unwrap_or_default(),
        ca,
        cert,
        key,
    })
}

pub(crate) fn monitor_options(matches: &ArgMatches) -> crate::pulse::MonitorOptions {
    crate::pulse::MonitorOptions {
        detailed: matches.get_flag("detailed"),
        jitter: matches
            .get_one::<u16>("jitter")
            .copied()
            .unwrap_or_default(),
        size_interval: matches
            .get_one::<u32>("size-interval")
            .copied()
            .unwrap_or(300),
    }
}

fn parse_dsn(input: &str) -> Result<DSN> {
    let Some(valkey) = input.strip_prefix("valkey://") else {
        return dsn::parse(input).context("Failed to parse DSN");
    };
    // The dsn crate expects @ before the transport and splits host and
    // port at the first colon. Handle anonymous TCP and IPv6 for Valkey.
    let (credentials, target) = if valkey.starts_with("tcp(")
        && valkey
            .split_once(')')
            .is_some_and(|(host, _)| !host.contains('@'))
    {
        ("", valkey)
    } else if let Some(parts) = valkey.split_once('@') {
        parts
    } else {
        return dsn::parse(input).context("Failed to parse DSN");
    };
    if let Some((host, suffix)) = target.strip_prefix("tcp([").and_then(|s| s.split_once(']')) {
        let ip = host
            .parse::<Ipv6Addr>()
            .context("Invalid Valkey IPv6 address")?;
        anyhow::ensure!(
            suffix.starts_with([':', ')']),
            "Invalid Valkey IPv6 endpoint"
        );
        let mut dsn = dsn::parse(&format!("valkey://{credentials}@tcp(localhost{suffix}"))
            .context("Failed to parse DSN")?;
        dsn.host = Some(ip.to_string());
        dsn.address = match dsn.port {
            Some(port) => format!("[{ip}]:{port}"),
            None => format!("[{ip}]"),
        };
        Ok(dsn)
    } else {
        dsn::parse(&format!("valkey://{credentials}@{target}")).context("Failed to parse DSN")
    }
}

/// Convert `ArgMatches` into typed Action enum with validation
///
/// # Errors
///
/// Returns an error if the DSN is invalid or required parameters are missing
pub fn dispatch(matches: &ArgMatches) -> Result<Action> {
    let matches = matches.subcommand_matches("remote").unwrap_or(matches);
    // Extract DSN
    let dsn_str = matches
        .get_one::<String>("dsn")
        .context("DSN is required")?;
    let dsn = parse_dsn(dsn_str)?;

    // Extract interval with default
    let interval = matches.get_one::<u16>("interval").copied().unwrap_or(30);

    // Extract and validate listen address
    let listen = matches
        .get_one::<String>("listen")
        .map(|addr| {
            addr.parse::<IpAddr>()
                .with_context(|| format!("Invalid IP address: {addr}"))
        })
        .transpose()?;

    // Extract port with default
    let port = matches.get_one::<u16>("port").copied().unwrap_or(9300);

    // Extract range with default
    let range = matches.get_one::<u32>("range").copied().unwrap_or(100);

    // Extract TLS configuration from DSN query parameters
    let tls = extract_tls_config(&dsn)?;

    Ok(Action::Monitor {
        dsn,
        interval,
        listen,
        port,
        range,
        tls,
    })
}

#[cfg(test)]
mod tests;

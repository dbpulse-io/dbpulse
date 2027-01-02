//! Validate exporter settings, credentials, and the durable queue's destination identity.

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use clap::{Arg, ArgMatches, Command, value_parser};
use reqwest::{
    Certificate, Client, Url,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::io::AsyncReadExt;

pub(super) const MAX_REQUEST_BYTES: usize = 1024 * 1024;

pub(super) struct Config {
    pub url: Url,
    pub directory: PathBuf,
    pub labels: Vec<(String, String)>,
    pub quota: u64,
    pub samples: usize,
    pub interval: Duration,
    pub pacing: Duration,
    pub drain: Duration,
    pub client: Client,
    pub headers: HeaderMap,
    pub auth: Auth,
    pub identity: String,
}

pub(super) enum Auth {
    None,
    Bearer(Secret),
    Basic(String, Secret),
    ClientCredentials {
        url: Url,
        client: Client,
        id: String,
        secret: Secret,
        scope: Option<String>,
    },
}

pub(super) enum Secret {
    Value(String),
    File(PathBuf),
}

impl Secret {
    pub async fn load(&self) -> Result<String> {
        let value = match self {
            Self::Value(value) => value.clone(),
            Self::File(path) => {
                let file = tokio::fs::File::open(path)
                    .await
                    .context("open credential file")?;
                let mut value = String::new();
                file.take(16_385)
                    .read_to_string(&mut value)
                    .await
                    .context("read credential file")?;
                value.trim_end_matches(['\r', '\n']).to_owned()
            }
        };
        ensure!(
            !value.is_empty() && value.len() <= 16_384,
            "invalid credential length"
        );
        Ok(value)
    }
}

fn read(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.take(limit + 1).read_to_end(&mut bytes)?;
    ensure!(
        u64::try_from(bytes.len())? <= limit,
        "configuration file is too large"
    );
    Ok(bytes)
}

fn client(timeout: Duration, ca: Option<&PathBuf>) -> Result<Client> {
    let mut builder = Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(1);
    if let Some(path) = ca {
        let bytes = read(path, 1024 * 1024).context("read remote write CA file")?;
        let certs = Certificate::from_pem_bundle(&bytes).context("parse remote write CA file")?;
        ensure!(!certs.is_empty(), "empty remote write CA file");
        builder = builder.tls_certs_merge(certs);
    }
    Ok(builder.build()?)
}

fn endpoint(raw: &str) -> Result<Url> {
    let url = Url::parse(raw).map_err(|_| anyhow::anyhow!("invalid remote write URL"))?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "remote write requires an HTTP(S) URL without user information or fragments"
    );
    Ok(url)
}

fn headers(path: Option<&PathBuf>) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    if let Some(path) = path {
        let text =
            String::from_utf8(read(path, 16_384).context("read remote write headers file")?)?;
        for line in text.lines().filter(|line| !line.trim().is_empty()) {
            let (name, value) = line
                .split_once(':')
                .context("expected Name: Value in headers file")?;
            let name = HeaderName::from_bytes(name.as_bytes())?;
            ensure!(
                !matches!(
                    name.as_str(),
                    "authorization"
                        | "proxy-authorization"
                        | "content-type"
                        | "content-encoding"
                        | "content-length"
                        | "user-agent"
                        | "x-prometheus-remote-write-version"
                        | "host"
                        | "connection"
                        | "transfer-encoding"
                        | "trailer"
                        | "upgrade"
                        | "te"
                        | "expect"
                ),
                "reserved remote write header name"
            );
            ensure!(
                headers.insert(name, header_value(value.trim())?).is_none(),
                "duplicate remote write header name"
            );
        }
    }
    Ok(headers)
}

fn header_value(value: &str) -> Result<HeaderValue> {
    let mut header = HeaderValue::from_str(value)?;
    header.set_sensitive(true);
    Ok(header)
}

impl Config {
    pub fn parse(matches: &ArgMatches, probe_interval: u16) -> Result<Option<Self>> {
        let string = |key: &str| matches.get_one::<String>(key);
        let path = |key: &str| matches.get_one::<PathBuf>(key);
        let number = |key: &str, default| matches.get_one::<u64>(key).copied().unwrap_or(default);
        let secret = |value, file| -> Result<Option<Secret>> {
            let value = match std::env::var(env(value)) {
                Ok(value) => Some(value),
                Err(std::env::VarError::NotPresent) => None,
                Err(std::env::VarError::NotUnicode(_)) => {
                    anyhow::bail!("invalid credential environment value")
                }
            };
            match (value, path(file)) {
                (Some(value), None) => Ok(Some(Secret::Value(value))),
                (None, Some(file)) => Ok(Some(Secret::File(file.clone()))),
                (None, None) => Ok(None),
                _ => anyhow::bail!("choose one credential source"),
            }
        };
        let Some(raw) = string("remote-write-url") else {
            return Ok(None);
        };
        let url = endpoint(raw)?;
        let directory = path("remote-write-queue-dir")
            .context("remote write needs a queue directory")?
            .clone();
        let instance =
            string("remote-write-instance").context("remote write needs an instance label")?;
        let mut labels = vec![
            ("instance".to_owned(), instance.clone()),
            (
                "job".to_owned(),
                string("remote-write-job").map_or_else(|| "dbpulse".into(), Clone::clone),
            ),
        ];
        if let Some(id) = string("remote-write-client-id") {
            labels.push(("client_id".into(), id.clone()));
        }
        ensure!(
            labels
                .iter()
                .all(|(_, value)| !value.is_empty() && value.len() <= 512),
            "invalid remote write label length"
        );
        labels.sort_unstable();
        let timeout = Duration::from_secs(number("remote-write-timeout", 10));
        let ca = path("remote-write-ca-file");
        let headers = headers(path("remote-write-headers-file"))?;
        let auth = authentication(matches, timeout, ca, secret)?;
        ensure!(
            matches!(auth, Auth::None)
                || url.scheme() == "https"
                || url.host().is_some_and(|host| match host {
                    url::Host::Ipv4(addr) => addr.is_loopback(),
                    url::Host::Ipv6(addr) => addr.is_loopback(),
                    url::Host::Domain(domain) => domain == "localhost",
                }),
            "remote write authentication requires HTTPS outside loopback"
        );
        let mut identity = Sha256::new();
        identity.update(serde_json::to_vec(&(url.as_str(), &labels))?);
        match &auth {
            Auth::ClientCredentials { url, id, .. } => {
                identity.update(serde_json::to_vec(&(url.as_str(), id))?);
            }
            Auth::Basic(id, _) => identity.update(serde_json::to_vec(id)?),
            _ => {}
        }
        let mut fields: Vec<_> = headers.iter().collect();
        fields.sort_unstable_by_key(|(name, _)| name.as_str());
        for (name, value) in fields {
            identity.update(serde_json::to_vec(&(name.as_str(), value.as_bytes()))?);
        }
        Ok(Some(Self {
            url,
            directory,
            labels,
            quota: number("remote-write-queue-max-bytes", 256 * 1024 * 1024),
            samples: usize::try_from(number("remote-write-batch-samples", 1_000))?,
            interval: Duration::from_secs(number(
                "remote-write-sample-interval",
                u64::from(probe_interval),
            )),
            pacing: Duration::from_secs(1)
                / u32::try_from(number("remote-write-requests-per-second", 4))?,
            drain: Duration::from_secs(number("remote-write-drain-timeout", 2)),
            client: client(timeout, ca)?,
            headers,
            auth,
            identity: URL_SAFE_NO_PAD.encode(identity.finalize()),
        }))
    }
}

fn authentication<'a>(
    matches: &'a ArgMatches,
    timeout: Duration,
    ca: Option<&PathBuf>,
    secret: impl Fn(&'a str, &'a str) -> Result<Option<Secret>>,
) -> Result<Auth> {
    let string = |key: &str| matches.get_one::<String>(key);
    let path = |key: &str| matches.get_one::<PathBuf>(key);
    let bearer = secret(
        "remote-write-bearer-token",
        "remote-write-bearer-token-file",
    )?;
    let password = secret("remote-write-password", "remote-write-password-file")?;
    let username = string("remote-write-username");
    let oauth = string("remote-write-oauth-token-url");
    match (bearer, username, password, oauth) {
        (Some(secret), None, None, None) => Ok(Auth::Bearer(secret)),
        (None, Some(user), Some(secret), None) => Ok(Auth::Basic(user.clone(), secret)),
        (None, None, None, Some(raw)) => {
            let url = endpoint(raw)?;
            ensure!(
                url.scheme() == "https",
                "OAuth token endpoint requires HTTPS"
            );
            Ok(Auth::ClientCredentials {
                url,
                client: client(timeout, path("remote-write-oauth-ca-file").or(ca))?,
                id: string("remote-write-oauth-client-id")
                    .context("missing OAuth client ID")?
                    .clone(),
                secret: secret(
                    "remote-write-oauth-client-secret",
                    "remote-write-oauth-client-secret-file",
                )?
                .context("missing OAuth client secret")?,
                scope: string("remote-write-oauth-scope").cloned(),
            })
        }
        (None, None, None, None) => Ok(Auth::None),
        _ => anyhow::bail!("choose one complete remote write authentication method"),
    }
}

pub(crate) fn args(mut command: Command) -> Command {
    command = command.arg(
        Arg::new("remote-write-url")
            .long("remote-write-url")
            .env("DBPULSE_REMOTE_WRITE_URL")
            .help("Enable remote write to this full receiver URL")
            .hide_env_values(true)
            .requires_all(["remote-write-queue-dir", "remote-write-instance"]),
    );
    for (suffix, help) in [
        ("instance", "Stable source instance label"),
        ("job", "Remote job label (default dbpulse)"),
        ("client-id", "Optional client grouping label"),
        ("username", "HTTP Basic username"),
        ("oauth-token-url", "OAuth client credentials token endpoint"),
        ("oauth-client-id", "OAuth client identifier"),
        ("oauth-scope", "Space-delimited OAuth scopes"),
    ] {
        let key = format!("remote-write-{suffix}");
        let parent = if suffix.starts_with("oauth-") && suffix != "oauth-token-url" {
            "remote-write-oauth-token-url"
        } else {
            "remote-write-url"
        };
        command = command.arg(argument(key, help).requires(parent).hide_env_values(true));
    }
    for (suffix, help) in [
        ("queue-dir", "Dedicated persistent queue directory"),
        (
            "ca-file",
            "Additional receiver CA certificates in PEM format",
        ),
        (
            "headers-file",
            "Additional HTTP headers, one Name: Value per line",
        ),
        ("bearer-token-file", "Bearer token file"),
        ("password-file", "Basic authentication password file"),
        ("oauth-client-secret-file", "OAuth client secret file"),
        (
            "oauth-ca-file",
            "Additional token endpoint CA certificates in PEM format",
        ),
    ] {
        let parent = if suffix.starts_with("oauth-") {
            "remote-write-oauth-token-url"
        } else {
            "remote-write-url"
        };
        command = command.arg(
            argument(format!("remote-write-{suffix}"), help)
                .requires(parent)
                .value_parser(value_parser!(PathBuf)),
        );
    }
    numeric_args(command)
}

fn numeric_args(mut command: Command) -> Command {
    for (suffix, help, min, max) in [
        (
            "queue-max-bytes",
            "Queue byte limit (default 256 MiB)",
            16_384,
            u64::MAX,
        ),
        (
            "batch-samples",
            "Maximum samples per HTTP request (default 1000)",
            1,
            10_000,
        ),
        (
            "sample-interval",
            "Seconds between snapshots (default probe interval)",
            1,
            86_400,
        ),
        (
            "requests-per-second",
            "Maximum writes per second (default 4)",
            1,
            1_000,
        ),
        (
            "timeout",
            "HTTP request deadline in seconds (default 10)",
            1,
            300,
        ),
        (
            "drain-timeout",
            "Shutdown drain seconds (default 2)",
            0,
            300,
        ),
    ] {
        command = command.arg(
            argument(format!("remote-write-{suffix}"), help)
                .requires("remote-write-url")
                .value_parser(value_parser!(u64).range(min..=max)),
        );
    }
    command
}

fn env(key: &str) -> String {
    format!("DBPULSE_{}", key.replace('-', "_").to_ascii_uppercase())
}

fn argument(key: String, help: &'static str) -> Arg {
    let variable = env(&key);
    Arg::new(key.clone()).long(key).env(variable).help(help)
}

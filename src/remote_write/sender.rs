use super::{
    Disk,
    config::{Auth, Config},
    metrics,
    spool::Pending,
};
use anyhow::{Context, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use rand::RngExt as _;
use reqwest::{
    Response, StatusCode,
    header::{self, HeaderValue},
};
use serde::Deserialize;
use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{
    sync::{Notify, watch},
    time::{Instant, sleep, sleep_until},
};

const MAX_BACKOFF_MS: u64 = 60_000;
const TOKEN_RESPONSE_LIMIT: usize = 32 * 1024;

struct CachedToken {
    header: HeaderValue,
    renew: Instant,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    token_type: String,
    expires_in: Option<u64>,
}

struct AuthError {
    retry_after: Option<Duration>,
    reason: &'static str,
}

pub(super) async fn run(
    config: Arc<Config>,
    disk: Disk,
    ready: Arc<Notify>,
    mut stop: watch::Receiver<bool>,
) {
    let mut next_send = Instant::now();
    let mut cached = None;
    let mut rejected = None;
    let mut failures = 0_u32;
    let mut last_reason = None;
    let mut last_sent = None;
    loop {
        let Some(pending) = pending(&disk, &ready, &mut stop).await else {
            break;
        };
        sleep_until(next_send).await;

        let auth = match authorization(&config.auth, &mut cached).await {
            Ok(auth) => auth,
            Err(error) => {
                backoff(
                    error.reason,
                    error.retry_after,
                    &mut failures,
                    &mut last_reason,
                )
                .await;
                continue;
            }
        };
        if rejected.as_ref().is_some_and(|previous| previous == &auth) {
            sleep(Duration::from_secs(5)).await;
            continue;
        }
        rejected = None;
        let position = pending.position;
        next_send = Instant::now() + config.pacing;
        if last_sent == Some(position) {
            metrics::retry();
        }
        last_sent = Some(position);
        match post(&config, pending, auth.as_ref()).await {
            Ok(response) if response.status().is_success() => {
                metrics::success();
                if !resolve(&disk, position, None).await {
                    break;
                }
                failures = 0;
                last_reason = None;
            }
            Ok(response) => {
                let status = response.status();
                if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
                    rejected = Some(auth);
                    if status == StatusCode::UNAUTHORIZED {
                        cached = None;
                    }
                    backoff(
                        "authorization",
                        retry_after(&response),
                        &mut failures,
                        &mut last_reason,
                    )
                    .await;
                } else if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
                    backoff(
                        "receiver_busy",
                        retry_after(&response),
                        &mut failures,
                        &mut last_reason,
                    )
                    .await;
                } else if needs_configuration(status) {
                    pause(&mut stop, status).await;
                    break;
                } else {
                    metrics::failure("rejected");
                    if last_reason != Some("rejected") {
                        eprintln!(
                            "remote write receiver rejected a batch: HTTP {}",
                            status.as_u16()
                        );
                    }
                    last_reason = Some("rejected");
                    if !resolve(&disk, position, Some("rejected")).await {
                        break;
                    }
                    failures = 0;
                }
            }
            Err(_) => backoff("transport", None, &mut failures, &mut last_reason).await,
        }
    }
}

async fn pending(disk: &Disk, ready: &Notify, stop: &mut watch::Receiver<bool>) -> Option<Pending> {
    loop {
        match disk.next().await? {
            Ok(Some(pending)) => return Some(pending),
            Ok(None) => {
                if *stop.borrow() {
                    return None;
                }
                tokio::select! { () = ready.notified() => {}, _ = stop.changed() => {} }
            }
            Err(()) => sleep(Duration::from_secs(1)).await,
        }
    }
}

async fn resolve(
    disk: &Disk,
    position: super::spool::Position,
    reason: Option<&'static str>,
) -> bool {
    while let Some(result) = disk.finish(position, reason).await {
        if result.is_ok() {
            return true;
        }
        // A receiver acknowledgement is already known. Retry the local commit
        // without transmitting the same request again while storage recovers.
        sleep(Duration::from_secs(1)).await;
    }
    false
}

fn needs_configuration(status: StatusCode) -> bool {
    status.is_redirection() || matches!(status.as_u16(), 404 | 405 | 413 | 415)
}

async fn pause(stop: &mut watch::Receiver<bool>, status: StatusCode) {
    metrics::failure("receiver_configuration");
    eprintln!(
        "remote write paused: receiver returned HTTP {}",
        status.as_u16()
    );
    let _ = stop.wait_for(|stopped| *stopped).await;
}

async fn post(
    config: &Config,
    pending: Pending,
    auth: Option<&HeaderValue>,
) -> reqwest::Result<Response> {
    let mut request = config
        .client
        .post(config.url.clone())
        .headers(config.headers.clone())
        .header(header::CONTENT_ENCODING, "snappy")
        .header(header::CONTENT_TYPE, "application/x-protobuf")
        .header(
            header::USER_AGENT,
            concat!("dbpulse/", env!("CARGO_PKG_VERSION")),
        )
        .header("X-Prometheus-Remote-Write-Version", "0.1.0")
        .body(pending.body);
    if let Some(auth) = auth {
        request = request.header(header::AUTHORIZATION, auth.clone());
    }
    let start = Instant::now();
    let result = request.send().await;
    metrics::delivery(start.elapsed());
    result
}

async fn authorization(
    auth: &Auth,
    cached: &mut Option<CachedToken>,
) -> Result<Option<HeaderValue>, AuthError> {
    let auth_error = || AuthError {
        retry_after: None,
        reason: "credential_file",
    };
    match auth {
        Auth::None => Ok(None),
        Auth::Basic(user, secret) => {
            let secret = secret.load().await.map_err(|_| auth_error())?;
            basic(user, &secret).map(Some).map_err(|_| auth_error())
        }
        Auth::Bearer(secret) => {
            let secret = secret.load().await.map_err(|_| auth_error())?;
            bearer(&secret).map(Some).map_err(|_| auth_error())
        }
        Auth::ClientCredentials {
            url,
            client,
            id,
            secret,
            scope,
        } => {
            if let Some(token) = cached.as_ref().filter(|token| Instant::now() < token.renew) {
                return Ok(Some(token.header.clone()));
            }
            let secret = secret.load().await.map_err(|_| auth_error())?;
            let basic =
                basic(&form_component(id), &form_component(&secret)).map_err(|_| auth_error())?;
            let mut form = vec![("grant_type", "client_credentials")];
            if let Some(scope) = scope {
                form.push(("scope", scope));
            }
            let issued = Instant::now();
            let mut response = client
                .post(url.clone())
                .header(header::AUTHORIZATION, basic)
                .form(&form)
                .send()
                .await
                .map_err(|_| AuthError {
                    retry_after: None,
                    reason: "token_transport",
                })?;
            if !response.status().is_success() {
                let reason = match response.status().as_u16() {
                    429 => "token_throttled",
                    400..=499 => "token_denied",
                    _ => "token_unavailable",
                };
                return Err(AuthError {
                    retry_after: retry_after(&response),
                    reason,
                });
            }
            let invalid = || AuthError {
                retry_after: None,
                reason: "token_response",
            };
            let token = read_token(&mut response).await.map_err(|_| invalid())?;
            if !token.token_type.eq_ignore_ascii_case("bearer")
                || token.access_token.is_empty()
                || token.expires_in == Some(0)
            {
                return Err(invalid());
            }
            let header = bearer(&token.access_token).map_err(|_| invalid())?;
            let renew = token
                .expires_in
                .map_or(issued + Duration::from_secs(300), |seconds| {
                    let percent = rand::rng().random_range(75..=85);
                    issued
                        + Duration::from_secs(seconds.min(86_400))
                            .mul_f64(f64::from(percent) / 100.0)
                });
            *cached = Some(CachedToken {
                header: header.clone(),
                renew,
            });
            Ok(Some(header))
        }
    }
}

async fn read_token(response: &mut Response) -> Result<TokenResponse> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        anyhow::ensure!(
            chunk.len() <= TOKEN_RESPONSE_LIMIT - bytes.len(),
            "oversized token response"
        );
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).context("invalid token response")
}

fn form_component(value: &str) -> String {
    url::form_urlencoded::Serializer::new(String::new())
        .append_key_only(value)
        .finish()
}

fn bearer(value: &str) -> Result<HeaderValue> {
    sensitive(&format!("Bearer {value}"))
}

fn basic(user: &str, secret: &str) -> Result<HeaderValue> {
    sensitive(&format!(
        "Basic {}",
        STANDARD.encode(format!("{user}:{secret}"))
    ))
}

fn sensitive(value: &str) -> Result<HeaderValue> {
    let mut header = HeaderValue::from_str(value)?;
    header.set_sensitive(true);
    Ok(header)
}

fn retry_after(response: &Response) -> Option<Duration> {
    let raw = response.headers().get(header::RETRY_AFTER)?.to_str().ok()?;
    if let Ok(seconds) = raw.parse() {
        return Some(Duration::from_secs(seconds));
    }
    httpdate::parse_http_date(raw)
        .ok()?
        .duration_since(SystemTime::now())
        .ok()
}

async fn backoff(
    reason: &'static str,
    after: Option<Duration>,
    failures: &mut u32,
    last_reason: &mut Option<&'static str>,
) {
    metrics::failure(reason);
    if *last_reason != Some(reason) {
        eprintln!("remote write delayed ({reason})");
        *last_reason = Some(reason);
    }
    let ms = (500_u64 << (*failures).min(7)).min(MAX_BACKOFF_MS);
    *failures = failures.saturating_add(1);
    let jitter = Duration::from_millis(rand::rng().random_range(ms / 2..=ms));
    sleep(
        after
            .unwrap_or_default()
            .min(Duration::from_hours(1))
            .max(jitter),
    )
    .await;
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::remote_write::config::Secret;
    use axum::{Router, extract::State, http::HeaderMap, response::IntoResponse, routing::post};
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn token(
        State(calls): State<Arc<AtomicUsize>>,
        headers: HeaderMap,
        body: String,
    ) -> impl IntoResponse {
        assert_eq!(body, "grant_type=client_credentials&scope=metrics%3Awrite");
        let attempt = calls.fetch_add(1, Ordering::Relaxed);
        let expected = if attempt == 0 {
            "a%2Bb:first%3Asecret"
        } else {
            "a%2Bb:second"
        };
        assert_eq!(
            headers
                .get(header::AUTHORIZATION)
                .unwrap()
                .to_str()
                .unwrap(),
            format!("Basic {}", STANDARD.encode(expected))
        );
        axum::Json(serde_json::json!({
            "access_token": format!("token-{attempt}"), "token_type": "Bearer", "expires_in": 300
        }))
    }

    #[tokio::test]
    async fn oauth_reuses_live_token_and_picks_up_rotated_secret() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/token", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let router = Router::new()
            .route("/token", post(token))
            .with_state(Arc::clone(&calls));
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let path =
            std::env::temp_dir().join(format!("dbpulse-oauth-test-{}", uuid::Uuid::new_v4()));
        tokio::fs::write(&path, "first:secret\n").await.unwrap();
        let auth = Auth::ClientCredentials {
            url,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap(),
            id: "a+b".into(),
            secret: Secret::File(path.clone()),
            scope: Some("metrics:write".into()),
        };
        let mut cache = None;
        let first = authorization(&auth, &mut cache)
            .await
            .ok()
            .flatten()
            .unwrap();
        assert_eq!(first, "Bearer token-0");
        assert_eq!(
            authorization(&auth, &mut cache)
                .await
                .ok()
                .flatten()
                .unwrap(),
            first
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        tokio::fs::write(&path, "second").await.unwrap();
        cache.as_mut().unwrap().renew = Instant::now();
        let next = authorization(&auth, &mut cache)
            .await
            .ok()
            .flatten()
            .unwrap();
        assert_eq!(next, "Bearer token-1");
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        tokio::fs::remove_file(&path).await.unwrap();
        server.abort();
    }
}

//! Credentials for remote-write requests and OAuth token renewal.
use super::retry_after;
use crate::remote_write::{
    config::{Auth, Secret},
    metrics,
};
use anyhow::{Context, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use rand::RngExt as _;
use reqwest::{
    Response,
    header::{self, HeaderValue},
};
use serde::Deserialize;
use std::time::Duration;
use tokio::{
    sync::watch,
    time::{Instant, sleep},
};

const TOKEN_RESPONSE_LIMIT: usize = 32 * 1024;

pub(super) struct CachedToken {
    header: HeaderValue,
    renew: Instant,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    token_type: String,
    expires_in: Option<u64>,
}

pub(super) struct AuthError {
    pub(super) retry_after: Option<Duration>,
    pub(super) reason: &'static str,
}

pub(super) async fn wait_for_rotation(
    auth: &Auth,
    rejected: &HeaderValue,
    stop: &mut watch::Receiver<bool>,
) -> bool {
    if !matches!(
        auth,
        Auth::Bearer(Secret::File(_)) | Auth::Basic(_, Secret::File(_))
    ) {
        let _ = stop.wait_for(|stopping| *stopping).await;
        return false;
    }
    // While paused, read only the credential file. Samples keep accumulating
    // on disk without loading the head of the queue every time the file is checked.
    loop {
        match authorization(auth, &mut None).await {
            Ok(current) if current.as_ref() != Some(rejected) => return true,
            Ok(_) => {}
            Err(error) => metrics::failure(error.reason),
        }
        tokio::select! {
            () = sleep(Duration::from_secs(5)) => {}
            _ = stop.wait_for(|stopping| *stopping) => return false,
        }
    }
}

pub(super) async fn authorization(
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

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use axum::{Router, extract::State, http::HeaderMap, response::IntoResponse, routing::post};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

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

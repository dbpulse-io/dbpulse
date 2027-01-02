//! Verify receiver authorization recovery across retries.

#![allow(clippy::unwrap_used)]

use super::*;
use crate::remote_write::config::Secret;
use axum::{Router, http::HeaderMap, routing::post};
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn oauth_refreshes_on_first_unauthorized_after_receiver_busy() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let tokens = Arc::new(AtomicUsize::new(0));
    let writes = Arc::new(AtomicUsize::new(0));
    let sent = Arc::new(Notify::new());
    let delivered = Arc::clone(&sent);
    let router = Router::new()
        .route(
            "/token",
            post(move || {
                let attempt = tokens.fetch_add(1, Ordering::Relaxed);
                async move {
                    axum::Json(serde_json::json!({
                        "access_token": format!("token-{attempt}"), "token_type": "Bearer"
                    }))
                }
            }),
        )
        .route(
            "/write",
            post(move |headers: HeaderMap| {
                let attempt = writes.fetch_add(1, Ordering::Relaxed);
                let delivered = Arc::clone(&delivered);
                async move {
                    let auth = headers.get(header::AUTHORIZATION).unwrap();
                    match attempt {
                        0 => {
                            assert_eq!(auth, "Bearer token-0");
                            StatusCode::SERVICE_UNAVAILABLE
                        }
                        1 => {
                            assert_eq!(auth, "Bearer token-0");
                            StatusCode::UNAUTHORIZED
                        }
                        _ => {
                            assert_eq!(auth, "Bearer token-1");
                            delivered.notify_one();
                            StatusCode::NO_CONTENT
                        }
                    }
                }
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let directory =
        std::env::temp_dir().join(format!("dbpulse-oauth-spool-{}", uuid::Uuid::new_v4()));
    let client = reqwest::Client::new();
    let config = Config {
        url: format!("{base}/write").parse().unwrap(),
        directory: directory.clone(),
        labels: vec![("instance".into(), "test".into())],
        quota: 256 * 1024,
        samples: 1000,
        interval: Duration::from_secs(1),
        pacing: Duration::from_millis(250),
        drain: Duration::from_secs(2),
        client: client.clone(),
        headers: HeaderMap::new(),
        auth: Auth::ClientCredentials {
            url: format!("{base}/token").parse().unwrap(),
            client,
            id: "fixture".into(),
            secret: Secret::Value("fixture-secret".into()),
            scope: None,
        },
        identity: "oauth-renewal-test".into(),
    };
    let exporter = super::super::RemoteWriteConfig(config).start().unwrap();
    let delivered = tokio::time::timeout(Duration::from_secs(8), sent.notified()).await;
    exporter.drain().await;
    server.abort();
    let _ = tokio::fs::remove_dir_all(directory).await;
    assert!(
        delivered.is_ok(),
        "a prior 503 delayed the first token refresh"
    );
}

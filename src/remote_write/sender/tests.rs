//! Verify receiver authorization recovery and delivery ordering.

#![allow(clippy::unwrap_used)]

use super::*;
use crate::remote_write::{
    Command,
    config::Secret,
    now_millis,
    spool::{Position, RetryState},
};
use axum::{Router, http::HeaderMap, routing::post};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::mpsc;

#[tokio::test]
async fn rechecks_snapshot_time_after_the_disk_read() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/write", listener.local_addr().unwrap());
    let router = Router::new().route("/write", post(|| async { StatusCode::NO_CONTENT }));
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let config = Config {
        url: url.parse().unwrap(),
        directory: std::path::PathBuf::new(),
        labels: Vec::new(),
        quota: 0,
        samples: 0,
        interval: Duration::from_secs(1),
        pacing: Duration::ZERO,
        drain: Duration::ZERO,
        client: reqwest::Client::new(),
        headers: HeaderMap::new(),
        auth: Auth::None,
        identity: String::new(),
    };
    // The disk worker selected the batch before the simulated clock step.
    let batch = Pending {
        position: Position::default(),
        timestamp: now_millis() + 60_000,
        body: vec![0],
    };
    assert!(batch.timestamp > now_millis());
    let (commands, mut requests) = mpsc::channel(2);
    let disk = tokio::spawn(async move {
        let mut first_batch = Some(batch);
        while let Some(request) = requests.recv().await {
            match request {
                Command::ReadRetry(reply) => assert!(reply.send(Ok(RetryState::default())).is_ok()),
                Command::SaveRetry(_, reply) => assert!(reply.send(Ok(())).is_ok()),
                Command::Next(reply) => {
                    let batch = first_batch.take();
                    let requested_again = batch.is_none();
                    assert!(reply.send(Ok(batch)).is_ok());
                    if requested_again {
                        return true;
                    }
                }
                Command::Finish(_, _, _) | Command::Capture(_) => return false,
            }
        }
        false
    });
    let (_stop, stopped) = watch::channel(false);
    let sender = tokio::spawn(run(
        Arc::new(config),
        Disk(commands),
        Arc::new(Notify::new()),
        stopped,
    ));
    let requested_again = tokio::time::timeout(Duration::from_secs(5), disk).await;
    sender.abort();
    server.abort();
    assert!(
        requested_again.unwrap().unwrap(),
        "sender delivered the future batch instead of returning to the disk queue"
    );
}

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

//! Ordered HTTP delivery and acknowledgement of batches from the spool.
mod auth;
#[cfg(test)]
mod tests;

use super::{
    Disk,
    config::{Auth, Config},
    metrics,
    retry::{Kind, Retry},
    spool::Pending,
};
use auth::{CachedToken, authorization, wait_for_rotation};
use reqwest::{
    Response, StatusCode,
    header::{self, HeaderValue},
};
use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{
    sync::{Notify, watch},
    time::{Instant, sleep, sleep_until},
};

pub(super) async fn run(
    config: Arc<Config>,
    disk: Disk,
    ready: Arc<Notify>,
    mut stop: watch::Receiver<bool>,
) {
    let Some(mut retry) = Retry::open(&disk, &mut stop).await else {
        return;
    };
    let mut next_send = Instant::now();
    let mut cached = None;
    let mut logged_rejection = false;
    let mut last_sent = None;
    loop {
        let Some(batch) = pending(&disk, &ready, &mut stop).await else {
            break;
        };
        let mut batch = Some(batch);
        sleep_until(next_send).await;
        let (batch, auth) = loop {
            if !retry.before_attempt(&disk).await {
                return;
            }
            let error = match authorization(&config.auth, &mut cached).await {
                Ok(auth) => {
                    if let Some(batch) = batch {
                        break (batch, auth);
                    }
                    batch = pending(&disk, &ready, &mut stop).await;
                    if batch.is_none() {
                        return;
                    }
                    // Waiting for disk can outlast the token. Check again with
                    // the recovered batch in hand before sending it.
                    continue;
                }
                Err(error) => error,
            };
            // A long token outage should not retain or repeatedly load a batch.
            // Fetch the current disk head once authorization is available.
            batch = None;
            let kind = if error.reason == "token_denied" {
                Kind::Denied
            } else {
                Kind::Temporary
            };
            if !retry
                .failed(&disk, &mut stop, kind, error.reason, error.retry_after)
                .await
            {
                return;
            }
        };
        // The clock can step backward while an already loaded batch waits for
        // pacing or authorization. Let the spool hold it until it is due again.
        if batch.timestamp > super::now_millis() {
            continue;
        }
        let position = batch.position;
        next_send = Instant::now() + config.pacing;
        if last_sent == Some(position) {
            metrics::retry();
        }
        last_sent = Some(position);
        let Ok(response) = post(&config, batch, auth.as_ref()).await else {
            if !retry
                .failed(&disk, &mut stop, Kind::Temporary, "transport", None)
                .await
            {
                break;
            }
            continue;
        };
        let status = response.status();
        if status.is_success() || terminal_rejection(status) {
            drop(response);
            if !complete(&disk, position, status, &mut logged_rejection, &mut retry).await {
                break;
            }
            continue;
        }

        let after = retry_after(&response);
        drop(response);
        let configuration_error = needs_configuration(status);
        let (kind, reason) = if auth_rejection(status) {
            let kind = credential_retry(&config.auth, status, &retry, &mut cached, auth.is_some());
            (kind, "authorization")
        } else if configuration_error {
            (Kind::CredentialChange, "receiver_configuration")
        } else {
            (Kind::Temporary, "receiver_busy")
        };
        if !retry.failed(&disk, &mut stop, kind, reason, after).await {
            break;
        }
        if configuration_error {
            pause(&mut stop, status).await;
            break;
        }
        if matches!(kind, Kind::CredentialChange)
            && let Some(rejected) = auth
            && !wait_for_rotation(&config.auth, &rejected, &mut stop).await
        {
            break;
        }
    }
}

async fn complete(
    disk: &Disk,
    position: super::spool::Position,
    status: StatusCode,
    logged_rejection: &mut bool,
    retry: &mut Retry,
) -> bool {
    let reason = if status.is_success() {
        metrics::success();
        *logged_rejection = false;
        None
    } else {
        metrics::failure("rejected");
        if !*logged_rejection {
            eprintln!(
                "remote write receiver rejected a batch: HTTP {}",
                status.as_u16()
            );
            *logged_rejection = true;
        }
        Some("rejected")
    };
    resolve(disk, position, reason).await && retry.progressed(disk).await
}

fn auth_rejection(status: StatusCode) -> bool {
    matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
}

fn terminal_rejection(status: StatusCode) -> bool {
    !auth_rejection(status)
        && !needs_configuration(status)
        && !status.is_server_error()
        && status != StatusCode::TOO_MANY_REQUESTS
}

fn credential_retry(
    config: &Auth,
    status: StatusCode,
    retry: &Retry,
    cache: &mut Option<CachedToken>,
    sent_credential: bool,
) -> Kind {
    if matches!(config, Auth::ClientCredentials { .. }) {
        *cache = None;
        if status == StatusCode::UNAUTHORIZED && !retry.had_auth_failure() {
            Kind::RenewToken
        } else {
            Kind::Denied
        }
    } else if sent_credential {
        Kind::CredentialChange
    } else {
        Kind::Denied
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

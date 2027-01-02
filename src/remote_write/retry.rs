//! Keep one small retry checkpoint in the locked spool. The deadline survives
//! process restarts and is recorded before trying a new or failed connection.
use super::{Disk, metrics, now_millis, spool::RetryState};
use rand::RngExt as _;
use std::time::Duration;
use tokio::{sync::watch, time::sleep};

const RESTART_GUARD: Duration = Duration::from_secs(10);

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Temporary,
    RenewToken,
    Denied,
    CredentialChange,
}

pub(super) struct Retry {
    state: RetryState,
    last_reason: Option<&'static str>,
    attempted: bool,
}

impl Retry {
    pub async fn open(disk: &Disk, stop: &mut watch::Receiver<bool>) -> Option<Self> {
        let state = loop {
            match disk.retry_state().await? {
                Ok(state) => break state,
                Err(()) if wait(Duration::from_secs(1), stop).await => {}
                Err(()) => return None,
            }
        };
        metrics::cooldown(state.not_before_ms);
        wait(remaining(state, now_millis()), stop)
            .await
            .then_some(Self {
                state,
                last_reason: None,
                attempted: false,
            })
    }

    pub async fn before_attempt(&mut self, disk: &Disk) -> bool {
        if self.attempted && !self.had_failure() {
            return true;
        }
        self.attempted = true;
        // A crash during a retry must not start a new process at full speed.
        let guard = if self.state.auth_backoff {
            delay(Kind::Denied, self.state.auth_failures.saturating_sub(1))
        } else {
            RESTART_GUARD
        };
        self.save(disk, guard).await
    }

    const fn had_failure(&self) -> bool {
        self.state.transport_failures != 0 || self.had_auth_failure()
    }

    pub const fn had_auth_failure(&self) -> bool {
        self.state.auth_failures != 0
    }

    pub async fn progressed(&mut self, disk: &Disk) -> bool {
        self.last_reason = None;
        if self.had_failure() {
            self.state.transport_failures = 0;
            self.state.auth_failures = 0;
            self.state.auth_backoff = false;
            return self.save(disk, RESTART_GUARD).await;
        }
        true
    }

    pub async fn failed(
        &mut self,
        disk: &Disk,
        stop: &mut watch::Receiver<bool>,
        kind: Kind,
        reason: &'static str,
        after: Option<Duration>,
    ) -> bool {
        metrics::failure(reason);
        if self.last_reason != Some(reason) {
            eprintln!("remote write delayed ({reason})");
            self.last_reason = Some(reason);
        }

        let failures = if matches!(kind, Kind::Temporary) {
            &mut self.state.transport_failures
        } else {
            &mut self.state.auth_failures
        };
        let delay = delay(kind, *failures);
        *failures = failures.saturating_add(1);
        self.state.auth_backoff = matches!(kind, Kind::Denied | Kind::CredentialChange);
        let hint = after.unwrap_or_default();
        if !self.save(disk, delay.max(hint).max(RESTART_GUARD)).await {
            return false;
        }
        // With a rejected static credential, the sender only checks the local
        // file until the credential changes. A new process respects the full
        // checkpoint because no secrets are stored in it.
        let local = if matches!(kind, Kind::CredentialChange) {
            Duration::from_millis(500)
        } else {
            delay
        };
        wait(local.max(hint), stop).await
    }

    async fn save(&mut self, disk: &Disk, duration: Duration) -> bool {
        let millis = i64::try_from(duration.as_millis()).unwrap_or(i64::MAX);
        self.state.cooldown_ms = Some(millis);
        loop {
            self.state.not_before_ms = now_millis().saturating_add(millis);
            let Some(result) = disk.save_retry_state(self.state).await else {
                return false;
            };
            if result.is_ok() {
                metrics::cooldown(self.state.not_before_ms);
                return true;
            }
            sleep(Duration::from_secs(1)).await;
        }
    }
}

fn remaining(state: RetryState, now: i64) -> Duration {
    let millis = state
        .not_before_ms
        .saturating_sub(now)
        .min(state.cooldown_ms.unwrap_or(i64::MAX));
    Duration::from_millis(millis.max(0).unsigned_abs())
}

fn delay(kind: Kind, failures: u32) -> Duration {
    let (low, high) = match kind {
        Kind::Temporary | Kind::RenewToken => {
            let ceiling = (500_u64 << failures.min(7)).min(60_000);
            (ceiling / 2, ceiling)
        }
        Kind::Denied | Kind::CredentialChange => {
            let floor = (300_000_u64 << failures.min(4)).min(3_000_000);
            (floor, (floor + floor / 5).min(3_600_000))
        }
    };
    Duration::from_millis(rand::rng().random_range(low..=high))
}

async fn wait(mut remaining: Duration, stop: &mut watch::Receiver<bool>) -> bool {
    while !remaining.is_zero() {
        let slice = remaining.min(Duration::from_hours(24));
        tokio::select! {
            () = sleep(slice) => remaining -= slice,
            _ = stop.wait_for(|stopping| *stopping) => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prolonged_auth_rejection_uses_minutes_instead_of_short_transport_delays() {
        let first = delay(Kind::Denied, 0);
        assert!((Duration::from_mins(5)..=Duration::from_mins(6)).contains(&first));
        let prolonged = delay(Kind::Denied, 20);
        assert!((Duration::from_mins(50)..=Duration::from_hours(1)).contains(&prolonged));
        assert!(delay(Kind::Temporary, 20) <= Duration::from_secs(60));
    }

    #[test]
    fn a_backward_clock_step_does_not_extend_a_saved_receiver_cooldown() {
        let state = RetryState {
            not_before_ms: 30_000_000,
            cooldown_ms: Some(7_200_000),
            ..RetryState::default()
        };
        assert_eq!(remaining(state, 0), Duration::from_hours(2));
        assert_eq!(remaining(state, 29_000_000), Duration::from_secs(1000));
        assert_eq!(remaining(state, 30_001_000), Duration::ZERO);
    }
}

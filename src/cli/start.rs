//! Orchestrate argument parsing and hand the shutdown signal to the monitor.

use super::{commands, dispatch, remote};
use crate::pulse::MonitorControl;
use anyhow::Result;

/// Run the CLI until the monitoring service terminates.
///
/// # Errors
///
/// Returns an error if CLI setup or monitoring fails.
pub async fn start() -> Result<()> {
    start_with_shutdown(std::future::pending()).await
}

/// Run the CLI and drain durable remote writes when the shutdown signal resolves.
///
/// # Errors
///
/// Returns an error if CLI setup or monitoring fails.
pub async fn start_with_shutdown(
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let matches = commands::new().get_matches();
    let action = dispatch::dispatch(&matches)?;
    let super::actions::Action::Monitor { interval, .. } = &action;
    let remote_matches = matches.subcommand_matches("remote");
    let remote_write = remote::config(remote_matches, *interval)?;
    action
        .execute_with_options(MonitorControl {
            options: dispatch::monitor_options(remote_matches.unwrap_or(&matches)),
            remote_write,
            shutdown: Box::pin(shutdown),
        })
        .await
}

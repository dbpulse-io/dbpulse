//! Forward validated monitor settings to the library entry point.

use super::Action;

/// Execute the action's business logic by delegating to the appropriate module
pub async fn execute(action: Action, options: crate::pulse::MonitorControl) -> anyhow::Result<()> {
    match action {
        Action::Monitor {
            dsn,
            interval,
            listen,
            port,
            range,
            tls,
        } => {
            crate::pulse::start_with_options(dsn, interval, listen, port, range, tls, options).await
        }
    }
}

//! Validated command-line actions that start the monitor.

mod run;

use crate::tls::TlsConfig;
use dsn::DSN;
use std::net::IpAddr;

/// Action enum representing each possible command
#[derive(Debug)]
pub enum Action {
    Monitor {
        dsn: DSN,
        interval: u16,
        listen: Option<IpAddr>,
        port: u16,
        range: u32,
        tls: TlsConfig,
    },
}

impl Action {
    /// Execute the action
    ///
    /// # Errors
    ///
    /// Returns an error if the action fails to execute
    pub async fn execute(self) -> anyhow::Result<()> {
        self.execute_with_options(crate::pulse::MonitorControl::default())
            .await
    }

    pub(crate) async fn execute_with_options(
        self,
        options: crate::pulse::MonitorControl,
    ) -> anyhow::Result<()> {
        run::execute(self, options).await
    }
}

#[cfg(test)]
mod tests;

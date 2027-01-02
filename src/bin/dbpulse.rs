//! Start the CLI and forward process signals to the monitor.

use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let service = dbpulse::cli::start_with_shutdown(async {
            let _ = stopped.await;
        });
        tokio::pin!(service);
        tokio::select! {
            result = &mut service => return result,
            _ = terminate.recv() => {},
            _ = interrupt.recv() => {},
        }
        let _ = stop.send(());
        tokio::select! {
            result = &mut service => result,
            _ = terminate.recv() => Ok(()),
            _ = interrupt.recv() => Ok(()),
        }
    }

    #[cfg(not(unix))]
    {
        dbpulse::cli::start_with_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
    }
}

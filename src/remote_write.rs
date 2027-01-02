//! Opt-in Prometheus Remote Write sender. A dedicated blocking worker owns the
//! queue directory and publishes each snapshot before it becomes sendable.
mod config;
mod metrics;
mod retry;
mod sender;
mod spool;
mod wire;

use anyhow::Result;
use rand::RngExt as _;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{Notify, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{MissedTickBehavior, interval_at, timeout},
};

pub(crate) use config::args;

pub(crate) struct RemoteWriteConfig(config::Config);

impl RemoteWriteConfig {
    pub(crate) fn parse(matches: &clap::ArgMatches, interval: u16) -> Result<Option<Self>> {
        Ok(config::Config::parse(matches, interval)?.map(Self))
    }

    pub(crate) fn start(self) -> Result<Exporter> {
        let config = Arc::new(self.0);
        metrics::init();
        let (tx, rx) = mpsc::channel(2);
        let worker_config = Arc::clone(&config);
        std::thread::Builder::new()
            .name("dbpulse-spool".into())
            .spawn(move || spool_worker(&worker_config, rx))?;
        let disk = Disk(tx);
        let ready = Arc::new(Notify::new());
        let (stop, stopped) = watch::channel(false);
        let sampler = tokio::spawn(sample(config.interval, disk.clone(), Arc::clone(&ready)));
        let sender = tokio::spawn(sender::run(Arc::clone(&config), disk, ready, stopped));
        Ok(Exporter {
            sampler,
            sender,
            stop,
            drain: config.drain,
        })
    }
}

pub(crate) struct Exporter {
    sampler: JoinHandle<()>,
    sender: JoinHandle<()>,
    stop: watch::Sender<bool>,
    drain: Duration,
}

impl Exporter {
    pub(crate) async fn drain(mut self) {
        self.sampler.abort();
        let _ = self.stop.send(true);
        let _ = timeout(self.drain, &mut self.sender).await;
    }
}

impl Drop for Exporter {
    fn drop(&mut self) {
        self.sampler.abort();
        self.sender.abort();
    }
}

#[derive(Clone)]
struct Disk(mpsc::Sender<Command>);

enum Command {
    Capture(oneshot::Sender<Result<(), ()>>),
    Next(oneshot::Sender<Result<Option<spool::Pending>, ()>>),
    ReadRetry(oneshot::Sender<Result<spool::RetryState, ()>>),
    SaveRetry(spool::RetryState, oneshot::Sender<Result<(), ()>>),
    Finish(
        spool::Position,
        Option<&'static str>,
        oneshot::Sender<Result<(), ()>>,
    ),
}

impl Disk {
    async fn exchange<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<Result<T, ()>>) -> Command,
    ) -> Option<Result<T, ()>> {
        let (reply, response) = oneshot::channel();
        self.0.send(command(reply)).await.ok()?;
        response.await.ok()
    }

    async fn next(&self) -> Option<Result<Option<spool::Pending>, ()>> {
        self.exchange(Command::Next).await
    }

    async fn retry_state(&self) -> Option<Result<spool::RetryState, ()>> {
        self.exchange(Command::ReadRetry).await
    }

    async fn save_retry_state(&self, state: spool::RetryState) -> Option<Result<(), ()>> {
        self.exchange(|reply| Command::SaveRetry(state, reply))
            .await
    }

    async fn finish(
        &self,
        position: spool::Position,
        reason: Option<&'static str>,
    ) -> Option<Result<(), ()>> {
        self.exchange(|reply| Command::Finish(position, reason, reply))
            .await
    }
}

async fn sample(period: Duration, disk: Disk, ready: Arc<Notify>) {
    let max_delay = u64::try_from(period.as_millis()).unwrap_or(u64::MAX);
    let delay = Duration::from_millis(rand::rng().random_range(0..max_delay));
    let mut timer = interval_at(tokio::time::Instant::now() + delay, period);
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        timer.tick().await;
        if disk.exchange(Command::Capture).await.is_none() {
            break;
        }
        ready.notify_one();
    }
}

fn spool_worker(config: &config::Config, mut commands: mpsc::Receiver<Command>) {
    let mut queue = None;
    let mut retry_at = std::time::Instant::now();
    let mut reported = false;
    while let Some(command) = commands.blocking_recv() {
        if queue.is_none() && std::time::Instant::now() >= retry_at {
            match spool::Queue::open(&config.directory, &config.identity, config.quota) {
                Ok(spool) => {
                    queue = Some(spool);
                    metrics::availability(true);
                }
                Err(error) => {
                    if !reported {
                        eprintln!("remote write queue unavailable: {error}");
                    }
                }
            }
        }
        let ok = match command {
            Command::Capture(reply) => {
                if queue.is_none() {
                    metrics::drop_event("disk_unavailable", 0);
                }
                operate(&mut queue, reply, |queue| {
                    queue.capture(now_millis(), &config.labels, config.samples)
                })
            }
            Command::Next(reply) => operate(&mut queue, reply, |queue| queue.next(now_millis())),
            Command::ReadRetry(reply) => operate(&mut queue, reply, |queue| queue.retry_state()),
            Command::SaveRetry(state, reply) => {
                operate(&mut queue, reply, |queue| queue.save_retry_state(state))
            }
            Command::Finish(position, reason, reply) => {
                operate(&mut queue, reply, |queue| queue.finish(position, reason))
            }
        };
        if ok {
            reported = false;
        } else {
            if queue.is_some() || !reported {
                metrics::failure("disk");
            }
            metrics::availability(false);
            if queue.take().is_some() || !reported || std::time::Instant::now() >= retry_at {
                retry_at = std::time::Instant::now() + Duration::from_secs(5);
            }
            reported = true;
        }
    }
}

fn operate<T>(
    queue: &mut Option<spool::Queue>,
    reply: oneshot::Sender<Result<T, ()>>,
    operation: impl FnOnce(&mut spool::Queue) -> Result<T>,
) -> bool {
    let result = queue.as_mut().ok_or(()).and_then(|queue| {
        operation(queue).map_err(|error| {
            eprintln!("remote write queue operation failed: {error}");
        })
    });
    let ok = result.is_ok();
    let _ = reply.send(result);
    ok
}

fn now_millis() -> i64 {
    i64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000)
        .unwrap_or(i64::MAX)
}

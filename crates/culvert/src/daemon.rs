// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! Daemon lifecycle manager and graceful termination watchdog.
//! All comments and docstrings must be in English.

use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::common::CancelFutureExt;
use crate::config::model::AppConfig;
use crate::consts::{DEFAULT_SHUTDOWN_HARD_DEADLINE, WATCHDOG_THREAD_NAME};
use crate::supervisor::TunnelSupervisor;

/// Daemon lifecycle entry point.
pub struct Daemon;

impl Daemon {
    /// Runs the culvert daemon until graceful termination signal or fatal error.
    pub async fn run(app_config: AppConfig) -> Result<(), Box<dyn std::error::Error>> {
        crate::common::ShutdownDeadline::reset();
        let cancel_token = CancellationToken::new();

        // Listen for graceful shutdown signals (SIGINT / SIGTERM / Ctrl+C)
        let watchdog = ShutdownWatchdog::spawn(cancel_token.clone());

        let supervisor = TunnelSupervisor::new(app_config, cancel_token);

        if let Err(e) = supervisor.run().await {
            error!("Tunnel supervisor terminated with error: {:?}", e);
            crate::cert::CertManager::global().shutdown().await;
            watchdog.finish().await;
            return Err(Box::new(e));
        }

        info!("Culvert daemon stopped cleanly");
        crate::cert::CertManager::global().shutdown().await;
        // Disarm the hard deadline and await the watchdog thread. Without this,
        // the watchdog would force-exit 10s after the first signal even on a
        // perfectly clean shutdown.
        watchdog.finish().await;
        Ok(())
    }
}

/// Explicit lifecycle events for the OS-thread watchdog. `Done` disarms it.
enum WatchdogEvent {
    /// The first termination signal arrived; start the hard deadline.
    Start,
    /// Graceful shutdown completed; the watchdog must exit normally.
    Done,
}

/// Owns the watchdog thread and its disarm channel. `finish()` must be called
/// on every daemon exit path so the thread is joined, never detached.
pub struct ShutdownWatchdog {
    tx: crossbeam_channel::Sender<WatchdogEvent>,
    signal_cancel: CancellationToken,
    signal_task: Option<tokio::task::JoinHandle<()>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl ShutdownWatchdog {
    /// Spawns the shutdown signal listener and OS-level watchdog thread.
    pub fn spawn(cancel_token: CancellationToken) -> Self {
        use crossbeam_channel::{RecvTimeoutError, TryRecvError};

        // The hard deadline must not live on the Tokio runtime: if every worker is
        // pinned by busy relay tasks, a timer task never gets polled and the
        // deadline silently never fires. Run it on a dedicated OS thread instead.
        let (tx, rx) = crossbeam_channel::bounded::<WatchdogEvent>(2);
        let handle = std::thread::Builder::new()
            .name(WATCHDOG_THREAD_NAME.to_string())
            .spawn(move || {
                // Phase 1: wait for the first signal. A daemon that exits without
                // ever receiving one sends `Done` directly and must not be held up.
                match rx.recv() {
                    Ok(WatchdogEvent::Start) => {}
                    Ok(WatchdogEvent::Done) | Err(_) => return,
                }

                // Phase 2: the hard deadline is only meaningful until graceful
                // shutdown reports completion.
                match rx.recv_timeout(DEFAULT_SHUTDOWN_HARD_DEADLINE) {
                    Ok(_) | Err(RecvTimeoutError::Disconnected) => (),
                    Err(RecvTimeoutError::Timeout) => {
                        // `Done` may have landed exactly at the deadline.
                        if matches!(
                            rx.try_recv(),
                            Ok(WatchdogEvent::Done) | Err(TryRecvError::Disconnected)
                        ) {
                            return;
                        }
                        eprintln!("Graceful shutdown exceeded hard deadline; forcing exit");
                        std::process::exit(130);
                    }
                }
            })
            .expect("failed to spawn shutdown watchdog thread");

        let signal_tx = tx.clone();
        let signal_cancel = CancellationToken::new();
        let signal_stop = signal_cancel.clone();
        let signal_task = tokio::spawn(async move {
            let Some(_) = crate::platform::PlatformSignal::wait_for_shutdown()
                .cancel_with(&signal_stop)
                .await
            else {
                return;
            };
            cancel_token.cancel();
            let _ = signal_tx.send(WatchdogEvent::Start);

            // Re-arm signal waiting: Tokio keeps the OS handler installed after
            // the first stream is dropped, so later signals would be swallowed.
            let Some(_) = crate::platform::PlatformSignal::wait_for_shutdown()
                .cancel_with(&signal_stop)
                .await
            else {
                return;
            };
            eprintln!("Second termination signal received; forcing immediate exit");
            std::process::exit(130);
        });

        Self {
            tx,
            signal_cancel,
            signal_task: Some(signal_task),
            handle: Some(handle),
        }
    }

    fn disarm_signals(&self) {
        let _ = self.tx.send(WatchdogEvent::Done);
        self.signal_cancel.cancel();
    }

    /// Disarms the deadline and awaits both owned tasks. Called on every daemon
    /// exit path, so no signal task or watchdog thread is ever left detached.
    pub async fn finish(mut self) {
        self.disarm_signals();
        if let Some(task) = self.signal_task.take() {
            let _ = task.await;
        }
        // The watchdog has already received `Done`, so this join returns at
        // once instead of blocking a Tokio worker.
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for ShutdownWatchdog {
    fn drop(&mut self) {
        self.disarm_signals();
        if let Some(task) = self.signal_task.take() {
            task.abort();
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// A clean exit without any signal must disarm the hard deadline and join
    /// the watchdog thread, not leave it detached until it force-exits.
    #[tokio::test]
    async fn watchdog_is_disarmed_and_joined_on_clean_exit() {
        let cancel = CancellationToken::new();
        let watchdog = ShutdownWatchdog::spawn(cancel.clone());

        let finished = tokio::time::timeout(Duration::from_secs(2), watchdog.finish()).await;
        assert!(
            finished.is_ok(),
            "clean exit must join the watchdog instead of waiting for the deadline"
        );
        assert!(
            !cancel.is_cancelled(),
            "no termination signal was received, so cancellation must not fire"
        );
    }

    /// Dropping the watchdog without calling `finish()` must still disarm and
    /// join the OS thread, rather than leaking an active watchdog.
    #[tokio::test]
    async fn watchdog_is_joined_on_drop() {
        let cancel = CancellationToken::new();
        let watchdog = ShutdownWatchdog::spawn(cancel.clone());
        drop(watchdog);
        assert!(!cancel.is_cancelled());
    }
}

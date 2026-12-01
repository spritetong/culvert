// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! File system watcher with asynchronous debouncing for certificate hot-reloading.
//! All comments and docstrings must be in English.

use ahash::AHashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::core::error::TunnelError;

/// Default quiet window for coalescing rapid multi-file writes during certificate renewal.
pub const DEFAULT_DEBOUNCE_INTERVAL: Duration = Duration::from_millis(1000);

/// Filesystem watcher that monitors certificate and key files, aggregating events
/// through a debounce quiet window to avoid partial-write race conditions.
/// Owns the debounce task through a child of the caller's cancellation token.
pub struct CertFileWatcher {
    _watcher: RecommendedWatcher,
    watched_paths: Arc<AHashSet<PathBuf>>,
    cancel: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl CertFileWatcher {
    /// Returns true only for filesystem events that may mutate watched certificate files.
    /// Ignores `EventKind::Access(_)` (e.g. Linux `inotify` `Access(Open(Any))`) so reading
    /// a certificate during reload cannot re-trigger the watcher in an infinite loop.
    fn is_change_event_kind(kind: &EventKind) -> bool {
        matches!(
            kind,
            EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_) | EventKind::Any
        )
    }

    /// Creates and spawns a debounced file watcher for the provided target paths.
    /// When changes are detected and settle after `debounce_interval`, `on_reload` is invoked.
    ///
    /// The callback is polled by the watcher task and is dropped when the watcher is dropped
    /// or the supplied token is cancelled, including while a reload is in progress. Callers
    /// must keep reload state self-consistent across cancellation; the built-in reloads
    /// update atomically with no suspension point.
    pub fn spawn<F, Fut>(
        paths: Vec<PathBuf>,
        debounce_interval: Duration,
        mut on_reload: F,
        cancel: CancellationToken,
    ) -> Result<Self, TunnelError>
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let (tx, mut rx) = mpsc::unbounded_channel::<()>();

        // Canonicalize paths if possible, or keep absolute representations
        let mut canonical_paths = AHashSet::new();
        let mut watch_dirs = AHashSet::new();

        for p in &paths {
            let abs_path = if p.is_absolute() {
                p.clone()
            } else {
                std::env::current_dir()
                    .map(|cd| cd.join(p))
                    .unwrap_or_else(|_| p.clone())
            };
            let can = abs_path.canonicalize().unwrap_or_else(|_| abs_path.clone());
            canonical_paths.insert(can.clone());

            // Watch the parent directory to capture atomic renames and file replacements cleanly
            if let Some(parent) = can.parent() {
                watch_dirs.insert(parent.to_path_buf());
            } else {
                watch_dirs.insert(can);
            }
        }

        let watched_set = Arc::new(canonical_paths);
        let watched_set_clone = Arc::clone(&watched_set);

        let mut watcher = RecommendedWatcher::new(
            move |res: Result<Event, notify::Error>| match res {
                Ok(event) => {
                    // Check if any path in the event matches our watched target paths
                    let is_relevant = event.paths.iter().any(|ep| {
                        let can_ep = ep.canonicalize().unwrap_or_else(|_| ep.clone());
                        let match_direct = watched_set_clone.contains(ep);
                        let match_can = watched_set_clone.contains(&can_ep);
                        let match_name = watched_set_clone
                            .iter()
                            .any(|wp| wp.file_name().is_some() && wp.file_name() == ep.file_name());
                        match_direct || match_can || match_name
                    });

                    if is_relevant && Self::is_change_event_kind(&event.kind) {
                        debug!("Observed certificate filesystem event: {:?}", event.kind);
                        let _ = tx.send(());
                    }
                }
                Err(err) => {
                    warn!("Filesystem watcher encountered an error: {}", err);
                }
            },
            notify::Config::default(),
        )
        .map_err(|e| TunnelError::Tls(format!("Failed to initialize file watcher: {}", e)))?;

        // Register all parent directories
        for dir in &watch_dirs {
            if dir.exists() {
                watcher
                    .watch(dir, RecursiveMode::NonRecursive)
                    .map_err(|e| {
                        TunnelError::Tls(format!("Failed to watch directory {:?}: {}", dir, e))
                    })?;
                debug!("Watching directory for certificate changes: {:?}", dir);
            }
        }

        // The task observes a child token so dropping this watcher can stop it without
        // cancelling the caller's token shared with other components.
        let watcher_cancel = cancel.child_token();
        let mut task = None;

        // Spawn Tokio debouncing task if a Tokio runtime is available
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let cancel_task = watcher_cancel.clone();
            task = Some(handle.spawn(async move {
                use futures_util::FutureExt;
                use reusable_future::{Poll, ReusableFutureRef, poll_fn};

                let cancelled = cancel_task.cancelled_owned();
                tokio::pin!(cancelled);
                let mut debounce_sleep: ReusableFutureRef<'static, ()> =
                    ReusableFutureRef::default();
                let mut rx_open = true;

                while poll_fn(|cx| {
                    loop {
                        if cancelled.as_mut().poll(cx).is_ready() {
                            debug!("Certificate watcher task received cancellation; exiting");
                            return Poll::Ready(false);
                        }
                        if rx_open {
                            match rx.poll_recv(cx) {
                                Poll::Ready(Some(())) => {
                                    // Reset or set debounce deadline to (now + debounce_interval)
                                    let new_deadline =
                                        tokio::time::Instant::now() + debounce_interval;
                                    debounce_sleep
                                        .set(|| tokio::time::sleep_until(new_deadline));
                                    debug!(
                                        "Certificate change event received; debounce timer reset to {:?}",
                                        debounce_interval
                                    );
                                    continue;
                                }
                                Poll::Ready(None) => rx_open = false,
                                Poll::Pending => {}
                            }
                        }
                        if debounce_sleep.poll_unpin(cx).is_ready() {
                            return Poll::Ready(true);
                        }
                        return Poll::Pending;
                    }
                })
                .await
                {
                    info!("Debounce window elapsed; triggering certificate reload");
                    tokio::select! {
                        biased;
                        _ = &mut cancelled => {
                            debug!("Certificate watcher cancelled during reload; exiting");
                            break;
                        }
                        () = on_reload() => {}
                    }
                }
            }));
        }

        Ok(Self {
            _watcher: watcher,
            watched_paths: watched_set,
            cancel: watcher_cancel,
            task,
        })
    }

    /// Cancels the debounce task and awaits it. The caller's token is left untouched.
    pub async fn shutdown(&mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }

    /// Returns the set of watched file paths.
    pub fn watched_paths(&self) -> &AHashSet<PathBuf> {
        &self.watched_paths
    }
}

impl Drop for CertFileWatcher {
    fn drop(&mut self) {
        // Abnormal-path signal: never let the debounce task outlive its owner.
        // Normal shutdown cancels and awaits through `shutdown()`.
        self.cancel.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::CertFileWatcher;
    use notify::EventKind;
    use notify::event::{
        AccessKind, AccessMode, CreateKind, DataChange, ModifyKind, RemoveKind, RenameMode,
    };
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    struct ClosureGuard(Arc<AtomicBool>);

    impl Drop for ClosureGuard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    struct PendingReload(Arc<AtomicBool>);

    impl Future for PendingReload {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
            Poll::Pending
        }
    }

    impl Drop for PendingReload {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn watched_file(tag: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("culvert-watcher-{tag}-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("cert.pem");
        std::fs::write(&path, b"initial").unwrap();
        path
    }

    #[test]
    fn test_is_change_event_kind_ignores_non_mutating_access_events() {
        assert!(!CertFileWatcher::is_change_event_kind(&EventKind::Access(
            AccessKind::Open(AccessMode::Any)
        )));
        assert!(!CertFileWatcher::is_change_event_kind(&EventKind::Access(
            AccessKind::Read
        )));
        assert!(!CertFileWatcher::is_change_event_kind(&EventKind::Access(
            AccessKind::Close(AccessMode::Read)
        )));
        assert!(!CertFileWatcher::is_change_event_kind(&EventKind::Other));

        assert!(CertFileWatcher::is_change_event_kind(&EventKind::Create(
            CreateKind::File
        )));
        assert!(CertFileWatcher::is_change_event_kind(&EventKind::Modify(
            ModifyKind::Data(DataChange::Content)
        )));
        assert!(CertFileWatcher::is_change_event_kind(&EventKind::Modify(
            ModifyKind::Name(RenameMode::Both)
        )));
        assert!(CertFileWatcher::is_change_event_kind(&EventKind::Remove(
            RemoveKind::File
        )));
        assert!(CertFileWatcher::is_change_event_kind(&EventKind::Any));
    }

    #[tokio::test]
    async fn shutdown_awaits_task_without_cancelling_parent_token() {
        let path = watched_file("shutdown");
        let cancel = CancellationToken::new();
        let task_gone = Arc::new(AtomicBool::new(false));
        let guard = ClosureGuard(Arc::clone(&task_gone));
        let mut watcher = CertFileWatcher::spawn(
            vec![path.clone()],
            Duration::from_millis(10),
            move || {
                let _ = &guard;
                async {}
            },
            cancel.clone(),
        )
        .unwrap();

        watcher.shutdown().await;
        assert!(task_gone.load(Ordering::SeqCst));
        assert!(!cancel.is_cancelled());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_dir(path.parent().unwrap());
    }

    #[tokio::test]
    async fn drop_signals_task_exit_without_cancelling_parent_token() {
        let path = watched_file("drop");
        let cancel = CancellationToken::new();
        let task_gone = Arc::new(AtomicBool::new(false));
        let guard = ClosureGuard(Arc::clone(&task_gone));
        let watcher = CertFileWatcher::spawn(
            vec![path.clone()],
            Duration::from_millis(10),
            move || {
                let _ = &guard;
                async {}
            },
            cancel.clone(),
        )
        .unwrap();

        drop(watcher);
        tokio::time::timeout(Duration::from_millis(500), async {
            while !task_gone.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping the watcher must stop its debounce task");
        assert!(!cancel.is_cancelled());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_dir(path.parent().unwrap());
    }

    #[tokio::test]
    async fn shutdown_drops_pending_reload() {
        let path = watched_file("reload_shutdown");
        let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let reload_dropped = Arc::new(AtomicBool::new(false));
        let dropped = Arc::clone(&reload_dropped);
        let mut watcher = CertFileWatcher::spawn(
            vec![path.clone()],
            Duration::from_millis(10),
            move || {
                let _ = started_tx.send(());
                PendingReload(Arc::clone(&dropped))
            },
            CancellationToken::new(),
        )
        .unwrap();

        std::fs::write(&path, b"changed").unwrap();
        tokio::time::timeout(Duration::from_secs(2), started_rx.recv())
            .await
            .expect("reload must start after the debounce window")
            .expect("started channel must stay open");

        watcher.shutdown().await;
        assert!(reload_dropped.load(Ordering::SeqCst));
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_dir(path.parent().unwrap());
    }

    #[tokio::test]
    async fn drop_cancels_pending_reload() {
        let path = watched_file("reload_drop");
        let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let reload_dropped = Arc::new(AtomicBool::new(false));
        let dropped = Arc::clone(&reload_dropped);
        let watcher = CertFileWatcher::spawn(
            vec![path.clone()],
            Duration::from_millis(10),
            move || {
                let _ = started_tx.send(());
                PendingReload(Arc::clone(&dropped))
            },
            CancellationToken::new(),
        )
        .unwrap();

        std::fs::write(&path, b"changed").unwrap();
        tokio::time::timeout(Duration::from_secs(2), started_rx.recv())
            .await
            .expect("reload must start after the debounce window")
            .expect("started channel must stay open");

        drop(watcher);
        tokio::time::timeout(Duration::from_millis(500), async {
            while !reload_dropped.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping the watcher must drop the pending reload future");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_dir(path.parent().unwrap());
    }
}

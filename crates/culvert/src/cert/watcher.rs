// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! File system watcher with asynchronous debouncing for certificate hot-reloading.
//! All comments and docstrings must be in English.

use ahash::{AHashMap, AHashSet};
use parking_lot::{Mutex, RwLock};
use std::path::{Path, PathBuf};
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

type BytesCallback = Box<dyn FnMut(&[Vec<u8>]) -> bool + Send + 'static>;

struct WatchGroup {
    paths: Vec<PathBuf>,
    on_bytes: BytesCallback,
}

struct FileWatcherRuntime {
    watcher: RecommendedWatcher,
    watched_paths: Arc<RwLock<AHashSet<PathBuf>>>,
    watched_dirs: AHashSet<PathBuf>,
    cancel: CancellationToken,
    task: Option<JoinHandle<()>>,
}

/// Deduplicated, format-agnostic file watcher that monitors registered file groups
/// and delivers raw file bytes to callbacks after a debounce quiet window.
pub struct FileWatcher {
    debounce_interval: Duration,
    groups: Arc<Mutex<Vec<WatchGroup>>>,
    runtime: Mutex<Option<FileWatcherRuntime>>,
}

impl FileWatcher {
    /// Creates an idle `FileWatcher` with the given debounce interval.
    /// Registered groups are not watched on disk until `start` is called.
    pub fn new(debounce_interval: Duration) -> Self {
        Self {
            debounce_interval,
            groups: Arc::new(Mutex::new(Vec::new())),
            runtime: Mutex::new(None),
        }
    }

    /// Normalizes a path to an absolute, canonicalized `PathBuf` when possible.
    pub fn canonicalize_path(path: &Path) -> PathBuf {
        let abs_path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .map(|cd| cd.join(path))
                .unwrap_or_else(|_| path.to_path_buf())
        };
        abs_path.canonicalize().unwrap_or(abs_path)
    }

    /// Reads the raw binary contents of a file from disk.
    pub fn read_bytes(path: &Path) -> Result<Vec<u8>, TunnelError> {
        std::fs::read(path).map_err(|e| {
            TunnelError::Config(format!("Failed to read file {:?}: {}", path, e))
        })
    }

    /// Registers a group of file paths to be watched together.
    /// When any file in the group changes (or on the initial post-start refresh),
    /// `on_bytes` is invoked with the latest raw bytes of all files in `paths` order.
    /// Returning `false` from `on_bytes` unregisters the group.
    pub fn register<F>(&self, paths: Vec<PathBuf>, on_bytes: F)
    where
        F: FnMut(&[Vec<u8>]) -> bool + Send + 'static,
    {
        let canonical_paths: Vec<PathBuf> = paths
            .into_iter()
            .map(|p| Self::canonicalize_path(&p))
            .collect();
        self.groups.lock().push(WatchGroup {
            paths: canonical_paths.clone(),
            on_bytes: Box::new(on_bytes),
        });

        // If already running (e.g., client connector created after start()),
        // dynamically register any newly introduced paths and parent directories.
        let mut runtime_guard = self.runtime.lock();
        if let Some(rt) = runtime_guard.as_mut() {
            let mut watched = rt.watched_paths.write();
            for can in canonical_paths {
                watched.insert(can.clone());
                let dir = can
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| can.clone());
                if !rt.watched_dirs.contains(&dir) && dir.exists() {
                    if let Err(err) = rt.watcher.watch(&dir, RecursiveMode::NonRecursive) {
                        warn!("Failed to watch directory {:?}: {}", dir, err);
                    } else {
                        debug!("Dynamically watching directory for file changes: {:?}", dir);
                        rt.watched_dirs.insert(dir);
                    }
                }
            }
        }
    }

    /// Starts filesystem watching for all registered file groups and schedules
    /// a delayed full refresh after `debounce_interval`. Idempotent once started.
    pub fn start(&self, cancel: CancellationToken) -> Result<(), TunnelError> {
        let mut runtime_guard = self.runtime.lock();
        if runtime_guard.is_some() {
            return Ok(());
        }

        let mut canonical_paths = AHashSet::new();
        let mut watch_dirs = AHashSet::new();
        let has_initial_groups;
        {
            let groups = self.groups.lock();
            has_initial_groups = !groups.is_empty();
            for group in groups.iter() {
                for can in &group.paths {
                    canonical_paths.insert(can.clone());
                    if let Some(parent) = can.parent() {
                        watch_dirs.insert(parent.to_path_buf());
                    } else {
                        watch_dirs.insert(can.clone());
                    }
                }
            }
        }

        let watched_set = Arc::new(RwLock::new(canonical_paths));
        let watched_set_clone = Arc::clone(&watched_set);
        let (tx, mut rx) = mpsc::unbounded_channel::<Vec<PathBuf>>();

        let mut watcher = RecommendedWatcher::new(
            move |res: Result<Event, notify::Error>| match res {
                Ok(event) => {
                    if !CertFileWatcher::is_change_event_kind(&event.kind) {
                        return;
                    }
                    let mut matched = Vec::new();
                    let watched_guard = watched_set_clone.read();
                    for ep in &event.paths {
                        let can_ep = ep.canonicalize().unwrap_or_else(|_| ep.clone());
                        for wp in watched_guard.iter() {
                            if wp == ep
                                || wp == &can_ep
                                || (wp.file_name().is_some() && wp.file_name() == ep.file_name())
                            {
                                matched.push(wp.clone());
                            }
                        }
                    }
                    if !matched.is_empty() {
                        debug!("Observed watched filesystem event: {:?}", event.kind);
                        let _ = tx.send(matched);
                    }
                }
                Err(err) => {
                    warn!("Filesystem watcher encountered an error: {}", err);
                }
            },
            notify::Config::default(),
        )
        .map_err(|e| TunnelError::Tls(format!("Failed to initialize file watcher: {}", e)))?;

        let mut active_dirs = AHashSet::new();
        for dir in watch_dirs {
            if dir.exists() {
                watcher
                    .watch(&dir, RecursiveMode::NonRecursive)
                    .map_err(|e| {
                        TunnelError::Tls(format!("Failed to watch directory {:?}: {}", dir, e))
                    })?;
                debug!("Watching directory for file changes: {:?}", dir);
                active_dirs.insert(dir);
            }
        }

        let watcher_cancel = cancel.child_token();
        let debounce_interval = self.debounce_interval;
        let groups = Arc::clone(&self.groups);
        let mut task = None;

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

                // Schedule a delayed full refresh right after start() to catch any changes
                // that occurred between initial synchronous read and watcher startup.
                let mut pending_full = has_initial_groups;
                let mut dirty_paths: AHashSet<PathBuf> = AHashSet::new();
                if has_initial_groups {
                    debounce_sleep.set(|| {
                        tokio::time::sleep_until(tokio::time::Instant::now() + debounce_interval)
                    });
                }

                while poll_fn(|cx| {
                    loop {
                        if cancelled.as_mut().poll(cx).is_ready() {
                            debug!("FileWatcher task received cancellation; exiting");
                            return Poll::Ready(false);
                        }
                        if rx_open {
                            match rx.poll_recv(cx) {
                                Poll::Ready(Some(paths)) => {
                                    dirty_paths.extend(paths);
                                    let new_deadline =
                                        tokio::time::Instant::now() + debounce_interval;
                                    debounce_sleep
                                        .set(|| tokio::time::sleep_until(new_deadline));
                                    debug!(
                                        "File change event received; debounce timer reset to {:?}",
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
                    let is_full = std::mem::take(&mut pending_full);
                    let dirty = std::mem::take(&mut dirty_paths);
                    Self::dispatch_reload(&groups, is_full, &dirty);
                }
            }));
        }

        *runtime_guard = Some(FileWatcherRuntime {
            watcher,
            watched_paths: watched_set,
            watched_dirs: active_dirs,
            cancel: watcher_cancel,
            task,
        });
        Ok(())
    }

    fn dispatch_reload(
        groups: &Mutex<Vec<WatchGroup>>,
        is_full: bool,
        dirty: &AHashSet<PathBuf>,
    ) {
        // Collect deduplicated paths to read without holding the mutex across disk I/O.
        let paths_to_read: AHashSet<PathBuf> = {
            let guard = groups.lock();
            let mut set = AHashSet::new();
            for g in guard.iter() {
                if is_full || g.paths.iter().any(|p| dirty.contains(p)) {
                    for p in &g.paths {
                        set.insert(p.clone());
                    }
                }
            }
            set
        };

        if paths_to_read.is_empty() {
            return;
        }

        info!(
            full_refresh = is_full,
            file_count = paths_to_read.len(),
            "Debounce window elapsed; reading updated files"
        );

        let mut file_cache: AHashMap<PathBuf, Result<Vec<u8>, String>> =
            AHashMap::with_capacity(paths_to_read.len());
        for p in paths_to_read {
            let res = std::fs::read(&p).map_err(|e| e.to_string());
            file_cache.insert(p, res);
        }

        let mut guard = groups.lock();
        guard.retain_mut(|g| {
            if !is_full && !g.paths.iter().any(|p| dirty.contains(p)) {
                return true;
            }
            let mut group_bytes = Vec::with_capacity(g.paths.len());
            for p in &g.paths {
                match file_cache.get(p) {
                    Some(Ok(bytes)) => group_bytes.push(bytes.clone()),
                    Some(Err(err)) => {
                        warn!("Failed to read watched file {:?}: {}; skipping reload", p, err);
                        return true;
                    }
                    None => return true,
                }
            }
            (g.on_bytes)(&group_bytes)
        });
    }

    /// Stops the watcher and awaits its background debounce task.
    pub async fn shutdown(&self) {
        let rt = self.runtime.lock().take();
        if let Some(mut rt) = rt {
            rt.cancel.cancel();
            if let Some(task) = rt.task.take() {
                let _ = task.await;
            }
        }
    }
}

impl Drop for FileWatcher {
    fn drop(&mut self) {
        if let Some(rt) = self.runtime.get_mut() {
            rt.cancel.cancel();
        }
    }
}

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

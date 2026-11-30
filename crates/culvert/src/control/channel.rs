// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! Decoupled signaling channel actor and handles for reverse tunnel control.
//! All comments and docstrings must be in English.

use ahash::AHashSet;
use compact_str::CompactString;
use futures_util::{SinkExt, StreamExt};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

pub use crate::control::router::SignalingRouter;

use crate::common::CancelFutureExt;
use crate::consts::{
    DEFAULT_DEDUPLICATION_WINDOW_CAPACITY, DEFAULT_HEARTBEAT_INTERVAL, DEFAULT_IDLE_TIMEOUT,
    ReverseTiming,
};
use crate::control::stream::{ControlMessage, FramedControlStream};
use crate::core::error::TunnelError;

/// Configuration parameters for a signaling session.
#[derive(Debug, Clone, Copy)]
pub struct SignalingConfig {
    pub heartbeat_interval: Duration,
    pub idle_timeout: Duration,
}

impl Default for SignalingConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
        }
    }
}

const GATE_PENDING: u8 = 0;
const GATE_CANCELLED: u8 = 1;
const GATE_COMMITTED: u8 = 2;

/// Atomic two-phase wire-commit gate synchronizing caller cancellation with
/// irrevocable frame serialization (`start_send`) inside `SignalingChannel`.
///
/// Exactly one side can win the initial `PENDING` -> `CANCELLED | COMMITTED` transition:
/// - If caller cancels first (`try_cancel() == true`), zero bytes are written to the wire.
/// - If `SignalingChannel` commits first (`try_commit() == true`), caller cancellation sees
///   `try_cancel() == false` and retains pending session state until fulfillment or timeout.
pub struct SendCommitGate {
    state: AtomicU8,
}

impl Default for SendCommitGate {
    fn default() -> Self {
        Self::new()
    }
}

impl SendCommitGate {
    /// Creates a gate in the `Pending` state.
    pub fn new() -> Self {
        Self {
            state: AtomicU8::new(GATE_PENDING),
        }
    }

    /// Attempts to cancel before wire commit. Returns `true` if cancelled before `start_send`,
    /// or `false` if the frame was already committed to the wire.
    pub fn try_cancel(&self) -> bool {
        match self.state.compare_exchange(
            GATE_PENDING,
            GATE_CANCELLED,
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            Ok(_) => true,
            Err(cur) => cur == GATE_CANCELLED,
        }
    }

    /// Returns `true` if caller already cancelled this send prior to commit.
    pub fn is_cancelled(&self) -> bool {
        self.state.load(Ordering::SeqCst) == GATE_CANCELLED
    }

    /// Attempts to claim wire commit inside `SignalingChannel` right before `start_send`.
    /// Returns `false` only if already cancelled; succeeds for both `PENDING` -> `COMMITTED`
    /// and subsequent failover retries of an already-committed request.
    pub(crate) fn try_commit(&self) -> bool {
        match self.state.compare_exchange(
            GATE_PENDING,
            GATE_COMMITTED,
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            Ok(_) => true,
            Err(cur) => cur == GATE_COMMITTED,
        }
    }
}

struct OutboundCommand {
    msg: ControlMessage,
    tx: oneshot::Sender<Result<(), TunnelError>>,
    timeout: Duration,
    cancel: CancellationToken,
    gate: Arc<SendCommitGate>,
}

/// Cloned handle used by business logic to transmit control commands asynchronously.
#[derive(Clone)]
pub struct SignalingHandle {
    cmd_tx: mpsc::Sender<OutboundCommand>,
    default_frame_timeout: Duration,
}

impl SignalingHandle {
    /// Returns `true` when the backing signaling actor has exited.
    pub fn is_closed(&self) -> bool {
        self.cmd_tx.is_closed()
    }

    pub(super) async fn closed(&self) {
        self.cmd_tx.closed().await;
    }

    /// Transmits a control message using the session's derived frame timeout.
    pub async fn send(&self, msg: ControlMessage) -> Result<(), TunnelError> {
        self.send_timeout(msg, self.default_frame_timeout).await
    }

    /// Transmits a control message with an explicit bounded timeout.
    pub async fn send_timeout(
        &self,
        msg: ControlMessage,
        send_timeout: Duration,
    ) -> Result<(), TunnelError> {
        self.send_cancellable(
            msg,
            Some(send_timeout),
            CancellationToken::new(),
            Arc::new(SendCommitGate::new()),
        )
        .await
    }

    pub(super) async fn send_cancellable(
        &self,
        msg: ControlMessage,
        send_timeout: Option<Duration>,
        cancel: CancellationToken,
        gate: Arc<SendCommitGate>,
    ) -> Result<(), TunnelError> {
        if cancel.is_cancelled() || gate.is_cancelled() {
            return Err(TunnelError::Shutdown);
        }
        let (tx, rx) = oneshot::channel();
        let cmd = OutboundCommand {
            msg,
            tx,
            timeout: send_timeout.unwrap_or(self.default_frame_timeout),
            cancel: cancel.clone(),
            gate,
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(TunnelError::Shutdown),
            send_res = self.cmd_tx.send(cmd) => {
                send_res.map_err(|_| TunnelError::ControlProtocol("Signaling channel closed".into()))?;
            }
        }

        rx.await
            .map_err(|_| TunnelError::ControlProtocol("Signaling response dropped".into()))?
    }
}

/// Bounded sliding-window deduplication filter ensuring idempotent command execution across dual channels.
#[derive(Debug, Clone)]
pub struct CommandDeduplicator {
    seen: AHashSet<CompactString>,
    queue: VecDeque<CompactString>,
    capacity: usize,
}

impl CommandDeduplicator {
    /// Creates a deduplicator with the specified capacity limit.
    pub fn new(capacity: usize) -> Self {
        Self {
            seen: AHashSet::with_capacity(capacity),
            queue: VecDeque::with_capacity(capacity),
            capacity: capacity.max(1),
        }
    }

    /// Checks if an identifier has been processed. Returns `true` if new (unique), or `false` if duplicate.
    pub fn check_and_record(&mut self, id: &str) -> bool {
        if self.seen.contains(id) {
            return false;
        }
        if self.queue.len() >= self.capacity
            && let Some(oldest) = self.queue.pop_front()
        {
            self.seen.remove(&oldest);
        }
        let compact = CompactString::from(id);
        self.seen.insert(compact.clone());
        self.queue.push_back(compact);
        true
    }

    /// Clears the history buffer.
    pub fn clear(&mut self) {
        self.seen.clear();
        self.queue.clear();
    }

    /// Number of tracked IDs currently in the sliding window.
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// Whether the sliding window is empty.
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}

impl Default for CommandDeduplicator {
    fn default() -> Self {
        Self::new(DEFAULT_DEDUPLICATION_WINDOW_CAPACITY)
    }
}

/// Clonable sink used to attach additional physical channels to an existing `SignalingReceiver`.
#[derive(Clone)]
pub struct SignalingSink {
    tx: mpsc::Sender<Result<ControlMessage, TunnelError>>,
    active_actors: Arc<AtomicUsize>,
    actor_exit_notify: Arc<Notify>,
}

/// Receiver yielding incoming application-level control messages with automatic deduplication.
pub struct SignalingReceiver {
    rx: mpsc::Receiver<Result<ControlMessage, TunnelError>>,
    event_tx: mpsc::Sender<Result<ControlMessage, TunnelError>>,
    active_actors: Arc<AtomicUsize>,
    actor_exit_notify: Arc<Notify>,
    dedup: CommandDeduplicator,
}

impl SignalingReceiver {
    /// Creates an event sink to attach additional physical channels into this receiver.
    ///
    /// Keeping `event_tx` owned by `SignalingReceiver` allows new promoted or reattached
    /// signaling actors to attach even across temporary gaps where zero actors are active.
    pub fn event_sink(&self) -> Option<SignalingSink> {
        Some(SignalingSink {
            tx: self.event_tx.clone(),
            active_actors: Arc::clone(&self.active_actors),
            actor_exit_notify: Arc::clone(&self.actor_exit_notify),
        })
    }

    /// Sets the deduplication history window capacity.
    pub fn with_dedup_capacity(mut self, capacity: usize) -> Self {
        self.dedup = CommandDeduplicator::new(capacity);
        self
    }

    async fn recv_raw(&mut self) -> Option<Result<ControlMessage, TunnelError>> {
        loop {
            if let Ok(res) = self.rx.try_recv() {
                return Some(res);
            }

            if self.active_actors.load(Ordering::SeqCst) == 0 {
                return None;
            }

            // Pin and enable the waiter BEFORE checking `active_actors` so the last actor's
            // `fetch_sub(1)` + `notify_waiters()` can never slip into the pre-poll window.
            let mut notified = std::pin::pin!(self.actor_exit_notify.notified());
            notified.as_mut().enable();

            if self.active_actors.load(Ordering::SeqCst) == 0 {
                return self.rx.try_recv().ok();
            }

            if let Some(res) = poll_fn(|cx| {
                if let std::task::Poll::Ready(maybe_res) = self.rx.poll_recv(cx) {
                    return std::task::Poll::Ready(Some(maybe_res));
                }
                if std::future::Future::poll(notified.as_mut(), cx).is_ready() {
                    return std::task::Poll::Ready(None);
                }
                std::task::Poll::Pending
            })
            .await
            {
                return res;
            }
        }
    }

    /// Awaits the next application-level control message, automatically discarding duplicate commands.
    ///
    /// Heartbeat frames (`Ping` and `Pong`) are answered and accounted for
    /// automatically by the signaling actor and are never delivered here.
    pub async fn recv(&mut self) -> Option<Result<ControlMessage, TunnelError>> {
        loop {
            let res = self.recv_raw().await?;
            match res {
                Ok(ControlMessage::NewConnection { ref session_id, .. }) => {
                    if !self.dedup.check_and_record(session_id) {
                        debug!(session = %session_id, "Filtered duplicate NewConnection across channels");
                        continue;
                    }
                    return Some(res);
                }
                other => return Some(other),
            }
        }
    }

    /// Yields raw incoming events without applying deduplication filtering.
    pub async fn recv_unfiltered(&mut self) -> Option<Result<ControlMessage, TunnelError>> {
        self.recv_raw().await
    }

    /// Convenience helper yielding `Ok(Some(msg))`, `Ok(None)` on EOF/clean close, or `Err(e)`.
    pub async fn recv_msg(&mut self) -> Result<Option<ControlMessage>, TunnelError> {
        match self.recv().await {
            Some(Ok(msg)) => Ok(Some(msg)),
            Some(Err(e)) => Err(e),
            None => Ok(None),
        }
    }
}

/// Spawns an autonomous signaling actor managing transport framing, keepalive, and timeouts.
pub struct SignalingChannel;

impl SignalingChannel {
    /// Spawns the signaling actor over `stream` and returns its command handle and event receiver.
    pub fn spawn<S>(
        stream: S,
        config: SignalingConfig,
        cancel_token: CancellationToken,
    ) -> (SignalingHandle, SignalingReceiver)
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        Self::spawn_framed(FramedControlStream::new(stream), config, cancel_token)
    }

    /// Spawns the signaling actor over an already-framed control stream.
    pub fn spawn_framed<S>(
        ctrl_stream: FramedControlStream<S>,
        config: SignalingConfig,
        cancel_token: CancellationToken,
    ) -> (SignalingHandle, SignalingReceiver)
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let (event_tx, event_rx) = mpsc::channel::<Result<ControlMessage, TunnelError>>(32);
        let active_actors = Arc::new(AtomicUsize::new(0));
        let actor_exit_notify = Arc::new(Notify::new());
        let sink = SignalingSink {
            tx: event_tx.clone(),
            active_actors: Arc::clone(&active_actors),
            actor_exit_notify: Arc::clone(&actor_exit_notify),
        };
        let handle = Self::spawn_framed_with_event_sink(ctrl_stream, config, sink, cancel_token);
        let receiver = SignalingReceiver {
            rx: event_rx,
            event_tx,
            active_actors,
            actor_exit_notify,
            dedup: CommandDeduplicator::default(),
        };
        (handle, receiver)
    }

    /// Spawns a signaling actor attached to an existing shared event sink.
    pub fn spawn_with_event_sink<S>(
        stream: S,
        config: SignalingConfig,
        event_sink: SignalingSink,
        cancel_token: CancellationToken,
    ) -> SignalingHandle
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        Self::spawn_framed_with_event_sink(
            FramedControlStream::new(stream),
            config,
            event_sink,
            cancel_token,
        )
    }

    /// Spawns a signaling actor from an already-framed control stream attached to an existing event sink.
    pub fn spawn_framed_with_event_sink<S>(
        ctrl_stream: FramedControlStream<S>,
        config: SignalingConfig,
        event_sink: SignalingSink,
        cancel_token: CancellationToken,
    ) -> SignalingHandle
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        event_sink.active_actors.fetch_add(1, Ordering::SeqCst);

        let frame_timeout = ReverseTiming::frame_timeout(config.idle_timeout);
        let (cmd_tx, cmd_rx) = mpsc::channel::<OutboundCommand>(32);

        let handle = SignalingHandle {
            cmd_tx,
            default_frame_timeout: frame_timeout,
        };

        tokio::spawn(Self::run_actor(
            ctrl_stream,
            config,
            frame_timeout,
            cmd_rx,
            event_sink,
            cancel_token,
        ));

        handle
    }

    async fn run_actor<S>(
        mut ctrl_stream: FramedControlStream<S>,
        config: SignalingConfig,
        frame_timeout: Duration,
        mut cmd_rx: mpsc::Receiver<OutboundCommand>,
        sink: SignalingSink,
        cancel_token: CancellationToken,
    ) where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let _exit_guard = std::mem::DropGuard::new(sink.clone(), |sink| {
            sink.active_actors.fetch_sub(1, Ordering::SeqCst);
            sink.actor_exit_notify.notify_waiters();
        });
        let probe_deadline = sleep(config.heartbeat_interval);
        let idle_deadline = sleep(config.idle_timeout);
        tokio::pin!(probe_deadline);
        tokio::pin!(idle_deadline);

        loop {
            tokio::select! {
                biased;
                _ = cancel_token.cancelled() => {
                    debug!("Signaling actor stopping on cancellation signal");
                    break;
                }
                _ = &mut idle_deadline => {
                    warn!(
                        idle_timeout = ?config.idle_timeout,
                        "Signaling channel idle timeout: no activity. Closing channel."
                    );
                    break;
                }
                cmd_opt = cmd_rx.recv() => {
                    match cmd_opt {
                        Some(cmd) => {
                            if cmd.cancel.is_cancelled()
                                || cmd.gate.is_cancelled()
                                || cmd.tx.is_closed()
                            {
                                let _ = cmd.tx.send(Err(TunnelError::Shutdown));
                                continue;
                            }

                            // Allow caller cancellation cleanly while waiting for sink readiness
                            // (before atomic wire commit and `start_send`).
                            let ready_res = tokio::select! {
                                biased;
                                _ = cancel_token.cancelled() => {
                                    debug!("Signaling actor stopping on cancellation signal");
                                    break;
                                }
                                _ = cmd.cancel.cancelled() => {
                                    let _ = cmd.tx.send(Err(TunnelError::Shutdown));
                                    continue;
                                }
                                res = timeout(
                                    cmd.timeout,
                                    poll_fn(|cx| ctrl_stream.poll_ready_unpin(cx)),
                                ) => res,
                            };
                            match ready_res {
                                Ok(Ok(())) => {
                                    // Atomic wire-commit boundary: if caller cancelled prior to this
                                    // CAS, skip `start_send`; if we win, `PendingSessionGuard` will
                                    // preserve the pending session across flush/pairing.
                                    if !cmd.gate.try_commit() {
                                        let _ = cmd.tx.send(Err(TunnelError::Shutdown));
                                        continue;
                                    }
                                }
                                Ok(Err(e)) => {
                                    let _ = cmd.tx.send(Err(e));
                                    break;
                                }
                                Err(_) => {
                                    let err_msg = format!("Send timed out after {:?}", cmd.timeout);
                                    let _ = cmd.tx.send(Err(TunnelError::ControlProtocol(err_msg)));
                                    break;
                                }
                            }

                            if let Err(e) = ctrl_stream.start_send_unpin(cmd.msg) {
                                let _ = cmd.tx.send(Err(e));
                                break;
                            }

                            let flush_res = timeout(
                                cmd.timeout,
                                poll_fn(|cx| ctrl_stream.poll_flush_unpin(cx)),
                            )
                            .cancel_with(&cancel_token)
                            .await;
                            match flush_res {
                                Some(Ok(Ok(()))) => {
                                    let now = Instant::now();
                                    probe_deadline.as_mut().reset(now + config.heartbeat_interval);
                                    idle_deadline.as_mut().reset(now + config.idle_timeout);
                                    let _ = cmd.tx.send(Ok(()));
                                }
                                Some(Ok(Err(e))) => {
                                    let _ = cmd.tx.send(Err(e));
                                    break;
                                }
                                Some(Err(_)) => {
                                    let err_msg = format!("Send timed out after {:?}", cmd.timeout);
                                    let _ = cmd.tx.send(Err(TunnelError::ControlProtocol(err_msg)));
                                    break;
                                }
                                None => break,
                            }
                        }
                        None => {
                            debug!("Signaling handle dropped; closing signaling actor");
                            break;
                        }
                    }
                }
                _ = &mut probe_deadline => {
                    let ping = timeout(frame_timeout, ctrl_stream.send(ControlMessage::Ping))
                        .cancel_with(&cancel_token)
                        .await;
                    match ping {
                        Some(Ok(Ok(()))) => {
                            probe_deadline
                                .as_mut()
                                .reset(Instant::now() + config.heartbeat_interval);
                        }
                        Some(Ok(Err(e))) => {
                            debug!("Signaling actor failed to send heartbeat ping: {}", e);
                            break;
                        }
                        Some(Err(_)) => {
                            warn!("Signaling actor heartbeat ping stalled; closing channel");
                            break;
                        }
                        None => break,
                    }
                }
                msg_opt = ctrl_stream.next() => {
                    match msg_opt {
                        Some(Ok(msg)) => {
                            let now = Instant::now();
                            probe_deadline.as_mut().reset(now + config.heartbeat_interval);
                            idle_deadline.as_mut().reset(now + config.idle_timeout);
                            match msg {
                                ControlMessage::Ping => {
                                    let pong = timeout(frame_timeout, ctrl_stream.send(ControlMessage::Pong))
                                        .cancel_with(&cancel_token)
                                        .await;
                                    if !matches!(pong, Some(Ok(Ok(())))) {
                                        debug!("Signaling actor Pong stalled; closing channel");
                                        break;
                                    }
                                }
                                ControlMessage::Pong => {
                                    // Activity clock already refreshed above
                                }
                                app_msg => {
                                    match sink.tx.send(Ok(app_msg)).cancel_with(&cancel_token).await {
                                        Some(Ok(())) => {}
                                        Some(Err(_)) => {
                                            debug!("Signaling event receiver dropped; closing actor");
                                            break;
                                        }
                                        None => {
                                            debug!("Signaling actor stopping on cancellation signal");
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        Some(Err(e)) => {
                            let is_last_actor = sink.active_actors.load(Ordering::SeqCst) <= 1;
                            if is_last_actor {
                                let _ = sink.tx.send(Err(e)).cancel_with(&cancel_token).await;
                            } else {
                                warn!(error = %e, "Signaling transport failed while sibling channel remains active");
                            }
                            break;
                        }
                        None => {
                            debug!("Signaling transport disconnected by peer");
                            break;
                        }
                    }
                }
            }
        }

        // Send a clean transport-level FIN/Close frame so the peer observes EOF promptly
        // without waiting for an idle/keepalive timeout.
        let _ = timeout(Duration::from_millis(200), ctrl_stream.close()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    #[tokio::test]
    async fn test_signaling_channel_autonomous_ping_pong() {
        let (client_raw, server_raw) = duplex(4096);
        let cancel = CancellationToken::new();

        let cfg = SignalingConfig {
            heartbeat_interval: Duration::from_millis(50),
            idle_timeout: Duration::from_millis(500),
        };

        // Spawn server as autonomous signaling channel
        let (_srv_handle, mut srv_rx) =
            SignalingChannel::spawn(server_raw, cfg, cancel.child_token());

        // Client sends Ping manually
        let mut client_framed = FramedControlStream::new(client_raw);
        client_framed.send(ControlMessage::Ping).await.unwrap();

        // Client should receive automatic Pong from server actor without server rx waking up
        let reply = client_framed.next().await.unwrap().unwrap();
        assert_eq!(reply, ControlMessage::Pong);

        // Application message should pass through to srv_rx
        client_framed
            .send(ControlMessage::NewConnection {
                session_id: "test_sess".into(),
                client_addr: "1.2.3.4:5678".into(),
            })
            .await
            .unwrap();

        let event = srv_rx.recv_msg().await.unwrap().unwrap();
        assert!(matches!(event, ControlMessage::NewConnection { .. }));

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_signaling_channel_idle_timeout() {
        let (_client_raw, server_raw) = duplex(4096);
        let cancel = CancellationToken::new();

        let cfg = SignalingConfig {
            heartbeat_interval: Duration::from_millis(100),
            idle_timeout: Duration::from_millis(100),
        };

        let (_srv_handle, mut srv_rx) =
            SignalingChannel::spawn(server_raw, cfg, cancel.child_token());

        // No activity for 100ms should trigger idle timeout and close receiver
        let res = timeout(Duration::from_millis(500), srv_rx.recv_msg()).await;
        assert!(res.is_ok());
        assert_eq!(res.unwrap().unwrap(), None);
    }

    #[test]
    fn test_command_deduplicator_sliding_window_and_eviction() {
        let mut dedup = CommandDeduplicator::new(3);
        assert_eq!(dedup.len(), 0);

        // Unique entries return true
        assert!(dedup.check_and_record("cmd_1"));
        assert!(dedup.check_and_record("cmd_2"));
        assert!(dedup.check_and_record("cmd_3"));
        assert_eq!(dedup.len(), 3);

        // Duplicate entries within window return false
        assert!(!dedup.check_and_record("cmd_1"));
        assert!(!dedup.check_and_record("cmd_2"));
        assert!(!dedup.check_and_record("cmd_3"));
        assert_eq!(dedup.len(), 3);

        // Fourth entry pushes out cmd_1
        assert!(dedup.check_and_record("cmd_4"));
        assert_eq!(dedup.len(), 3);

        // cmd_1 is now evicted and can be accepted again
        assert!(dedup.check_and_record("cmd_1"));
        // But cmd_4 and cmd_1 are present, cmd_2 was evicted
        assert!(!dedup.check_and_record("cmd_4"));
        assert!(!dedup.check_and_record("cmd_1"));
    }

    #[tokio::test]
    async fn test_dual_channel_router_single_flight_no_duplicate_dispatch() {
        let (ch1_tx, ch1_rx) = duplex(4096);
        let (ch2_tx, ch2_rx) = duplex(4096);
        let cancel = CancellationToken::new();

        let cfg = SignalingConfig {
            heartbeat_interval: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(30),
        };

        let (h1, _rx1) = SignalingChannel::spawn(ch1_tx, cfg, cancel.child_token());
        let (h2, _rx2) = SignalingChannel::spawn(ch2_tx, cfg, cancel.child_token());

        let router = SignalingRouter::new(h1);
        router.attach(h2);
        assert_eq!(router.epoch(), 1);

        let mut peer1 = FramedControlStream::new(ch1_rx);
        let mut peer2 = FramedControlStream::new(ch2_rx);

        // Send NewConnection via router
        let msg = ControlMessage::NewConnection {
            session_id: "uniq_1".into(),
            client_addr: "10.0.0.1:1234".into(),
        };
        router.send(msg.clone()).await.unwrap();

        // Primary (ch1) receives the message
        let r1 = timeout(Duration::from_millis(500), peer1.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(r1, msg);

        // Standby (ch2) MUST NOT receive any message (strictly single-flight dispatch, no duplicates)
        let r2 = timeout(Duration::from_millis(100), peer2.next()).await;
        assert!(
            r2.is_err(),
            "Standby channel must not receive duplicate command dispatch"
        );

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_dual_channel_router_automatic_failover() {
        let (ch1_tx, ch1_rx) = duplex(4096);
        let (ch2_tx, ch2_rx) = duplex(4096);
        let cancel = CancellationToken::new();

        let cfg = SignalingConfig {
            heartbeat_interval: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(30),
        };

        let (h1, _rx1) = SignalingChannel::spawn(ch1_tx, cfg, cancel.child_token());
        let (h2, _rx2) = SignalingChannel::spawn(ch2_tx, cfg, cancel.child_token());

        let router = SignalingRouter::new(h1);
        router.attach(h2);

        let peer1 = FramedControlStream::new(ch1_rx);
        let mut peer2 = FramedControlStream::new(ch2_rx);

        // Drop peer1 raw stream to cause primary channel send failure
        drop(peer1);

        // Send via router - should detect primary failure, failover to standby, and succeed
        let msg = ControlMessage::NewConnection {
            session_id: "failover_1".into(),
            client_addr: "10.0.0.2:2345".into(),
        };
        router.send(msg.clone()).await.unwrap();
        assert_eq!(router.epoch(), 2);

        // Standby (ch2) receives the command
        let r2 = timeout(Duration::from_millis(500), peer2.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(r2, msg);

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_dual_channel_receiver_deduplication_filters_identical_commands() {
        let (ch1_tx, ch1_rx) = duplex(4096);
        let (ch2_tx, ch2_rx) = duplex(4096);
        let cancel = CancellationToken::new();

        let cfg = SignalingConfig {
            heartbeat_interval: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(30),
        };

        // Create receiver on Channel 1
        let (_h1, mut unified_rx) = SignalingChannel::spawn(ch1_rx, cfg, cancel.child_token());

        // Attach Channel 2 to the same unified receiver event sink
        let _h2 = SignalingChannel::spawn_with_event_sink(
            ch2_rx,
            cfg,
            unified_rx.event_sink().expect("event sink should be open"),
            cancel.child_token(),
        );

        let mut client1 = FramedControlStream::new(ch1_tx);
        let mut client2 = FramedControlStream::new(ch2_tx);

        // Send duplicate NewConnection frames across Channel 1 and Channel 2
        let dup_msg = ControlMessage::NewConnection {
            session_id: "dup_sess_999".into(),
            client_addr: "192.168.1.1:1111".into(),
        };
        let distinct_msg = ControlMessage::NewConnection {
            session_id: "uniq_sess_1000".into(),
            client_addr: "192.168.1.2:2222".into(),
        };

        // Channel 1 transmits dup_msg
        client1.send(dup_msg.clone()).await.unwrap();
        // Channel 2 ALSO transmits the exact same dup_msg (simulating retransmission / multi-channel race)
        client2.send(dup_msg.clone()).await.unwrap();
        // Channel 2 transmits distinct_msg
        client2.send(distinct_msg.clone()).await.unwrap();

        // 1st recv MUST be dup_msg
        let first = timeout(Duration::from_millis(500), unified_rx.recv_msg())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(first, dup_msg);

        // 2nd recv MUST be distinct_msg (the duplicate dup_msg was completely filtered out!)
        let second = timeout(Duration::from_millis(500), unified_rx.recv_msg())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(second, distinct_msg);

        // No more messages in queue
        let third = timeout(Duration::from_millis(100), unified_rx.recv_msg()).await;
        assert!(third.is_err(), "Duplicate command must have been discarded");

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_signaling_receiver_survives_zero_actor_gap_and_primary_error() {
        let cancel = CancellationToken::new();
        let (ch1_tx, ch1_rx) = duplex(4096);
        let (ch2_tx, ch2_rx) = duplex(4096);

        let cfg = SignalingConfig {
            heartbeat_interval: Duration::from_secs(15),
            idle_timeout: Duration::from_secs(30),
        };

        let (h1, mut unified_rx) = SignalingChannel::spawn(ch1_rx, cfg, cancel.child_token());
        let router = SignalingRouter::new(h1);
        assert!(router.has_active_channel().await);

        // Drop ch1_tx so primary exits with clean EOF -> zero active actors
        drop(ch1_tx);
        assert_eq!(
            timeout(Duration::from_millis(500), unified_rx.recv_msg())
                .await
                .unwrap()
                .unwrap(),
            None
        );

        // Even after dropping to zero actors, event_sink remains usable for recovery
        let sink = unified_rx
            .event_sink()
            .expect("event sink must remain valid across zero-actor gap");
        let h2 = SignalingChannel::spawn_with_event_sink(ch2_rx, cfg, sink, cancel.child_token());
        router.attach(h2);
        assert!(router.has_active_channel().await);

        // Attach a third channel carrying corrupted bytes; its decode error must not poison h2
        let (mut bad_tx, bad_rx) = duplex(4096);
        let bad_sink = unified_rx.event_sink().expect("sink");
        let _h3 =
            SignalingChannel::spawn_with_event_sink(bad_rx, cfg, bad_sink, cancel.child_token());

        tokio::io::AsyncWriteExt::write_all(&mut bad_tx, &[0, 0, 0, 2, 0xFF, 0xFF])
            .await
            .unwrap();
        tokio::io::AsyncWriteExt::flush(&mut bad_tx).await.unwrap();

        let mut peer2 = FramedControlStream::new(ch2_tx);
        let ok_msg = ControlMessage::NewConnection {
            session_id: "post_recovery_1".into(),
            client_addr: "127.0.0.1:4444".into(),
        };
        peer2.send(ok_msg.clone()).await.unwrap();

        let delivered = timeout(Duration::from_millis(500), unified_rx.recv_msg())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(delivered, ok_msg);

        cancel.cancel();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn signaling_receiver_does_not_lose_last_actor_exit() {
        let cfg = SignalingConfig {
            heartbeat_interval: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(60),
        };

        for _ in 0..50 {
            let cancel = CancellationToken::new();
            let (ch_peer, ch_actor) = duplex(1024);
            let (_handle, mut rx) = SignalingChannel::spawn(ch_actor, cfg, cancel.child_token());
            // Keep an active event sink alive just as ReverseSessionHub / SignalingAttachment does.
            let _kept_sink = rx.event_sink();

            let barrier = Arc::new(tokio::sync::Barrier::new(2));
            let b_exit = Arc::clone(&barrier);
            let b_recv = Arc::clone(&barrier);

            let exit_task = tokio::spawn(async move {
                b_exit.wait().await;
                drop(ch_peer);
            });
            let recv_task = tokio::spawn(async move {
                b_recv.wait().await;
                rx.recv_msg().await
            });

            exit_task.await.unwrap();
            let got = timeout(Duration::from_millis(500), recv_task)
                .await
                .expect("SignalingReceiver::recv_msg must not lose last actor exit wakeup")
                .unwrap()
                .unwrap();
            assert_eq!(got, None);
            cancel.cancel();
        }
    }

    #[tokio::test]
    async fn test_signaling_channel_survives_2x_idle_ratio_with_rtt_phase_offset() {
        let (client_raw, server_raw) = duplex(4096);
        let cancel = CancellationToken::new();

        // Exact 2:1 ratio matching production defaults (15s heartbeat / 30s idle_timeout).
        let cfg = SignalingConfig {
            heartbeat_interval: Duration::from_millis(80),
            idle_timeout: Duration::from_millis(160),
        };

        let (_handle, mut client_rx) =
            SignalingChannel::spawn(client_raw, cfg, cancel.child_token());
        let mut peer = FramedControlStream::new(server_raw);

        // Simulate initial RegisterAck arriving after 25ms, shifting idle_deadline phase.
        tokio::time::sleep(Duration::from_millis(25)).await;
        peer.send(ControlMessage::RegisterAck {
            listen_addr: "127.0.0.1:0".into(),
            success: true,
            error_msg: None,
        })
        .await
        .unwrap();
        let ack = timeout(Duration::from_millis(200), client_rx.recv_msg())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(ack, ControlMessage::RegisterAck { .. }));

        // Answer Pings with varying RTTs (including RTT > initial 25ms offset) across >3 idle windows.
        let rtts = [
            Duration::from_millis(15),
            Duration::from_millis(35),
            Duration::from_millis(20),
            Duration::from_millis(40),
        ];
        let mut pings_seen = 0usize;
        let test_end = Instant::now() + Duration::from_millis(450);

        while Instant::now() < test_end {
            let remaining = test_end.saturating_duration_since(Instant::now());
            tokio::select! {
                biased;
                ev = client_rx.recv_msg() => {
                    panic!("signaling channel closed unexpectedly under healthy ping/pong: {ev:?}");
                }
                msg = timeout(remaining, peer.next()) => {
                    match msg {
                        Ok(Some(Ok(ControlMessage::Ping))) => {
                            let rtt = rtts[pings_seen % rtts.len()];
                            pings_seen += 1;
                            tokio::time::sleep(rtt).await;
                            peer.send(ControlMessage::Pong).await.unwrap();
                        }
                        Ok(other) => panic!("unexpected peer frame: {other:?}"),
                        Err(_) => break,
                    }
                }
            }
        }

        assert!(
            pings_seen >= 3,
            "expected at least 3 heartbeat pings across 450ms, got {pings_seen}"
        );
        cancel.cancel();
    }
}

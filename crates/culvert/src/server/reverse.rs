// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! Server-side Reverse session registry, real `RouterReverseSignaler`, and
//! supervised `ReverseControlSession` managing registration, 0-RTT `Idle`-task
//! coordination, `0xA6` emergency promotion, and bounded grace-period reattachment.
//! All comments and docstrings must be in English.

use crate::common::CancelFutureExt;
use crate::consts::{
    ACTIVATE_STREAM_PROMOTE, DEFAULT_RELAY_DRAIN_TIMEOUT, DEFAULT_SESSION_PAIR_TIMEOUT,
    ReverseTiming,
};
use crate::control::{
    ControlMessage, FramedControlStream, SendCommitGate, SignalingChannel, SignalingConfig,
    SignalingReceiver, SignalingRouter,
};
use crate::core::coordinator::{Coordinator, CoordinatorHandle, CoordinatorSummary};
use crate::core::error::TaskError;
use crate::core::error::TunnelError;
use crate::core::state::CoordinatorConfig;
use crate::core::stream::{BoxFuture, TunnelStream};
use crate::frontend;
use crate::io::addr::{L4Protocol, MappingSpec, PeerAddr, TargetAddr};
use crate::tunnel::reverse::{ReverseServerRunner, ReverseSignaler, ReverseVisitorWorkflow};
use compact_str::{CompactString, format_compact};
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

static NEXT_SESSION_SEQ: AtomicU64 = AtomicU64::new(1);

/// Reconnected control stream handed over to a grace-period listener.
#[doc(hidden)]
pub struct ReattachPayload {
    pub ctrl_stream: Box<FramedControlStream<Box<dyn TunnelStream>>>,
    pub tunnel_id: Option<String>,
}

struct GraceSlot {
    id: u64,
    tx: mpsc::Sender<ReattachPayload>,
    closed_flag: Arc<AtomicBool>,
    closed_notify: Arc<Notify>,
}

#[doc(hidden)]
pub struct ReverseIdleTarget {
    pub coord: CoordinatorHandle<ReverseVisitorWorkflow>,
    generation: AtomicU64,
    listeners: AtomicUsize,
    join: Mutex<Option<JoinHandle<CoordinatorSummary>>>,
}

impl ReverseIdleTarget {
    fn new(
        coord: CoordinatorHandle<ReverseVisitorWorkflow>,
        join: JoinHandle<CoordinatorSummary>,
    ) -> Self {
        Self {
            coord,
            generation: AtomicU64::new(1),
            listeners: AtomicUsize::new(0),
            join: Mutex::new(Some(join)),
        }
    }

    fn current_generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn bump_generation(&self) -> u64 {
        self.generation.fetch_add(1, Ordering::AcqRel) + 1
    }

    fn take_join(&self) -> Option<JoinHandle<CoordinatorSummary>> {
        self.join.lock().take()
    }
}

struct GraceCleanup {
    key: CompactString,
    slot_id: u64,
    closed_flag: Arc<AtomicBool>,
    closed_notify: Arc<Notify>,
    registry: Arc<DashMap<CompactString, GraceSlot, ahash::RandomState>>,
}

/// Active grace-period registration preserving a bound reverse listener across brief disconnects.
#[doc(hidden)]
pub struct GraceHandle {
    rx: mpsc::Receiver<ReattachPayload>,
    cleanup: Option<GraceCleanup>,
}

impl GraceHandle {
    #[doc(hidden)]
    pub async fn recv(&mut self) -> Option<ReattachPayload> {
        self.rx.recv().await
    }

    #[doc(hidden)]
    pub fn close_rx_only(&mut self) {
        self.rx.close();
    }

    fn close_and_try_recv(&mut self) -> Option<ReattachPayload> {
        self.rx.close();
        self.rx.try_recv().ok()
    }

    #[doc(hidden)]
    pub fn finish(mut self) {
        self.cleanup();
    }

    fn cleanup(&mut self) {
        if let Some(c) = self.cleanup.take() {
            self.rx.close();
            c.registry
                .remove_if(c.key.as_str(), |_, slot| slot.id == c.slot_id);
            c.closed_flag.store(true, Ordering::Release);
            c.closed_notify.notify_waiters();
        }
    }
}

impl Drop for GraceHandle {
    fn drop(&mut self) {
        self.cleanup();
    }
}

struct PendingSessionCleanup {
    hub: Arc<ReverseSessionHub>,
    session_id: CompactString,
    gate: Arc<SendCommitGate>,
    rx: oneshot::Receiver<Box<dyn TunnelStream>>,
    linger_timeout: Duration,
}

struct PendingSessionGuard(Option<PendingSessionCleanup>);

impl PendingSessionGuard {
    fn rx_mut(&mut self) -> Option<&mut oneshot::Receiver<Box<dyn TunnelStream>>> {
        self.0.as_mut().map(|p| &mut p.rx)
    }

    fn defuse(mut self) {
        self.0 = None;
    }
}

impl Drop for PendingSessionGuard {
    fn drop(&mut self) {
        let Some(p) = self.0.take() else {
            return;
        };
        if p.gate.try_cancel() {
            // Cancelled before wire commit: clean up immediately.
            p.hub.remove_session(&p.session_id);
        } else {
            // Already committed on the wire (`start_send`): keep pending session alive
            // until either paired via `fulfill()` or `linger_timeout` expires.
            tokio::spawn(async move {
                let _ = tokio::time::timeout(p.linger_timeout, p.rx).await;
                p.hub.remove_session(&p.session_id);
            });
        }
    }
}

struct CoordinatorRegistration {
    hub: Arc<ReverseSessionHub>,
    protocol: L4Protocol,
    listen_addr: String,
    tunnel_id: Option<String>,
    target: Arc<ReverseIdleTarget>,
}

#[doc(hidden)]
pub struct RegisteredCoordinatorGuard(Option<CoordinatorRegistration>);

impl RegisteredCoordinatorGuard {
    #[doc(hidden)]
    pub async fn shutdown(mut self) {
        let Some(reg) = self.0.take() else {
            return;
        };
        let is_last = reg.hub.unregister_coordinator(
            reg.protocol,
            &reg.listen_addr,
            reg.tunnel_id.as_deref(),
            &reg.target,
        );
        if is_last || reg.tunnel_id.is_none() {
            let _ = reg.target.coord.graceful_stop().await;
            if let Some(join) = reg.target.take_join() {
                let _ = join.await;
            }
        }
    }
}

impl Drop for RegisteredCoordinatorGuard {
    fn drop(&mut self) {
        let Some(reg) = self.0.take() else {
            return;
        };
        let is_last = reg.hub.unregister_coordinator(
            reg.protocol,
            &reg.listen_addr,
            reg.tunnel_id.as_deref(),
            &reg.target,
        );
        if is_last || reg.tunnel_id.is_none() {
            reg.target.coord.force_stop();
        }
    }
}

/// Thread-safe server registry pairing inbound reverse data streams, routing
/// pre-warmed `PoolIdle` streams into unified `Coordinator` `Idle` tasks, and
/// coordinating grace-period control channel reattachment.
#[derive(Default)]
pub struct ReverseSessionHub {
    pending_sessions:
        DashMap<CompactString, oneshot::Sender<Box<dyn TunnelStream>>, ahash::RandomState>,
    reverse_coordinators: DashMap<CompactString, Arc<ReverseIdleTarget>, ahash::RandomState>,
    tunnel_coordinators: DashMap<CompactString, Arc<ReverseIdleTarget>, ahash::RandomState>,
    grace_listeners: Arc<DashMap<CompactString, GraceSlot, ahash::RandomState>>,
    next_grace_id: AtomicU64,
}

impl ReverseSessionHub {
    /// Creates an empty `ReverseSessionHub`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a pending session ID with an atomic commit-guarded cleanup drop handler.
    fn register_guarded(
        self: &Arc<Self>,
        session_id: CompactString,
        gate: Arc<SendCommitGate>,
        linger_timeout: Duration,
    ) -> PendingSessionGuard {
        let (tx, rx) = oneshot::channel();
        self.pending_sessions.insert(session_id.clone(), tx);
        PendingSessionGuard(Some(PendingSessionCleanup {
            hub: Arc::clone(self),
            session_id,
            gate,
            rx,
            linger_timeout,
        }))
    }

    #[doc(hidden)]
    pub fn pending_session_count(&self) -> usize {
        self.pending_sessions.len()
    }

    /// Returns the number of reverse listeners currently held in their reconnection grace period.
    pub fn grace_listener_count(&self) -> usize {
        self.grace_listeners.len()
    }

    fn remove_session(&self, session_id: &str) {
        self.pending_sessions.remove(session_id);
    }

    /// Delivers an inbound `session_id` reverse data stream to its awaiting visitor task.
    pub fn fulfill(
        &self,
        session_id: &str,
        stream: Box<dyn TunnelStream>,
    ) -> Result<(), TunnelError> {
        let Some((_, tx)) = self.pending_sessions.remove(session_id) else {
            return Err(TunnelError::SessionNotFound(session_id.to_string()));
        };
        tx.send(stream).map_err(|_| TunnelError::SessionClosed)
    }

    /// Resolves the destination `CoordinatorHandle` and current generation for an inbound
    /// `pool_idle` reverse stream without holding any map lock across `.await`.
    pub fn lookup_idle_coordinator(
        &self,
        tunnel_id: Option<&str>,
        protocol: L4Protocol,
        target: Option<&TargetAddr>,
    ) -> Option<(CoordinatorHandle<ReverseVisitorWorkflow>, u64)> {
        if let Some(tid) = tunnel_id
            && let Some(slot) = self.tunnel_coordinators.get(tid)
        {
            return Some((slot.coord.clone(), slot.current_generation()));
        }
        let target_addr = target?;
        let key = MappingSpec::canonical_reverse_key(protocol, &target_addr.to_string());
        self.reverse_coordinators
            .get(key.as_str())
            .map(|entry| (entry.coord.clone(), entry.current_generation()))
    }

    /// Registers an exclusive or shared `tunnel_id` `Coordinator` for a bound reverse listener.
    #[allow(clippy::too_many_arguments)]
    #[doc(hidden)]
    pub fn register_or_join_coordinator(
        self: &Arc<Self>,
        protocol: L4Protocol,
        listen_addr: &str,
        tunnel_id: Option<String>,
        fallback_signaler: Arc<dyn ReverseSignaler>,
        heartbeat_interval: Duration,
        idle_timeout: Duration,
        relay_idle_timeout: Duration,
        soft_cap: usize,
    ) -> (Arc<ReverseIdleTarget>, RegisteredCoordinatorGuard) {
        if let Some(ref tid) = tunnel_id {
            // Mutate `listeners` under the DashMap Entry shard write lock so registration can
            // never read an Arc that an interleaving last-unregister is about to remove and stop.
            let slot = match self
                .tunnel_coordinators
                .entry(CompactString::from(tid.as_str()))
            {
                Entry::Occupied(entry) => {
                    let existing = Arc::clone(entry.get());
                    existing.listeners.fetch_add(1, Ordering::AcqRel);
                    existing
                }
                Entry::Vacant(entry) => {
                    let workflow = ReverseVisitorWorkflow::shared(
                        heartbeat_interval,
                        idle_timeout,
                        DEFAULT_RELAY_DRAIN_TIMEOUT,
                    );
                    let cfg = CoordinatorConfig::reverse_inbound(
                        soft_cap,
                        idle_timeout,
                        DEFAULT_RELAY_DRAIN_TIMEOUT,
                    );
                    let (coord, join) =
                        Coordinator::start_with_config(workflow, cfg, CancellationToken::new());
                    let created = Arc::new(ReverseIdleTarget::new(coord, join));
                    created.listeners.store(1, Ordering::Release);
                    entry.insert(Arc::clone(&created));
                    created
                }
            };
            let guard = RegisteredCoordinatorGuard(Some(CoordinatorRegistration {
                hub: Arc::clone(self),
                protocol,
                listen_addr: listen_addr.to_string(),
                tunnel_id: Some(tid.clone()),
                target: Arc::clone(&slot),
            }));
            (slot, guard)
        } else {
            let key =
                CompactString::from(MappingSpec::canonical_reverse_key(protocol, listen_addr));
            let workflow = ReverseVisitorWorkflow::new(
                fallback_signaler,
                heartbeat_interval,
                relay_idle_timeout,
                DEFAULT_RELAY_DRAIN_TIMEOUT,
            );
            let cfg = CoordinatorConfig::reverse_inbound(
                soft_cap,
                idle_timeout,
                DEFAULT_RELAY_DRAIN_TIMEOUT,
            );
            let (coord, join) =
                Coordinator::start_with_config(workflow, cfg, CancellationToken::new());
            let target = Arc::new(ReverseIdleTarget::new(coord, join));
            if let Some(old) = self.reverse_coordinators.insert(key, Arc::clone(&target)) {
                old.coord.force_stop();
            }
            let guard = RegisteredCoordinatorGuard(Some(CoordinatorRegistration {
                hub: Arc::clone(self),
                protocol,
                listen_addr: listen_addr.to_string(),
                tunnel_id: None,
                target: Arc::clone(&target),
            }));
            (target, guard)
        }
    }

    fn unregister_coordinator(
        &self,
        protocol: L4Protocol,
        listen_addr: &str,
        tunnel_id: Option<&str>,
        target: &Arc<ReverseIdleTarget>,
    ) -> bool {
        if let Some(tid) = tunnel_id {
            // Decrement and decide removal atomically inside the DashMap shard write lock.
            self.tunnel_coordinators
                .remove_if(tid, |_, slot| {
                    Arc::ptr_eq(slot, target) && slot.listeners.fetch_sub(1, Ordering::AcqRel) == 1
                })
                .is_some()
        } else {
            let key =
                CompactString::from(MappingSpec::canonical_reverse_key(protocol, listen_addr));
            self.reverse_coordinators
                .remove_if(&key, |_, current| {
                    current.coord.same_coordinator(&target.coord)
                })
                .is_some()
        }
    }

    /// Migrates an active `RegisteredCoordinatorGuard` from its previous `tunnel_id`
    /// to `new_tunnel_id` on grace-period reattach so `pool_idle` streams from a
    /// restarted client (without fixed `uuid`) route into the preserved coordinator.
    fn migrate_coordinator_tunnel_id(
        &self,
        protocol: L4Protocol,
        listen_addr: &str,
        new_tunnel_id: Option<String>,
        guard: &mut RegisteredCoordinatorGuard,
    ) {
        let Some(reg) = guard.0.as_mut() else {
            return;
        };
        if reg.tunnel_id == new_tunnel_id {
            return;
        }

        let _ = self.unregister_coordinator(
            protocol,
            listen_addr,
            reg.tunnel_id.as_deref(),
            &reg.target,
        );

        match new_tunnel_id {
            Some(new_tid) => match self
                .tunnel_coordinators
                .entry(CompactString::from(new_tid.as_str()))
            {
                Entry::Vacant(entry) => {
                    reg.target.listeners.fetch_add(1, Ordering::AcqRel);
                    entry.insert(Arc::clone(&reg.target));
                    reg.tunnel_id = Some(new_tid);
                }
                Entry::Occupied(entry) => {
                    if Arc::ptr_eq(entry.get(), &reg.target) {
                        reg.target.listeners.fetch_add(1, Ordering::AcqRel);
                        reg.tunnel_id = Some(new_tid);
                    } else {
                        // A distinct coordinator already owns `new_tid`; keep this
                        // listener running with its own coordinator unkeyed.
                        reg.tunnel_id = None;
                    }
                }
            },
            None => {
                let key =
                    CompactString::from(MappingSpec::canonical_reverse_key(protocol, listen_addr));
                self.reverse_coordinators
                    .insert(key, Arc::clone(&reg.target));
                reg.tunnel_id = None;
            }
        }
    }

    #[doc(hidden)]
    pub fn register_grace_listener(&self, protocol: L4Protocol, listen_addr: &str) -> GraceHandle {
        let key = CompactString::from(MappingSpec::canonical_reverse_key(protocol, listen_addr));
        let slot_id = self.next_grace_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(4);
        let closed_flag = Arc::new(AtomicBool::new(false));
        let closed_notify = Arc::new(Notify::new());
        self.grace_listeners.insert(
            key.clone(),
            GraceSlot {
                id: slot_id,
                tx,
                closed_flag: Arc::clone(&closed_flag),
                closed_notify: Arc::clone(&closed_notify),
            },
        );
        GraceHandle {
            rx,
            cleanup: Some(GraceCleanup {
                key,
                slot_id,
                closed_flag,
                closed_notify,
                registry: Arc::clone(&self.grace_listeners),
            }),
        }
    }

    #[doc(hidden)]
    pub async fn try_reattach_grace_listener(
        &self,
        protocol: L4Protocol,
        listen_addr: &str,
        payload: ReattachPayload,
        cancel_token: &CancellationToken,
    ) -> Result<(), ReattachPayload> {
        let key = MappingSpec::canonical_reverse_key(protocol, listen_addr);
        loop {
            let (tx, closed_flag, closed_notify) = match self.grace_listeners.get(key.as_str()) {
                Some(entry) => (
                    entry.tx.clone(),
                    Arc::clone(&entry.closed_flag),
                    Arc::clone(&entry.closed_notify),
                ),
                None => return Err(payload),
            };
            // Pin and enable the Notified waiter BEFORE reading `closed_flag` or waiting for a
            // send permit, so concurrent cleanup cannot fire `notify_waiters()` before we await.
            let mut notified = std::pin::pin!(closed_notify.notified());
            notified.as_mut().enable();
            if closed_flag.load(Ordering::Acquire) {
                continue;
            }
            // `reserve()` keeps `payload` owned by this function while waiting for a free
            // slot, so cancellation never drops the control stream we must return.
            let permit = match tx.reserve().cancel_with(cancel_token).await {
                Some(Ok(permit)) => permit,
                Some(Err(_)) | None => {
                    if closed_flag.load(Ordering::Acquire) {
                        continue;
                    }
                    tokio::select! {
                        biased;
                        _ = cancel_token.cancelled() => return Err(payload),
                        () = &mut notified => {}
                    }
                    continue;
                }
            };
            permit.send(payload);
            return Ok(());
        }
    }
}

/// Real `ReverseSignaler` sending `ControlMessage::NewConnection` over `SignalingRouter`
/// and awaiting a paired reverse data stream in `ReverseSessionHub`.
pub struct RouterReverseSignaler {
    router: SignalingRouter,
    hub: Arc<ReverseSessionHub>,
    pair_timeout: Duration,
    disconnect_notify: Arc<Notify>,
}

impl RouterReverseSignaler {
    /// Creates a new `RouterReverseSignaler`.
    pub fn new(
        router: SignalingRouter,
        hub: Arc<ReverseSessionHub>,
        pair_timeout: Duration,
        disconnect_notify: Arc<Notify>,
    ) -> Self {
        Self {
            router,
            hub,
            pair_timeout,
            disconnect_notify,
        }
    }
}

impl ReverseSignaler for RouterReverseSignaler {
    fn request_pair(
        &self,
        visitor_peer: PeerAddr,
    ) -> BoxFuture<'static, Result<Box<dyn TunnelStream>, TaskError>> {
        let router = self.router.clone();
        let hub = Arc::clone(&self.hub);
        let pair_timeout = self.pair_timeout;
        let disconnect_notify = Arc::clone(&self.disconnect_notify);

        Box::pin(async move {
            let seq = NEXT_SESSION_SEQ.fetch_add(1, Ordering::Relaxed);
            let session_id = format_compact!("rs-{seq}");
            let gate = Arc::new(SendCommitGate::new());
            let mut guard =
                hub.register_guarded(session_id.clone(), Arc::clone(&gate), pair_timeout);

            let msg = ControlMessage::NewConnection {
                session_id: session_id.into_string(),
                client_addr: visitor_peer.to_string(),
            };
            if let Err(err) = router.send_with_gate(msg, gate).await {
                disconnect_notify.notify_one();
                return Err(TaskError::StageFailed(format!(
                    "failed to send NewConnection signal: {err}"
                )));
            }

            let rx = guard
                .rx_mut()
                .ok_or_else(|| TaskError::StageFailed("reverse receiver missing".to_string()))?;
            let stream = tokio::time::timeout(pair_timeout, rx)
                .await
                .map_err(|_| TaskError::StageFailed("reverse pair timeout".to_string()))?
                .map_err(|_| TaskError::StageFailed("reverse session dropped".to_string()))?;

            guard.defuse();
            Ok(stream)
        })
    }
}

enum ControlLinkState {
    Connected,
    InGrace {
        grace: GraceHandle,
        deadline: reusable_future::ReusableFutureRef<'static, ()>,
    },
}

/// Supervises one reverse control session end-to-end on the server stack.
pub struct ReverseControlSession {
    listen_addr: String,
    protocol: L4Protocol,
    tunnel_id: Option<String>,
    idle_timeout: Duration,
    grace_period: Duration,
    sig_config: SignalingConfig,
    cancel_token: CancellationToken,
    hub: Arc<ReverseSessionHub>,
    coord_target: Arc<ReverseIdleTarget>,
    coord_guard: Option<RegisteredCoordinatorGuard>,
    router: SignalingRouter,
    sig_rx: SignalingReceiver,
    disconnect_notify: Arc<Notify>,
    link_state: ControlLinkState,
}

impl ReverseControlSession {
    /// Drives initial `RegisterReverse` handshake, spawns `ReverseServerRunner`, and
    /// supervises signaling failover (`0xA6`) and grace-period control reattachment.
    pub async fn run(
        stream: Box<dyn TunnelStream>,
        hub: Arc<ReverseSessionHub>,
        idle_timeout: Duration,
        heartbeat_interval: Duration,
        udp_idle_timeout: Duration,
        cancel_token: CancellationToken,
    ) {
        let mut ctrl_stream = FramedControlStream::new(stream);
        let Some((listen_addr, target_addr, pool_size, protocol, tunnel_id)) =
            Self::read_initial_register(&mut ctrl_stream, idle_timeout, &cancel_token).await
        else {
            return;
        };

        let reattach = ReattachPayload {
            ctrl_stream: Box::new(ctrl_stream),
            tunnel_id: tunnel_id.clone(),
        };
        let mut ctrl_stream = match hub
            .try_reattach_grace_listener(protocol, &listen_addr, reattach, &cancel_token)
            .await
        {
            Ok(()) => return,
            Err(returned) => *returned.ctrl_stream,
        };

        if cancel_token.is_cancelled() {
            return;
        }

        let frame_timeout = ReverseTiming::frame_timeout(idle_timeout);
        let mut fe = match frontend::FrontendRegistry::bind(&MappingSpec::new(
            protocol,
            &listen_addr,
            &target_addr,
        ))
        .await
        {
            Ok(l) => l,
            Err(err) => {
                tracing::warn!(addr = %listen_addr, protocol = %protocol, error = %err, "reverse frontend bind failed");
                let _ = tokio::time::timeout(
                    frame_timeout,
                    ctrl_stream.send(ControlMessage::RegisterAck {
                        listen_addr,
                        success: false,
                        error_msg: Some(err.to_string()),
                    }),
                )
                .await;
                return;
            }
        };

        let sig_config = SignalingConfig {
            heartbeat_interval,
            idle_timeout,
        };
        let (signaling, sig_rx) =
            SignalingChannel::spawn_framed(ctrl_stream, sig_config, cancel_token.child_token());
        let router = SignalingRouter::new(signaling);

        let relay_idle_timeout = match protocol {
            L4Protocol::Tcp => idle_timeout,
            L4Protocol::Udp => udp_idle_timeout,
        };
        let disconnect_notify = Arc::new(Notify::new());
        let signaler: Arc<dyn ReverseSignaler> = Arc::new(RouterReverseSignaler::new(
            router.clone(),
            Arc::clone(&hub),
            DEFAULT_SESSION_PAIR_TIMEOUT,
            Arc::clone(&disconnect_notify),
        ));

        let soft_cap = ReverseTiming::pool_soft_cap(pool_size);
        let (coord_target, coord_guard) = hub.register_or_join_coordinator(
            protocol,
            &listen_addr,
            tunnel_id.clone(),
            Arc::clone(&signaler),
            heartbeat_interval,
            idle_timeout,
            relay_idle_timeout,
            soft_cap,
        );

        let ack_sent = tokio::select! {
            biased;
            _ = cancel_token.cancelled() => false,
            res = router.send(ControlMessage::RegisterAck {
                listen_addr: listen_addr.clone(),
                success: true,
                error_msg: None,
            }) => res.is_ok(),
        };
        if !ack_sent {
            fe.shutdown().await;
            drop(fe);
            coord_guard.shutdown().await;
            return;
        }

        let Ok(target_parsed) = crate::io::addr::TargetAddr::parse(&target_addr) else {
            fe.shutdown().await;
            drop(fe);
            coord_guard.shutdown().await;
            return;
        };

        let exclusive_join = if tunnel_id.is_none() {
            coord_target.take_join()
        } else {
            None
        };
        let runner = ReverseServerRunner::with_coordinator(
            fe,
            target_parsed,
            protocol,
            coord_target.coord.clone(),
            exclusive_join,
            tunnel_id.as_ref().map(|_| Arc::clone(&signaler)),
            tunnel_id.as_ref().map(|_| relay_idle_timeout),
        );

        let runner_cancel = cancel_token.child_token();
        let runner_handle = tokio::spawn(runner.run(runner_cancel.clone()));

        let session = Self {
            listen_addr,
            protocol,
            tunnel_id,
            idle_timeout,
            grace_period: ReverseTiming::grace_period(idle_timeout),
            sig_config,
            cancel_token,
            hub,
            coord_target,
            coord_guard: Some(coord_guard),
            router,
            sig_rx,
            disconnect_notify,
            link_state: ControlLinkState::Connected,
        };
        session.supervise(runner_cancel, runner_handle).await;
    }

    async fn supervise(
        mut self,
        runner_cancel: CancellationToken,
        mut runner_handle: JoinHandle<Result<Option<CoordinatorSummary>, TunnelError>>,
    ) {
        loop {
            match &mut self.link_state {
                ControlLinkState::Connected => {
                    tokio::select! {
                        biased;
                        _ = self.cancel_token.cancelled() => break,
                        _ = &mut runner_handle => {
                            if let Some(guard) = self.coord_guard.take() {
                                guard.shutdown().await;
                            }
                            return;
                        }
                        _ = self.disconnect_notify.notified() => {
                            if !self.router.has_active_channel().await
                                && !self.recover_or_enter_grace().await
                            {
                                break;
                            }
                        }
                        msg_opt = self.sig_rx.recv() => {
                            match msg_opt {
                                Some(Ok(
                                    ControlMessage::Ping
                                    | ControlMessage::Pong
                                    | ControlMessage::RegisterReverse { .. }
                                    | ControlMessage::RegisterAck { .. }
                                    | ControlMessage::NewConnection { .. },
                                )) => {}
                                _ => {
                                    if !self.recover_or_enter_grace().await {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
                ControlLinkState::InGrace { grace, deadline } => {
                    tokio::select! {
                        biased;
                        _ = self.cancel_token.cancelled() => break,
                        _ = &mut runner_handle => {
                            if let Some(guard) = self.coord_guard.take() {
                                guard.shutdown().await;
                            }
                            return;
                        }
                        Some(reattach) = grace.recv() => {
                            self.handle_grace_reattach(reattach).await;
                        }
                        () = &mut *deadline => {
                            if let Some(reattach) = grace.close_and_try_recv() {
                                self.handle_grace_reattach(reattach).await;
                                continue;
                            }
                            break;
                        }
                    }
                }
            }
        }

        self.link_state = ControlLinkState::Connected;
        runner_cancel.cancel();
        let _ = runner_handle.await;
        if let Some(guard) = self.coord_guard.take() {
            guard.shutdown().await;
        }
    }

    async fn handle_grace_reattach(&mut self, reattach: ReattachPayload) {
        if let ControlLinkState::InGrace { grace, .. } =
            std::mem::replace(&mut self.link_state, ControlLinkState::Connected)
        {
            grace.finish();
        }
        if reattach.tunnel_id != self.tunnel_id {
            if let Some(ref mut guard) = self.coord_guard {
                self.hub.migrate_coordinator_tunnel_id(
                    self.protocol,
                    &self.listen_addr,
                    reattach.tunnel_id.clone(),
                    guard,
                );
            }
            self.tunnel_id = reattach.tunnel_id;
        }
        let new_gen = self.coord_target.bump_generation();
        let _ = self
            .coord_target
            .coord
            .sweep_before_generation(new_gen)
            .await;
        if let Some(sink) = self.sig_rx.event_sink() {
            let new_handle = SignalingChannel::spawn_framed_with_event_sink(
                *reattach.ctrl_stream,
                self.sig_config,
                sink,
                self.cancel_token.child_token(),
            );
            self.router.attach(new_handle);
            let _ = self
                .router
                .send(ControlMessage::RegisterAck {
                    listen_addr: self.listen_addr.clone(),
                    success: true,
                    error_msg: None,
                })
                .await;
        }
    }

    async fn recover_or_enter_grace(&mut self) -> bool {
        if self.cancel_token.is_cancelled() {
            return false;
        }
        if self.router.promote_standby_if_closed().await {
            return true;
        }
        let grace = self
            .hub
            .register_grace_listener(self.protocol, &self.listen_addr);

        // Generalized 0xA6 promotion extracting an Idle transport straight from Coordinator
        // when no dedicated standby channel exists (single-listener mode without shared tunnel_id).
        // Require a sink before extracting: without one the peer would turn an idle stream into
        // a signaling channel with no owner.
        if self.tunnel_id.is_none()
            && let Some(sink) = self.sig_rx.event_sink()
            && let Ok(Some(mut transport)) = self.coord_target.coord.take_idle_transport().await
        {
            let write_fut = async {
                transport
                    .stream
                    .write_all(&[ACTIVATE_STREAM_PROMOTE])
                    .await?;
                transport.stream.flush().await
            };
            if tokio::time::timeout(ReverseTiming::frame_timeout(self.idle_timeout), write_fut)
                .await
                .is_ok_and(|r| r.is_ok())
            {
                let promoted_handle = SignalingChannel::spawn_with_event_sink(
                    transport.stream,
                    self.sig_config,
                    sink,
                    self.cancel_token.child_token(),
                );
                self.router.attach(promoted_handle);
                grace.finish();
                return true;
            }
            // The 0xA6 byte may already have reached the peer, which now treats this stream as
            // a signaling channel. Close it rather than returning it to the relay pool.
            let _ = tokio::time::timeout(
                ReverseTiming::frame_timeout(self.idle_timeout),
                transport.stream.shutdown(),
            )
            .await;
        }

        let mut deadline = reusable_future::ReusableFutureRef::default();
        let grace_period = self.grace_period;
        deadline.set(move || tokio::time::sleep(grace_period));
        self.link_state = ControlLinkState::InGrace { grace, deadline };
        true
    }

    async fn read_initial_register(
        ctrl_stream: &mut FramedControlStream<Box<dyn TunnelStream>>,
        idle_timeout: Duration,
        cancel_token: &CancellationToken,
    ) -> Option<(String, String, Option<usize>, L4Protocol, Option<String>)> {
        let deadline = Instant::now() + idle_timeout;
        let frame_timeout = ReverseTiming::frame_timeout(idle_timeout);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return None;
            }
            tokio::select! {
                biased;
                _ = cancel_token.cancelled() => return None,
                frame = tokio::time::timeout(remaining, ctrl_stream.next()) => {
                    match frame {
                        Ok(Some(Ok(ControlMessage::RegisterReverse {
                            listen_addr,
                            target_addr,
                            pool_size,
                            protocol,
                            tunnel_id,
                        }))) => {
                            return Some((listen_addr, target_addr, pool_size, protocol, tunnel_id));
                        }
                        Ok(Some(Ok(ControlMessage::Ping))) => {
                            if tokio::time::timeout(frame_timeout, ctrl_stream.send(ControlMessage::Pong))
                                .await
                                .map(|r| r.is_ok())
                                != Ok(true)
                            {
                                return None;
                            }
                        }
                        _ => return None,
                    }
                }
            }
        }
    }
}

// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! Reverse tunnel (`-R`) client control loop, on-demand pairing, and pre-warmed
//! worker execution built on `Coordinator`, `IoTask`, and `ChannelRelay`.
//! All comments and docstrings must be in English.

use crate::common::CancellationTokenExt;
use crate::consts::{
    ACTIVATE_STREAM_ACK, DEFAULT_REVERSE_BACKOFF_INITIAL, DEFAULT_REVERSE_BACKOFF_MAX,
    DEFAULT_REVERSE_PROMOTE_WAIT, POOL_BACKOFF_ACTIVE_WAITERS_MAX, POOL_BACKOFF_BASE,
    REVERSE_BACKOFF_RESET_THRESHOLD, REVERSE_CONTROL_TARGET_HOST, ReverseTiming,
};
use crate::control::{
    ControlMessage, SignalingChannel, SignalingConfig, SignalingReceiver, SignalingRouter,
    SignalingSink,
};
use crate::core::coordinator::{Coordinator, CoordinatorHandle, CoordinatorSummary};
use crate::core::error::TaskError;
use crate::core::error::TunnelError;
use crate::core::stage::{ConnectingContext, TaskWorkflow};
use crate::io::addr::{L4Protocol, ListenAddr, TargetAddr};
use crate::io::channel::IoChannel;
use crate::pool::activation::ActivationHeader;
use crate::relay::{ChannelRelay, RelayCounters};
use crate::transport::TransportConnector;
use parking_lot::RwLock;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

/// Coordinates readiness between reverse mapping control registration and a shared reverse pool.
pub struct ReverseReadyNotifier {
    tx: watch::Sender<bool>,
    rx: watch::Receiver<bool>,
}

impl Default for ReverseReadyNotifier {
    fn default() -> Self {
        Self::new()
    }
}

impl ReverseReadyNotifier {
    /// Creates a new notifier initially in the unready state.
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(false);
        Self { tx, rx }
    }

    /// Marks the control channel registered and wakes waiting pool workers.
    pub fn mark_ready(&self) {
        let _ = self.tx.send_replace(true);
    }

    /// Waits until marked ready or `cancel_token` is cancelled; returns `false` if cancelled.
    pub async fn wait_ready(&self, cancel_token: &CancellationToken) -> bool {
        let mut rx = self.rx.clone();
        if *rx.borrow() {
            return true;
        }
        tokio::select! {
            biased;
            _ = cancel_token.cancelled() => false,
            res = rx.wait_for(|&ready| ready) => res.is_ok(),
        }
    }
}

/// Internal replenishment notification from a pre-warmed worker back to `ReverseClientRunner`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrewarmSignal {
    Consumed,
    FailedDial,
    RetryImmediately,
}

/// Manages reverse pre-warmed worker replenishment and exponential dial backoff
/// for a single coordinator generation.
pub struct PrewarmReplenisher {
    coord: CoordinatorHandle<ReverseClientWorkflow>,
    listen_targets: Vec<TargetAddr>,
    default_target: TargetAddr,
    default_protocol: L4Protocol,
    tunnel_id: Option<String>,
    generation: u64,
    active_generation: Arc<AtomicU64>,
    tx: mpsc::UnboundedSender<PrewarmSignal>,
    rx: mpsc::UnboundedReceiver<PrewarmSignal>,
    backoff: Duration,
}

impl PrewarmReplenisher {
    /// Creates a new `PrewarmReplenisher` bound to `generation`.
    pub fn new(
        coord: CoordinatorHandle<ReverseClientWorkflow>,
        listen_targets: Vec<TargetAddr>,
        default_target: TargetAddr,
        default_protocol: L4Protocol,
        tunnel_id: Option<String>,
        generation: u64,
        active_generation: Arc<AtomicU64>,
    ) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        Self {
            coord,
            listen_targets,
            default_target,
            default_protocol,
            tunnel_id,
            generation,
            active_generation,
            tx,
            rx,
            backoff: POOL_BACKOFF_BASE,
        }
    }

    /// Dispatches one pre-warmed worker assignment to the coordinator.
    pub async fn dispatch_one(&self) -> Result<(), TaskError> {
        let _ = self
            .coord
            .assign(ReverseClientInput::Prewarmed {
                listen_targets: self.listen_targets.clone(),
                default_target: self.default_target.clone(),
                default_protocol: self.default_protocol,
                tunnel_id: self.tunnel_id.clone(),
                replenish_tx: self.tx.clone(),
                generation: self.generation,
                active_generation: Arc::clone(&self.active_generation),
            })
            .await?;
        Ok(())
    }

    /// Seeds initial `count` pre-warmed worker slots.
    pub async fn prime(&self, count: usize) {
        for _ in 0..count {
            let _ = self.dispatch_one().await;
        }
    }

    /// Waits for one replenishment signal, applies backoff on dial failure,
    /// and dispatches a replacement slot unless cancelled or disconnected.
    pub async fn step(&mut self, cancel_token: &CancellationToken) -> bool {
        let Some(sig) = self.rx.recv().await else {
            return false;
        };
        match sig {
            PrewarmSignal::Consumed | PrewarmSignal::RetryImmediately => {
                self.backoff = POOL_BACKOFF_BASE;
            }
            PrewarmSignal::FailedDial => {
                if !cancel_token.sleep_or_cancel(self.backoff).await {
                    return false;
                }
                self.backoff = (self.backoff * 2).min(POOL_BACKOFF_ACTIVE_WAITERS_MAX);
            }
        }
        if !cancel_token.is_cancelled() {
            let _ = self.dispatch_one().await;
        }
        true
    }
}

struct SignalingAttachmentInner {
    generation: u64,
    router: SignalingRouter,
    sink: Option<SignalingSink>,
    sig_config: SignalingConfig,
    cancel: CancellationToken,
}

/// Shared signaling attachment target for `0xA6` emergency stream promotion.
#[derive(Clone, Default)]
pub struct SignalingAttachment {
    inner: Arc<RwLock<Option<SignalingAttachmentInner>>>,
}

impl SignalingAttachment {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set(
        &self,
        generation: u64,
        router: SignalingRouter,
        sink: Option<SignalingSink>,
        sig_config: SignalingConfig,
        cancel: CancellationToken,
    ) {
        *self.inner.write() = Some(SignalingAttachmentInner {
            generation,
            router,
            sink,
            sig_config,
            cancel,
        });
    }

    pub fn clear(&self) {
        *self.inner.write() = None;
    }

    fn try_promote(
        &self,
        generation: u64,
        stream: Box<dyn crate::core::stream::TunnelStream>,
    ) -> bool {
        let promoted = {
            let guard = self.inner.read();
            guard.as_ref().and_then(|att| {
                if att.generation == generation {
                    att.sink.as_ref().map(|sink| {
                        (
                            att.router.clone(),
                            sink.clone(),
                            att.sig_config,
                            att.cancel.child_token(),
                        )
                    })
                } else {
                    None
                }
            })
        };
        let Some((router, sink, sig_config, cancel)) = promoted else {
            return false;
        };
        let handle = SignalingChannel::spawn_with_event_sink(stream, sig_config, sink, cancel);
        router.attach(handle);
        true
    }
}

/// Input payload dispatched by `ReverseClientRunner` into a `ReverseClientWorkflow` `IoTask`.
pub enum ReverseClientInput {
    /// On-demand visitor session signaled over `ControlMessage::NewConnection`.
    OnDemand {
        session_id: String,
        target: TargetAddr,
        protocol: L4Protocol,
    },
    /// Pre-warmed reverse stream worker awaiting server activation (`0xA5`/`0xA7`/`0xA6`).
    Prewarmed {
        listen_targets: Vec<TargetAddr>,
        default_target: TargetAddr,
        default_protocol: L4Protocol,
        tunnel_id: Option<String>,
        replenish_tx: mpsc::UnboundedSender<PrewarmSignal>,
        generation: u64,
        active_generation: Arc<std::sync::atomic::AtomicU64>,
    },
}

/// Reverse client `TaskWorkflow` handling both on-demand sessions and pre-warmed workers.
#[derive(Clone)]
pub struct ReverseClientWorkflow {
    connector: Arc<dyn TransportConnector>,
    attachment: SignalingAttachment,
    heartbeat_interval: Duration,
    idle_timeout: Duration,
    relay_idle_timeout: Duration,
    counters: Option<Arc<RelayCounters>>,
}

impl ReverseClientWorkflow {
    /// Creates a `ReverseClientWorkflow`. `drain_timeout` is owned by the
    /// `Coordinator`; the parameter is retained for API stability.
    pub fn new(
        connector: Arc<dyn TransportConnector>,
        heartbeat_interval: Duration,
        idle_timeout: Duration,
        relay_idle_timeout: Duration,
        _drain_timeout: Duration,
    ) -> Self {
        Self {
            connector,
            attachment: SignalingAttachment::new(),
            heartbeat_interval,
            idle_timeout,
            relay_idle_timeout,
            counters: None,
        }
    }

    /// Attaches optional shared relay byte counters.
    pub fn with_counters(mut self, counters: Arc<RelayCounters>) -> Self {
        self.counters = Some(counters);
        self
    }

    #[doc(hidden)]
    pub fn attachment(&self) -> &SignalingAttachment {
        &self.attachment
    }

    async fn connect_on_demand(
        &self,
        session_id: String,
        target: TargetAddr,
        protocol: L4Protocol,
    ) -> Result<ChannelRelay, TaskError> {
        let dummy_target = TargetAddr::Domain(REVERSE_CONTROL_TARGET_HOST.to_string(), 0);
        self.pair_on_demand(
            crate::platform::PlatformNet::connect_target_channel(&target, protocol),
            self.connector
                .connect_with_protocol(&dummy_target, Some(&session_id), protocol),
        )
        .await
    }

    async fn pair_on_demand<F1, F2, E1, E2>(
        &self,
        local_fut: F1,
        remote_fut: F2,
    ) -> Result<ChannelRelay, TaskError>
    where
        F1: Future<Output = Result<IoChannel, E1>>,
        F2: Future<Output = Result<IoChannel, E2>>,
        E1: std::fmt::Display,
        E2: std::fmt::Display,
    {
        let (local_channel, remote_channel) = tokio::try_join!(
            async {
                local_fut
                    .await
                    .map_err(|e| TaskError::StageFailed(e.to_string()))
            },
            async {
                remote_fut
                    .await
                    .map_err(|e| TaskError::StageFailed(e.to_string()))
            }
        )?;

        Ok(ChannelRelay::from_channels(
            local_channel,
            remote_channel,
            self.heartbeat_interval,
            self.relay_idle_timeout,
            self.counters.clone(),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn connect_prewarmed(
        &self,
        listen_targets: Vec<TargetAddr>,
        default_target: TargetAddr,
        default_protocol: L4Protocol,
        tunnel_id: Option<String>,
        replenish_tx: mpsc::UnboundedSender<PrewarmSignal>,
        generation: u64,
        active_generation: Arc<std::sync::atomic::AtomicU64>,
    ) -> Result<ChannelRelay, TaskError> {
        let mut dialed = None;
        for cand in &listen_targets {
            match self
                .connector
                .connect_pooled_with_tunnel(cand, default_protocol, tunnel_id.as_deref())
                .await
            {
                Ok(ch) => {
                    if let Ok(s) = ch.into_stream() {
                        dialed = Some(s);
                        break;
                    }
                }
                Err(err) => {
                    tracing::debug!(error = %err, "reverse pre-warm dial failed");
                }
            }
        }

        let Some(mut stream) = dialed else {
            if active_generation.load(std::sync::atomic::Ordering::Acquire) == generation {
                let _ = replenish_tx.send(PrewarmSignal::FailedDial);
            }
            return Err(TaskError::StageFailed(
                "reverse pre-warm dial failed".into(),
            ));
        };

        let no_local_cancel = CancellationToken::new();
        let wait_timeout = ReverseTiming::activation_wait_timeout(self.idle_timeout);
        let hdr = match ActivationHeader::decode(&mut stream, &no_local_cancel, wait_timeout).await
        {
            Ok(Some(h)) => h,
            Ok(None) => {
                if active_generation.load(std::sync::atomic::Ordering::Acquire) == generation {
                    let _ = replenish_tx.send(PrewarmSignal::RetryImmediately);
                }
                return Err(TaskError::StageFailed(
                    "reverse idle stream closed before activation".into(),
                ));
            }
            Err(err) => {
                if active_generation.load(std::sync::atomic::Ordering::Acquire) == generation {
                    let _ = replenish_tx.send(PrewarmSignal::RetryImmediately);
                }
                return Err(TaskError::StageFailed(err.to_string()));
            }
        };

        if active_generation.load(std::sync::atomic::Ordering::Acquire) != generation {
            return Err(TaskError::StageFailed(
                "reverse pre-warmed generation superseded".into(),
            ));
        }

        if hdr.is_promotion {
            let _ = self.attachment.try_promote(generation, stream);
            if active_generation.load(std::sync::atomic::Ordering::Acquire) == generation {
                let _ = replenish_tx.send(PrewarmSignal::RetryImmediately);
            }
            return Err(TaskError::StageFailed(
                "reverse stream promoted to signaling".into(),
            ));
        }

        let ack_timeout = ReverseTiming::ack_timeout(self.idle_timeout);
        let ack_res = tokio::time::timeout(ack_timeout, async {
            stream.write_all(&[ACTIVATE_STREAM_ACK]).await?;
            stream.flush().await
        })
        .await;

        if !matches!(ack_res, Ok(Ok(()))) {
            if active_generation.load(std::sync::atomic::Ordering::Acquire) == generation {
                let _ = replenish_tx.send(PrewarmSignal::RetryImmediately);
            }
            return Err(TaskError::StageFailed(
                "failed to send reverse 0xAC ACK".into(),
            ));
        }

        // Stream is now committed to a live visitor: notify runner to replenish the slot in 1 RTT.
        if active_generation.load(std::sync::atomic::Ordering::Acquire) == generation {
            let _ = replenish_tx.send(PrewarmSignal::Consumed);
        }

        let target = hdr.target.unwrap_or(default_target);
        let proto = hdr.protocol;
        let local_channel = crate::platform::PlatformNet::connect_target_channel(&target, proto)
            .await
            .map_err(|e| TaskError::StageFailed(e.to_string()))?;

        Ok(ChannelRelay::from_channels(
            local_channel,
            IoChannel::from_boxed_stream(stream),
            self.heartbeat_interval,
            self.relay_idle_timeout,
            self.counters.clone(),
        ))
    }
}

impl TaskWorkflow for ReverseClientWorkflow {
    type Input = ReverseClientInput;
    type Active = ChannelRelay;

    fn connect(
        &self,
        _ctx: &mut ConnectingContext<'_>,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Active, TaskError>> + Send {
        let this = self.clone();
        async move {
            match input {
                ReverseClientInput::OnDemand {
                    session_id,
                    target,
                    protocol,
                } => this.connect_on_demand(session_id, target, protocol).await,
                ReverseClientInput::Prewarmed {
                    listen_targets,
                    default_target,
                    default_protocol,
                    tunnel_id,
                    replenish_tx,
                    generation,
                    active_generation,
                } => {
                    this.connect_prewarmed(
                        listen_targets,
                        default_target,
                        default_protocol,
                        tunnel_id,
                        replenish_tx,
                        generation,
                        active_generation,
                    )
                    .await
                }
            }
        }
    }
}

/// Configuration for `ReverseClientRunner`.
pub struct ReverseClientConfig {
    pub listen_addr: String,
    pub target_addr: String,
    pub protocol: L4Protocol,
    pub pool_size: Option<usize>,
    pub tunnel_id: Option<String>,
    pub heartbeat_interval: Duration,
    pub idle_timeout: Duration,
    pub relay_idle_timeout: Duration,
    pub drain_timeout: Duration,
}

/// Outcome of dialing a reverse control connection and completing `RegisterReverse`.
enum ControlRegistration {
    Ready {
        ctrl_cancel: CancellationToken,
        router: SignalingRouter,
        sig_rx: SignalingReceiver,
    },
    RetryBackoff,
    Shutdown,
}

/// Supervised Reverse tunnel client runner coordinating control signaling, pre-warmed
/// workers, and on-demand sessions under one `Coordinator`.
pub struct ReverseClientRunner {
    config: ReverseClientConfig,
    connector: Arc<dyn TransportConnector>,
    counters: Option<Arc<RelayCounters>>,
    ready_notifier: Option<Arc<ReverseReadyNotifier>>,
    external_shared_pool: bool,
}

impl ReverseClientRunner {
    /// Creates a new `ReverseClientRunner`.
    pub fn new(config: ReverseClientConfig, connector: Arc<dyn TransportConnector>) -> Self {
        Self {
            config,
            connector,
            counters: None,
            ready_notifier: None,
            external_shared_pool: false,
        }
    }

    /// Attaches shared relay byte counters.
    pub fn with_counters(mut self, counters: Arc<RelayCounters>) -> Self {
        self.counters = Some(counters);
        self
    }

    /// Coordinates with an external shared reverse pool (`TunnelCluster`) instead of spawning
    /// per-mapping pre-warmed workers.
    pub fn with_shared_pool(mut self, ready: Arc<ReverseReadyNotifier>) -> Self {
        self.ready_notifier = Some(ready);
        self.external_shared_pool = true;
        self
    }

    /// Runs the reverse control loop and supervised worker tasks until `shutdown_token` cancels.
    pub async fn run(
        self,
        shutdown_token: CancellationToken,
    ) -> Result<CoordinatorSummary, TunnelError> {
        let mut workflow = ReverseClientWorkflow::new(
            Arc::clone(&self.connector),
            self.config.heartbeat_interval,
            self.config.idle_timeout,
            self.config.relay_idle_timeout,
            self.config.drain_timeout,
        );
        if let Some(ref c) = self.counters {
            workflow = workflow.with_counters(Arc::clone(c));
        }
        let attachment = workflow.attachment().clone();

        let coord_force_token = CancellationToken::new();
        let (coord, coord_join) =
            Coordinator::start(workflow, self.config.drain_timeout, coord_force_token);

        let pool_workers = if self.external_shared_pool {
            0
        } else {
            ReverseTiming::clamp_pool_size(self.config.pool_size).unwrap_or(0)
        };
        if pool_workers > 0 {
            let _ = coord.prewarm(pool_workers).await;
        }

        let target_parsed = TargetAddr::parse(&self.config.target_addr)?;
        let dummy_target = TargetAddr::Domain(REVERSE_CONTROL_TARGET_HOST.to_string(), 0);
        let listen_targets = Self::build_listen_targets(&self.config.listen_addr, &dummy_target);
        let sig_config = SignalingConfig {
            heartbeat_interval: self.config.heartbeat_interval,
            idle_timeout: self.config.idle_timeout,
        };

        let mut backoff = DEFAULT_REVERSE_BACKOFF_INITIAL;
        let active_generation = Arc::new(AtomicU64::new(0));

        while !shutdown_token.is_cancelled() {
            let (ctrl_cancel, router, sig_rx) = match self
                .dial_and_register(&dummy_target, sig_config, &shutdown_token)
                .await
            {
                ControlRegistration::Ready {
                    ctrl_cancel,
                    router,
                    sig_rx,
                } => (ctrl_cancel, router, sig_rx),
                ControlRegistration::RetryBackoff => {
                    if !shutdown_token.sleep_or_cancel(backoff).await {
                        break;
                    }
                    backoff = (backoff * 2).min(DEFAULT_REVERSE_BACKOFF_MAX);
                    continue;
                }
                ControlRegistration::Shutdown => break,
            };

            if let Some(ref notifier) = self.ready_notifier {
                notifier.mark_ready();
            }

            let loop_start = Instant::now();
            let generation = active_generation.fetch_add(1, Ordering::AcqRel) + 1;
            attachment.set(
                generation,
                router.clone(),
                sig_rx.event_sink(),
                sig_config,
                ctrl_cancel.clone(),
            );

            let mut replenisher = (pool_workers > 0).then(|| {
                PrewarmReplenisher::new(
                    coord.clone(),
                    listen_targets.clone(),
                    target_parsed.clone(),
                    self.config.protocol,
                    self.config.tunnel_id.clone(),
                    generation,
                    Arc::clone(&active_generation),
                )
            });
            if let Some(ref rep) = replenisher {
                rep.prime(pool_workers).await;
            }

            self.run_connected_session(
                &coord,
                &target_parsed,
                &router,
                sig_rx,
                replenisher.as_mut(),
                &shutdown_token,
            )
            .await;

            active_generation.fetch_add(1, Ordering::AcqRel);
            attachment.clear();
            ctrl_cancel.cancel();

            if shutdown_token.is_cancelled() {
                break;
            }
            backoff = if loop_start.elapsed() > REVERSE_BACKOFF_RESET_THRESHOLD {
                DEFAULT_REVERSE_BACKOFF_INITIAL
            } else {
                (backoff * 2).min(DEFAULT_REVERSE_BACKOFF_MAX)
            };
            if !shutdown_token.sleep_or_cancel(backoff).await {
                break;
            }
        }

        let _ = coord.graceful_stop().await;
        coord_join.await.map_err(|e| {
            TunnelError::Internal(format!("reverse client coordinator join error: {e}"))
        })
    }

    async fn dial_and_register(
        &self,
        dummy_target: &TargetAddr,
        sig_config: SignalingConfig,
        shutdown_token: &CancellationToken,
    ) -> ControlRegistration {
        let ctrl_stream = tokio::select! {
            biased;
            _ = shutdown_token.cancelled() => return ControlRegistration::Shutdown,
            res = self.connector.connect(dummy_target, None) => match res {
                Ok(ch) => match ch.into_stream() {
                    Ok(s) => s,
                    Err(_) => return ControlRegistration::Shutdown,
                },
                Err(err) => {
                    tracing::debug!(error = %err, "reverse control dial failed; backing off");
                    return ControlRegistration::RetryBackoff;
                }
            }
        };

        let ctrl_cancel = shutdown_token.child_token();
        let (signaling, mut sig_rx) =
            SignalingChannel::spawn(ctrl_stream, sig_config, ctrl_cancel.clone());
        let router = SignalingRouter::new(signaling);

        let reg_msg = ControlMessage::RegisterReverse {
            listen_addr: self.config.listen_addr.clone(),
            target_addr: self.config.target_addr.clone(),
            pool_size: ReverseTiming::clamp_pool_size(self.config.pool_size),
            protocol: self.config.protocol,
            tunnel_id: self.config.tunnel_id.clone(),
        };

        if router.send(reg_msg).await.is_err() {
            ctrl_cancel.cancel();
            return ControlRegistration::RetryBackoff;
        }

        let ack_ok = tokio::select! {
            biased;
            _ = shutdown_token.cancelled() => return ControlRegistration::Shutdown,
            res = tokio::time::timeout(self.config.idle_timeout, sig_rx.recv()) => {
                matches!(
                    res,
                    Ok(Some(Ok(ControlMessage::RegisterAck { success: true, .. })))
                )
            }
        };

        if !ack_ok {
            ctrl_cancel.cancel();
            return ControlRegistration::RetryBackoff;
        }

        ControlRegistration::Ready {
            ctrl_cancel,
            router,
            sig_rx,
        }
    }

    async fn run_connected_session(
        &self,
        coord: &CoordinatorHandle<ReverseClientWorkflow>,
        target_parsed: &TargetAddr,
        router: &SignalingRouter,
        mut sig_rx: SignalingReceiver,
        mut replenisher: Option<&mut PrewarmReplenisher>,
        shutdown_token: &CancellationToken,
    ) {
        let has_pool = replenisher.is_some();
        loop {
            tokio::select! {
                biased;
                _ = shutdown_token.cancelled() => break,
                keep_going = async {
                    match replenisher.as_mut() {
                        Some(rep) => rep.step(shutdown_token).await,
                        None => std::future::pending().await,
                    }
                }, if has_pool => {
                    if !keep_going {
                        break;
                    }
                }
                msg_opt = sig_rx.recv() => {
                    match msg_opt {
                        Some(Ok(ControlMessage::NewConnection { session_id, .. })) => {
                            let _ = coord
                                .assign(ReverseClientInput::OnDemand {
                                    session_id,
                                    target: target_parsed.clone(),
                                    protocol: self.config.protocol,
                                })
                                .await;
                        }
                        Some(Ok(_)) => {}
                        _ => {
                            if router.promote_standby_if_closed().await
                                || router.has_active_channel().await
                            {
                                continue;
                            }
                            if has_pool
                                && !shutdown_token.is_cancelled()
                                && Self::wait_for_router_recovery(
                                    router,
                                    DEFAULT_REVERSE_PROMOTE_WAIT.min(self.config.idle_timeout),
                                    shutdown_token,
                                )
                                .await
                            {
                                continue;
                            }
                            break;
                        }
                    }
                }
            }
        }
    }

    #[doc(hidden)]
    pub async fn wait_for_router_recovery(
        router: &SignalingRouter,
        wait_window: Duration,
        shutdown_token: &CancellationToken,
    ) -> bool {
        let deadline = tokio::time::sleep(wait_window);
        tokio::pin!(deadline);
        loop {
            let mut attached = std::pin::pin!(router.notified());
            attached.as_mut().enable();
            if router.promote_standby_if_closed().await || router.has_active_channel().await {
                return true;
            }
            tokio::select! {
                biased;
                _ = shutdown_token.cancelled() => return false,
                _ = &mut deadline => return false,
                () = &mut attached => {
                    if router.promote_standby_if_closed().await || router.has_active_channel().await {
                        return true;
                    }
                }
            }
        }
    }

    fn build_listen_targets(listen_addr: &str, fallback: &TargetAddr) -> Vec<TargetAddr> {
        match ListenAddr::parse(listen_addr) {
            Ok(ListenAddr::DualStack(port)) => vec![
                TargetAddr::Ip(std::net::SocketAddr::new(
                    std::net::IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED),
                    port,
                )),
                TargetAddr::Ip(std::net::SocketAddr::new(
                    std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
                    port,
                )),
            ],
            Ok(ListenAddr::Ip(sa)) => vec![TargetAddr::Ip(sa)],
            Ok(ListenAddr::Domain(h, p)) => vec![TargetAddr::Domain(h, p)],
            Ok(ListenAddr::Path(p)) => vec![TargetAddr::Path(p)],
            Err(_) => vec![fallback.clone()],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::error::TunnelError;
    use crate::core::stage::ActiveStage;
    use crate::core::stream::BoxFuture;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    struct PendingConnector {
        dropped: Arc<AtomicBool>,
    }

    impl TransportConnector for PendingConnector {
        fn connect<'a>(
            &'a self,
            _target: &'a TargetAddr,
            _session_id: Option<&'a str>,
        ) -> BoxFuture<'a, Result<IoChannel, TunnelError>> {
            let dropped = Arc::clone(&self.dropped);
            Box::pin(async move {
                let _guard = std::mem::DropGuard::new(dropped, |flag| {
                    flag.store(true, Ordering::Release);
                });
                std::future::pending::<Result<IoChannel, TunnelError>>().await
            })
        }

        fn connect_pooled<'a>(
            &'a self,
            target: &'a TargetAddr,
        ) -> BoxFuture<'a, Result<IoChannel, TunnelError>> {
            self.connect(target, None)
        }
    }

    #[tokio::test]
    async fn reverse_on_demand_cancels_sibling_dial_on_early_failure() {
        // 1. Local target refuses immediately while remote connector stays pending:
        //    connect_on_demand must fail promptly and drop the pending remote future.
        let closed_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let unused_port = closed_probe.local_addr().unwrap().port();
        drop(closed_probe);

        let remote_dropped = Arc::new(AtomicBool::new(false));
        let workflow = ReverseClientWorkflow::new(
            Arc::new(PendingConnector {
                dropped: Arc::clone(&remote_dropped),
            }),
            Duration::from_secs(5),
            Duration::from_secs(30),
            Duration::from_secs(30),
            Duration::from_millis(100),
        );

        let closed_target = TargetAddr::Ip(format!("127.0.0.1:{unused_port}").parse().unwrap());
        let res1 = tokio::time::timeout(
            Duration::from_secs(5),
            workflow.connect_on_demand("sid-1".into(), closed_target, L4Protocol::Tcp),
        )
        .await
        .expect("local failure must abort pending remote dial promptly");
        assert!(matches!(res1, Err(TaskError::StageFailed(_))));
        assert!(
            remote_dropped.load(Ordering::Acquire),
            "pending remote future must be dropped on local failure"
        );

        // 2. Remote fails immediately while local connect future stays pending:
        //    pair_on_demand must return immediately and drop the pending local future.
        let local_dropped = Arc::new(AtomicBool::new(false));
        let local_dropped_flag = Arc::clone(&local_dropped);
        let res2 = tokio::time::timeout(
            Duration::from_millis(500),
            workflow.pair_on_demand(
                async move {
                    let _guard = std::mem::DropGuard::new(local_dropped_flag, |flag| {
                        flag.store(true, Ordering::Release);
                    });
                    std::future::pending::<Result<IoChannel, TunnelError>>().await
                },
                async {
                    Err::<IoChannel, TunnelError>(TunnelError::ControlProtocol(
                        "remote dial rejected".into(),
                    ))
                },
            ),
        )
        .await
        .expect("remote failure must abort pending local dial promptly");
        assert!(matches!(res2, Err(TaskError::StageFailed(_))));
        assert!(
            local_dropped.load(Ordering::Acquire),
            "pending local future must be dropped on remote failure"
        );

        // 3. Both sides succeed: resulting ChannelRelay forwards bidirectional traffic normally.
        let (local_a, mut local_peer) = duplex(1024);
        let (remote_a, mut remote_peer) = duplex(1024);
        let mut relay = workflow
            .pair_on_demand(
                async { Ok::<_, TunnelError>(IoChannel::from_stream(local_a)) },
                async { Ok::<_, TunnelError>(IoChannel::from_stream(remote_a)) },
            )
            .await
            .unwrap();

        let drive_handle = tokio::spawn(async move {
            let _ = std::future::poll_fn(|cx| relay.poll_drive(cx)).await;
        });

        remote_peer.write_all(b"from-remote").await.unwrap();
        let mut to_local = [0u8; 11];
        local_peer.read_exact(&mut to_local).await.unwrap();
        assert_eq!(&to_local, b"from-remote");

        local_peer.write_all(b"from-local").await.unwrap();
        let mut to_remote = [0u8; 10];
        remote_peer.read_exact(&mut to_remote).await.unwrap();
        assert_eq!(&to_remote, b"from-local");

        drop((local_peer, remote_peer));
        tokio::time::timeout(Duration::from_secs(1), drive_handle)
            .await
            .unwrap()
            .unwrap();
    }
}

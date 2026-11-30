// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! Multi-mapping tunnel cluster orchestrating a shared unified Forward `Coordinator`,
//! shared Reverse pre-warmed workers, and per-mapping Reverse Coordinators under one boundary.
//! All comments and docstrings must be in English.

use crate::config::model::{PortMappingConfig, TunnelConfig, TunnelMode};
use crate::consts::{DEFAULT_RELAY_DRAIN_TIMEOUT, REVERSE_CONTROL_TARGET_HOST, ReverseTiming};
use crate::core::coordinator::{Coordinator, CoordinatorHandle};
use crate::core::error::TunnelError;
use crate::core::state::CoordinatorConfig;
use crate::dialer::endpoint::EndpointContext;
use crate::frontend::{AcceptBackoff, Frontend};
use crate::io::addr::{L4Protocol, MappingSpec, TargetAddr};
use crate::transport::{TransportConnector, TransportRegistry};
use crate::tunnel::forward::{ForwardInput, ForwardWorkflow};
use crate::tunnel::reverse::{
    PrewarmReplenisher, ReverseClientConfig, ReverseClientRunner, ReverseClientWorkflow,
    ReverseReadyNotifier,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Shared reverse inbound pool runner feeding pre-warmed connections for all reverse mappings
/// under one `tunnel_id`.
struct SharedReversePoolRunner {
    tunnel_id: String,
    pool_size: usize,
    connector: Arc<dyn TransportConnector>,
    heartbeat_interval: Duration,
    idle_timeout: Duration,
    udp_idle_timeout: Duration,
    ready: Arc<ReverseReadyNotifier>,
}

impl SharedReversePoolRunner {
    async fn run(self, cancel_token: CancellationToken) -> Result<(), TunnelError> {
        let size = ReverseTiming::clamp_pool_size(Some(self.pool_size)).unwrap_or(0);
        if size == 0 {
            return Ok(());
        }
        if !self.ready.wait_ready(&cancel_token).await {
            return Ok(());
        }

        let relay_idle_timeout = self.idle_timeout.max(self.udp_idle_timeout);
        let workflow = ReverseClientWorkflow::new(
            Arc::clone(&self.connector),
            self.heartbeat_interval,
            self.idle_timeout,
            relay_idle_timeout,
            DEFAULT_RELAY_DRAIN_TIMEOUT,
        );
        let coord_force_token = CancellationToken::new();
        let (coord, coord_join) =
            Coordinator::start(workflow, DEFAULT_RELAY_DRAIN_TIMEOUT, coord_force_token);

        let _ = coord.prewarm(size).await;

        let listen_targets = vec![TargetAddr::Domain(
            REVERSE_CONTROL_TARGET_HOST.to_string(),
            0,
        )];
        let dummy_target = TargetAddr::Domain(REVERSE_CONTROL_TARGET_HOST.to_string(), 0);
        let active_generation = Arc::new(AtomicU64::new(1));
        let mut replenisher = PrewarmReplenisher::new(
            coord.clone(),
            listen_targets,
            dummy_target,
            L4Protocol::Tcp,
            Some(self.tunnel_id.clone()),
            1,
            Arc::clone(&active_generation),
        );
        replenisher.prime(size).await;

        loop {
            tokio::select! {
                biased;
                _ = cancel_token.cancelled() => break,
                keep_going = replenisher.step(&cancel_token) => {
                    if !keep_going {
                        break;
                    }
                }
            }
        }

        active_generation.fetch_add(1, Ordering::AcqRel);
        let _ = coord.graceful_stop().await;
        let _ = coord_join.await;
        Ok(())
    }
}

/// Runs all Forward and Reverse mappings for one `TunnelConfig` with unified supervision.
pub struct TunnelCluster;

impl TunnelCluster {
    /// Starts all configured mappings in `config` until `cancel_token` cancels or a fatal error occurs.
    pub async fn run(
        config: TunnelConfig,
        endpoint_ctx: EndpointContext,
        transport_registry: Arc<TransportRegistry>,
        cancel_token: CancellationToken,
        client_uuid: &str,
    ) -> Result<(), TunnelError> {
        let mappings = config.canonical_mappings()?;
        let hb_interval = endpoint_ctx.heartbeat_interval();
        let idle_timeout = endpoint_ctx.idle_timeout();
        let default_udp_idle = endpoint_ctx.udp_idle_timeout();

        let has_forward = mappings.iter().any(|m| m.mode == TunnelMode::Forward);
        let fwd_pool_size = config.forward_pool_size().filter(|&s| s > 0);
        let shared_fwd_coord = if has_forward {
            let conn: Arc<dyn TransportConnector> =
                Arc::from(transport_registry.create_connector(
                    &endpoint_ctx,
                    config.token.as_deref(),
                    TunnelMode::Forward,
                )?);
            let workflow = ForwardWorkflow::new(
                Some(Arc::clone(&conn)),
                hb_interval,
                idle_timeout,
                DEFAULT_RELAY_DRAIN_TIMEOUT,
            )
            .with_pooled(fwd_pool_size.is_some());
            let coord_cfg = match fwd_pool_size {
                Some(size) => CoordinatorConfig::forward_pooled(
                    Arc::clone(&conn),
                    size,
                    hb_interval,
                    idle_timeout,
                    DEFAULT_RELAY_DRAIN_TIMEOUT,
                ),
                None => CoordinatorConfig::plain(DEFAULT_RELAY_DRAIN_TIMEOUT),
            };
            Some(Coordinator::start_with_config(
                workflow,
                coord_cfg,
                CancellationToken::new(),
            ))
        } else {
            None
        };

        let has_reverse = mappings.iter().any(|m| m.mode == TunnelMode::Reverse);
        let rev_connector: Option<Arc<dyn TransportConnector>> = if has_reverse {
            Some(Arc::from(transport_registry.create_connector(
                &endpoint_ctx,
                config.token.as_deref(),
                TunnelMode::Reverse,
            )?))
        } else {
            None
        };

        let tunnel_id = config.effective_tunnel_id(client_uuid);
        let rev_pool_size = config.reverse_pool_size().filter(|&s| s > 0);
        let reverse_ready = if has_reverse && rev_pool_size.is_some() {
            Some(Arc::new(ReverseReadyNotifier::new()))
        } else {
            None
        };

        let mut workers = crate::common::WorkerGroup::new(cancel_token, false);

        if let Some(ref conn) = rev_connector
            && let Some(pool_size) = rev_pool_size
            && let Some(ref ready) = reverse_ready
        {
            let pool_runner = SharedReversePoolRunner {
                tunnel_id: tunnel_id.clone(),
                pool_size,
                connector: Arc::clone(conn),
                heartbeat_interval: hb_interval,
                idle_timeout,
                udp_idle_timeout: default_udp_idle,
                ready: Arc::clone(ready),
            };
            workers.spawn(|pool_tok| async move { pool_runner.run(pool_tok).await });
        }

        let shared_fwd_handle = shared_fwd_coord.as_ref().map(|(h, _)| h.clone());

        for mapping in mappings {
            let PortMappingConfig {
                mode,
                protocol,
                listen,
                target,
                udp_idle_timeout,
            } = mapping;

            match mode {
                TunnelMode::Forward => {
                    let Some(ref coord) = shared_fwd_handle else {
                        return Err(TunnelError::Internal(
                            "missing shared forward coordinator".into(),
                        ));
                    };
                    let fe = crate::frontend::FrontendRegistry::bind(&MappingSpec::new(
                        protocol, &listen, &target,
                    ))
                    .await?;
                    let target_parsed = TargetAddr::parse(&target)?;
                    let relay_idle = match protocol {
                        L4Protocol::Tcp => idle_timeout,
                        L4Protocol::Udp => udp_idle_timeout.unwrap_or(default_udp_idle),
                    };
                    let coord_clone = coord.clone();
                    workers.spawn(|tok| async move {
                        Self::run_forward_frontend(
                            fe,
                            target_parsed,
                            protocol,
                            relay_idle,
                            coord_clone,
                            tok,
                        )
                        .await
                    });
                }
                TunnelMode::Reverse => {
                    let conn = rev_connector.as_ref().cloned().ok_or_else(|| {
                        TunnelError::Internal("missing reverse transport connector".into())
                    })?;
                    let relay_idle = match protocol {
                        L4Protocol::Tcp => idle_timeout,
                        L4Protocol::Udp => udp_idle_timeout.unwrap_or(default_udp_idle),
                    };
                    let mut runner = ReverseClientRunner::new(
                        ReverseClientConfig {
                            listen_addr: listen,
                            target_addr: target,
                            protocol,
                            pool_size: rev_pool_size,
                            tunnel_id: Some(tunnel_id.clone()),
                            heartbeat_interval: hb_interval,
                            idle_timeout,
                            relay_idle_timeout: relay_idle,
                            drain_timeout: DEFAULT_RELAY_DRAIN_TIMEOUT,
                        },
                        conn,
                    );
                    if let Some(ref ready) = reverse_ready {
                        runner = runner.with_shared_pool(Arc::clone(ready));
                    }
                    workers.spawn(|tok| async move {
                        let _ = runner.run(tok).await?;
                        Ok(())
                    });
                }
            }
        }

        let wait_res = workers.wait().await;

        if let Some((coord, join)) = shared_fwd_coord {
            let _ = coord.graceful_stop().await;
            let _ = join.await;
        }

        wait_res
    }

    async fn run_forward_frontend(
        mut frontend: Box<dyn Frontend>,
        target: TargetAddr,
        protocol: L4Protocol,
        relay_idle_timeout: Duration,
        coord: CoordinatorHandle<ForwardWorkflow>,
        shutdown_token: CancellationToken,
    ) -> Result<(), TunnelError> {
        let mut accept_backoff = AcceptBackoff::default();

        let accept_res: Result<(), TunnelError> = loop {
            match AcceptBackoff::next_frontend_accept(
                &mut *frontend,
                &mut accept_backoff,
                &shutdown_token,
                "Forward frontend",
            )
            .await
            {
                Ok(Some(accepted)) => {
                    let input = ForwardInput {
                        frontend: accepted.channel,
                        target: target.clone(),
                        protocol,
                        relay_idle_timeout: Some(relay_idle_timeout),
                    };
                    if let Err(err) = coord.assign(input).await {
                        tracing::debug!(error = %err, "Forward assignment rejected during shutdown");
                        break Ok(());
                    }
                }
                Ok(None) => break Ok(()),
                Err(err) => break Err(err),
            }
        };

        frontend.shutdown().await;
        accept_res
    }
}

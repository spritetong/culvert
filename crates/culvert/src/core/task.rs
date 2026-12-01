// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! IO Task: single outer cancellation boundary and unified event loop owning
//! `Empty`, `Idle` (local keepalive/eviction), `Connecting`, `Active`, and `Closing`.
//! All comments and docstrings must be in English.

use crate::consts::{POOL_HEARTBEAT_TICK_INTERVAL, POOL_HEARTBEAT_TIMEOUT, ReverseTiming};
use crate::core::coordinator::Microtask;
use crate::core::stage::{ActiveStage, ClosingStage, ConnectingContext, TaskWorkflow};
use crate::core::state::{
    CloseReason, ExternalState, IdleId, IdlePolicy, JobId, PooledTransport, TaskDirective, TaskId,
    TaskOutcome,
};
use crate::io::stream::{HeartbeatStatus, StreamActivity};
use futures_util::FutureExt;
use futures_util::future::Either;
use reusable_future::ReusableFutureRef;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Reason a local `Idle` keepalive loop retired its `PooledTransport`.
enum IdleExitReason {
    Dead(Option<u64>),
    Expired,
}

/// Initial state passed when spawning an `IoTask` (`Empty`, `Idle`, or `Connecting`).
pub enum InitialTaskPhase<I> {
    Empty,
    Idle {
        idle_id: IdleId,
        transport: PooledTransport,
        policy: IdlePolicy,
    },
    Connecting {
        job_id: JobId,
        input: I,
    },
}

/// Single source of truth binding external lifecycle phase to its exact resource payload.
///
/// Illegal combinations such as `(state = Idle, transport = None)` are unrepresentable.
enum TaskPhase<W: TaskWorkflow> {
    Empty,
    Idle {
        idle_id: IdleId,
        transport: PooledTransport,
        policy: IdlePolicy,
        enqueued_at: Instant,
    },
    Connecting {
        job_id: JobId,
        input: W::Input,
        transport: Option<PooledTransport>,
    },
    Active {
        job_id: JobId,
        stage: W::Active,
    },
    Closing {
        job_id: JobId,
        stage: <W::Active as ActiveStage>::Closing,
        outcome: TaskOutcome,
        shutdown_after_close: bool,
    },
    Closed {
        outcome: TaskOutcome,
    },
}

impl<W: TaskWorkflow> TaskPhase<W> {
    #[inline]
    fn external_state(&self) -> ExternalState {
        match self {
            Self::Empty => ExternalState::Empty,
            Self::Idle { .. } => ExternalState::Idle,
            Self::Connecting { .. } => ExternalState::Connecting,
            Self::Active { .. } => ExternalState::Active,
            Self::Closing { .. } => ExternalState::Closing,
            Self::Closed { .. } => ExternalState::Closed,
        }
    }
}

/// Self-contained recyclable IO Task running a single event loop.
///
/// `CancellationToken` is observed both around `run_loop` and at every phase
/// transition; idle transport keepalive, ping probing, and dead/expiry cleanup
/// run directly inside `TaskPhase::Idle`.
pub struct IoTask<W: TaskWorkflow> {
    id: TaskId,
    workflow: Arc<W>,
    micro_tx: mpsc::UnboundedSender<Microtask>,
    directive_rx: mpsc::UnboundedReceiver<TaskDirective<W::Input>>,
    cancel: CancellationToken,
    closing_budget: Duration,
    initial_phase: Option<TaskPhase<W>>,
}

impl<W: TaskWorkflow> IoTask<W> {
    /// Constructs a new `IoTask` in `Empty`, `Idle`, or `Connecting`.
    pub fn new(
        id: TaskId,
        initial: InitialTaskPhase<W::Input>,
        workflow: Arc<W>,
        micro_tx: mpsc::UnboundedSender<Microtask>,
        directive_rx: mpsc::UnboundedReceiver<TaskDirective<W::Input>>,
        cancel: CancellationToken,
        closing_budget: Duration,
    ) -> Self {
        let initial_phase = match initial {
            InitialTaskPhase::Empty => TaskPhase::Empty,
            InitialTaskPhase::Idle {
                idle_id,
                transport,
                policy,
            } => TaskPhase::Idle {
                idle_id,
                transport,
                policy,
                enqueued_at: Instant::now(),
            },
            InitialTaskPhase::Connecting { job_id, input } => TaskPhase::Connecting {
                job_id,
                input,
                transport: None,
            },
        };
        Self {
            id,
            workflow,
            micro_tx,
            directive_rx,
            cancel,
            closing_budget,
            initial_phase: Some(initial_phase),
        }
    }

    /// Runs the task until `Shutdown` or `ForceStop` cancellation.
    pub async fn run(mut self) -> TaskOutcome {
        let cancel = self.cancel.clone();
        tokio::select! {
            biased;
            _ = cancel.cancelled() => TaskOutcome::ForceStopped,
            outcome = self.run_loop() => outcome,
        }
    }

    async fn run_loop(&mut self) -> TaskOutcome {
        let mut phase = self.initial_phase.take().unwrap_or(TaskPhase::Empty);

        loop {
            if self.cancel.is_cancelled() {
                break TaskOutcome::ForceStopped;
            }

            phase = match phase {
                TaskPhase::Empty => match self.directive_rx.recv().await {
                    // Race recovery: if Coordinator dispatched Assign expecting Idle right after
                    // local transport loss, proceed seamlessly into Connecting with `transport: None`.
                    Some(TaskDirective::Assign { job_id, input }) => TaskPhase::Connecting {
                        job_id,
                        input,
                        transport: None,
                    },
                    Some(TaskDirective::SupplyIdle {
                        idle_id,
                        transport,
                        policy,
                    }) => TaskPhase::Idle {
                        idle_id,
                        transport,
                        policy,
                        enqueued_at: Instant::now(),
                    },
                    Some(TaskDirective::ExtractTransport { reply, .. }) => {
                        let _ = reply.send(None);
                        TaskPhase::Empty
                    }
                    // Ignore late CloseTransport / Drain directives when already Empty.
                    Some(TaskDirective::CloseTransport { .. } | TaskDirective::Drain) => {
                        TaskPhase::Empty
                    }
                    Some(TaskDirective::Shutdown) | None => TaskPhase::Closed {
                        outcome: TaskOutcome::Shutdown,
                    },
                },
                TaskPhase::Idle {
                    idle_id,
                    mut transport,
                    policy,
                    enqueued_at,
                } => {
                    let directive_rx = &mut self.directive_rx;
                    let outcome = {
                        let keepalive =
                            Self::drive_idle_keepalive(&mut transport, enqueued_at, policy);
                        tokio::pin!(keepalive);
                        poll_fn(|cx| {
                            if let Poll::Ready(dir) = directive_rx.poll_recv(cx) {
                                return Poll::Ready(Either::Left(dir));
                            }
                            if let Poll::Ready(reason) = keepalive.as_mut().poll(cx) {
                                return Poll::Ready(Either::Right(reason));
                            }
                            Poll::Pending
                        })
                        .await
                    };

                    match outcome {
                        Either::Left(Some(TaskDirective::Assign { job_id, input })) => {
                            TaskPhase::Connecting {
                                job_id,
                                input,
                                transport: Some(transport),
                            }
                        }
                        Either::Left(Some(TaskDirective::CloseTransport { expected_idle_id })) => {
                            if expected_idle_id.is_none_or(|exp| exp == idle_id) {
                                drop(transport);
                                self.clear_idle_or_exit(idle_id, None)
                            } else {
                                TaskPhase::Idle {
                                    idle_id,
                                    transport,
                                    policy,
                                    enqueued_at,
                                }
                            }
                        }
                        Either::Left(Some(TaskDirective::ExtractTransport {
                            expected_idle_id,
                            reply,
                        })) => {
                            if expected_idle_id == idle_id {
                                match reply.send(Some(transport)) {
                                    Ok(()) => self.clear_idle_or_exit(idle_id, None),
                                    Err(Some(returned)) => {
                                        // Caller dropped reply receiver; return transport to Coordinator
                                        // so tracking stays synchronized without losing the stream.
                                        self.return_transport(returned);
                                        self.clear_idle_or_exit(idle_id, None)
                                    }
                                    Err(None) => self.clear_idle_or_exit(idle_id, None),
                                }
                            } else {
                                let _ = reply.send(None);
                                TaskPhase::Idle {
                                    idle_id,
                                    transport,
                                    policy,
                                    enqueued_at,
                                }
                            }
                        }
                        Either::Left(Some(TaskDirective::Drain)) => {
                            drop(transport);
                            self.clear_idle_or_exit(idle_id, None)
                        }
                        Either::Left(Some(TaskDirective::Shutdown) | None) => {
                            drop(transport);
                            TaskPhase::Closed {
                                outcome: TaskOutcome::Shutdown,
                            }
                        }
                        Either::Left(Some(TaskDirective::SupplyIdle {
                            transport: extra, ..
                        })) => {
                            // Unexpected SupplyIdle while already Idle: return synchronously to Coordinator.
                            self.return_transport(extra);
                            TaskPhase::Idle {
                                idle_id,
                                transport,
                                policy,
                                enqueued_at,
                            }
                        }
                        Either::Right(reason) => {
                            let dead_session = match reason {
                                IdleExitReason::Dead(sid) => sid,
                                IdleExitReason::Expired => None,
                            };
                            drop(transport);
                            self.clear_idle_or_exit(idle_id, dead_session)
                        }
                    }
                }
                TaskPhase::Connecting {
                    job_id,
                    input,
                    transport,
                } => {
                    let mut ctx =
                        ConnectingContext::new(self.id, job_id, transport, &self.micro_tx);
                    let workflow = &self.workflow;
                    let directive_rx = &mut self.directive_rx;
                    let res = {
                        let connect_fut = workflow.connect(&mut ctx, input);
                        tokio::pin!(connect_fut);
                        poll_fn(|cx| {
                            if let Poll::Ready(dir) = directive_rx.poll_recv(cx) {
                                return Poll::Ready(Either::Left(dir));
                            }
                            if let Poll::Ready(stage_res) = connect_fut.as_mut().poll(cx) {
                                return Poll::Ready(Either::Right(stage_res));
                            }
                            Poll::Pending
                        })
                        .await
                    };

                    match res {
                        Either::Left(Some(TaskDirective::Shutdown) | None) => {
                            self.recycle_or_exit(job_id, TaskOutcome::Shutdown, true)
                        }
                        Either::Left(Some(TaskDirective::Drain)) => {
                            self.recycle_or_exit(job_id, TaskOutcome::GracefullyDrained, false)
                        }
                        Either::Left(Some(TaskDirective::SupplyIdle {
                            transport: unwanted,
                            ..
                        })) => {
                            // Non-blocking auto-recovery: wrong-state transport goes straight back to Coordinator.
                            self.return_transport(unwanted);
                            self.recycle_or_exit(job_id, TaskOutcome::GracefullyDrained, false)
                        }
                        Either::Left(Some(TaskDirective::ExtractTransport { reply, .. })) => {
                            let _ = reply.send(None);
                            self.recycle_or_exit(job_id, TaskOutcome::GracefullyDrained, false)
                        }
                        Either::Left(Some(TaskDirective::CloseTransport { .. })) => {
                            self.recycle_or_exit(job_id, TaskOutcome::GracefullyDrained, false)
                        }
                        Either::Left(Some(TaskDirective::Assign {
                            job_id: next_job,
                            input: next_input,
                        })) => {
                            let _ =
                                self.recycle_or_exit(job_id, TaskOutcome::GracefullyDrained, false);
                            TaskPhase::Connecting {
                                job_id: next_job,
                                input: next_input,
                                transport: None,
                            }
                        }
                        Either::Right(Ok(stage)) => {
                            let next = TaskPhase::Active { job_id, stage };
                            self.report_state(job_id, next.external_state());
                            next
                        }
                        Either::Right(Err(err)) => {
                            self.recycle_or_exit(job_id, TaskOutcome::Failed(err), false)
                        }
                    }
                }
                TaskPhase::Active { job_id, mut stage } => {
                    let id = self.id;
                    let directive_rx = &mut self.directive_rx;
                    let micro_tx = &self.micro_tx;
                    let (reason, outcome, shutdown_after_close) = poll_fn(|cx| {
                        // Prevent starvation: limit number of polls
                        for _ in 0..100 {
                            if let Poll::Ready(dir) = directive_rx.poll_recv(cx) {
                                match dir {
                                    Some(TaskDirective::Shutdown) | None => {
                                        return Poll::Ready((
                                            CloseReason::GracefulDrain,
                                            TaskOutcome::GracefullyDrained,
                                            true,
                                        ));
                                    }
                                    Some(TaskDirective::Drain) => {
                                        return Poll::Ready((
                                            CloseReason::GracefulDrain,
                                            TaskOutcome::GracefullyDrained,
                                            false,
                                        ));
                                    }
                                    Some(TaskDirective::SupplyIdle { transport, .. }) => {
                                        Self::send_return_transport(micro_tx, id, transport);
                                        continue;
                                    }
                                    Some(TaskDirective::ExtractTransport { reply, .. }) => {
                                        let _ = reply.send(None);
                                        continue;
                                    }
                                    Some(
                                        TaskDirective::Assign { .. }
                                        | TaskDirective::CloseTransport { .. },
                                    ) => continue,
                                }
                            }
                            if let Poll::Ready(res) = stage.poll_drive(cx) {
                                return Poll::Ready(match res {
                                    Ok(()) => {
                                        (CloseReason::NormalEnd, TaskOutcome::Completed, false)
                                    }
                                    Err(err) => {
                                        (CloseReason::StageError, TaskOutcome::Failed(err), false)
                                    }
                                });
                            }
                            return Poll::Pending;
                        }
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    })
                    .await;

                    let next = TaskPhase::Closing {
                        job_id,
                        stage: stage.into_closing(reason),
                        outcome,
                        shutdown_after_close,
                    };
                    self.report_state(job_id, next.external_state());
                    next
                }
                TaskPhase::Closing {
                    job_id,
                    mut stage,
                    mut outcome,
                    shutdown_after_close,
                } => {
                    let budget = self.closing_budget;
                    let started = Instant::now();
                    match tokio::time::timeout(budget, stage.run(budget)).await {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) if !matches!(outcome, TaskOutcome::Failed(_)) => {
                            outcome = TaskOutcome::Failed(err);
                        }
                        Ok(Err(_)) => {}
                        Err(_) => {
                            tracing::debug!(
                                task_id = %self.id,
                                job_id = %job_id,
                                budget_ms = budget.as_millis(),
                                elapsed_ms = started.elapsed().as_millis(),
                                stage = std::any::type_name::<<W::Active as ActiveStage>::Closing>(),
                                "ClosingStage exceeded max delay"
                            );
                        }
                    }
                    drop(stage);
                    self.recycle_or_exit(job_id, outcome, shutdown_after_close)
                }
                TaskPhase::Closed { outcome } => break outcome,
            };
        }
    }

    async fn drive_idle_keepalive(
        transport: &mut PooledTransport,
        enqueued_at: Instant,
        policy: IdlePolicy,
    ) -> IdleExitReason {
        let tick = (policy.heartbeat_interval / 2)
            .min(policy.idle_timeout / 2)
            .min(POOL_HEARTBEAT_TICK_INTERVAL)
            .max(Duration::from_millis(10));
        let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + tick, tick);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let mut max_age_sleep: ReusableFutureRef<'static, ()> = ReusableFutureRef::default();
        if let Some(max_age) = policy.max_idle_age {
            let margin = ReverseTiming::pool_expiration_margin(max_age);
            let effective = max_age.saturating_sub(margin);
            max_age_sleep.set(move || tokio::time::sleep_until((enqueued_at + effective).into()));
        }

        loop {
            let expired = poll_fn(|cx| {
                if max_age_sleep.poll_unpin(cx).is_ready() {
                    return Poll::Ready(true);
                }
                if interval.poll_tick(cx).is_ready() {
                    return Poll::Ready(false);
                }
                Poll::Pending
            })
            .await;
            if expired {
                return IdleExitReason::Expired;
            }

            let alive = poll_fn(|cx| match transport.stream.poll_check_alive(cx) {
                Poll::Ready(HeartbeatStatus::Dead) => Poll::Ready(false),
                _ => Poll::Ready(true),
            })
            .await;
            if !alive {
                return IdleExitReason::Dead(transport.session_id);
            }

            let (probe, expired) = StreamActivity::heartbeat_timing(
                transport.stream.last_activity_ms(),
                StreamActivity::now_ms(),
                policy.heartbeat_interval,
                policy.idle_timeout,
            );
            if expired {
                return IdleExitReason::Expired;
            }

            if policy.probe_enabled && probe {
                let ping_res = tokio::time::timeout(
                    POOL_HEARTBEAT_TIMEOUT,
                    poll_fn(|cx| transport.stream.poll_send_ping(cx)),
                )
                .await;
                if !matches!(ping_res, Ok(Ok(()))) {
                    return IdleExitReason::Dead(transport.session_id);
                }
            }
        }
    }

    fn report_state(&self, job_id: JobId, state: ExternalState) {
        let _ = self.micro_tx.send(Microtask::StateChanged {
            id: self.id,
            job_id,
            state,
        });
    }

    fn send_return_transport(
        micro_tx: &mpsc::UnboundedSender<Microtask>,
        id: TaskId,
        transport: PooledTransport,
    ) {
        let _ = micro_tx.send(Microtask::ReturnTransport { id, transport });
    }

    fn return_transport(&self, transport: PooledTransport) {
        Self::send_return_transport(&self.micro_tx, self.id, transport);
    }

    fn clear_idle_or_exit(&self, idle_id: IdleId, dead_session: Option<u64>) -> TaskPhase<W> {
        if self
            .micro_tx
            .send(Microtask::IdleCleared {
                id: self.id,
                idle_id,
                dead_session,
            })
            .is_err()
        {
            TaskPhase::Closed {
                outcome: TaskOutcome::Shutdown,
            }
        } else {
            TaskPhase::Empty
        }
    }

    fn recycle_or_exit(
        &self,
        job_id: JobId,
        outcome: TaskOutcome,
        shutdown_after_close: bool,
    ) -> TaskPhase<W> {
        if shutdown_after_close {
            return TaskPhase::Closed { outcome };
        }
        if self
            .micro_tx
            .send(Microtask::RecycledToEmpty {
                id: self.id,
                job_id,
                outcome: outcome.clone(),
            })
            .is_err()
        {
            TaskPhase::Closed { outcome }
        } else {
            TaskPhase::Empty
        }
    }
}

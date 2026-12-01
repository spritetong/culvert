# Audit: Cancellation Safety of Frontend / Backend Async Operations

| Field | Value |
| :--- | :--- |
| Date | 2026-12-01 |
| Scope | `crates/culvert/src/**`, `crates/culvert-cli/src/**`, current branch `refactor/v0.4.0` |
| Method | Static call-site audit; every verdict is derived from the caller's control flow, not from the cancellation-safety of the underlying future |
| Code changes | All three CONDITIONAL findings fixed on 2026-12-01; see §F |

## A. Executive summary

- **48 call sites / call-site groups inspected** across frontend, backend transports, dialers, control channel, coordinator, IO task, server/tunnel orchestration, and shutdown supervision.
- **45 SAFE, 0 UNSAFE, 3 CONDITIONAL, 0 NEEDS INVESTIGATION.**
- **No P0 or P1 finding.** No normal-path cancellation was found that loses an accepted connection, duplicates a session, corrupts `TaskPhase` / `JobId` / idle ownership, or leaves a listener/stream with no owner.
- The three CONDITIONAL items are bounded-shutdown-delay or resource-waste cases with explicit preconditions (P3). They do not violate a lifecycle invariant.
- The architecture does provide reliable cancellation semantics for the operations in scope. The dominant mechanism is not a pinned accept future but a `poll_fn` that polls a retained object (`listener.poll_accept(cx)`, `stage.poll_drive(cx)`, `FuturesUnordered` dials) so there is no droppable per-iteration accept/connect future at all. Where a future genuinely exists inside a `select!` branch, dropping it is the intended abandonment with an explicit state transition.

## B. Complete call-site inventory

Verdict Key: **S** = SAFE, **C** = CONDITIONAL, **U** = UNSAFE.

| # | Location | Operation / caller | Future construction & lifetime | Verdict |
| :-- | :--- | :--- | :--- | :-- |
| 1 | `frontend/mod.rs:173-221` `next_frontend_accept` | accept driver used by every frontend runner | Fresh `poll_fn` per iteration; polls retained `frontend.poll_accept(cx)`; `cancelled` pinned once outside loop and checked first. No droppable accept future. | S |
| 2 | `frontend/tcp.rs:25-33` | `TcpFrontendFactory::bind` | Awaited directly; all-or-nothing bind. | S |
| 3 | `frontend/tcp.rs:41-47` | `TcpFrontend::poll_accept` | Synchronous `ready!(listener.poll_accept(cx))`. | S |
| 4 | `frontend/tcp.rs:49-51` | `TcpFrontend::shutdown` | No-op; listener owned by platform listener. | S |
| 5 | `frontend/udp.rs:123-146, 292-300` | `UdpFrontend::bind` + `recv_task` | Bind awaited directly; `recv_task` returned as an owned field, never detached. | S |
| 6 | `frontend/udp.rs:310-318` | `UdpFrontend::poll_accept` | Cancel checked before `accept_rx.poll_recv(cx)`; direct poll hook. | S |
| 7 | `frontend/udp.rs:320-330` | `UdpFrontend::shutdown` | Cancel token, join owned `recv_task`, close and drain `accept_rx`; awaited directly by runners, never in a `select!`. | S |
| 8 | `platform/mod.rs:73`, `platform/unix.rs:154`, `platform/windows.rs:181` | `GenericListener::poll_accept` and OS wrappers | Direct poll hooks; no owned future across iterations. | S |
| 9 | `tunnel/forward/runner.rs:66-88` | accept → `coord.assign` → `frontend.shutdown` | `next_frontend_accept().await` and `assign().await` are sequential, no sibling branch; `input` is moved into the coordinator event even if caller later drops. | S |
| 10 | `tunnel/reverse/runner.rs:133-161` | same pattern for reverse listener | Same as #9; shutdown awaited once. | S |
| 11 | `tunnel/cluster.rs:272-310` | `run_forward_frontend` | Same accept loop; coordinator stop owned by cluster, not by this task. | S |
| 12 | `server/runner.rs:210-257` | ingress accept loop | `poll_fn` polls pinned `cancelled`, drains `reverse_tasks`, then `listener.poll_accept(cx)`; cancel checked first; `listener.shutdown().await` after loop. | S |
| 13 | `core/task.rs:148-155` | `IoTask::run` biased select (`cancel` vs `run_loop`) | `run_loop()` constructed inline and dropped on force stop. Documented as intentional force stop; parent and child observe the same token, coordinator reaps via `JoinSet`. | S |
| 14 | `core/task.rs:196-295` | `Idle` keepalive vs directive | `keepalive` pinned at :206, owns only timers/ping state; `transport` lives in `TaskPhase` and is explicitly handed over or returned via `ReturnTransport` at :245-250. | S |
| 15 | `core/task.rs:297-363` | `Connecting` connect future vs directive | `connect_fut` constructed :307, pinned :308, polled in `poll_fn` :309-318. Graceful-stop `Drain` deliberately cancels it (`DESIGN.md:615` "Connecting tasks are cancelled"); task recycles with `GracefullyDrained` and coordinator state follows via microtask. | S |
| 16 | `core/task.rs:365-455` | `Active` / `Closing` | `stage.poll_drive(cx)` is a poll hook on a retained stage; `stage.into_closing()` transfers ownership; `ClosingStage::run` awaited directly under its own timeout. | S |
| 17 | `core/coordinator.rs:379-448, 526-599, 609-634` | background dial + event loop | Dials retained in `FuturesUnordered` field; `poll_fn` polls hooks only; `clear_on_stop()` drops them only on force stop. | S |
| 18 | `core/stage.rs:96-118` | `ConnectingContext::request_transport` | oneshot receiver dropped on cancel; coordinator purges closed waiter and recovers the transport (`engine.rs:292-307, 733-739`). | S |
| 19 | `core/stage.rs:128-147` | `await_task_state` | oneshot waiter purged by `engine.rs:729-731`. | S |
| 20 | `backend/mod.rs:42-105`, `frontend/mod.rs:37-51` | trait contracts | `poll_accept` / `poll_shutdown` poll-based; async helper is `poll_fn`; no future ownership contract that a caller could violate. | S |
| 21 | `transport/ws/listener.rs:171-181` | TCP accept in `select!` | Constructed in branch; cancel-safe restartable accept, no stream exists before the branch wins. | S |
| 22 | `transport/ws/listener.rs:189-352` | TLS accept / HTTP upgrade | Per-connection task awaited via `JoinSet`; `serve` pinned at :200 and polled by `&mut`; upgrade work pinned :287, bounded by `timeout_or_cancel`; post-cancel `try_recv` drain :348-350. | S |
| 23 | `transport/ws/listener.rs:367-398` | `poll_accept` / `shutdown` | Direct poll hook; shutdown cancels, drops `incoming_rx`, awaits owned task. | S |
| 24 | `transport/uds.rs:217-224, 242-389, 417-441` | UDS accept / upgrade / shutdown | Same structure as #21-23 with explicit drain at :385-389. | S |
| 25 | `transport/h3/listener.rs:301-361` | QUIC `endpoint.accept()` + handshake | Accept in branch, cancel-safe restart; handshake in owned `conn_tasks`, bounded by `DEFAULT_HANDSHAKE_TIMEOUT`; joined at :367. | S |
| 26 | `transport/h3/listener.rs:420-641` | H3 request accept / response | `h3_conn.accept()` in branch; per-request futures in `JoinSet`; sends bounded + `cancel_with`; drain before return. | S |
| 27 | `transport/h3/listener.rs:660-743` | raw QUIC `accept_bi` / handshake | Same ownership and timeout pattern; drain at :739. | S |
| 28 | `transport/h3/listener.rs:748-782` | `poll_accept` / `shutdown` | Direct poll of retained `rx_streams`; shutdown cancels, takes and awaits owned task; `Drop` only signals. | S |
| 29 | `transport/ws/connector.rs:72-180` | WS/WSS connect + upgrade | All awaits bound by `tokio::time::timeout`; drop closes locally owned stream; no state published before success. | S |
| 30 | `transport/uds.rs:475-585` | UDS connect + optional TLS | Direct awaits; no local cache/state updated before completion; server side bounds upgrade work. | S |
| 31 | `transport/h3/connector.rs:188-256` | `dial_quic_connection` DNS race | `FuturesUnordered` retained in local scope; discarding losers is the documented happy-eyeballs behavior; no caller state changed before return. | S |
| 32 | `transport/h3/connector.rs:298-383` | `get_or_establish_h3_session` | Cache insertion only on success; cancel between dial and insert drops the new connection without leaving a stale cache entry. | S |
| 33 | `transport/h3/connector.rs:496-723` | `connect_h3` / `connect_quic_raw` | Request/stream creation bounded by `timeout`; cancellation resets local stream; cached session intentionally retained. | S |
| 34 | `dialer/unified.rs:52-152` | direct dial / happy eyeballs | Single-IP attempt under `timeout`; parallel attempts in `FuturesUnordered` with pinned delay; dropping losers is intended. | S |
| 35 | `dialer/proxy.rs:443-497` | HTTP/SOCKS5 proxy dial | TLS and proxy handshake under `timeout`; drop closes locally owned proxy stream. | S |
| 36 | `tunnel/forward/workflow.rs:115-205` | `acquire_backend` / activation | `take_transport()` moves stream into the connect future; activation bounded by ACK timeout; failure path explicitly drops stream and falls back. | S |
| 37 | `server/forward.rs:55-145` | server activation ACK + target dial | Activation decode/ACK bounded; target dial awaited within the IO task's cancel boundary. | S |
| 38 | `tunnel/reverse/visitor.rs:127-167` | reverse visitor backend acquire | Idle stream activation bounded; signaling `request_pair` cleans up via `PendingSessionGuard`. | S |
| 39 | `tunnel/reverse/client.rs:354-463` | `connect_prewarmed` | Dial, activation, ACK all bounded; `PrewarmSignal` emitted on each explicit failure; `Consumed` emitted before local target dial. Cancellation after ACK drops the committed stream, which is intended shutdown behavior (server pending session also unwinds). | S |
| 40 | `tunnel/reverse/client.rs:691-750` | `dial_and_register` | Connect and ACK inside biased selects with shutdown branch; shutdown wins drops a half-dialed stream with no published registration. | S |
| 41 | `tunnel/reverse/client.rs:764-811` | `run_connected_session` `assign` | `assign().await` runs in a branch body after the select resolved; no sibling select can cancel it, and the coordinator is stopped only after the loop at :685. | S |
| 42 | `control/channel.rs:157-185, 445-639` | `send_cancellable`, actor send/close | `SendCommitGate` CAS before `start_send`; readiness/flush bounded and `cancel_with`; post-commit frame still flushed by :638. | S |
| 43 | `server/reverse.rs:574-613` | `request_pair` | `PendingSessionGuard` defused on success; on cancel, gate decides clean removal vs bounded linger; no stale session. | S |
| 44 | `server/reverse.rs:506-545` | `try_reattach_grace_listener` | `tx.send(payload).await` at :530 is outside the cancel-aware branch at :537-541. See C-1. | C |
| 45 | `server/reverse.rs:909-954` | `recover_or_enter_grace` promotion | `take_idle_transport()` removes a pool stream; write bounded at :932 but the stream is dropped if promotion cannot attach. See C-2. | C |
| 46 | `h3/stream.rs:679-702`, `ws/stream.rs:611`, `io/channel.rs:212`, `relay/direction.rs:184`, `relay/datagram_stream.rs:254` | stream `poll_shutdown` family | All poll-based state machines; dropping only the shutdown future leaves the underlying pump/owner intact. | S |
| 47 | `common/task.rs:118-151, 188-254` | `TaskTracker`, `WorkerGroup` | Shutdown = cancel then await `JoinSet`; `abort_all()` deadline fallback still awaits every handle. | S |
| 48 | `cert/watcher.rs:120-168`, `daemon.rs:21-42`, `cli/main.rs:111` | watcher spawn + daemon ownership | Watcher observes a caller-owned token in its poll_fn; daemon awaits supervisor directly. See C-3 for the discarded `JoinHandle`. | C |

Counts: 45 SAFE, 3 CONDITIONAL, 0 UNSAFE, 0 NEEDS INVESTIGATION.

## C. Detailed findings (CONDITIONAL only)

### C-1 — Reattach payload send does not observe cancellation while blocked

- **Location:** `crates/culvert/src/server/reverse.rs:506-545`, specifically `tx.send(payload).await` at :530, called from `ReverseControlSession::run` at :664-666.
- **Execution sequence:** (1) A reconnecting client sends `RegisterReverse` while an old listener is in grace, so `grace_listeners` holds a `GraceSlot` with `mpsc::channel(4)` (:481). (2) Four reattach payloads are already queued and the receiver in `supervise` is busy in another branch, so `tx.send` returns `Pending`. (3) `cancel_token` is cancelled. (4) The send at :530 never polls cancel; the task cannot reach the cancel-aware select at :537-541 and shutdown is delayed until the receiver drains one slot. If the receiver is dropped, send fails immediately, so this only applies while the slot is alive.
- **Invariant affected:** none of `TaskPhase` / `JobId` / session ownership. This is a shutdown-liveness condition, bounded by the receiver eventually draining or being dropped.
- **Severity:** P3.
- **Minimal correction:** replace the bare `tx.send(payload).await` with a cancellation-aware send (e.g. `send(...).cancel_with(cancel_token)`), returning `Err(payload)` on cancellation so the caller drops the control stream through its existing path at :669.

### C-2 — Promotion transport is discarded when the promotion cannot attach

- **Location:** `crates/culvert/src/server/reverse.rs:922-946`.
- **Execution sequence:** (1) Single-listener reverse client (`tunnel_id == None`) loses its control channel. (2) `take_idle_transport()` extracts a live `PooledTransport` from the coordinator (:923). (3) The promotion write times out at :932, or `sig_rx.event_sink()` yields `None` at :935. (4) `transport` goes out of scope at :947 with no `ReturnTransport`; the idle slot is refilled later by the normal replenisher, so no stale coordinator state remains.
- **Invariant affected:** none; the coordinator already considers the stream removed. The observable effect is one wasted pre-warmed stream and one extra dial.
- **Severity:** P3.
- **Minimal correction:** in the failure arms, send the still-live transport back through the coordinator's return path (or explicitly close it) before entering grace, matching the `ReturnTransport` pattern in `core/task.rs:535-545`.

### C-3 — Certificate watcher task handle is discarded

- **Location:** `crates/culvert/src/cert/watcher.rs:120-168`, `handle.spawn(...)` at :123.
- **Execution sequence:** (1) A resolver is created with a caller-owned token. (2) The spawned debounce task checks cancellation first (:135) and exits when that token is cancelled, which is the normal daemon shutdown path. (3) If a caller drops the watcher/resolver without cancelling the supplied token, the task remains alive until the token is cancelled or the runtime shuts down; its `JoinHandle` is not held by any owner.
- **Invariant affected:** none of the tunnel state machines; this is a task-ownership exception to the project's no-detach rule.
- **Severity:** P3.
- **Minimal correction:** retain the `JoinHandle` and await it in `Drop`/explicit shutdown, or derive and cancel a child token when `CertFileWatcher` is dropped so the discarded handle cannot outlive its owner.

## D. Positive findings

- **Poll hooks instead of branch futures.** `Frontend::poll_accept`, `TransportListener::poll_accept`, `ActiveStage::poll_drive`, and `ConnectingContext` request helpers are all `poll_*`/`poll_fn` APIs on retained objects. Recreating the outer `poll_fn` each iteration does not recreate an accept/connect operation, because the operation's state lives in the retained object.
- **Coordinator dials are structurally safe.** `DialDriver::in_flight` is a `FuturesUnordered` field (`core/coordinator.rs:379`), polled by a hook in the single `poll_fn` loop. No select branch can drop a dial; only `clear_on_stop()` on force stop does.
- **Explicit ownership handoff for pooled streams.** `Idle → Connecting` moves `PooledTransport` into the phase; `ExtractTransport` uses a oneshot whose `Err(Some(returned))` arm returns the stream (`core/task.rs:245-250`); unexpected `SupplyIdle` during another phase is returned synchronously (:279, :333). `request_transport` documents and implements dropped-receiver recovery in `engine.rs:292-307`.
- **Two-phase wire commit for control sends.** `SendCommitGate` separates "caller cancelled before commit" from "frame already serialized", and `PendingSessionGuard::drop` chooses immediate session removal vs bounded linger accordingly (`control/channel.rs:59-110`, `server/reverse.rs:162-179`). A completed result is therefore not silently lost to caller cancellation.
- **Listener accept loops restart correctly.** `transport/ws/listener.rs:171`, `transport/uds.rs:217`, and `transport/h3/listener.rs:301/420/660` construct accept futures inside select branches. These are restartable operations: no socket/stream exists until the branch wins, so dropping a pending accept loses no resource. This is the distinguishing case the generic "pin the future" prescription would have misclassified.
- **Bounded post-cancel drain.** WS/UDS/QUIC listener shutdowns drain their `JoinSet`s and upgrade queues (`ws/listener.rs:347-358`, `uds.rs:385-389`, `h3/listener.rs:634-641, 739`) instead of relying on a guessed timeout.
- **Graceful stop transitions are explicit.** `engine.rs:683-701` sends `Shutdown` to `Empty`/`Idle` and `Drain` to `Connecting`/`Active`. `Connecting` cancellation is documented in `DESIGN.md:615`; `Active` transitions through `Closing` with a derived budget. No cancellation leaves the coordinator and worker with contradictory job ownership.

## E. Test recommendations

1. **Repeated cancellation during `Pending`** — C-1: enqueue four reattach payloads, cancel the session token, and assert `try_reattach_grace_listener` returns within a bounded time and returns the payload for cleanup. Assert the reattach streams are closed, not leaked.
2. **Unrelated select branches win repeatedly** — drive a fake frontend whose `poll_accept` is always `Ready` while a directive stream is also always `Ready`; assert every accepted `IoChannel` reaches `Assign` and no `FrontendAccept` is dropped.
3. **Cancellation immediately before completion** — drive `Connecting` until `connect_fut` yields its `Active` stage, queue `Drain` in the same poll, and assert the resulting state is `RecycledToEmpty`/`GracefullyDrained` with no job left in `Connecting`, matching `DESIGN.md:615`.
4. **Cancellation during shutdown** — cancel the root token while `ClosingStage::run` is pending on flush; assert the task reports `ForceStopped` and the coordinator's `JoinSet` empties without a stale idle entry.
5. **Task cancellation during connection establishment** — cancel during WS TLS handshake, H3 `CONNECT` response, proxy handshake, and `connect_prewarmed` after `0xAC`; assert the peer observes EOF/reset and no session or pool slot remains registered.
6. **Repeated start/cancel/restart** — run 100 cycles of `request_pair` cancel-before-commit and cancel-after-commit; assert `pending_session_count() == 0` after each cycle and no lingering `PendingSessionGuard` task.
7. **Concurrent event and completion** — make `NewConnection` and `CancellationToken` ready in the same poll of `run_connected_session`; assert shutdown still occurs and no `OnDemand` job starts after the coordinator enters `Draining`.
8. **Promotion failure ownership** — C-2: force the promotion write to time out and assert the extracted pooled transport is either returned to the coordinator or explicitly closed, with `PoolStats` consistent with the number of live streams.
9. **Watcher ownership** — C-3: drop the resolver while the token is still live and assert the watcher task terminates; or assert the handle is awaited on drop. Also cancel while `on_reload()` is pending and assert the reload future is dropped.

All tests should assert observable invariants (session counts, pool stats, task states, peer EOF, bounded exit time), not merely absence of panic.

## F. Resolution (2026-12-01)

All three CONDITIONAL findings were fixed. The original findings above are kept verbatim as the audit record.

- **C-1 — fixed at `server/reverse.rs:531-548`.** `try_reattach_grace_listener` now waits on `tx.reserve().cancel_with(cancel_token)` instead of `tx.send(payload).await`. The `ReattachPayload` stays owned by the caller while the queue is full, so cancellation returns `Err(payload)` without dropping the control stream; channel closure still follows the `closed_flag` / `notified` path. Regression test: `tests/server.rs::grace_reattach_full_queue_observes_cancellation` fills the four slots, cancels the token, and asserts a bounded `Err` return.
- **C-2 — fixed at `server/reverse.rs:925-961`.** The event sink is checked before a pooled stream is extracted, so a missing sink no longer consumes a pre-warmed stream. If the `0xA6` write fails or times out, the stream is explicitly `shutdown()` under the same frame timeout instead of being handed back to the relay pool — the peer may already treat it as a signaling channel, so returning it to the idle pool would be incorrect.
- **C-3 — fixed at `cert/watcher.rs:45-219`.** The debounce task observes a child of the caller's token, and its `JoinHandle` is retained by `CertFileWatcher`. `shutdown()` cancels the child and awaits the handle; `Drop` only signals cancellation so a discarded resolver cannot leave an ownerless running task while the shared parent token stays live. The `on_reload()` future is now polled in a biased `select!` against the same cancellation, so cancellation propagates even after a reload starts. The built-in reloads (`cert/manager.rs`) are synchronous and atomically publish a fully parsed certificate/verifier, so cancelling their future leaves no partial state; the `spawn` contract documents that custom callbacks must uphold the same property. Regression tests: `shutdown_awaits_task_without_cancelling_parent_token`, `drop_signals_task_exit_without_cancelling_parent_token`, `shutdown_drops_pending_reload`, and `drop_cancels_pending_reload` assert task exit, an uncancelled parent token, and destruction of a pending reload future.

Verification: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` all pass (193 library tests).

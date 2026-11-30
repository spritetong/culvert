// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! Pure data-plane relay implementations decoupled from external cancellation tokens.
//! All comments and docstrings must be in English.

pub mod channel;
pub mod datagram_datagram;
pub mod datagram_queue;
pub mod datagram_stream;
pub mod direction;
pub mod duplex;

pub use channel::{ChannelClosing, ChannelRelay};
pub use datagram_datagram::{DatagramDatagramClosing, DatagramDatagramRelay};
pub use datagram_queue::DatagramQueue;
pub use datagram_stream::{DatagramStreamClosing, DatagramStreamRelay};
pub use direction::TransferDirection;
pub use duplex::{DuplexRelay, RelayClosing, RelayCounters};

/// Drives graceful-drain cleanup for a relay `ClosingStage`.
///
/// The caller owns the deadline: `IoTask` wraps `ClosingStage::run` in its own
/// timeout, so this helper only polls the drain state machine and propagates
/// genuine underlying I/O errors. It must never add a second, longer deadline.
pub(super) struct RelayDrain;

impl RelayDrain {
    pub(super) async fn run<R>(
        mut relay: Option<R>,
        reason: crate::core::state::CloseReason,
        mut poll_drain: impl FnMut(
            &mut R,
            &mut std::task::Context<'_>,
        )
            -> std::task::Poll<Result<(), crate::core::error::TaskError>>,
        sync_counters: impl FnOnce(&R),
    ) -> Result<(), crate::core::error::TaskError> {
        if matches!(reason, crate::core::state::CloseReason::GracefulDrain)
            && let Some(ref mut r) = relay
        {
            // Sync counters on drop as well so bytes flushed during drain are not
            // lost if the caller cancels this future on Closing budget overrun.
            let mut guard = std::mem::DropGuard::new(r, |r: &mut R| sync_counters(r));
            std::future::poll_fn(|cx| poll_drain(&mut **guard, cx)).await?;
        }
        drop(relay);
        Ok(())
    }
}

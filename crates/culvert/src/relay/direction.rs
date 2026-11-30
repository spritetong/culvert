// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! Directional transfer state machine for one half of a duplex byte relay.
//! All comments and docstrings must be in English.

use crate::io::stream::{StreamCaps, TunnelStream};
use bytes::{Buf, Bytes, BytesMut};
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio_util::io::poll_read_buf;

/// Buffered unidirectional transfer state between a reader and a writer stream.
pub struct TransferDirection {
    buffer: BytesMut,
    capacity: usize,
    in_flight_chunk: Option<Bytes>,
    chunk_pos: usize,
    read_done: bool,
    write_shutdown: bool,
    total_bytes: u64,
}

impl TransferDirection {
    /// Allocates a new transfer buffer of `capacity` bytes.
    pub fn new(capacity: usize) -> Self {
        Self {
            buffer: BytesMut::with_capacity(capacity),
            capacity,
            in_flight_chunk: None,
            chunk_pos: 0,
            read_done: false,
            write_shutdown: false,
            total_bytes: 0,
        }
    }

    /// Returns `true` if the source side has already reached EOF (or stopped reading).
    #[inline]
    pub fn is_read_done(&self) -> bool {
        self.read_done
    }

    /// Returns `true` when reading is finished, all buffered bytes are flushed, and
    /// write half-close has completed.
    #[inline]
    pub fn is_finished(&self) -> bool {
        self.read_done
            && self.buffer.is_empty()
            && self.in_flight_chunk.is_none()
            && self.write_shutdown
    }

    /// Returns `true` if there is any buffered payload waiting to be written.
    #[inline]
    pub fn has_buffered_data(&self) -> bool {
        self.in_flight_chunk.is_some() || !self.buffer.is_empty()
    }

    /// Returns the total number of bytes written in this direction.
    #[inline]
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Advances one poll step for this direction. Returns `Ok(true)` if any I/O progress occurred.
    pub fn poll_step(
        &mut self,
        cx: &mut Context<'_>,
        reader: &mut dyn TunnelStream,
        writer: &mut dyn TunnelStream,
        drain_only: bool,
        writer_caps: StreamCaps,
    ) -> Poll<io::Result<bool>> {
        let mut progress = false;

        if writer_caps.owned_write {
            while let Some(ref chunk) = self.in_flight_chunk {
                let to_write = if self.chunk_pos == 0 {
                    chunk.clone()
                } else {
                    chunk.slice(self.chunk_pos..)
                };

                match writer.poll_write_owned(cx, to_write) {
                    Poll::Ready(Ok(0)) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "writer returned zero bytes",
                        )));
                    }
                    Poll::Ready(Ok(n)) => {
                        self.chunk_pos += n;
                        self.total_bytes += n as u64;
                        progress = true;
                        if self.chunk_pos >= chunk.len() {
                            self.in_flight_chunk = None;
                            self.chunk_pos = 0;
                        }
                    }
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Pending => break,
                }
            }

            if !self.read_done && !drain_only && self.in_flight_chunk.is_none() {
                self.buffer.clear();
                if self.buffer.capacity() < self.capacity {
                    self.buffer.reserve(self.capacity);
                }
                match poll_read_buf(Pin::new(&mut *reader), cx, &mut self.buffer) {
                    Poll::Ready(Ok(0)) => {
                        self.read_done = true;
                        progress = true;
                    }
                    Poll::Ready(Ok(_)) => {
                        self.in_flight_chunk = Some(self.buffer.split().freeze());
                        self.chunk_pos = 0;
                        progress = true;
                    }
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Pending => {}
                }
            }
        } else {
            while !self.buffer.is_empty() {
                match Pin::new(&mut *writer).poll_write(cx, &self.buffer) {
                    Poll::Ready(Ok(0)) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "writer returned zero bytes",
                        )));
                    }
                    Poll::Ready(Ok(n)) => {
                        self.buffer.advance(n);
                        self.total_bytes += n as u64;
                        progress = true;
                    }
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Pending => break,
                }
            }

            if !self.read_done && !drain_only && self.buffer.is_empty() {
                if self.buffer.capacity() < self.capacity {
                    self.buffer.reserve(self.capacity);
                }
                match poll_read_buf(Pin::new(&mut *reader), cx, &mut self.buffer) {
                    Poll::Ready(Ok(0)) => {
                        self.read_done = true;
                        progress = true;
                    }
                    Poll::Ready(Ok(_)) => {
                        progress = true;
                    }
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Pending => {}
                }
            }
        }

        if drain_only {
            self.read_done = true;
        }

        let all_written = if writer_caps.owned_write {
            self.in_flight_chunk.is_none()
        } else {
            self.buffer.is_empty()
        };

        if self.read_done && all_written && !self.write_shutdown {
            match Pin::new(&mut *writer).poll_flush(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(err)) => {
                    tracing::debug!(error = %err, "Relay writer flush error during shutdown");
                }
                Poll::Pending => return Poll::Ready(Ok(progress)),
            }

            if writer_caps.half_close {
                match Pin::new(&mut *writer).poll_shutdown(cx) {
                    Poll::Ready(Ok(())) => {
                        self.write_shutdown = true;
                        progress = true;
                    }
                    Poll::Ready(Err(err)) => {
                        tracing::debug!(error = %err, "Relay writer shutdown error");
                        self.write_shutdown = true;
                        progress = true;
                    }
                    Poll::Pending => {}
                }
            } else {
                self.write_shutdown = true;
                progress = true;
            }
        }

        Poll::Ready(Ok(progress))
    }
}

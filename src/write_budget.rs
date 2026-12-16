// SPDX-License-Identifier: Apache-2.0
//! A CLIENT deadline bounds an entire attempt, including flush. A timed out
//! write may have advanced the stream. Preserve its accepted prefix exactly
//! once and only retry the remaining suffix (or a pending flush).
mod decision;

use nats_conf::Value;
use std::{
    io,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::io::{AsyncWrite, AsyncWriteExt};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum Policy {
    #[default]
    Default,
    Close,
    Retry,
}

impl Policy {
    pub(crate) fn parse(value: &Value) -> Result<Self, String> {
        match value {
            Value::String(s) if s == "default" => Ok(Self::Default),
            Value::String(s) if s == "close" => Ok(Self::Close),
            Value::String(s) if s == "retry" => Ok(Self::Retry),
            _ => Err("write_timeout must be 'default', 'close' or 'retry'".into()),
        }
    }

    pub(crate) fn label(self) -> Option<&'static str> {
        match self {
            Self::Default => None,
            Self::Close => Some("close"),
            Self::Retry => Some("retry"),
        }
    }
}

// The frame has already been charged by Client::send. The in-flight writer
// owns this charge, not the retry loop. A cancelled attempt does not own an
// independent cursor. Dropping the complete future also releases any unsent
// slice; bytes of later queued frames are never touched.
struct Frame<'a> {
    remaining: &'a [u8],
    pending: &'a AtomicUsize,
}

impl Drop for Frame<'_> {
    fn drop(&mut self) {
        if !self.remaining.is_empty() {
            self.pending
                .fetch_sub(self.remaining.len(), Ordering::Relaxed);
        }
    }
}

impl Frame<'_> {
    async fn attempt<W: AsyncWrite + Unpin>(&mut self, socket: &mut W) -> io::Result<()> {
        while !self.remaining.is_empty() {
            // AsyncWriteExt::write is cancellation-safe. Once a write reports
            // progress, advance the cursor without an intervening await.
            let written = socket.write(self.remaining).await?;
            if written == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            self.remaining = &self.remaining[written..];
            self.pending.fetch_sub(written, Ordering::Relaxed);
        }
        // Needed for framed WebSockets and buffered TLS. A second flush
        // attempt cannot re-encode a frame that was accepted in full.
        socket.flush().await
    }
}

/// Report each expired attempt once, not every pending poll. The observer can
/// veto a retry (e.g. the session has ended) but can never force one.
pub(crate) async fn send<W: AsyncWrite + Unpin>(
    socket: &mut W,
    bytes: &[u8],
    pending: &AtomicUsize,
    deadline: Duration,
    policy: Policy,
    mut expired: impl FnMut(bool) -> bool,
) -> io::Result<()> {
    let mut frame = Frame {
        remaining: bytes,
        pending,
    };
    loop {
        let start = frame.remaining.len();
        match tokio::time::timeout(deadline, frame.attempt(socket)).await {
            Ok(result) => return result,
            Err(_) => {
                let retry = decision::retry_after_deadline(
                    policy == Policy::Retry,
                    frame.remaining.len() < start,
                );
                let active = expired(retry);
                if !retry || !active {
                    return Err(io::ErrorKind::TimedOut.into());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        pin::Pin,
        rc::Rc,
        task::{Context, Poll},
    };

    const BODY: &[u8] = b"\xff\0AB\r\n12";
    const NEXT: usize = 11;
    const DEADLINE: Duration = Duration::from_secs(2);

    struct Writer {
        round: Rc<Cell<usize>>,
        capacity: Vec<usize>,
        accepted: Vec<u8>,
        flush_after: usize,
        fault: Option<io::ErrorKind>,
    }

    impl Writer {
        fn new(capacity: &[usize]) -> Self {
            Self {
                round: Rc::default(),
                capacity: capacity.to_vec(),
                accepted: vec![],
                flush_after: 0,
                fault: None,
            }
        }
    }

    impl AsyncWrite for Writer {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            if let Some(kind) = self.fault {
                return if kind == io::ErrorKind::WriteZero {
                    Poll::Ready(Ok(0))
                } else {
                    Poll::Ready(Err(kind.into()))
                };
            }
            let allowed = self.capacity[self.round.get()] - self.accepted.len();
            if allowed == 0 {
                return Poll::Pending;
            }
            let n = bytes.len().min(allowed);
            self.accepted.extend_from_slice(&bytes[..n]);
            Poll::Ready(Ok(n))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            if self.round.get() < self.flush_after {
                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            }
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    async fn exercise(
        mut writer: Writer,
        policy: Policy,
        active: bool,
        expected_calls: &[(bool, usize)],
        accepted: usize,
        error: Option<io::ErrorKind>,
    ) {
        let round = writer.round.clone();
        let pending = AtomicUsize::new(NEXT + BODY.len());
        let mut calls = vec![];
        let result = send(&mut writer, BODY, &pending, DEADLINE, policy, |retry| {
            calls.push((retry, pending.load(Ordering::Relaxed) - NEXT));
            round.set(calls.len());
            active
        })
        .await;
        assert_eq!(result.err().map(|e| e.kind()), error);
        assert_eq!(calls, expected_calls);
        assert_eq!(writer.accepted, BODY[..accepted]);
        assert_eq!(pending.load(Ordering::Relaxed), NEXT);
    }

    #[tokio::test(start_paused = true)]
    async fn retry_resumes_at_each_accepted_prefix_once() {
        exercise(
            Writer::new(&[2, 5, 8]),
            Policy::Retry,
            true,
            &[(true, 6), (true, 3)],
            8,
            None,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn zero_progress_is_local_to_the_latest_attempt() {
        exercise(
            Writer::new(&[2, 2]),
            Policy::Retry,
            true,
            &[(true, 6), (false, 6)],
            2,
            Some(io::ErrorKind::TimedOut),
        )
        .await;
        for mode in [Policy::Default, Policy::Close, Policy::Retry] {
            exercise(
                Writer::new(&[0]),
                mode,
                true,
                &[(false, 8)],
                0,
                Some(io::ErrorKind::TimedOut),
            )
            .await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn close_or_expired_session_never_resubmits() {
        for mode in [Policy::Default, Policy::Close] {
            exercise(
                Writer::new(&[2]),
                mode,
                true,
                &[(false, 6)],
                2,
                Some(io::ErrorKind::TimedOut),
            )
            .await;
        }
        exercise(
            Writer::new(&[2]),
            Policy::Retry,
            false,
            &[(true, 6)],
            2,
            Some(io::ErrorKind::TimedOut),
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn retry_of_a_pending_flush_cannot_reencode_a_frame() {
        for attempts in [1, 2] {
            let mut writer = Writer::new(&[8]);
            writer.flush_after = attempts;
            if attempts == 1 {
                exercise(writer, Policy::Retry, true, &[(true, 0)], 8, None).await;
            } else {
                exercise(
                    writer,
                    Policy::Retry,
                    true,
                    &[(true, 0), (false, 0)],
                    8,
                    Some(io::ErrorKind::TimedOut),
                )
                .await;
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn io_errors_are_not_timeouts() {
        for kind in [io::ErrorKind::WriteZero, io::ErrorKind::BrokenPipe] {
            let mut writer = Writer::new(&[0]);
            writer.fault = Some(kind);
            exercise(writer, Policy::Retry, true, &[], 0, Some(kind)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_drops_only_this_frame_and_emits_no_timeout() {
        let mut writer = Writer::new(&[3]);
        let pending = AtomicUsize::new(NEXT + BODY.len());
        let mut future = Box::pin(send(
            &mut writer,
            BODY,
            &pending,
            DEADLINE,
            Policy::Retry,
            |_| panic!("cancelled before timeout"),
        ));
        tokio::select! {
            biased;
            _ = &mut future => panic!("partial write must remain pending"),
            _ = tokio::task::yield_now() => (),
        }
        assert_eq!(pending.load(Ordering::Relaxed), NEXT + 5);
        drop(future);
        assert_eq!(writer.accepted, BODY[..3]);
        assert_eq!(pending.load(Ordering::Relaxed), NEXT);
    }
}

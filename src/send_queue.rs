//! Per-client, single-writer delivery queue accounting. Each enqueued frame
//! costs two units until picked up by the writer, then one until its write
//! completes or is canceled. A single atomic load gives a coherent snapshot.
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
pub(crate) struct SendQueue(AtomicUsize);
pub(crate) struct Write<'a>(&'a SendQueue);

impl SendQueue {
    pub(crate) fn enqueue(&self) {
        self.0.fetch_add(2, Ordering::Relaxed);
    }
    pub(crate) fn rejected(&self) {
        self.0.fetch_sub(2, Ordering::Relaxed);
    }
    pub(crate) fn begin_write(&self) -> Write<'_> {
        let old = self.0.fetch_sub(1, Ordering::Relaxed);
        debug_assert!(old >= 2 && old & 1 == 0, "one queue writer at a time");
        Write(self)
    }
    pub(crate) fn snapshot(&self) -> (usize, usize) {
        let state = self.0.load(Ordering::Relaxed);
        (state >> 1, state & 1)
    }
}
impl Drop for Write<'_> {
    fn drop(&mut self) {
        self.0 .0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_pending_rejection_and_cancellation_are_distinct() {
        let queue = SendQueue::default();
        assert_eq!(queue.snapshot(), (0, 0));
        queue.enqueue();
        queue.enqueue();
        let write = queue.begin_write();
        assert_eq!(queue.snapshot(), (1, 1));
        queue.enqueue();
        queue.rejected();
        assert_eq!(queue.snapshot(), (1, 1));
        drop(write);
        assert_eq!(queue.snapshot(), (1, 0));
        drop(queue.begin_write());
        assert_eq!(queue.snapshot(), (0, 0));
    }
}

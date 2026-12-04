use std::sync::Mutex;
use tokio::sync::{oneshot, Notify};
use tokio::time::Instant;

/// Local writer evidence. A refusal proves no native call started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteResult {
    Refused,
    HandedOff,
    Uncertain,
}

/// The settled outcome of one frame, stamped with when the writer recorded
/// it: a handoff that landed after a caller's deadline stays late even when
/// the receipt is polled first, and an on-time result stays on time when the
/// caller reads it late.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WriteReceipt {
    pub result: WriteResult,
    pub completed_at: Instant,
}

impl WriteReceipt {
    fn at(result: WriteResult) -> Self {
        Self { result, completed_at: Instant::now() }
    }
}

/// A radio writer can report its local write/notify result to a tracked send.
pub(crate) struct WriteFrame {
    pub data: Vec<u8>,
    pub prefer_response: bool,
    result: Option<oneshot::Sender<WriteReceipt>>,
}

impl WriteFrame {
    pub fn untracked(data: Vec<u8>) -> Self {
        Self { data, prefer_response: false, result: None }
    }

    pub fn tracked(data: Vec<u8>) -> (Self, oneshot::Receiver<WriteReceipt>) {
        let (tx, rx) = oneshot::channel();
        (Self { data, prefer_response: false, result: Some(tx) }, rx)
    }

    /// A timed-out or cancelled receipt no longer owns a queued attempt.
    /// Once the native operation starts, it may still complete; callers must
    /// continue treating a missing receipt as uncertain.
    pub fn abandoned(&self) -> bool {
        self.result.as_ref().is_some_and(oneshot::Sender::is_closed)
    }

    pub fn complete(self, handed_off: bool) {
        self.finish(if handed_off { WriteResult::HandedOff } else { WriteResult::Uncertain });
    }

    pub fn refuse(self) {
        self.finish(WriteResult::Refused);
    }

    fn finish(self, evidence: WriteResult) {
        if let Some(result) = self.result {
            let _ = result.send(WriteReceipt::at(evidence));
        }
    }
}

/// One admission boundary shared by all native writers. A permit covers the
/// entire frame, including retries and chunks, not just queue insertion.
#[derive(Default)]
pub(crate) struct WriteFence {
    state: Mutex<(bool, usize)>,
    settled: Notify,
}

impl WriteFence {
    pub fn enter(&self) -> Option<WritePermit<'_>> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.0 {
            return None;
        }
        state.1 += 1;
        Some(WritePermit(self))
    }

    pub fn is_closed(&self) -> bool {
        self.state.lock().unwrap_or_else(|p| p.into_inner()).0
    }

    pub fn close(&self) {
        self.state.lock().unwrap_or_else(|p| p.into_inner()).0 = true;
    }

    /// The caller owns its shutdown deadline.
    pub async fn wait_settled(&self) {
        loop {
            let notified = self.settled.notified();
            if self.state.lock().unwrap_or_else(|p| p.into_inner()).1 == 0 {
                return;
            }
            notified.await;
        }
    }
}

pub(crate) struct WritePermit<'a>(&'a WriteFence);

impl Drop for WritePermit<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
        state.1 -= 1;
        if state.0 && state.1 == 0 {
            self.0.settled.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn abandoned_receipts_do_not_own_queued_frames() {
        let (frame, receipt) = WriteFrame::tracked(vec![1]);
        assert!(!frame.abandoned());
        drop(receipt);
        assert!(frame.abandoned());
        assert!(!WriteFrame::untracked(vec![1]).abandoned());
    }

    #[tokio::test]
    async fn the_last_write_wakes_every_shutdown_waiter() {
        let fence = WriteFence::default();
        let permit = fence.enter().unwrap();
        fence.close();
        let first = fence.wait_settled();
        let second = fence.wait_settled();
        tokio::pin!(first, second);
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());

        drop(permit);

        assert!(futures::poll!(&mut first).is_ready());
        assert!(futures::poll!(&mut second).is_ready());
    }

    #[tokio::test]
    async fn closing_refuses_new_frames_and_waits_for_accepted_work() {
        let fence = WriteFence::default();
        let permit = fence.enter().unwrap();
        fence.close();
        assert!(fence.enter().is_none());
        assert!(tokio::time::timeout(Duration::from_millis(10), fence.wait_settled()).await.is_err());
        drop(permit);
        tokio::time::timeout(Duration::from_secs(1), fence.wait_settled()).await.unwrap();
    }
}

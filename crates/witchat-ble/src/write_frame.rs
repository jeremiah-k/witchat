use std::sync::Mutex;
use tokio::sync::{oneshot, Notify};

/// A radio writer can report its local write/notify result to a tracked send.
pub(crate) struct WriteFrame {
    pub data: Vec<u8>,
    result: Option<oneshot::Sender<bool>>,
}

impl WriteFrame {
    pub fn untracked(data: Vec<u8>) -> Self {
        Self { data, result: None }
    }

    pub fn tracked(data: Vec<u8>) -> (Self, oneshot::Receiver<bool>) {
        let (tx, rx) = oneshot::channel();
        (Self { data, result: Some(tx) }, rx)
    }

    pub fn complete(self, handed_off: bool) {
        if let Some(result) = self.result {
            let _ = result.send(handed_off);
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

    /// Only one headless shutdown owner waits. The caller owns its deadline.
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
            self.0.settled.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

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

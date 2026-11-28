use tokio::sync::oneshot;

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

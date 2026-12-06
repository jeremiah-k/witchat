//! Linearize native start against expiration of a tracked frame.
#[cfg(target_os = "linux")]
use std::io;
use std::sync::Mutex;

const QUEUED: u8 = 0;
const STARTED: u8 = 1;
const CANCELLED: u8 = 2;

pub(crate) struct Admission(Mutex<u8>);

impl Default for Admission {
    fn default() -> Self {
        Self(Mutex::new(QUEUED))
    }
}

impl Admission {
    pub(crate) fn start(&self) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if *state == CANCELLED {
            return false;
        }
        *state = STARTED;
        true
    }

    /// True means no native call could have started and none may start later.
    pub(crate) fn cancel_before_start(&self) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if *state == STARTED {
            return false;
        }
        *state = CANCELLED;
        true
    }

    pub(crate) fn started(&self) -> bool {
        *self.0.lock().unwrap_or_else(|p| p.into_inner()) == STARTED
    }

    /// A nonblocking datagram has no outstanding native operation after
    /// WouldBlock. Serialize the syscall with cancellation so that a caller
    /// cannot classify a failed readiness probe as an uncertain handoff.
    #[cfg(target_os = "linux")]
    pub(crate) fn datagram(&self, send: impl FnOnce() -> io::Result<()>) -> io::Result<Option<()>> {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if *state == CANCELLED {
            return Ok(None);
        }
        let result = send();
        if !matches!(&result, Err(err) if err.kind() == io::ErrorKind::WouldBlock) {
            *state = STARTED;
        }
        result.map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_prevents_all_later_starts() {
        let admission = Admission::default();
        assert!(admission.cancel_before_start());
        assert!(!admission.start());
        assert!(!admission.started());
    }

    #[test]
    fn started_work_cannot_be_reported_as_never_started() {
        let admission = Admission::default();
        assert!(admission.start());
        assert!(!admission.cancel_before_start());
        assert!(admission.started());
    }

    #[test]
    fn racing_start_and_cancel_have_exactly_one_winner() {
        for _ in 0..128 {
            let admission = Admission::default();
            std::thread::scope(|scope| {
                let start = scope.spawn(|| admission.start());
                let cancel = admission.cancel_before_start();
                assert_ne!(start.join().unwrap(), cancel);
            });
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn would_block_leaves_the_frame_cancellable() {
    let admission = Admission::default();
    assert_eq!(
        admission.datagram(|| Err(io::ErrorKind::WouldBlock.into())).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert!(admission.cancel_before_start());
    assert_eq!(admission.datagram(|| panic!("cancelled frame must not submit")).unwrap(), None);
    let admission = Admission::default();
    assert_eq!(admission.datagram(|| Ok(())).unwrap(), Some(()));
    assert!(!admission.cancel_before_start());
}

//! Linearize native start against expiration of a tracked frame.
#[cfg(target_os = "linux")]
use std::io;
use std::sync::Mutex;
use tokio::time::Instant;

const QUEUED: u8 = 0;
const STARTED: u8 = 1;
const CANCELLED: u8 = 2;

pub(crate) struct Admission {
    state: Mutex<u8>,
    deadline: Option<Instant>,
}

impl Default for Admission {
    fn default() -> Self {
        Self { state: Mutex::new(QUEUED), deadline: None }
    }
}

impl Admission {
    /// The tracked frame's own deadline, checked under the state lock so a
    /// writer that paused after `WriteFrame`'s pre-check cannot start native
    /// work after its caller's deadline passed.
    pub(crate) fn until(deadline: Instant) -> Self {
        Self { state: Mutex::new(QUEUED), deadline: Some(deadline) }
    }

    fn expired(&self) -> bool {
        self.deadline.is_some_and(|deadline| Instant::now() >= deadline)
    }

    pub(crate) fn start(&self) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if *state == CANCELLED || self.expired() {
            return false;
        }
        *state = STARTED;
        true
    }

    /// True means no native call could have started and none may start later.
    pub(crate) fn cancel_before_start(&self) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if *state == STARTED {
            return false;
        }
        *state = CANCELLED;
        true
    }

    pub(crate) fn started(&self) -> bool {
        *self.state.lock().unwrap_or_else(|p| p.into_inner()) == STARTED
    }

    /// A nonblocking datagram has no outstanding native operation after
    /// WouldBlock. Serialize the syscall with cancellation so that a caller
    /// cannot classify a failed readiness probe as an uncertain handoff.
    #[cfg(target_os = "linux")]
    pub(crate) fn datagram(&self, send: impl FnOnce() -> io::Result<()>) -> io::Result<Option<()>> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if *state == CANCELLED || self.expired() {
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
    use std::time::Duration;

    #[test]
    fn cancellation_prevents_all_later_starts() {
        let admission = Admission::default();
        assert!(admission.cancel_before_start());
        assert!(!admission.start());
        assert!(!admission.started());
    }

    #[test]
    fn an_expired_deadline_refuses_a_late_start() {
        let admission = Admission::until(Instant::now());
        assert!(!admission.start(), "native work must not start after the caller's deadline");
        assert!(admission.cancel_before_start(), "nothing started, so the caller keeps its retry");
        let admission = Admission::until(Instant::now() + Duration::from_secs(30));
        assert!(admission.start());
        assert!(!admission.cancel_before_start());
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

#[cfg(all(test, target_os = "linux"))]
#[test]
fn an_expired_deadline_submits_no_datagram() {
    let admission = Admission::until(Instant::now());
    assert_eq!(admission.datagram(|| panic!("expired frame must not submit")).unwrap(), None);
    assert!(admission.cancel_before_start());
}

//! Linearize native start against expiration of a tracked frame.
use std::sync::atomic::{AtomicU8, Ordering};

const QUEUED: u8 = 0;
const STARTED: u8 = 1;
const CANCELLED: u8 = 2;

#[derive(Default)]
pub(crate) struct Admission(AtomicU8);

impl Admission {
    pub(crate) fn start(&self) -> bool {
        match self.0.compare_exchange(QUEUED, STARTED, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) | Err(STARTED) => true,
            Err(_) => false,
        }
    }

    /// True means no native call could have started and none may start later.
    pub(crate) fn cancel_before_start(&self) -> bool {
        match self.0.compare_exchange(QUEUED, CANCELLED, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) | Err(CANCELLED) => true,
            Err(_) => false,
        }
    }

    pub(crate) fn started(&self) -> bool {
        self.0.load(Ordering::Acquire) == STARTED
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

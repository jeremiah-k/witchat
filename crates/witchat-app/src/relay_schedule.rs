//! Relays held back by a short random delay (iOS `RelayController`), so
//! neighbors who heard the same packet do not all repeat it at once, and a
//! copy relayed by someone else first can make ours unnecessary.

use std::collections::HashMap;
use std::future::Future;
use std::time::Duration;

use tokio::task::AbortHandle;

/// iOS keeps at most this many relays waiting.
const MAX_PENDING: usize = 512;

#[derive(Default)]
pub struct RelaySchedule {
    pending: HashMap<String, AbortHandle>,
    /// Waiting relays dropped because a neighbor's copy reached us first.
    pub cancelled: u64,
}

impl RelaySchedule {
    /// Run `relay` after `delay` unless [`cancel`](Self::cancel) is called for `key` first.
    pub fn schedule<F>(&mut self, key: String, delay: Duration, relay: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.pending.retain(|_, task| !task.is_finished());
        if self.pending.len() >= MAX_PENDING {
            // At capacity the waiting set is reset; abort what it held so no
            // evicted relay keeps running outside the map that `clear` drains.
            for (_, task) in self.pending.drain() {
                task.abort();
            }
        }
        let task = tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            relay.await;
        });
        if let Some(older) = self.pending.insert(key, task.abort_handle()) {
            older.abort();
        }
    }

    /// Drop the waiting relay for `key`; true if one was still waiting.
    pub fn cancel(&mut self, key: &str) -> bool {
        let Some(task) = self.pending.remove(key) else { return false };
        let waiting = !task.is_finished();
        task.abort();
        if waiting {
            self.cancelled += 1;
        }
        waiting
    }

    /// Abort every waiting relay; returns how many were still waiting.
    pub fn clear(&mut self) -> usize {
        let mut waiting = 0;
        for (_, task) in self.pending.drain() {
            if !task.is_finished() {
                waiting += 1;
            }
            task.abort();
        }
        self.cancelled += waiting as u64;
        waiting
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    fn counter(sent: &Arc<AtomicUsize>) -> impl Future<Output = ()> + Send + 'static {
        let sent = sent.clone();
        async move {
            sent.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn a_duplicate_before_the_delay_cancels_the_relay() {
        let sent = Arc::new(AtomicUsize::new(0));
        let mut schedule = RelaySchedule::default();
        schedule.schedule("a".into(), Duration::from_millis(20), counter(&sent));
        schedule.schedule("b".into(), Duration::from_millis(20), counter(&sent));
        assert!(schedule.cancel("a"));
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(sent.load(Ordering::SeqCst), 1);
        assert_eq!(schedule.cancelled, 1);
        assert!(!schedule.cancel("b"), "already sent");
        assert_eq!(schedule.cancelled, 1);
    }

    #[tokio::test]
    async fn clear_stops_every_waiting_relay() {
        let sent = Arc::new(AtomicUsize::new(0));
        let mut schedule = RelaySchedule::default();
        schedule.schedule("a".into(), Duration::from_millis(20), counter(&sent));
        schedule.schedule("b".into(), Duration::from_millis(20), counter(&sent));
        assert_eq!(schedule.clear(), 2, "both were still waiting");
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(sent.load(Ordering::SeqCst), 0, "cleared relays never run");
        assert_eq!(schedule.clear(), 0, "nothing left to cancel");
    }

    #[tokio::test]
    async fn a_capacity_reset_aborts_the_evicted_relays() {
        let sent = Arc::new(AtomicUsize::new(0));
        let mut schedule = RelaySchedule::default();
        for i in 0..MAX_PENDING {
            schedule.schedule(format!("k{i}"), Duration::from_secs(60), counter(&sent));
        }
        assert_eq!(schedule.pending.len(), MAX_PENDING);
        // One more at capacity resets the waiting set; the evicted tasks must
        // be stopped, not left to relay untracked.
        schedule.schedule("over".into(), Duration::from_millis(20), counter(&sent));
        assert_eq!(schedule.pending.len(), 1);
        assert_eq!(schedule.clear(), 1, "only the surviving relay is still reachable");
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(sent.load(Ordering::SeqCst), 0, "no relay survived untracked");
    }
}

//! Tracking for blocking native calls whose thread may outlive the
//! caller's bounded wait. A timed-out wait proves nothing about the OS
//! operation: its thread keeps running. The registry keeps every spawned
//! call registered until its thread returns, so a shutdown report refuses
//! confirmed census negatives while one may still be outstanding, and a
//! repeated call never starts a second blocking task beside the first
//! unnoticed one.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

/// What one tracked blocking call reported.
#[cfg_attr(not(windows), allow(dead_code))]
pub(crate) enum NativeOutcome<T> {
    /// The closure returned.
    Done(T),
    /// The closure panicked; the text is the join error's display.
    Panic(String),
}

/// A handle to one tracked blocking call. Shareable: every waiter observes
/// the same outcome, and the registry entry lives until the thread
/// returned, whoever is waiting.
#[cfg_attr(not(windows), allow(dead_code))]
pub(crate) struct NativeTask<T> {
    settlement: Arc<Settlement>,
    outcome: Arc<StdMutex<Option<Arc<NativeOutcome<T>>>>>,
}

impl<T> Clone for NativeTask<T> {
    fn clone(&self) -> Self {
        Self { settlement: Arc::clone(&self.settlement), outcome: Arc::clone(&self.outcome) }
    }
}

/// The verdict of one bounded [`NativeTask::wait`].
#[cfg_attr(not(windows), allow(dead_code))]
pub(crate) enum NativeWait<T> {
    /// The thread returned within the bound.
    Settled(Arc<NativeOutcome<T>>),
    /// The bound elapsed while the thread was still running. The task stays
    /// registered until the thread returns.
    TimedOut,
}

impl<T> NativeTask<T> {
    /// Await the outcome within `bound`.
    #[cfg_attr(not(windows), allow(dead_code))]
    pub(crate) async fn wait(&self, bound: Duration) -> NativeWait<T> {
        match tokio::time::timeout(bound, self.settlement.settled()).await {
            Ok(()) => match self.outcome.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
                // Settlement is recorded only after the outcome is stored.
                Some(outcome) => NativeWait::Settled(Arc::clone(outcome)),
                None => panic!("a settled native task has no outcome"),
            },
            Err(_) => NativeWait::TimedOut,
        }
    }

    /// Resolves once the thread returned; a result another waiter already
    /// observed is not handed out again here.
    #[cfg_attr(not(windows), allow(dead_code))]
    pub(crate) async fn settled(&self) {
        self.settlement.settled().await;
    }

    #[cfg_attr(not(windows), allow(dead_code))]
    pub(crate) fn is_settled(&self) -> bool {
        self.settlement.is_settled()
    }
}

/// Settlement state shared between the registry, the completing task and
/// every waiting handle.
struct Settlement {
    settled: AtomicBool,
    watch: tokio::sync::watch::Sender<bool>,
}

impl Settlement {
    fn settle(&self) {
        self.settled.store(true, Ordering::Release);
        self.watch.send_replace(true);
    }

    fn is_settled(&self) -> bool {
        self.settled.load(Ordering::Acquire)
    }

    async fn settled(&self) {
        let mut watcher = self.watch.subscribe();
        if *watcher.borrow_and_update() {
            return;
        }
        let _ = watcher.changed().await;
    }
}

/// The registry behind [`crate::central::BleCentral`]: every blocking
/// native call is registered until its thread returned.
#[derive(Default)]
pub(crate) struct NativeTasks {
    entries: Arc<Entries>,
}

#[derive(Default)]
struct Entries {
    outstanding: StdMutex<HashMap<u64, Arc<Settlement>>>,
    next_id: AtomicU64,
}

impl NativeTasks {
    /// How many registered calls have threads that have not returned.
    pub(crate) fn outstanding(&self) -> usize {
        self.entries.outstanding.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    /// Run `work` on the blocking pool under the registry. The entry is
    /// removed exactly when the thread returned, whoever is waiting. The
    /// result is shared by reference with every waiter, hence `Sync`.
    #[cfg_attr(not(windows), allow(dead_code))]
    pub(crate) fn spawn<T, F>(&self, work: F) -> NativeTask<T>
    where
        T: Send + Sync + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let id = self.entries.next_id.fetch_add(1, Ordering::Relaxed);
        let settlement =
            Arc::new(Settlement { settled: AtomicBool::new(false), watch: tokio::sync::watch::channel(false).0 });
        let outcome: Arc<StdMutex<Option<Arc<NativeOutcome<T>>>>> = Default::default();
        self.entries.outstanding.lock().unwrap_or_else(|p| p.into_inner()).insert(id, Arc::clone(&settlement));
        let registry = Arc::clone(&self.entries);
        let slot = Arc::clone(&outcome);
        let finished = Arc::clone(&settlement);
        let handle = tokio::task::spawn_blocking(work);
        tokio::spawn(async move {
            let reported = match handle.await {
                Ok(value) => NativeOutcome::Done(value),
                Err(err) => NativeOutcome::Panic(err.to_string()),
            };
            *slot.lock().unwrap_or_else(|p| p.into_inner()) = Some(Arc::new(reported));
            finished.settle();
            registry.outstanding.lock().unwrap_or_else(|p| p.into_inner()).remove(&id);
        });
        NativeTask { settlement, outcome }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc as std_mpsc;

    /// A parked thread can never settle, so a short bound is a
    /// deterministic timeout without a fixed sleep.
    const PARKED: Duration = Duration::from_millis(50);

    #[tokio::test]
    async fn a_timed_out_task_stays_outstanding_until_its_thread_returns() {
        let tasks = NativeTasks::default();
        let (release, gate) = std_mpsc::channel::<()>();
        let task = tasks.spawn(move || {
            let _ = gate.recv();
            41u32
        });
        assert_eq!(tasks.outstanding(), 1);
        assert!(
            matches!(task.wait(PARKED).await, NativeWait::TimedOut),
            "the bound elapses while the thread is parked"
        );
        assert_eq!(tasks.outstanding(), 1, "a timed-out task stays registered");
        drop(release);
        task.settled().await;
        assert_eq!(tasks.outstanding(), 0, "the entry leaves the registry when the thread returned");
        assert!(task.is_settled());
    }

    #[tokio::test]
    async fn a_second_waiter_observes_the_same_result() {
        let tasks = NativeTasks::default();
        let task = tasks.spawn(|| 7u32);
        task.settled().await;
        for _ in 0..2 {
            match task.wait(PARKED).await {
                NativeWait::Settled(outcome) => assert!(matches!(&*outcome, NativeOutcome::Done(7))),
                NativeWait::TimedOut => panic!("a settled task answers within any bound"),
            }
        }
    }

    #[tokio::test]
    async fn a_panicking_task_reports_the_panic_and_leaves_the_registry() {
        let tasks = NativeTasks::default();
        let task = tasks.spawn(|| -> u32 { panic!("the native call crashed") });
        task.settled().await;
        assert_eq!(tasks.outstanding(), 0);
        match task.wait(PARKED).await {
            NativeWait::Settled(outcome) => assert!(matches!(&*outcome, NativeOutcome::Panic(_))),
            NativeWait::TimedOut => panic!("a settled task answers within any bound"),
        }
    }
}

//! Conservative capacity evidence for a notification socket that may fan out.
use std::collections::HashMap;
use std::hash::Hash;

/// A write observed before the ATT MTU exchange: `bluez_server::write_capacity`
/// of the default 23-byte MTU. Only this pre-exchange observation may be
/// replaced by the acquiring socket's own capacity; every other observation
/// stays a lower bound. `write_capacity_matches_the_acquired_socket_derivation`
/// pins the two derivations together.
pub(crate) const PRE_EXCHANGE_WRITE_CAPACITY: usize = 18;

pub(crate) struct CapacityLedger<A> {
    entries: HashMap<A, (u64, usize, bool)>,
    revision: u64,
    limit: usize,
    overflow_min: usize,
}

impl<A: Copy + Eq + Hash> CapacityLedger<A> {
    pub(crate) fn new(limit: usize) -> Self {
        Self { entries: HashMap::new(), revision: 0, limit, overflow_min: usize::MAX }
    }

    /// Later observations may lower a limit. Only a matching disconnect
    /// observation can forget it: socket closure is not connection closure.
    /// Overflow preserves the lost minimum for the owner's lifetime.
    pub(crate) fn observe(&mut self, address: A, capacity: usize) -> bool {
        self.record(address, capacity, false)
    }

    pub(crate) fn acquire(&mut self, address: A, capacity: usize) -> bool {
        self.record(address, capacity, true)
    }

    fn record(&mut self, address: A, capacity: usize, acquired: bool) -> bool {
        self.revision += 1;
        if let Some(entry) = self.entries.get_mut(&address) {
            // Replace only pre-exchange write evidence for the acquiring
            // peer. Other observations, and all prior socket ceilings, stay.
            let bound = if acquired && !entry.2 && entry.1 == PRE_EXCHANGE_WRITE_CAPACITY {
                capacity
            } else {
                entry.1.min(capacity)
            };
            *entry = (self.revision, bound, entry.2 || acquired);
        } else if self.entries.len() < self.limit {
            self.entries.insert(address, (self.revision, capacity, acquired));
        } else {
            self.overflow_min = self.overflow_min.min(capacity);
            return true;
        }
        false
    }

    pub(crate) fn bound(&self) -> usize {
        self.entries.values().map(|(_, capacity, _)| *capacity).min().unwrap_or(usize::MAX).min(self.overflow_min)
    }

    pub(crate) fn snapshot(&self) -> Vec<(A, u64)> {
        self.entries.iter().map(|(&address, &(revision, _, _))| (address, revision)).collect()
    }

    pub(crate) fn remove_if_current(&mut self, address: A, revision: u64) -> bool {
        if self.entries.get(&address).is_some_and(|entry| entry.0 == revision) {
            self.entries.remove(&address);
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_capacity_reobservation_invalidates_an_old_disconnect() {
        let mut ledger = CapacityLedger::new(2);
        ledger.observe(1, 180);
        let revision = ledger.snapshot()[0].1;
        ledger.observe(1, 180);
        assert!(!ledger.remove_if_current(1, revision));
        assert_eq!(ledger.bound(), 180);
        assert!(ledger.remove_if_current(1, ledger.snapshot()[0].1));
        assert_eq!(ledger.bound(), usize::MAX);
    }

    #[test]
    fn overflow_constraint_survives_healing_other_entries() {
        let mut ledger = CapacityLedger::new(1);
        assert!(!ledger.observe(1, 64));
        assert!(ledger.observe(2, 180));
        assert!(ledger.observe(3, 512));
        assert!(ledger.remove_if_current(1, ledger.snapshot()[0].1));
        assert_eq!(ledger.bound(), 180);
        assert!(!ledger.observe(4, 512));
        assert_eq!(ledger.bound(), 180);
    }

    #[test]
    fn below_packet_minimum_and_reobserved_limits_are_not_raised() {
        let mut ledger = CapacityLedger::new(2);
        ledger.observe(1, 18);
        ledger.observe(1, 512);
        ledger.observe(2, 180);
        assert_eq!(ledger.bound(), 18);
    }
}

#[cfg(test)]
#[test]
fn acquisition_replaces_only_its_own_pre_exchange_write() {
    let mut ledger = CapacityLedger::new(3);
    ledger.observe(1, 18);
    ledger.observe(2, 18);
    ledger.acquire(1, 180);
    assert_eq!(ledger.bound(), 18);
    ledger.acquire(2, 512);
    assert_eq!(ledger.bound(), 180);
    ledger.acquire(1, 512);
    assert_eq!(ledger.bound(), 180);
}

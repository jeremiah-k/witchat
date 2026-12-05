//! Conservative capacity evidence for a notification socket that may fan out.
use std::collections::HashMap;
use std::hash::Hash;

pub(crate) struct CapacityLedger<A> {
    entries: HashMap<A, (u64, usize)>,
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
        self.revision += 1;
        if let Some(entry) = self.entries.get_mut(&address) {
            *entry = (self.revision, entry.1.min(capacity));
        } else if self.entries.len() < self.limit {
            self.entries.insert(address, (self.revision, capacity));
        } else {
            self.overflow_min = self.overflow_min.min(capacity);
            return true;
        }
        false
    }

    pub(crate) fn bound(&self) -> usize {
        self.entries.values().map(|(_, capacity)| *capacity).min().unwrap_or(usize::MAX).min(self.overflow_min)
    }

    pub(crate) fn snapshot(&self) -> Vec<(A, u64)> {
        self.entries.iter().map(|(&address, &(revision, _))| (address, revision)).collect()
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

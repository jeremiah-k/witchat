//! Conservative capacity evidence for a notification socket that may fan out.
use std::collections::HashMap;
use std::hash::Hash;

/// A write observed before the ATT MTU exchange: `bluez_server::write_capacity`
/// of the default 23-byte MTU. Acquisition replaces this observation with the
/// socket's own capacity, because it says nothing about what the socket can
/// carry. `write_capacity_matches_the_acquired_socket_derivation` pins the two
/// derivations together.
pub(crate) const PRE_EXCHANGE_WRITE_CAPACITY: usize = 18;

/// One address's capacity evidence for a socket that may serve other phones.
#[derive(Clone, Copy)]
struct Entry {
    revision: u64,
    /// Smallest capacity from evidence other than a pre-exchange write.
    negotiated: Option<usize>,
    /// A write observed before the ATT MTU exchange.
    pre_exchange: bool,
    /// The socket's own capacity was recorded, so later pre-exchange writes
    /// for this address are stale.
    acquired: bool,
}

impl Entry {
    fn capacity(&self) -> usize {
        let default = self.pre_exchange.then_some(PRE_EXCHANGE_WRITE_CAPACITY);
        [self.negotiated, default].into_iter().flatten().min().unwrap_or(usize::MAX)
    }
}

pub(crate) struct CapacityLedger<A> {
    entries: HashMap<A, Entry>,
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
        // A pre-exchange write observed after the address's socket reported
        // its own capacity carries no information the acquisition has not
        // already replaced. Ignore it without touching the entry, so the
        // revision a disconnect observation snapshotted stays current.
        if !acquired
            && capacity == PRE_EXCHANGE_WRITE_CAPACITY
            && self.entries.get(&address).is_some_and(|entry| entry.acquired)
        {
            return false;
        }
        self.revision += 1;
        let pre_exchange = !acquired && capacity == PRE_EXCHANGE_WRITE_CAPACITY;
        if let Some(entry) = self.entries.get_mut(&address) {
            entry.revision = self.revision;
            if acquired {
                // The socket's own capacity replaces only the pre-exchange
                // observation. Negotiated write evidence stays a lower bound.
                entry.acquired = true;
                entry.pre_exchange = false;
                entry.negotiated = Some(entry.negotiated.map_or(capacity, |current| current.min(capacity)));
            } else if pre_exchange {
                entry.pre_exchange = true;
            } else {
                entry.negotiated = Some(entry.negotiated.map_or(capacity, |current| current.min(capacity)));
            }
        } else if self.entries.len() < self.limit {
            self.entries.insert(
                address,
                Entry {
                    revision: self.revision,
                    negotiated: (!pre_exchange).then_some(capacity),
                    pre_exchange,
                    acquired,
                },
            );
        } else {
            self.overflow_min = self.overflow_min.min(capacity);
            return true;
        }
        false
    }

    pub(crate) fn bound(&self) -> usize {
        self.entries.values().map(Entry::capacity).min().unwrap_or(usize::MAX).min(self.overflow_min)
    }

    pub(crate) fn snapshot(&self) -> Vec<(A, u64)> {
        self.entries.iter().map(|(&address, entry)| (address, entry.revision)).collect()
    }

    pub(crate) fn remove_if_current(&mut self, address: A, revision: u64) -> bool {
        if self.entries.get(&address).is_some_and(|entry| entry.revision == revision) {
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
    fn a_pre_exchange_write_after_acquisition_is_stale_and_leaves_the_entry_untouched() {
        let mut ledger = CapacityLedger::new(2);
        ledger.acquire(1, 180);
        let revision = ledger.snapshot()[0].1;
        ledger.observe(1, PRE_EXCHANGE_WRITE_CAPACITY);
        assert_eq!(ledger.bound(), 180, "the acquired socket already replaced the default");
        assert!(
            ledger.remove_if_current(1, revision),
            "a stale write must not rewrite the revision a disconnect snapshotted"
        );
        assert_eq!(ledger.bound(), usize::MAX);
    }

    #[test]
    fn a_fresh_entry_after_removal_observes_pre_exchange_writes_again() {
        let mut ledger = CapacityLedger::new(2);
        ledger.acquire(1, 180);
        assert!(ledger.remove_if_current(1, ledger.snapshot()[0].1));
        ledger.observe(1, PRE_EXCHANGE_WRITE_CAPACITY);
        assert_eq!(ledger.bound(), PRE_EXCHANGE_WRITE_CAPACITY);
        ledger.acquire(1, 512);
        assert_eq!(ledger.bound(), 512);
    }

    #[test]
    fn same_capacity_acquisition_invalidates_an_old_disconnect() {
        let mut ledger = CapacityLedger::new(2);
        ledger.acquire(1, 180);
        let revision = ledger.snapshot()[0].1;
        ledger.acquire(1, 180);
        assert!(!ledger.remove_if_current(1, revision), "a reconnect rewrote the entry's revision");
        assert_eq!(ledger.bound(), 180);
    }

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

    #[test]
    fn acquisition_keeps_negotiated_write_evidence() {
        // A pre-exchange write, then a negotiated one, then the socket: the
        // default observation is replaceable, the negotiated one is not.
        let mut ledger = CapacityLedger::new(2);
        ledger.observe(1, PRE_EXCHANGE_WRITE_CAPACITY);
        ledger.observe(1, 64);
        assert_eq!(ledger.bound(), PRE_EXCHANGE_WRITE_CAPACITY);
        ledger.acquire(1, 180);
        assert_eq!(ledger.bound(), 64, "the negotiated write stays a lower bound");
        ledger.acquire(1, 32);
        assert_eq!(ledger.bound(), 32, "a later socket can only lower the bound");
    }
}

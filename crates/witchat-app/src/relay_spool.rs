//! Directed packets held while no link can carry them (iOS
//! `BLEDirectedRelaySpool`): a handshake or private message for a phone
//! that just dropped out of range goes out when any link comes up, if
//! within a minute. Bounded by count and payload bytes, oldest evicted
//! first: a small compressed frame can expand a lot downstream.

use crate::outbound::RelayIngress;
use std::collections::{HashSet, VecDeque};
use std::time::{Duration, Instant};
use witchat_protocol::Packet;

/// iOS `TransportConfig.bleDirectedSpoolWindowSeconds` / `Capacity` /
/// `ByteBudget`.
pub const WINDOW: Duration = Duration::from_secs(60);
const CAPACITY: usize = 512;
const BYTE_BUDGET: usize = 2 * 1024 * 1024;

struct Held {
    key: (String, String),
    packet: Packet,
    at: Instant,
    ingress: Option<RelayIngress>,
}

#[derive(Default)]
pub struct RelaySpool {
    held: VecDeque<Held>,
    keys: HashSet<(String, String)>,
    bytes: usize,
}

impl RelaySpool {
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.held.len()
    }

    /// Hold `packet` for `recipient` unless it is already held or larger
    /// than the whole budget. Returns true when newly held and retained.
    pub fn hold(
        &mut self,
        packet: &Packet,
        recipient: String,
        message_id: String,
        now: Instant,
        ingress: Option<RelayIngress>,
    ) -> bool {
        let key = (recipient, message_id);
        if packet.payload.len() > BYTE_BUDGET {
            return false;
        }
        let duplicate = self.held.iter().position(|held| held.key == key);
        if let Some(index) = duplicate {
            if self.held[index].at <= now {
                return false;
            }
            // Preserve the earlier admission and its ingress, not a newer duplicate.
            let replaced = self.held.remove(index).expect("held index exists");
            self.keys.remove(&replaced.key);
            self.bytes -= replaced.packet.payload.len();
        }
        self.keys.insert(key.clone());
        self.bytes += packet.payload.len();
        let index = self.held.partition_point(|held| held.at <= now);
        self.held.insert(index, Held { key: key.clone(), packet: packet.clone(), at: now, ingress });
        while self.held.len() > CAPACITY || self.bytes > BYTE_BUDGET {
            self.pop_oldest();
        }
        duplicate.is_none() && self.keys.contains(&key)
    }

    pub fn contains(&self, recipient: &str, message_id: &str) -> bool {
        self.keys.contains(&(recipient.to_owned(), message_id.to_owned()))
    }

    /// Everything still inside the window, oldest first; the spool empties.
    /// Preserve the admission time when a drained packet still needs holding.
    pub fn drain(&mut self, now: Instant) -> Vec<(Packet, Instant, Option<RelayIngress>)> {
        let out = self
            .held
            .drain(..)
            .filter(|h| now.duration_since(h.at) <= WINDOW)
            .map(|h| (h.packet, h.at, h.ingress))
            .collect();
        self.keys.clear();
        self.bytes = 0;
        out
    }

    pub fn prune(&mut self, now: Instant) {
        while self.held.front().is_some_and(|h| now.duration_since(h.at) > WINDOW) {
            self.pop_oldest();
        }
    }

    fn pop_oldest(&mut self) {
        if let Some(h) = self.held.pop_front() {
            self.keys.remove(&h.key);
            self.bytes -= h.packet.payload.len();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packet(len: usize) -> Packet {
        Packet::new(0x11, [1; 8], vec![0; len])
    }

    #[test]
    fn holds_once_and_drains_within_the_window() {
        let t0 = Instant::now();
        let mut spool = RelaySpool::default();
        assert!(spool.hold(&packet(10), "p2".into(), "m1".into(), t0, None));
        assert!(!spool.hold(&packet(10), "p2".into(), "m1".into(), t0, None), "same message, same recipient");
        assert!(spool.hold(&packet(10), "p3".into(), "m1".into(), t0 + Duration::from_secs(30), None));
        let out = spool.drain(t0 + Duration::from_secs(70));
        assert_eq!(out.len(), 1, "the first one aged out");
        assert_eq!(spool.len(), 0);
        assert!(spool.hold(&packet(10), "p2".into(), "m1".into(), t0, None), "drained keys can be held again");
    }

    #[test]
    fn reholding_an_older_entry_does_not_evict_newer_work() {
        let t0 = Instant::now();
        let mut spool = RelaySpool::default();
        assert!(spool.hold(&packet(BYTE_BUDGET), "p".into(), "new".into(), t0 + Duration::from_secs(1), None));
        assert!(!spool.hold(&packet(1), "p".into(), "old".into(), t0, None));
        let held = spool.drain(t0 + Duration::from_secs(2));
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].0.payload.len(), BYTE_BUDGET);
        assert_eq!(held[0].1, t0 + Duration::from_secs(1));
    }

    #[test]
    fn earlier_retry_preserves_original_expiry_when_duplicate_is_held() {
        let t0 = Instant::now();
        let mut spool = RelaySpool::default();
        spool.hold(&packet(10), "p".into(), "same".into(), t0 + Duration::from_secs(9), None);
        spool.hold(&packet(10), "p".into(), "same".into(), t0, None);
        assert!(spool.drain(t0 + Duration::from_secs(65)).is_empty());
    }

    #[test]
    fn budget_and_capacity_evict_the_oldest() {
        let t0 = Instant::now();
        let mut spool = RelaySpool::default();
        assert!(!spool.hold(&packet(BYTE_BUDGET + 1), "p".into(), "huge".into(), t0, None));
        spool.hold(&packet(BYTE_BUDGET / 2), "p".into(), "a".into(), t0, None);
        spool.hold(&packet(BYTE_BUDGET / 2), "p".into(), "b".into(), t0, None);
        spool.hold(&packet(1), "p".into(), "c".into(), t0, None);
        assert_eq!(spool.len(), 2, "a evicted to fit c");
        for i in 0..CAPACITY + 5 {
            spool.hold(&packet(1), "p".into(), format!("n{i}"), t0, None);
        }
        assert_eq!(spool.len(), CAPACITY);
        spool.prune(t0 + WINDOW + Duration::from_secs(1));
        assert_eq!(spool.len(), 0);
    }
}

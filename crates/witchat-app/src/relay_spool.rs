//! Directed packets held while no link can carry them (iOS
//! `BLEDirectedRelaySpool`): a handshake or private message for a phone
//! that just dropped out of range goes out when any link comes up, if
//! within a minute. Bounded by count and retained payload bytes — the
//! decoded body plus any retained wire form — oldest evicted first: a
//! small compressed frame can expand a lot downstream.

use crate::outbound::RelayIngress;
use std::collections::{HashSet, VecDeque};
use std::time::{Duration, Instant};
use witchat_protocol::Packet;

/// iOS `TransportConfig.bleDirectedSpoolWindowSeconds` / `Capacity` /
/// `ByteBudget`.
pub const WINDOW: Duration = Duration::from_secs(60);
const CAPACITY: usize = 512;
const BYTE_BUDGET: usize = 2 * 1024 * 1024;

pub(crate) type HeldPacket = (Packet, Instant, Option<RelayIngress>, bool);

struct Held {
    key: (String, String),
    packet: Packet,
    at: Instant,
    ingress: Option<RelayIngress>,
    report: bool,
}

#[derive(Default)]
pub struct RelaySpool {
    held: VecDeque<Held>,
    keys: HashSet<(String, String)>,
    /// Keys a flush has handed to a send job that has not settled yet: a
    /// second arrival of the same packet while one retry is under way is
    /// dropped instead of queued for a second dispatch.
    in_flight: HashSet<(String, String)>,
    bytes: usize,
}

impl RelaySpool {
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.held.len()
    }

    #[cfg(test)]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Hold a packet, retaining the earliest admission and any requested UI
    /// report. A duplicate can replace an entry without counting as new.
    /// Returns (newly retained, evicted reports), excluding a rejected input.
    pub fn hold_reported(
        &mut self,
        packet: &Packet,
        recipient: String,
        message_id: String,
        now: Instant,
        ingress: Option<RelayIngress>,
        mut report: bool,
    ) -> (bool, usize) {
        let report_requested = report;
        let key = (recipient, message_id);
        // A compressed packet retains its decoded payload and the compressed
        // stream it arrived with, so the budget charges both (`Packet::retained_payload_bytes`).
        let charge = packet.retained_payload_bytes();
        if charge > BYTE_BUDGET {
            return (false, 0);
        }
        let duplicate = self.held.iter().position(|held| held.key == key);
        if let Some(index) = duplicate {
            report |= self.held[index].report;
            if self.held[index].at <= now {
                self.held[index].report = report;
                return (false, 0);
            }
            // The replacement carries the earlier admission. Removing the
            // fitting copy first can leave the budget over its limit with
            // nothing older to evict, so a replacement retaining more bytes
            // evicts itself and neither copy survives. Decide before
            // removing: when the front of the queue cannot absorb the
            // difference, keep the fitting copy under the earlier admission.
            let front = self.held.iter().take(self.held.partition_point(|held| held.at <= now));
            let front_bytes: usize = front.map(|held| held.packet.retained_payload_bytes()).sum();
            let bytes_after = self.bytes - self.held[index].packet.retained_payload_bytes() + charge;
            if bytes_after > BYTE_BUDGET && front_bytes < bytes_after - BYTE_BUDGET {
                let merged = &mut self.held[index];
                merged.at = now;
                merged.ingress = ingress;
                merged.report = report;
                let entry = self.held.remove(index).expect("held index exists");
                let sorted = self.held.partition_point(|held| held.at <= entry.at);
                self.held.insert(sorted, entry);
                return (false, 0);
            }
            // Preserve the earlier admission and its ingress, not a newer duplicate.
            let replaced = self.held.remove(index).expect("held index exists");
            self.keys.remove(&replaced.key);
            self.bytes -= replaced.packet.retained_payload_bytes();
        }
        self.keys.insert(key.clone());
        self.bytes += charge;
        let index = self.held.partition_point(|held| held.at <= now);
        self.held.insert(index, Held { key: key.clone(), packet: packet.clone(), at: now, ingress, report });
        let mut evicted_reports = 0;
        while self.held.len() > CAPACITY || self.bytes > BYTE_BUDGET {
            if let Some(held) = self.pop_oldest() {
                evicted_reports += usize::from(held.report && (held.key != key || !report_requested));
            }
        }
        (duplicate.is_none() && self.keys.contains(&key), evicted_reports)
    }

    #[cfg(test)]
    pub fn hold(
        &mut self,
        packet: &Packet,
        recipient: String,
        message_id: String,
        now: Instant,
        ingress: Option<RelayIngress>,
    ) -> bool {
        self.hold_reported(packet, recipient, message_id, now, ingress, false).0
    }

    pub fn contains(&self, recipient: &str, message_id: &str) -> bool {
        self.keys.contains(&(recipient.to_owned(), message_id.to_owned()))
    }

    /// Whether a flushed job for this key is still under way.
    pub fn in_flight(&self, recipient: &str, message_id: &str) -> bool {
        self.in_flight.contains(&(recipient.to_owned(), message_id.to_owned()))
    }

    /// End the flushed job's claim: the key is open for a re-hold or a fresh
    /// arrival again. The claim ends under the settle policy, so an
    /// uncertain result releases without re-holding and a definite refusal
    /// releases for the re-hold that follows.
    pub fn release(&mut self, recipient: &str, message_id: &str) {
        self.in_flight.remove(&(recipient.to_owned(), message_id.to_owned()));
    }

    /// Everything still inside the window, oldest first; the spool empties.
    /// Preserve the admission time when a drained packet still needs holding,
    /// and mark each drained key in flight until its flush job settles.
    pub fn drain_reported(&mut self, now: Instant) -> (Vec<HeldPacket>, usize) {
        let expired = self.prune(now);
        let mut out = Vec::new();
        for held in self.held.drain(..) {
            self.in_flight.insert(held.key.clone());
            out.push((held.packet, held.at, held.ingress, held.report));
        }
        self.keys.clear();
        self.bytes = 0;
        (out, expired)
    }

    #[cfg(test)]
    pub fn drain(&mut self, now: Instant) -> Vec<(Packet, Instant, Option<RelayIngress>)> {
        self.drain_reported(now).0.into_iter().map(|(packet, at, ingress, _)| (packet, at, ingress)).collect()
    }

    pub fn prune(&mut self, now: Instant) -> usize {
        let mut expired = 0;
        while self.held.front().is_some_and(|h| now.duration_since(h.at) > WINDOW) {
            expired += usize::from(self.pop_oldest().is_some_and(|held| held.report));
        }
        expired
    }

    fn pop_oldest(&mut self) -> Option<Held> {
        let held = self.held.pop_front()?;
        self.keys.remove(&held.key);
        self.bytes -= held.packet.retained_payload_bytes();
        Some(held)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packet(len: usize) -> Packet {
        Packet::new(0x11, [1; 8], vec![0; len])
    }

    /// One raw-DEFLATE stored block: five header bytes plus the data verbatim.
    fn stored_block(out: &mut Vec<u8>, data: &[u8], final_block: bool) {
        let len = data.len() as u16;
        out.push(u8::from(final_block)); // BTYPE=00, stored
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&(!len).to_le_bytes());
        out.extend_from_slice(data);
    }

    /// A v2 wire frame whose compressed stream is padded with empty stored
    /// blocks until it spans roughly `compressed_len` bytes while decoding to
    /// `payload_len` bytes, so `decode` retains both forms. Nothing upstream
    /// bounds the compressed form by the decoded one: only the wire length
    /// gate and the inflate ratio apply.
    fn compressed_packet(payload_len: usize, compressed_len: usize) -> Packet {
        let payload = vec![0xa5; payload_len];
        let mut deflate = Vec::new();
        let data_blocks = payload_len.div_ceil(u16::MAX as usize);
        let fixed = payload_len + data_blocks * 5;
        let pad_blocks = compressed_len.saturating_sub(fixed) / 5;
        for _ in 0..pad_blocks {
            stored_block(&mut deflate, &[], false);
        }
        let mut chunks = payload.as_slice();
        while chunks.len() > u16::MAX as usize {
            let (head, rest) = chunks.split_at(u16::MAX as usize);
            stored_block(&mut deflate, head, false);
            chunks = rest;
        }
        stored_block(&mut deflate, chunks, true);
        let mut wire = Vec::new();
        wire.push(2u8); // version
        wire.push(0x22); // FileTransfer
        wire.push(8); // ttl
        wire.extend_from_slice(&0u64.to_be_bytes()); // timestamp
        wire.push(0x04); // FLAG_IS_COMPRESSED
        wire.extend_from_slice(&((deflate.len() + 4) as u32).to_be_bytes()); // payload_length
        wire.extend_from_slice(&[7u8; 8]); // sender
        wire.extend_from_slice(&(payload_len as u32).to_be_bytes()); // original size
        wire.extend_from_slice(&deflate);
        Packet::decode(&wire).expect("crafted wire frame decodes")
    }

    #[test]
    fn a_retained_wire_form_is_charged_to_the_budget() {
        let t0 = Instant::now();
        let mut spool = RelaySpool::default();
        // 1.1 MB decoded body with its slightly larger retained stored-block stream:
        // over the whole budget on its own, while `payload.len()` alone is not.
        let decoded: usize = 1_100_000;
        let wire = decoded + decoded.div_ceil(u16::MAX as usize) * 5 + 4;
        let gate = witchat_protocol::payload_limits::MAX_FRAMED_FILE_BYTES;
        assert!(decoded < gate && wire < gate);
        let heavy = compressed_packet(decoded, wire - 4);
        assert!(heavy.retained_payload_bytes() > BYTE_BUDGET);
        assert!(heavy.payload.len() < BYTE_BUDGET);
        assert!(!spool.hold(&heavy, "p".into(), "h".into(), t0, None), "retained bytes refuse the packet");
        assert_eq!(spool.len(), 0);
    }

    #[test]
    fn retained_heavy_packets_evict_each_other_instead_of_exceeding_the_budget() {
        let t0 = Instant::now();
        let mut spool = RelaySpool::default();
        // 1 KiB decoded body with ~64 KiB of retained compressed stream:
        // charged ~65 KiB each, so forty exceed 2 MiB while their decoded
        // bodies alone (40 KiB) would have fit under the old accounting.
        let medium = compressed_packet(1024, 64 * 1024);
        assert!(medium.retained_payload_bytes() > 64 * 1024);
        for i in 0..40 {
            assert!(spool.hold(&medium, "p".into(), format!("m{i}"), t0, None));
        }
        assert!(spool.len() < 40, "the budget evicted retained-heavy packets");
        assert!(spool.bytes() <= BYTE_BUDGET);
        let survivors = spool.len();
        let drained = spool.drain(t0 + Duration::from_secs(1));
        assert_eq!(drained.len(), survivors, "drain returns what survived");
        assert!(drained.iter().all(|(p, _, _)| p.retained_payload_bytes() > 64 * 1024));
    }

    #[test]
    fn reported_duplicate_keeps_earliest_deadline_and_reports_expiry_once() {
        let t0 = Instant::now();
        let mut spool = RelaySpool::default();
        assert!(spool.hold(&packet(10), "peer".into(), "msg".into(), t0, None));
        assert_eq!(
            spool.hold_reported(&packet(10), "peer".into(), "msg".into(), t0 + Duration::from_secs(9), None, true),
            (false, 0)
        );
        assert_eq!(spool.prune(t0 + WINDOW + Duration::from_secs(1)), 1);
        assert_eq!(spool.prune(t0 + WINDOW + Duration::from_secs(1)), 0);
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
    fn a_larger_older_duplicate_keeps_the_fitting_copy_when_replacing_would_evict_itself() {
        let t0 = Instant::now();
        let mut spool = RelaySpool::default();
        let marker = |link: &str| Some(crate::outbound::RelayIngress::for_test(link));
        // Full by bytes: 10 + BUDGET/2 + (BUDGET/2 - 10).
        spool.hold_reported(
            &packet(10),
            "p".into(),
            "a".into(),
            t0 + Duration::from_secs(9),
            marker("in:first"),
            false,
        );
        spool.hold(&packet(BYTE_BUDGET / 2), "p".into(), "b".into(), t0 + Duration::from_secs(9), None);
        spool.hold(&packet(BYTE_BUDGET / 2 - 10), "p".into(), "c".into(), t0 + Duration::from_secs(9), None);
        assert_eq!(spool.bytes(), BYTE_BUDGET);
        // An older duplicate of "a" retains ~64 KiB: removing the 10-byte
        // entry first would leave the budget over its limit with nothing
        // older to evict, so the replacement would evict itself.
        let heavy = compressed_packet(1024, 64 * 1024);
        let (retained, evicted) = spool.hold_reported(&heavy, "p".into(), "a".into(), t0, marker("in:retry"), true);
        assert!(!retained);
        assert_eq!(evicted, 0);
        assert_eq!(spool.len(), 3, "the fitting copy survives");
        assert_eq!(spool.bytes(), BYTE_BUDGET, "the larger charge is not taken");
        let drained = spool.drain_reported(t0 + Duration::from_secs(10)).0;
        assert_eq!(drained.len(), 3);
        let (merged, at, ingress, report) =
            drained.into_iter().find(|(_, at, _, _)| *at == t0).expect("earlier admission kept");
        assert_eq!(at, t0);
        assert_eq!(merged.payload.len(), 10, "the fitting payload stays");
        assert!(ingress.is_some_and(|i| i.link() == "in:retry"), "the retry's ingress is kept");
        assert!(report, "the combined report flag is merged in");
        // Again without draining: the merged entry carries the combined
        // report flag, so its earlier expiry at t0 + WINDOW reports once,
        // and the two t0 + 9 entries report when they expire later.
        let mut spool = RelaySpool::default();
        spool.hold_reported(
            &packet(10),
            "p".into(),
            "a".into(),
            t0 + Duration::from_secs(9),
            marker("in:first"),
            false,
        );
        spool.hold_reported(&packet(BYTE_BUDGET / 2), "p".into(), "b".into(), t0 + Duration::from_secs(9), None, true);
        spool.hold_reported(
            &packet(BYTE_BUDGET / 2 - 10),
            "p".into(),
            "c".into(),
            t0 + Duration::from_secs(9),
            None,
            true,
        );
        spool.hold_reported(&heavy, "p".into(), "a".into(), t0, marker("in:retry"), true);
        assert_eq!(spool.len(), 3);
        assert_eq!(spool.prune(t0 + WINDOW + Duration::from_secs(1)), 1);
        assert_eq!(spool.prune(t0 + WINDOW + Duration::from_secs(10)), 2);
        assert_eq!(spool.prune(t0 + WINDOW + Duration::from_secs(11)), 0);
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

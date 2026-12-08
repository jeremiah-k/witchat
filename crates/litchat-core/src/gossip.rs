//! Gossip sync (iOS `GossipSyncManager`) for announces, `#mesh` and prekey
//! bundles. We keep the latest announce per peer, recent public messages
//! and the latest verified bundle per owner; a REQUEST_SYNC carries a GCS
//! filter of what we hold so a phone sends only what we lack, and we answer
//! a phone's filter the same way. Requests are one hop (TTL 0), so only
//! direct neighbors are asked. Bundles have their own, slower round, and
//! broadcast fragments a 30 s round plus targeted asks for stalled streams.

use crate::router::{Ingest, MeshRouter};
use litchat_protocol::gcs::{self, Membership};
use litchat_protocol::request_sync::{sync_bit, PUBLIC_MESSAGES};
use litchat_protocol::{Fragment, MessageType, Packet, PeerId, PrekeyBundle, RequestSync};
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

const MESSAGE_CAP: usize = 256;
/// iOS `maxMessageAgeSeconds` / `publicMessageMaxAgeSeconds`.
const MAX_AGE_MS: u64 = 900_000;
/// iOS `stalePeerTimeoutSeconds`: older announces are not offered.
const ANNOUNCE_FRESH_MS: u64 = 60_000;
/// iOS `bleMaxTimestampSkewMs`-style bound on future-dated packets.
pub const MAX_FUTURE_MS: u64 = 120_000;
const GCS_MAX_BYTES: usize = 400;
const GCS_FPR: f64 = 0.01;
const ASK_EVERY: Duration = Duration::from_secs(15);
/// iOS `responseRateLimitMaxResponses` per `responseRateLimitWindowSeconds`.
const ANSWERS_PER_WINDOW: usize = 8;
const ANSWER_WINDOW: Duration = Duration::from_secs(30);
/// iOS `syncPrekeyBundleCapacity`, `…MaxAgeSeconds`, `…IntervalSeconds`.
const BUNDLE_CAP: usize = 200;
const BUNDLE_MAX_AGE_MS: u64 = 24 * 60 * 60 * 1000;
const ASK_BUNDLES_EVERY: Duration = Duration::from_secs(60);
/// iOS `fragmentCapacity`, `maxFragmentBytes`, `fragmentSyncIntervalSeconds`.
const FRAGMENT_CAP: usize = 600;
/// Limit the work one repair request adds to the outbound queue.
const FRAGMENTS_PER_ANSWER: usize = 32;
const FRAGMENT_BYTES: usize = 1024 * 1024;
const ASK_FRAGMENTS_EVERY: Duration = Duration::from_secs(30);
/// iOS BLE cleanup: a broadcast reassembly quiet this long is asked for
/// again, no more often than the retry; the assembler drops it at the lifetime.
const FRAGMENT_STALL: Duration = Duration::from_secs(5);
const FRAGMENT_RETRY: Duration = Duration::from_secs(10);
pub(crate) const FRAGMENT_LIFETIME: Duration = Duration::from_secs(30);

#[derive(Default)]
pub(crate) struct Gossip {
    announces: HashMap<String, Packet>,
    /// Oldest first, with their sync ids.
    messages: VecDeque<([u8; 16], Packet)>,
    /// Keyed by the owner's Noise key, not the packet sender, so one bundle
    /// resent under many sender ids takes one slot.
    bundles: HashMap<[u8; 32], Packet>,
    /// Broadcast fragments, oldest first, so a neighbor that missed one
    /// piece of a big public packet can complete it.
    fragments: VecDeque<([u8; 16], Packet)>,
    fragment_bytes: usize,
    asked: HashMap<String, Instant>,
    asked_bundles: HashMap<String, Instant>,
    asked_fragments: HashMap<String, Instant>,
    answered: HashMap<String, VecDeque<Instant>>,
}

/// Counters for the debug tab and the health log line.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncStats {
    pub asked: u64,
    pub answered: u64,
    pub sent: u64,
    pub rate_limited: u64,
    pub held_announces: usize,
    pub held_messages: usize,
    pub held_bundles: usize,
    pub held_fragments: usize,
}

impl Gossip {
    fn fresh(packet: &Packet, now_ms: u64, max_age: u64) -> bool {
        if packet.timestamp > now_ms + MAX_FUTURE_MS {
            return false;
        }
        now_ms < max_age || packet.timestamp >= now_ms - max_age
    }

    pub(crate) fn broadcast(packet: &Packet) -> bool {
        packet.recipient_id.is_none_or(|r| r == [0xff; 8])
    }

    /// Metadata every receiver can assemble. The requester's assembler
    /// refuses undecodable or out-of-range pieces, so a reply that spent its
    /// cap on them would never advance the requester's filter and repair
    /// would stall on the same pieces forever.
    fn usable_fragment(packet: &Packet) -> bool {
        Fragment::decode(&packet.payload).is_some_and(|fragment| fragment.total > 0 && fragment.index < fragment.total)
    }

    pub(crate) fn seen(&mut self, packet: &Packet, now_ms: u64) {
        if !Self::broadcast(packet) {
            return;
        }
        match MessageType::from_u8(packet.type_id) {
            Some(MessageType::Announce) if Self::fresh(packet, now_ms, MAX_AGE_MS) => {
                let key = litchat_protocol::hexutil::encode(&packet.sender_id);
                let newer = self.announces.get(&key).is_none_or(|old| old.timestamp <= packet.timestamp);
                if newer {
                    self.announces.insert(key, clean(packet));
                }
            }
            Some(MessageType::Message) if Self::fresh(packet, now_ms, MAX_AGE_MS) => {
                let id = gcs::packet_id(packet);
                if self.messages.iter().any(|(held, _)| *held == id) {
                    return;
                }
                self.messages.push_back((id, clean(packet)));
                while self.messages.len() > MESSAGE_CAP {
                    self.messages.pop_front();
                }
            }
            Some(MessageType::PrekeyBundle) if Self::fresh(packet, now_ms, BUNDLE_MAX_AGE_MS) => {
                let Some(bundle) = PrekeyBundle::decode(&packet.payload) else { return };
                let owner = bundle.noise_static;
                // Order by the signed publication generation, as BundleStore
                // does. The envelope timestamp only refreshes the same
                // publication; a newer envelope must not revive old keys.
                let replace = match self.bundles.get(&owner) {
                    Some(old) => PrekeyBundle::decode(&old.payload).is_none_or(|held| {
                        bundle.generated_at > held.generated_at || (bundle == held && packet.timestamp > old.timestamp)
                    }),
                    None => self.bundles.len() < BUNDLE_CAP,
                };
                if replace {
                    self.bundles.insert(owner, clean(packet));
                }
            }
            Some(MessageType::Fragment) if Self::fresh(packet, now_ms, MAX_AGE_MS) => {
                if !Self::usable_fragment(packet) || packet.retained_payload_bytes() > FRAGMENT_BYTES {
                    return;
                }
                let id = gcs::packet_id(packet);
                if self.fragments.iter().any(|(held, _)| *held == id) {
                    return;
                }
                self.fragment_bytes += packet.retained_payload_bytes();
                self.fragments.push_back((id, clean(packet)));
                while self.fragments.len() > FRAGMENT_CAP || self.fragment_bytes > FRAGMENT_BYTES {
                    let Some((_, old)) = self.fragments.pop_front() else { break };
                    self.fragment_bytes -= old.retained_payload_bytes();
                }
            }
            _ => {}
        }
    }

    pub(crate) fn forget_peer(&mut self, sender: &[u8; 8]) {
        self.announces.remove(&litchat_protocol::hexutil::encode(sender));
    }

    fn prune(&mut self, now_ms: u64) {
        self.announces.retain(|_, p| Gossip::fresh(p, now_ms, MAX_AGE_MS));
        self.messages.retain(|(_, p)| Gossip::fresh(p, now_ms, MAX_AGE_MS));
        self.bundles.retain(|_, p| Gossip::fresh(p, now_ms, BUNDLE_MAX_AGE_MS));
        self.fragments.retain(|(_, p)| Gossip::fresh(p, now_ms, MAX_AGE_MS));
        self.fragment_bytes = self.fragments.iter().map(|(_, p)| p.retained_payload_bytes()).sum();
    }

    /// Newest first, as the filter trims from the tail. Equal timestamps tie
    /// on the packet id, so the trimmed filter membership cannot depend on
    /// hash-map iteration order: which packets a sync filter covers must not
    /// change between processes, and a false positive must not hide a packet
    /// only under one ordering.
    fn candidates(&self, now_ms: u64) -> Vec<&Packet> {
        let mut all: Vec<&Packet> = self
            .announces
            .values()
            .filter(|p| Gossip::fresh(p, now_ms, ANNOUNCE_FRESH_MS))
            .chain(self.messages.iter().map(|(_, p)| p))
            .collect();
        all.sort_by_key(|p| (std::cmp::Reverse(p.timestamp), gcs::packet_id(p)));
        all
    }

    pub(crate) fn ask(&mut self, now_ms: u64) -> RequestSync {
        self.prune(now_ms);
        request(&self.candidates(now_ms), PUBLIC_MESSAGES, true)
    }

    /// The prekey-bundle round: what we hold, no time cursor.
    pub(crate) fn ask_bundles(&mut self, now_ms: u64) -> RequestSync {
        self.prune(now_ms);
        let mut held: Vec<&Packet> = self.bundles.values().collect();
        held.sort_by_key(|p| (std::cmp::Reverse(p.timestamp), gcs::packet_id(p)));
        request(&held, bundle_types(), false)
    }

    /// The fragment round; `ids` narrows it to stalled streams.
    fn ask_fragments(
        &mut self,
        now_ms: u64,
        ids: Option<Vec<[u8; 8]>>,
        held_file_pieces: impl Iterator<Item = [u8; 16]>,
        usable: impl Fn(&Packet) -> bool,
    ) -> RequestSync {
        self.prune(now_ms);
        let mut held: Vec<&Packet> = self
            .fragments
            .iter()
            .map(|(_, p)| p)
            .filter(|p| {
                usable(p)
                    && ids.as_ref().is_none_or(|ids| {
                        p.payload.get(..8).is_some_and(|stream| ids.iter().any(|id| id[..] == *stream))
                    })
            })
            .collect();
        held.sort_by_key(|p| (std::cmp::Reverse(p.timestamp), gcs::packet_id(p)));
        // Include in-progress file pieces directly from the assembler. They
        // stay out of the reply cache until the complete file is verified.
        const BUDGET: usize = 1024;
        let cap = gcs::estimate_max_elements(BUDGET, gcs::derive_p(GCS_FPR));
        let held_ids: Vec<_> = held_file_pieces.chain(held.into_iter().map(gcs::packet_id)).take(cap).collect();
        let filter = gcs::build(&held_ids, BUDGET, GCS_FPR);
        RequestSync {
            p: filter.p,
            m: filter.m,
            data: filter.data,
            types: Some(fragment_types()),
            since: None,
            fragment_ids: ids,
        }
    }

    fn may_answer(&mut self, peer: &str, now: Instant) -> bool {
        let times = self.answered.entry(peer.to_string()).or_default();
        while times.front().is_some_and(|t| now.duration_since(*t) > ANSWER_WINDOW) {
            times.pop_front();
        }
        if times.len() >= ANSWERS_PER_WINDOW {
            return false;
        }
        times.push_back(now);
        true
    }

    /// Packets the requester lacks, ready to send (TTL 0, marked as a sync
    /// reply). Packets are otherwise unchanged: the signature covers them.
    pub(crate) fn answer(&mut self, req: &RequestSync, now_ms: u64) -> Vec<Packet> {
        self.prune(now_ms);
        let have = Membership::new(req.p, req.m, &req.data);
        let mut announces: Vec<&Packet> = if req.wants(MessageType::Announce) {
            self.announces
                .values()
                .filter(|p| Gossip::fresh(p, now_ms, ANNOUNCE_FRESH_MS) && !have.might_contain(&gcs::packet_id(p)))
                .collect()
        } else {
            Vec::new()
        };
        let mut bundles: Vec<&Packet> = if req.wants(MessageType::PrekeyBundle) {
            self.bundles.values().filter(|p| !have.might_contain(&gcs::packet_id(p))).collect()
        } else {
            Vec::new()
        };
        if !bundles.is_empty() {
            // A bundle needs its owner's verified announce. Include a fresh
            // announce even when the request filter claims it is already held.
            let mut covered: HashSet<_> = announces.iter().map(|p| p.sender_id).collect();
            for packet in &bundles {
                let Some(bundle) = PrekeyBundle::decode(&packet.payload) else { continue };
                let owner = PeerId::from_noise_public_key(&bundle.noise_static);
                let Some(announce) =
                    self.announces.get(&owner.hex).filter(|p| Gossip::fresh(p, now_ms, ANNOUNCE_FRESH_MS))
                else {
                    continue;
                };
                if covered.insert(announce.sender_id) {
                    announces.push(announce);
                }
            }
        }
        let reply_order = |p: &&Packet| (std::cmp::Reverse(p.timestamp), gcs::packet_id(p));
        announces.sort_unstable_by_key(reply_order);
        bundles.sort_unstable_by_key(reply_order);
        let mut out: Vec<Packet> = announces.into_iter().cloned().collect();
        if req.wants(MessageType::Message) {
            out.extend(
                self.messages
                    .iter()
                    .filter(|(id, p)| req.since.is_none_or(|s| p.timestamp >= s) && !have.might_contain(id))
                    .map(|(_, p)| p.clone()),
            );
        }
        out.extend(bundles.into_iter().cloned());
        if req.wants(MessageType::Fragment) {
            let wanted = |p: &Packet| match &req.fragment_ids {
                Some(ids) => p.payload.get(..8).is_some_and(|stream| ids.iter().any(|id| id[..] == *stream)),
                None => req.since.is_none_or(|s| p.timestamp >= s),
            };
            let mut held: Vec<&Packet> =
                self.fragments.iter().map(|(_, p)| p).filter(|p| wanted(p) && Self::usable_fragment(p)).collect();
            // Prefer newer pieces. As pieces arrive, the requester's filter
            // can exclude them so later replies can serve older pieces.
            held.sort_by_key(|p| (std::cmp::Reverse(p.timestamp), gcs::packet_id(p)));
            held.retain(|p| !have.might_contain(&gcs::packet_id(p)));
            out.extend(held.into_iter().take(FRAGMENTS_PER_ANSWER).cloned());
        }
        for packet in &mut out {
            packet.ttl = 0;
            packet.is_rsr = true;
        }
        out
    }
}

/// A request whose filter holds as many of `newest_first` as fit; with
/// `cursor`, `since` tells the peer to skip anything older than what fit.
fn request(newest_first: &[&Packet], types: u64, cursor: bool) -> RequestSync {
    let cap = gcs::estimate_max_elements(GCS_MAX_BYTES, gcs::derive_p(GCS_FPR));
    let included: Vec<&Packet> = newest_first.iter().take(cap).copied().collect();
    let ids: Vec<[u8; 16]> = included.iter().map(|p| gcs::packet_id(p)).collect();
    let filter = gcs::build(&ids, GCS_MAX_BYTES, GCS_FPR);
    let since = (cursor && filter.included > 0 && filter.included < newest_first.len())
        .then(|| included[filter.included - 1].timestamp);
    RequestSync { p: filter.p, m: filter.m, data: filter.data, types: Some(types), since, fragment_ids: None }
}

fn bundle_types() -> u64 {
    sync_bit(MessageType::PrekeyBundle).map_or(0, |bit| 1 << bit)
}

fn fragment_types() -> u64 {
    sync_bit(MessageType::Fragment).map_or(0, |bit| 1 << bit)
}

/// As stored: no relay state.
fn clean(packet: &Packet) -> Packet {
    let mut p = packet.clone();
    p.is_rsr = false;
    p
}

impl MeshRouter {
    /// Keep a public message or our own announce for gossip sync.
    pub fn remember_public(&mut self, packet: &Packet) {
        if self.public_only && !self.allows_public_packet(packet) {
            return;
        }
        self.gossip.seen(packet, litchat_protocol::packet::now_millis());
    }

    pub fn build_request_sync(&mut self, peer: &PeerId) -> Option<Packet> {
        let ask = self.gossip.ask(litchat_protocol::packet::now_millis());
        self.sync_packet(peer, ask)
    }

    fn sync_packet(&mut self, peer: &PeerId, ask: RequestSync) -> Option<Packet> {
        let dest = peer.routing_bytes()?;
        let mut packet =
            Packet::new(MessageType::RequestSync as u8, self.identity.sender_id(), ask.encode()).with_recipient(dest);
        packet.ttl = 0;
        self.stats.sync.asked += 1;
        tracing::debug!(
            peer = %peer.hex,
            types = ?ask.types,
            filter_bytes = ask.data.len(),
            since = ?ask.since,
            "sync: asking"
        );
        Some(packet)
    }

    pub(crate) fn maybe_request_prekey_sync(&mut self, peer: &PeerId) -> Option<Packet> {
        let now = Instant::now();
        if self.gossip.asked_bundles.get(&peer.hex).is_some_and(|last| now.duration_since(*last) < ASK_BUNDLES_EVERY) {
            return None;
        }
        self.gossip.asked_bundles.insert(peer.hex.clone(), now);
        let ask = self.gossip.ask_bundles(litchat_protocol::packet::now_millis());
        self.sync_packet(peer, ask)
    }

    pub(crate) fn maybe_request_fragment_sync(&mut self, peer: &PeerId) -> Option<Packet> {
        let now = Instant::now();
        if self
            .gossip
            .asked_fragments
            .get(&peer.hex)
            .is_some_and(|last| now.duration_since(*last) < ASK_FRAGMENTS_EVERY)
        {
            return None;
        }
        self.gossip.asked_fragments.insert(peer.hex.clone(), now);
        let ask = self.fragment_request(litchat_protocol::packet::now_millis(), None);
        self.sync_packet(peer, ask)
    }

    /// Asks every direct neighbor for the pieces of public packets whose
    /// reassembly stalled. Call every few seconds.
    pub fn resync_fragments(&mut self) -> Vec<Packet> {
        let now = Instant::now();
        self.assembler.gc(FRAGMENT_LIFETIME);
        let stalled = self.assembler.stalled_broadcast(FRAGMENT_STALL, FRAGMENT_RETRY, now);
        if stalled.is_empty() {
            return Vec::new();
        }
        let neighbors: Vec<PeerId> =
            self.diag.neighbors(now).iter().filter_map(|id| PeerId::from_routing_bytes(id)).collect();
        tracing::debug!(streams = stalled.len(), neighbors = neighbors.len(), "sync: asking for stalled fragments");
        let ask = self.fragment_request(litchat_protocol::packet::now_millis(), Some(stalled));
        neighbors.iter().filter_map(|peer| self.sync_packet(peer, ask.clone())).collect()
    }

    fn fragment_request(&mut self, now_ms: u64, ids: Option<Vec<[u8; 8]>>) -> RequestSync {
        self.assembler.gc(FRAGMENT_LIFETIME);
        let held_file_pieces = self.assembler.held_file_piece_ids(ids.as_deref());
        self.gossip.ask_fragments(now_ms, ids, held_file_pieces, |packet| {
            Fragment::decode(&packet.payload).is_some_and(|fragment| {
                self.assembler.holds_from(packet.sender_id, &fragment)
                    || self.completed_streams.contains(&(packet.sender_id, fragment.id))
            })
        })
    }

    pub(crate) fn maybe_request_sync(&mut self, peer: &PeerId) -> Option<Packet> {
        let now = Instant::now();
        if self.gossip.asked.get(&peer.hex).is_some_and(|last| now.duration_since(*last) < ASK_EVERY) {
            return None;
        }
        self.gossip.asked.insert(peer.hex.clone(), now);
        self.build_request_sync(peer)
    }

    pub(crate) fn handle_request_sync(&mut self, sender: &PeerId, packet: &Packet, out: &mut Ingest) {
        // The all-ones recipient is a broadcast request; answer it like an
        // unaddressed one. A request addressed to another peer is not ours.
        if !Gossip::broadcast(packet) && packet.recipient_id.is_some() && !self.is_for_us(packet) {
            return;
        }
        let Some(req) = RequestSync::decode(&packet.payload) else {
            self.drop_packet("sync request undecodable");
            return;
        };
        if self.public_only && req.types.is_some_and(|types| types & !(PUBLIC_MESSAGES | fragment_types()) != 0) {
            self.drop_packet("sync selector outside public mesh scope");
            return;
        }
        if !self.gossip.may_answer(&sender.hex, Instant::now()) {
            self.stats.sync.rate_limited += 1;
            tracing::debug!(peer = %sender.hex, "sync: request rate-limited");
            return;
        }
        let reply = self.gossip.answer(&req, litchat_protocol::packet::now_millis());
        self.stats.sync.answered += 1;
        self.stats.sync.sent += reply.len() as u64;
        tracing::debug!(
            peer = %sender.hex,
            types = ?req.types,
            filter_bytes = req.data.len(),
            since = ?req.since,
            sending = reply.len(),
            "sync: answering"
        );
        out.outbox.extend(reply);
        if let Some(ask) = self.maybe_request_sync(sender) {
            out.outbox.push(ask);
        }
    }

    pub fn sync_stats(&self) -> SyncStats {
        SyncStats {
            held_announces: self.gossip.announces.len(),
            held_messages: self.gossip.messages.len(),
            held_bundles: self.gossip.bundles.len(),
            held_fragments: self.gossip.fragments.len(),
            ..self.stats.sync
        }
    }
}

#[cfg(test)]
#[path = "gossip_tests.rs"]
mod tests;

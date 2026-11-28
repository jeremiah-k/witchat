//! `witchat --headless-mesh`: the public mesh over the existing worker
//! machinery, speaking versioned newline-delimited JSON on stdin/stdout.
//!
//! Bluetooth only: this mode never builds a Nostr transport, a Tor proxy or
//! any other WAN link. It owns its own node identity (the `headless`
//! profile folder, like `--relay`) and exposes exactly three fact families
//! to the parent process: radio state, public text received, and public
//! send results. Every stdout line is one JSON object; the operator console
//! log goes to stderr and the rotating file log, never to the protocol
//! channel.
//!
//! The radio sits behind [`crate::outbound::FrameSink`] plus the lifecycle
//! calls of [`HeadlessRadio`], so the whole loop runs against a fake radio
//! in tests and against [`BleCentral`] in production. The wire contract is
//! documented in `docs/HEADLESS.md`.

use crate::app_dirs;
use crate::identity_store;
use crate::mesh_worker::Radio as RadioOptions;
use crate::outbound::{FrameSink, Outbound, QueueError, SendOutcome};
use anyhow::Result;
use rand::Rng;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, oneshot};
use witchat_ble::{BleCentral, BleEvent};
use witchat_core::relay_policy;
use witchat_core::router::PublicMessageEvidence;
use witchat_core::{ChatLine, MeshEvent, MeshRouter};
use witchat_crypto::Identity;
use witchat_protocol::{hexutil, Packet};

mod process;

use process::{CommandLine, ProtocolOutput};

pub const PROFILE: &str = "headless";
/// Bumped when a line of this contract changes meaning; see docs/HEADLESS.md.
pub const PROTOCOL_VERSION: u32 = 1;

/// A stdin line longer than this is refused, never parsed.
const MAX_LINE_BYTES: usize = 64 * 1024;
/// A public text body larger than this is refused before queueing.
const MAX_TEXT_BYTES: usize = 32 * 1024;
/// Public sends offered to the radio at once; further requests are refused
/// with `overflow`, so the parent process owns the retry policy.
const MAX_INFLIGHT_SENDS: usize = 16;
const MAX_OUTBOUND_JOBS: usize = 128;
/// Give completed writes time to report before starting radio release.
const SEND_DRAIN: Duration = Duration::from_millis(250);
/// Relay copies waiting to be re-sent; the oldest is dropped beyond this.
const MAX_PENDING_RELAYS: usize = 256;
/// Recent normalized message identities retained for local deduplication.
const MAX_MESSAGE_KEYS: usize = 4096;

const ANNOUNCE_EVERY: Duration = Duration::from_secs(15);
const RADIO_REPORT_EVERY: Duration = Duration::from_secs(30);
/// Poll within the router's five-second stall and thirty-second expiry limits.
const FRAGMENT_REPAIR_EVERY: Duration = Duration::from_secs(2);
/// The whole shutdown, including the radio release, fits in this budget.
const STOP_WAIT: Duration = Duration::from_secs(3);

/// What the headless loop needs from a radio beyond the frame sink: the
/// lifecycle calls it makes directly. The real radio is [`BleCentral`];
/// tests drive a fake.
trait HeadlessRadio: FrameSink {
    /// Release the radio; returns the ids the OS still holds afterwards.
    fn release(&self) -> impl Future<Output = Vec<String>> + Send;
    /// Read authoritative link and scan state after losing events.
    fn snapshot(&self) -> impl Future<Output = RadioSnapshot> + Send;
    /// Drop an outbound link that duplicates a newer one to the same peer.
    fn retire(&self, id: &str) -> impl Future<Output = bool> + Send;
}

#[derive(Default)]
struct RadioSnapshot {
    scan_status: Option<(bool, String)>,
    writable: Vec<String>,
}

impl HeadlessRadio for BleCentral {
    async fn release(&self) -> Vec<String> {
        BleCentral::shutdown(self).await
    }

    async fn snapshot(&self) -> RadioSnapshot {
        RadioSnapshot { scan_status: self.scan_status(), writable: self.writable_links().await }
    }

    async fn retire(&self, id: &str) -> bool {
        BleCentral::retire_duplicate(self, id).await
    }
}

/// One stable native message key, shared by every path a message can take:
/// direct frames, relay hops, reconnects and fragment reassembly. The body
/// text is the only part of the wire packet that survives all of those
/// unchanged (the payload bytes vary with fragmentation and legacy
/// envelopes, and a Rust hash is a process artifact), so the key hashes the
/// UTF-8 body.
pub fn message_key(sender_hex: &str, timestamp_ms: u64, content: &str) -> String {
    let digest = Sha256::digest(content.as_bytes());
    format!("bitchat.pub.v1:{sender_hex}:{timestamp_ms}:{}", hexutil::encode(&digest))
}

#[derive(Debug, Default, Clone)]
struct HeadlessStats {
    frames_in: usize,
    messages_in: usize,
    relay_scheduled: usize,
    relay_cancelled: usize,
    dedup_drops: usize,
    channel_lagged: u64,
    sends_admitted: usize,
    sends_sent_local: usize,
    sends_partial: usize,
    sends_uncertain: usize,
    sends_no_link: usize,
    sends_refused: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownReason {
    Eof,
    Requested,
    Interrupt,
    InputFailed,
    OutputFailed,
}

impl ShutdownReason {
    fn as_str(self) -> &'static str {
        match self {
            ShutdownReason::Eof => "eof",
            ShutdownReason::Requested => "requested",
            ShutdownReason::Interrupt => "interrupt",
            ShutdownReason::InputFailed => "input_failed",
            ShutdownReason::OutputFailed => "output_failed",
        }
    }
}

/// Radio facts known before the loop starts (adapter + peripheral setup).
#[derive(Debug, Clone, Default)]
pub(crate) struct RadioStartup {
    pub ready: bool,
    pub advertising: bool,
    pub reason: Option<String>,
    pub advertising_error: Option<String>,
}

/// Mutable node state. The loop keeps the channels as locals so the
/// `select!` future expressions never hold a borrow of this across an
/// await.
struct Node<S: HeadlessRadio> {
    router: MeshRouter,
    out: Outbound<S>,
    evt_tx: ProtocolOutput,
    results_tx: mpsc::UnboundedSender<(String, Option<SendOutcome>)>,
    ready: bool,
    reason: Option<String>,
    advertising: bool,
    advertising_error: Option<String>,
    stats: HeadlessStats,
    pending_sends: HashMap<String, PendingSend>,
    pending_relays: HashMap<String, (Packet, String, tokio::time::Instant)>,
    seen_messages: HashSet<String>,
    message_order: VecDeque<String>,
    last_public_timestamp: u64,
    shutdown: Option<ShutdownReason>,
}

struct PendingSend {
    key: String,
    packet: Packet,
}

impl<S: HeadlessRadio> Node<S> {
    fn emit(&self, mut value: Value) {
        value["v"] = json!(PROTOCOL_VERSION);
        if let Ok(line) = serde_json::to_string(&value) {
            self.evt_tx.send(line);
        }
    }

    fn send_announce(&mut self) {
        if let Some(packet) = self.router.build_announce() {
            self.router.remember_public(&packet);
            self.out.send(&packet);
        }
    }

    fn radio_state(&self) {
        let (link_ids, neighbors, link_count) = {
            let guard = self.out.links();
            (guard.views().iter().map(|l| l.id.to_string()).collect::<Vec<_>>(), guard.degree(), guard.views().len())
        };
        self.emit(json!({
            "type": "radio_state",
            "ready": self.ready,
            "reason": self.reason.as_ref().or(self.advertising_error.as_ref()),
            "advertising": self.advertising,
            "advertising_error": self.advertising_error,
            "links": link_count,
            "link_ids": link_ids,
            "neighbors": neighbors,
            "stats": {
                "frames_in": self.stats.frames_in,
                "messages_in": self.stats.messages_in,
                "relay_scheduled": self.stats.relay_scheduled,
                "relay_cancelled": self.stats.relay_cancelled,
                "dedup_drops": self.stats.dedup_drops,
                "channel_lagged": self.stats.channel_lagged,
                "sends_admitted": self.stats.sends_admitted,
                "sends_sent_local": self.stats.sends_sent_local,
                "sends_partial": self.stats.sends_partial,
                "sends_uncertain": self.stats.sends_uncertain,
                "outbound_drops": self.out.stats().queue_dropped,
                "sends_no_link": self.stats.sends_no_link,
                "sends_refused": self.stats.sends_refused,
            },
        }));
    }

    fn error(&self, request_id: Option<&str>, reason: &str) {
        self.emit(json!({
            "type": "error",
            "request_id": request_id,
            "reason": reason,
        }));
    }

    fn send_result(
        &self,
        request_id: &str,
        state: &str,
        key: Option<&str>,
        outcome: Option<&SendOutcome>,
        extra: Value,
    ) {
        let mut value = json!({
            "type": "send_result",
            "request_id": request_id,
            "state": state,
            "key": key,
            "frames": outcome.map(|o| o.frames),
            "links": outcome.map(|o| o.consistent_links.clone()),
        });
        if let (Some(object), Some(map)) = (value.as_object_mut(), extra.as_object()) {
            for (k, v) in map {
                object.insert(k.clone(), v.clone());
            }
        }
        self.emit(value);
    }

    fn cancel_relay(&mut self, key: &str) {
        if self.pending_relays.remove(key).is_some() {
            self.stats.relay_cancelled += 1;
        }
    }

    fn schedule_relay(&mut self, packet: Packet, ingress: &str) {
        let range = relay_policy::relay_delay_ms(&packet, self.router.link_degree);
        let delay = rand::thread_rng().gen_range(range);
        let key = MeshRouter::dedup_key(&packet);
        if self.pending_relays.len() >= MAX_PENDING_RELAYS {
            let oldest = self.pending_relays.iter().min_by_key(|(_, (_, _, at))| *at).map(|(k, _)| k.clone());
            if let Some(oldest) = oldest {
                self.cancel_relay(&oldest);
            }
        }
        let due = tokio::time::Instant::now() + Duration::from_millis(delay);
        self.pending_relays.insert(key, (packet, ingress.to_string(), due));
        self.stats.relay_scheduled += 1;
    }

    fn send_due_relays(&mut self) {
        let now = tokio::time::Instant::now();
        self.pending_relays.retain(|_, (packet, ingress, due)| {
            if *due > now {
                return true;
            }
            self.out.relay(packet, ingress);
            false
        });
    }

    fn bind_link(&mut self, link: &str, peer: &str) {
        let retire = {
            let mut links = self.out.links();
            if links.peer_of(link) == Some(peer) || !links.views().iter().any(|view| view.id == link) {
                return;
            }
            links.bind(link, peer)
        };
        let central = self.out.central().cloned();
        for old in retire {
            self.out.links().down(&old);
            if let Some(central) = &central {
                let central = central.clone();
                let old = old.clone();
                tokio::spawn(async move {
                    central.retire(&old).await;
                });
            }
        }
        self.radio_state();
    }

    fn sync_links(&self, known: &[String], reset_bindings: bool) {
        let mut links = self.out.links();
        if reset_bindings {
            *links = Default::default();
        }
        let retired: Vec<_> = links
            .views()
            .iter()
            .filter(|view| !known.iter().any(|id| id == view.id))
            .map(|view| view.id.to_string())
            .collect();
        for id in retired {
            links.down(&id);
        }
        for id in known {
            if !links.views().iter().any(|view| view.id == id) {
                links.up(id, Instant::now());
            }
        }
    }

    async fn recover_lagged_state(&mut self) {
        let snapshot = match self.out.central() {
            Some(radio) => radio.snapshot().await,
            None => RadioSnapshot::default(),
        };
        self.sync_links(&snapshot.writable, true);
        let (ready, detail) = snapshot.scan_status.unwrap_or_else(|| (false, "BLE state unavailable".into()));
        self.ready = ready;
        self.reason = (!ready).then_some(detail);
        self.radio_state();
    }

    fn clear_links(&mut self) {
        let ids: Vec<String> = self.out.links().views().iter().map(|l| l.id.to_string()).collect();
        for id in ids {
            self.out.links().down(&id);
        }
    }

    fn on_ble(&mut self, event: BleEvent) {
        match event {
            BleEvent::Adapter(_) => {}
            BleEvent::Radio { ready, detail } => {
                self.ready = ready;
                self.reason = (!ready).then_some(detail);
                if !ready {
                    self.clear_links();
                }
                self.radio_state();
            }
            BleEvent::PeerFound { .. } => {}
            BleEvent::Report(report) => {
                let ids: Vec<_> = report.links.into_iter().map(|link| link.id).collect();
                self.sync_links(&ids, false);
            }
            BleEvent::Connected { id, .. } => {
                self.out.links().up(&id, Instant::now());
                self.send_announce();
                self.out.flush_spool();
                self.radio_state();
            }
            BleEvent::Disconnected(id) => {
                self.out.links().down(&id);
                self.radio_state();
            }
            BleEvent::Error(err) => {
                self.reason = Some(err);
                self.radio_state();
            }
            BleEvent::NeedsReset(hint) => {
                self.reason = Some(hint);
                self.radio_state();
            }
            BleEvent::Frame { from, data } => self.on_frame(&from, &data),
        }
    }

    fn on_frame(&mut self, from: &str, data: &[u8]) {
        self.stats.frames_in += 1;
        let Some(packet) = Packet::decode(data) else { return };
        if let Some(peer) = self.router.direct_announcer_packet(&packet) {
            self.bind_link(from, &peer.hex);
        }
        self.router.link_degree = self.out.links().degree();
        let mut ingest = self.router.ingest_packet(packet);
        if let Some(key) = ingest.duplicate.take() {
            self.stats.dedup_drops += 1;
            self.cancel_relay(&key);
        }
        for packet in ingest.outbox.drain(..) {
            self.out.send(&packet);
        }
        if let Some(relay) = ingest.relay.take() {
            self.schedule_relay(relay, from);
        }
        for event in ingest.events {
            if let (MeshEvent::PublicMessage(line), Some(evidence)) = (event, ingest.public_message.take()) {
                self.emit_message(line, evidence, from);
            }
        }
    }

    fn emit_message(&mut self, line: ChatLine, evidence: PublicMessageEvidence, ingress: &str) {
        let Some(peer) = line.peer_id else { return };
        let key = message_key(&peer.hex, line.timestamp_ms, &line.content);
        if !self.seen_messages.insert(key.clone()) {
            self.stats.dedup_drops += 1;
            return;
        }
        self.message_order.push_back(key.clone());
        if self.message_order.len() > MAX_MESSAGE_KEYS {
            if let Some(oldest) = self.message_order.pop_front() {
                self.seen_messages.remove(&oldest);
            }
        }
        self.stats.messages_in += 1;
        self.emit(json!({
            "type": "message",
            "key": key,
            "peer_id": peer.hex,
            "display_name": line.from,
            "timestamp_ms": line.timestamp_ms,
            "text": line.content,
            "provenance": if evidence.gossip { "gossip" } else { "live" },
            "verified": evidence.verified,
            "ingress": ingress,
            "hops_left": evidence.ttl,
        }));
    }

    fn handle_line(&mut self, raw: &str) {
        if raw.len() > MAX_LINE_BYTES {
            self.error(None, "line too long");
            return;
        }
        let Ok(value) = serde_json::from_str::<Value>(raw) else {
            self.error(None, "malformed json");
            return;
        };
        match value.get("v").and_then(Value::as_u64) {
            Some(version) if version == PROTOCOL_VERSION as u64 => {}
            _ => {
                self.error(None, "unsupported protocol version (expected 1)");
                return;
            }
        }
        let request_id = value.get("request_id").and_then(Value::as_str).map(str::to_string);
        match value.get("type").and_then(Value::as_str).unwrap_or("") {
            "send_public" => self.send_public(request_id, &value),
            "radio_state" => self.radio_state(),
            "shutdown" => self.shutdown = Some(ShutdownReason::Requested),
            other => self.error(request_id.as_deref(), &format!("unknown type {other:?}")),
        }
    }

    fn send_public(&mut self, request_id: Option<String>, value: &Value) {
        let Some(request_id) = request_id else {
            self.error(None, "send_public requires a string request_id");
            return;
        };
        let Some(text) = value.get("text").and_then(Value::as_str) else {
            self.error(Some(&request_id), "send_public requires a string text");
            return;
        };
        if text.is_empty() {
            self.stats.sends_refused += 1;
            self.send_result(&request_id, "invalid", None, None, json!({"detail": "empty text"}));
            return;
        }
        if text.len() > MAX_TEXT_BYTES {
            self.stats.sends_refused += 1;
            self.send_result(&request_id, "too_large", None, None, json!({"detail": "text too long"}));
            return;
        }
        if self.pending_sends.len() >= MAX_INFLIGHT_SENDS {
            self.stats.sends_refused += 1;
            self.send_result(&request_id, "overflow", None, None, json!({"detail": "too many sends in flight"}));
            return;
        }
        if self.pending_sends.contains_key(&request_id) {
            self.stats.sends_refused += 1;
            self.error(Some(&request_id), "request_id is already in flight");
            return;
        }
        let timestamp = witchat_protocol::packet::now_millis().max(self.last_public_timestamp.saturating_add(1));
        let Some(packet) = self.router.build_public_message_at(text, timestamp) else {
            self.error(Some(&request_id), "could not build the public message packet");
            return;
        };
        let key = message_key(&hexutil::encode(&packet.sender_id), packet.timestamp, text);
        let rx = match self.out.send_tracked(&packet) {
            Ok(rx) => rx,
            Err(error) => {
                self.stats.sends_refused += 1;
                let (state, detail) = match error {
                    QueueError::NoRadio => ("no_radio", "no radio attached"),
                    QueueError::Full => ("overflow", "outbound queue is full"),
                    QueueError::Closed => ("no_radio", "outbound worker has stopped"),
                };
                self.send_result(&request_id, state, None, None, json!({"detail": detail}));
                return;
            }
        };
        self.last_public_timestamp = timestamp;
        self.stats.sends_admitted += 1;
        self.pending_sends.insert(request_id.clone(), PendingSend { key: key.clone(), packet });
        self.send_result(&request_id, "queued", Some(&key), None, json!({}));
        let results = self.results_tx.clone();
        tokio::spawn(async move {
            let outcome = rx.await.ok();
            let _ = results.send((request_id, outcome));
        });
    }

    fn on_send_result(&mut self, request_id: String, outcome: Option<SendOutcome>) {
        let Some(PendingSend { key, packet }) = self.pending_sends.remove(&request_id) else { return };
        let Some(outcome) = outcome else {
            self.stats.sends_uncertain += 1;
            self.send_result(
                &request_id,
                "uncertain",
                Some(&key),
                None,
                json!({"detail": "write outcome unavailable"}),
            );
            return;
        };
        if outcome.handed_off() {
            // A failed or uncertain send remains the parent's decision. Do
            // not publish it later in response to a sync request.
            self.router.remember_public(&packet);
            self.stats.sends_sent_local += 1;
            self.send_result(&request_id, "sent_local", Some(&key), Some(&outcome), json!({}));
        } else if outcome.partial() {
            self.stats.sends_partial += 1;
            self.send_result(
                &request_id,
                "partial",
                Some(&key),
                Some(&outcome),
                json!({"detail": "no link confirmed all frames; handoff uncertain", "links_per_frame": outcome.links_per_frame}),
            );
        } else {
            self.stats.sends_no_link += 1;
            self.send_result(&request_id, "no_link", Some(&key), Some(&outcome), json!({}));
        }
    }

    async fn goodbye(
        &mut self,
        reason: ShutdownReason,
        results: &mut mpsc::UnboundedReceiver<(String, Option<SendOutcome>)>,
    ) {
        self.stats.relay_cancelled += self.pending_relays.len();
        self.pending_relays.clear();
        let deadline = tokio::time::Instant::now() + STOP_WAIT;
        let _ = tokio::time::timeout(SEND_DRAIN, async {
            while !self.pending_sends.is_empty() {
                let Some((request_id, outcome)) = results.recv().await else { break };
                self.on_send_result(request_id, outcome);
            }
        })
        .await;
        let mut pending: Vec<_> = self.pending_sends.keys().cloned().collect();
        pending.sort();
        for request_id in pending {
            self.on_send_result(request_id, None);
        }
        self.out.stop();
        let mut released = self.out.central().is_none();
        let mut os_held = Vec::new();
        if let Some(radio) = self.out.central().cloned() {
            if let Ok(held) = tokio::time::timeout_at(deadline, radio.release()).await {
                released = true;
                os_held = held;
            }
        }
        self.emit(json!({
            "type": "goodbye",
            "reason": reason.as_str(),
            "radio_released": released,
            "os_held_links": os_held,
        }));
    }
}

/// One node run over any [`HeadlessRadio`]. Production passes the real
/// [`BleCentral`]; tests pass a fake and drive `cmd_rx` directly.
#[allow(clippy::too_many_arguments)]
async fn run_node<S: HeadlessRadio>(
    identity: Identity,
    startup: RadioStartup,
    central: Option<Arc<S>>,
    mut events: Option<broadcast::Receiver<BleEvent>>,
    mut cmd_rx: mpsc::Receiver<CommandLine>,
    evt_tx: ProtocolOutput,
    results_tx: mpsc::UnboundedSender<(String, Option<SendOutcome>)>,
    mut results_rx: mpsc::UnboundedReceiver<(String, Option<SendOutcome>)>,
    mut interrupt: Option<oneshot::Receiver<()>>,
) -> ShutdownReason {
    let (ui_tx, _) = std::sync::mpsc::channel();
    let out = Outbound::with_capacity(central.clone(), ui_tx, Some(MAX_OUTBOUND_JOBS));
    let mut node = Node {
        router: MeshRouter::new_public(identity),
        out,
        evt_tx,
        results_tx,
        ready: startup.ready,
        reason: startup.reason,
        advertising: startup.advertising,
        advertising_error: startup.advertising_error,
        stats: HeadlessStats::default(),
        pending_sends: HashMap::new(),
        pending_relays: HashMap::new(),
        seen_messages: HashSet::new(),
        message_order: VecDeque::new(),
        last_public_timestamp: 0,
        shutdown: None,
    };
    let mut announce_tick = tokio::time::interval(ANNOUNCE_EVERY);
    let mut radio_tick = tokio::time::interval(RADIO_REPORT_EVERY);
    let mut fragment_tick = tokio::time::interval(FRAGMENT_REPAIR_EVERY);
    announce_tick.tick().await;
    radio_tick.tick().await;

    node.send_announce();
    node.emit(json!({
        "type": "hello",
        "protocol": PROTOCOL_VERSION,
        "app_version": env!("CARGO_PKG_VERSION"),
        "node": {
            "peer_id": node.router.local_peer_id().hex,
            "nickname": node.router.identity.nickname.clone(),
        },
        "identity": app_dirs::data_dir().map(|d| d.join("identity.json")),
        "advertise": node.advertising,
    }));
    node.radio_state();

    let report = loop {
        let relay_at = node.pending_relays.values().map(|(_, _, at)| *at).min();
        tokio::select! {
            _ = announce_tick.tick() => {
                node.send_announce();
            }
            _ = radio_tick.tick() => node.radio_state(),
            _ = fragment_tick.tick() => {
                for packet in node.router.resync_fragments() {
                    node.out.send(&packet);
                }
            },
            _ = async {
                match relay_at {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            } => node.send_due_relays(),
            event = async {
                match events.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => match event {
                Ok(event) => node.on_ble(event),
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    node.stats.channel_lagged += n;
                    node.recover_lagged_state().await;
                }
                Err(broadcast::error::RecvError::Closed) => {
                    events = None;
                    node.ready = false;
                    node.reason = Some("BLE observation stream closed".into());
                    node.clear_links();
                    node.radio_state();
                },
            },
            line = cmd_rx.recv() => match line {
                Some(CommandLine::Text(line)) => node.handle_line(&line),
                Some(CommandLine::TooLong) => node.error(None, "line too long"),
                Some(CommandLine::InvalidUtf8) => node.error(None, "invalid utf-8"),
                None => break ShutdownReason::Eof,
            },
            result = results_rx.recv() => match result {
                Some((request_id, outcome)) => node.on_send_result(request_id, outcome),
                None => break ShutdownReason::Interrupt,
            },
            reason = node.evt_tx.stop.wait() => break reason,
            _ = async {
                match interrupt.as_mut() {
                    Some(rx) => rx.await,
                    None => std::future::pending().await,
                }
            } => break ShutdownReason::Interrupt,
        }
        if let Some(reason) = node.shutdown.take() {
            break reason;
        }
    };
    node.evt_tx.stop.request(report);
    node.goodbye(report, &mut results_rx).await;
    report
}

/// The real process entry: stdin/stdout channels, SIGINT, and the real
/// radio. The parent owns this process; closing stdin or sending
/// `{"v":1,"type":"shutdown"}` stops it within [`STOP_WAIT`] plus slack.
pub fn run(radio: RadioOptions, nickname: Option<String>) -> Result<()> {
    let result =
        process::run_with(std::io::BufReader::new(std::io::stdin()), std::io::stdout(), move |commands, output| {
            node_process(radio, nickname, commands, output)
        });
    if result.as_ref().is_err_and(|err| err.is::<process::ShutdownDeadline>()) {
        eprintln!("witchat --headless-mesh: shutdown exceeded its bound; exiting");
        std::process::exit(3);
    }
    result
}

async fn node_process(
    radio: RadioOptions,
    nickname: Option<String>,
    cmd_rx: mpsc::Receiver<CommandLine>,
    evt_tx: ProtocolOutput,
) -> Result<()> {
    let identity = match identity_store::load_or_create(nickname) {
        Ok(identity) => identity,
        Err(_) => {
            evt_tx.send(
                json!({"v": PROTOCOL_VERSION, "type": "error", "request_id": null, "reason": "identity setup failed"})
                    .to_string(),
            );
            anyhow::bail!("headless identity setup failed");
        }
    };
    let (results_tx, results_rx) = mpsc::unbounded_channel();
    let stop = evt_tx.stop.clone();
    tokio::spawn(async move {
        match tokio::signal::ctrl_c().await {
            Ok(()) => stop.request(ShutdownReason::Interrupt),
            Err(_) => tracing::warn!("headless: could not register Ctrl-C handler"),
        }
    });
    let Ok(mut central) = BleCentral::connect_adapter().await else {
        let _ = run_node(
            identity,
            RadioStartup {
                ready: false,
                advertising: false,
                reason: Some("no Bluetooth adapter".into()),
                advertising_error: None,
            },
            None::<Arc<BleCentral>>,
            None,
            cmd_rx,
            evt_tx,
            results_tx,
            results_rx,
            None,
        )
        .await;
        return Ok(());
    };
    central.include_testnet(radio.testnet);
    central.set_low_power(radio.low_power);
    let scan = Arc::new(central);
    let events = scan.subscribe();
    let scan_c = scan.clone();
    tokio::spawn(async move { scan_c.maintain_scan().await });
    let pump_c = scan.clone();
    tokio::spawn(async move {
        let _ = pump_c.pump().await;
    });
    let (advertising, reason) = if !radio.advertise {
        (false, None)
    } else {
        match scan.start_peripheral().await {
            Ok(_) => (true, None),
            Err(err) => (false, Some(format!("central-only: {err}"))),
        }
    };
    let _ = run_node(
        identity,
        RadioStartup {
            ready: false,
            advertising,
            reason: Some("waiting for BLE scan".into()),
            advertising_error: reason,
        },
        Some(scan.clone()),
        Some(events),
        cmd_rx,
        evt_tx,
        results_tx,
        results_rx,
        None,
    )
    .await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use witchat_protocol::{MessageType, DEFAULT_TTL};

    const LINK_OUT: &str = "out:AA";
    const LINK_IN: &str = "in:BB";

    /// A configurable radio double: records every frame, accepts frames on
    /// a scripted per-broadcast link list (or its default links), and can
    /// hold broadcasts behind a permit gate so tests control completion.
    struct FakeRadio {
        state: Mutex<FakeState>,
        events_tx: broadcast::Sender<BleEvent>,
        gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    }

    #[derive(Default)]
    struct FakeState {
        frames: Vec<(Vec<u8>, Vec<String>)>,
        schedule: VecDeque<Vec<String>>,
        default_links: Vec<String>,
        /// Accept every other frame on the second list, to model a packet
        /// whose frames split across two links.
        alternate: Option<(Vec<String>, Vec<String>)>,
        released: bool,
    }

    impl FakeRadio {
        fn new(default_links: &[&str]) -> Self {
            Self {
                state: Mutex::new(FakeState {
                    default_links: default_links.iter().map(|s| s.to_string()).collect(),
                    ..FakeState::default()
                }),
                events_tx: broadcast::channel(64).0,
                gate: Mutex::new(None),
            }
        }

        /// Accept alternating frames on each of two link lists.
        fn alternating(&self, first: &[&str], second: &[&str]) {
            let to_vec = |links: &[&str]| links.iter().map(|s| s.to_string()).collect::<Vec<_>>();
            self.state.lock().unwrap().alternate = Some((to_vec(first), to_vec(second)));
        }

        fn set_default_links(&self, links: &[&str]) {
            self.state.lock().unwrap().default_links = links.iter().map(|s| s.to_string()).collect();
        }

        /// Hold every broadcast until `add_permits` releases them.
        fn gated(&self) {
            *self.gate.lock().unwrap() = Some(Arc::new(tokio::sync::Semaphore::new(0)));
        }

        fn release_broadcasts(&self, count: usize) {
            if let Some(gate) = self.gate.lock().unwrap().as_ref() {
                gate.add_permits(count);
            }
        }

        fn events(&self) -> broadcast::Receiver<BleEvent> {
            self.events_tx.subscribe()
        }

        fn send_event(&self, event: BleEvent) {
            let _ = self.events_tx.send(event);
        }

        /// Broadcasts that carry a public message packet.
        fn message_frames(&self) -> usize {
            self.state
                .lock()
                .unwrap()
                .frames
                .iter()
                .filter(|(f, _)| Packet::decode(f).is_some_and(|p| p.type_id == MessageType::Message as u8))
                .count()
        }

        fn released(&self) -> bool {
            self.state.lock().unwrap().released
        }
    }

    impl FakeRadio {
        async fn write(&self, frame: &[u8], skip: &[String]) -> Vec<String> {
            let (accept, gate) = {
                let mut state = self.state.lock().unwrap();
                state.frames.push((frame.to_vec(), skip.to_vec()));
                let accept = if let Some((first, second)) = &state.alternate {
                    let flip = state.frames.len() % 2 == 1;
                    (if flip { first } else { second }).clone()
                } else {
                    state.schedule.pop_front().unwrap_or_else(|| state.default_links.clone())
                };
                let gate = self.gate.lock().unwrap().clone();
                (accept, gate)
            };
            if let Some(gate) = gate {
                gate.acquire().await.unwrap().forget();
            }
            accept.into_iter().filter(|id| !skip.contains(id)).collect()
        }
    }

    impl FrameSink for FakeRadio {
        async fn broadcast(&self, frame: &[u8], skip: &[String]) -> usize {
            self.write(frame, skip).await.len()
        }

        async fn broadcast_tracked(&self, frame: &[u8], skip: &[String]) -> Vec<witchat_ble::LinkHandoff> {
            self.write(frame, skip)
                .await
                .into_iter()
                .map(|id| witchat_ble::LinkHandoff {
                    link: witchat_ble::LinkKey { id, generation: 1 },
                    handed_off: true,
                })
                .collect()
        }

        async fn write_limit(&self) -> Option<usize> {
            Some(244)
        }
    }

    impl HeadlessRadio for FakeRadio {
        async fn snapshot(&self) -> RadioSnapshot {
            RadioSnapshot::default()
        }

        async fn release(&self) -> Vec<String> {
            self.state.lock().unwrap().released = true;
            Vec::new()
        }

        async fn retire(&self, _id: &str) -> bool {
            false
        }
    }

    /// Drives `run_node` in the background against a fake radio and
    /// collects its JSON protocol lines.
    struct Harness {
        radio: Arc<FakeRadio>,
        node: PeerNode,
        cmd_tx: mpsc::Sender<CommandLine>,
        evt_rx: mpsc::Receiver<String>,
        /// Held so the interrupt channel stays open until the test ends.
        _stop_tx: Option<oneshot::Sender<()>>,
        task: Option<tokio::task::JoinHandle<ShutdownReason>>,
    }

    /// A fake mesh peer with its own stable identity: its announce and
    /// signed messages feed the node like real radio frames would.
    struct PeerNode {
        router: MeshRouter,
    }

    impl PeerNode {
        fn new() -> Self {
            Self { router: MeshRouter::new(Identity::generate("tester")) }
        }

        fn announce_frame(&self) -> Vec<u8> {
            self.router.build_announce().unwrap().encode(true).unwrap()
        }

        /// A signed public message packet from this peer, at `timestamp`.
        fn message(&self, text: &str, timestamp: u64, ttl: u8, rsr: bool) -> Vec<u8> {
            let mut packet =
                Packet::new(MessageType::Message as u8, self.router.identity.sender_id(), text.as_bytes().to_vec());
            packet.timestamp = timestamp;
            packet.ttl = ttl;
            packet.is_rsr = rsr;
            witchat_crypto::sign_packet(&mut packet, self.router.identity.signing_key());
            packet.encode(true).unwrap()
        }

        fn fragmented(&self, text: &str, timestamp: u64) -> Vec<Vec<u8>> {
            let mut packet =
                Packet::new(MessageType::Message as u8, self.router.identity.sender_id(), text.as_bytes().to_vec());
            packet.timestamp = timestamp;
            packet.ttl = DEFAULT_TTL;
            witchat_crypto::sign_packet(&mut packet, self.router.identity.signing_key());
            witchat_protocol::split_packet(&packet, Some(201)).unwrap().iter().filter_map(|p| p.encode(true)).collect()
        }
    }

    async fn harness(default_links: &[&str]) -> Harness {
        let radio = Arc::new(FakeRadio::new(default_links));
        let node = PeerNode::new();
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let (evt_tx, evt_rx) = ProtocolOutput::for_test();
        let (results_tx, results_rx) = mpsc::unbounded_channel();
        let (stop_tx, stop_rx) = oneshot::channel();
        let events = radio.events();
        let task: tokio::task::JoinHandle<ShutdownReason> = tokio::spawn(run_node(
            Identity::generate("headless-node"),
            RadioStartup { ready: true, advertising: false, reason: None, advertising_error: None },
            Some(radio.clone()),
            Some(events),
            cmd_rx,
            evt_tx,
            results_tx,
            results_rx,
            Some(stop_rx),
        ));
        Harness { radio, node, cmd_tx, evt_rx, _stop_tx: Some(stop_tx), task: Some(task) }
    }

    impl Harness {
        async fn line(&mut self, line: &str) {
            self.cmd_tx.send(CommandLine::Text(line.to_string())).await.unwrap();
        }

        /// The next event of one type, failing the test after 5 s.
        async fn wait_for(&mut self, kind: &str) -> Value {
            self.wait_for_matching(kind, |_| true).await
        }

        async fn wait_for_matching(&mut self, kind: &str, pred: impl Fn(&Value) -> bool) -> Value {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                assert!(tokio::time::Instant::now() < deadline, "timed out waiting for a {kind} event");
                let line = tokio::time::timeout(Duration::from_secs(5), self.evt_rx.recv())
                    .await
                    .expect("timed out")
                    .expect("event channel closed");
                let value: Value = serde_json::from_str(&line).expect("protocol line is json");
                assert_eq!(value["v"], PROTOCOL_VERSION, "every line is versioned");
                if value["type"] == kind && pred(&value) {
                    return value;
                }
            }
        }

        /// Announce the peer, then feed it a frame from its link.
        async fn connect_peer(&mut self) {
            self.radio.send_event(BleEvent::Connected { id: LINK_IN.to_string(), name: "phone".into() });
            let announce = self.node.announce_frame();
            self.radio.send_event(BleEvent::Frame { from: LINK_IN.to_string(), data: announce });
            self.wait_for_matching("radio_state", |v| v["neighbors"].as_u64().unwrap_or(0) >= 1).await;
        }

        async fn feed_message(&mut self, frame: Vec<u8>) {
            self.radio.send_event(BleEvent::Frame { from: LINK_IN.to_string(), data: frame });
        }

        /// End stdin (EOF) and join the node task.
        async fn stop(mut self) -> ShutdownReason {
            self.cmd_tx = mpsc::channel(1).0; // replacing the field drops the real sender
            drop(self.cmd_tx);
            let task = self.task.take().expect("task");
            let report = task.await.expect("node task");
            let _ = self.evt_rx.try_recv();
            report
        }

        /// Join the node task without ending stdin (after a shutdown command).
        async fn finish(mut self) -> ShutdownReason {
            let task = self.task.take().expect("task");
            task.await.expect("node task")
        }
    }

    fn text_of(event: &Value) -> &str {
        event["text"].as_str().expect("message text")
    }

    /// Text the wire compressor cannot squash below one frame: the v2 wire
    /// format compresses payloads, so a repeated phrase would travel whole.
    fn incompressible(chars: usize) -> String {
        let mut state = 0x9E3779B97F4A7C15u64;
        (0..chars)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let nibble = ((state >> 8) & 0xF) as usize;
                (b'0' + nibble as u8 + if nibble > 9 { 39 } else { 0 }) as char
            })
            .collect()
    }

    #[tokio::test]
    async fn hello_reports_the_node_identity_and_protocol() {
        let mut h = harness(&[LINK_OUT]).await;
        let hello = h.wait_for("hello").await;
        assert_eq!(hello["protocol"], PROTOCOL_VERSION);
        assert_eq!(hello["node"]["nickname"], "headless-node");
        assert!(hello["node"]["peer_id"].as_str().unwrap().len() == 16);
        let state = h.wait_for("radio_state").await;
        assert_eq!(state["ready"], true);
        h.stop().await;
    }

    #[tokio::test]
    async fn fresh_public_text_arrives_once_with_a_stable_key() {
        let mut h = harness(&[LINK_OUT]).await;
        h.connect_peer().await;
        let frame = h.node.message("hello from the peer", 1_700_000_000_000, DEFAULT_TTL, false);
        let frame_len = frame.len();
        h.feed_message(frame).await;
        let event = h.wait_for("message").await;
        assert_eq!(text_of(&event), "hello from the peer");
        assert_eq!(event["provenance"], "live");
        assert_eq!(event["verified"], true, "a signed message from a verified peer");
        assert_eq!(event["ingress"], LINK_IN);
        let key = event["key"].as_str().unwrap().to_string();
        assert_eq!(h.node.message("hello from the peer", 1_700_000_000_000, DEFAULT_TTL, false).len(), frame_len);
        let replay = h.node.message("hello from the peer", 1_700_000_000_000, DEFAULT_TTL, false);
        h.feed_message(replay).await;
        h.feed_message(h.node.message("second message", 1_700_000_000_001, DEFAULT_TTL, false)).await;
        let second = h.wait_for("message").await;
        assert_eq!(text_of(&second), "second message", "the duplicate never produced a second event");
        assert_ne!(second["key"].as_str().unwrap(), key);
        h.stop().await;
    }

    #[tokio::test]
    async fn the_key_survives_hops_and_reconnects() {
        let mut h = harness(&[LINK_OUT]).await;
        h.connect_peer().await;
        let frame = h.node.message("mesh text", 1_700_000_000_000, DEFAULT_TTL, false);
        h.feed_message(frame).await;
        let direct = h.wait_for("message").await;
        let direct_key = direct["key"].as_str().unwrap().to_string();

        // A fresh node (as after a restart) hears the same packet relayed by
        // a second hop: lower TTL, different link, same key.
        let mut h2 = harness(&[LINK_OUT]).await;
        h2.connect_peer().await;
        let relayed = h.node.message("mesh text", 1_700_000_000_000, DEFAULT_TTL - 1, false);
        h2.feed_message(relayed).await;
        let relayed_event = h2.wait_for("message").await;
        assert_eq!(relayed_event["key"].as_str().unwrap(), direct_key, "the key ignores TTL and link");
        h2.stop().await;
        h.stop().await;
    }

    #[tokio::test]
    async fn same_sender_and_time_with_different_bodies_get_distinct_keys() {
        let mut h = harness(&[LINK_OUT]).await;
        h.connect_peer().await;
        h.feed_message(h.node.message("alpha", 1_700_000_000_000, DEFAULT_TTL, false)).await;
        h.feed_message(h.node.message("beta", 1_700_000_000_000, DEFAULT_TTL, false)).await;
        let first = h.wait_for("message").await;
        let second = h.wait_for("message").await;
        assert_ne!(first["key"].as_str().unwrap(), second["key"].as_str().unwrap());
        assert_eq!(first["timestamp_ms"], second["timestamp_ms"]);
        h.stop().await;
    }

    #[tokio::test]
    async fn gossip_replay_is_labeled_gossip() {
        let mut h = harness(&[LINK_OUT]).await;
        h.connect_peer().await;
        h.feed_message(h.node.message("stored copy", 1_700_000_000_002, DEFAULT_TTL, true)).await;
        let event = h.wait_for("message").await;
        assert_eq!(text_of(&event), "stored copy");
        assert_eq!(event["provenance"], "gossip");
        h.stop().await;
    }

    #[tokio::test]
    async fn fragmented_messages_reassemble_to_one_stable_key() {
        let mut h = harness(&[LINK_OUT]).await;
        h.connect_peer().await;
        let body = incompressible(1200);
        let timestamp = 1_700_000_003_000;
        let full = h.node.message(&body, timestamp, DEFAULT_TTL, false);
        let fragments = h.node.fragmented(&body, timestamp);
        assert!(fragments.len() > 1, "the test body actually fragments");
        for fragment in fragments {
            h.feed_message(fragment).await;
        }
        let event = h.wait_for("message").await;
        assert_eq!(text_of(&event), body);
        // The key matches what an unfragmented copy of the same body gets.
        let expected = message_key(event["peer_id"].as_str().unwrap(), event["timestamp_ms"].as_u64().unwrap(), &body);
        assert_eq!(event["key"].as_str().unwrap(), expected);
        let _ = full;
        h.stop().await;
    }

    #[tokio::test]
    async fn mixed_fragments_use_their_own_authorship_and_gossip_evidence() {
        let mut h = harness(&[LINK_OUT]).await;
        h.connect_peer().await;
        let timestamp = witchat_protocol::packet::now_millis();
        let original = h.node.message("first body", timestamp, DEFAULT_TTL, false);
        h.feed_message(original.clone()).await;
        let first = h.wait_for("message").await;
        assert_eq!(first["verified"], true);
        h.feed_message(original).await;
        let text = incompressible(1200);
        let mut unsigned =
            Packet::new(MessageType::Message as u8, h.node.router.identity.sender_id(), text.as_bytes().to_vec());
        unsigned.timestamp = timestamp;
        let mut frames: Vec<_> = witchat_protocol::split_packet(&unsigned, Some(201))
            .unwrap()
            .iter()
            .map(|packet| packet.encode(true).unwrap())
            .collect();
        let mut replay = Packet::decode(&frames[0]).unwrap();
        replay.is_rsr = true;
        frames[0] = replay.encode(true).unwrap();
        for frame in frames {
            h.feed_message(frame).await;
        }
        let second = h.wait_for("message").await;
        assert_eq!(second["text"], text);
        assert_ne!(second["key"], first["key"]);
        assert_eq!(second["verified"], false, "the previous signed message cannot verify a different body");
        assert_eq!(second["provenance"], "gossip");
        h.stop().await;
    }

    #[tokio::test]
    async fn a_send_reports_queue_admission_then_local_handoff() {
        let mut h = harness(&[LINK_OUT]).await;
        h.wait_for("radio_state").await;
        h.line(r#"{"v":1,"type":"send_public","request_id":"r1","text":"hello mesh"}"#).await;
        let queued = h.wait_for("send_result").await;
        assert_eq!(queued["state"], "queued");
        assert_eq!(queued["request_id"], "r1");
        assert!(queued["key"].as_str().unwrap().starts_with("bitchat.pub.v1:"));
        let done = h.wait_for_matching("send_result", |v| v["request_id"] == "r1" && v["state"] != "queued").await;
        assert_eq!(done["state"], "sent_local");
        assert_eq!(done["links"], json!([LINK_OUT]));
        assert_eq!(done["frames"], 1);
        assert_eq!(h.radio.message_frames(), 1, "exactly one message frame went out");
        h.stop().await;
    }

    #[tokio::test]
    async fn public_sync_serves_only_locally_confirmed_sends() {
        let mut h = harness(&[]).await;
        h.wait_for("radio_state").await;
        h.line(r#"{"v":1,"type":"send_public","request_id":"missed","text":"no writer"}"#).await;
        let missed = h.wait_for_matching("send_result", |v| v["state"] != "queued").await;
        assert_eq!(missed["state"], "no_link");
        h.radio.set_default_links(&[LINK_OUT]);
        h.line(r#"{"v":1,"type":"send_public","request_id":"ok","text":"confirmed"}"#).await;
        let ok = h.wait_for_matching("send_result", |v| v["state"] != "queued").await;
        assert_eq!(ok["state"], "sent_local");

        let sync = Packet::new(
            MessageType::RequestSync as u8,
            h.node.router.identity.sender_id(),
            witchat_protocol::RequestSync::empty_ask().encode(),
        );
        h.feed_message(sync.encode(true).unwrap()).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let replays: Vec<_> = h
                    .radio
                    .state
                    .lock()
                    .unwrap()
                    .frames
                    .iter()
                    .filter_map(|(frame, _)| {
                        let packet = Packet::decode(frame)?;
                        (packet.type_id == MessageType::Message as u8 && packet.is_rsr).then_some(packet.payload)
                    })
                    .collect();
                if !replays.is_empty() {
                    assert_eq!(replays, [b"confirmed".to_vec()]);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        h.stop().await;
    }

    #[tokio::test]
    async fn a_send_with_no_links_reports_no_link_honestly() {
        let mut h = harness(&[]).await;
        h.wait_for("radio_state").await;
        h.line(r#"{"v":1,"type":"send_public","request_id":"r2","text":"nobody there"}"#).await;
        let queued = h.wait_for("send_result").await;
        assert_eq!(queued["state"], "queued", "queue admission still happens");
        let done = h.wait_for_matching("send_result", |v| v["state"] != "queued").await;
        assert_eq!(done["state"], "no_link");
        assert_eq!(done["links"], json!([]));
        h.stop().await;
    }

    #[tokio::test]
    async fn frames_split_across_links_report_partial() {
        let mut h = harness(&[]).await;
        h.radio.alternating(&[LINK_OUT], &[LINK_IN]);
        h.wait_for("radio_state").await;
        let body = incompressible(1200);
        let probe = Packet::new(MessageType::Message as u8, [1u8; 8], body.as_bytes().to_vec());
        let wire = probe.encode(false).map(|b| b.len()).unwrap_or(0);
        assert!(wire > 201, "the test body must exceed one frame on the wire, got {wire}");
        let line = format!(
            r#"{{"v":1,"type":"send_public","request_id":"r3","text":{} }}"#,
            serde_json::to_string(&body).unwrap()
        );
        h.line(&line).await;
        let done = h.wait_for_matching("send_result", |v| v["state"] != "queued").await;
        assert_eq!(done["state"], "partial", "no one link carried every frame");
        assert!(done["frames"].as_u64().unwrap() >= 2);
        let per_frame = done["links_per_frame"].as_array().unwrap();
        for links in per_frame {
            assert_eq!(links.as_array().unwrap().len(), 1, "each frame carried by one link");
        }
        assert_ne!(
            per_frame[0].as_array().unwrap()[0],
            per_frame[1].as_array().unwrap()[0],
            "consecutive frames landed on different links"
        );
        h.stop().await;
    }

    #[tokio::test]
    async fn sends_are_bounded_and_overflow_is_refused() {
        let mut h = harness(&[LINK_OUT]).await;
        h.radio.gated();
        h.wait_for("radio_state").await;
        // The initial announce runs on the same writer.
        for n in 0..MAX_INFLIGHT_SENDS {
            let line = format!(r#"{{"v":1,"type":"send_public","request_id":"g{n}","text":"burst {n}"}}"#);
            h.line(&line).await;
        }
        for n in 0..MAX_INFLIGHT_SENDS {
            let queued = h.wait_for_matching("send_result", |v| v["state"] == "queued").await;
            assert_eq!(queued["request_id"], format!("g{n}"));
        }
        h.line(r#"{"v":1,"type":"send_public","request_id":"extra","text":"one too many"}"#).await;
        let refused = h.wait_for("send_result").await;
        assert_eq!(refused["state"], "overflow");
        assert_eq!(refused["request_id"], "extra");
        h.radio.release_broadcasts(1 + MAX_INFLIGHT_SENDS);
        for _ in 0..MAX_INFLIGHT_SENDS {
            let done = h.wait_for_matching("send_result", |v| v["state"] != "queued").await;
            assert_eq!(done["state"], "sent_local");
        }
        // The in-flight slots are free again.
        h.radio.release_broadcasts(1);
        h.line(r#"{"v":1,"type":"send_public","request_id":"after","text":"fits now"}"#).await;
        let queued = h.wait_for_matching("send_result", |v| v["request_id"] == "after").await;
        assert_eq!(queued["state"], "queued");
        h.stop().await;
    }

    #[tokio::test]
    async fn duplicate_request_id_cannot_replace_an_outstanding_send() {
        let mut h = harness(&[LINK_OUT]).await;
        h.radio.gated();
        h.wait_for("radio_state").await;
        h.line(r#"{"v":1,"type":"send_public","request_id":"same","text":"first"}"#).await;
        let queued = h.wait_for("send_result").await;
        h.line(r#"{"v":1,"type":"send_public","request_id":"same","text":"second"}"#).await;
        let error = h.wait_for("error").await;
        assert_eq!(error["request_id"], "same");
        h.radio.release_broadcasts(2);
        let terminal = h.wait_for("send_result").await;
        assert_eq!(terminal["state"], "sent_local");
        assert_eq!(terminal["key"], queued["key"]);
        h.stop().await;
    }

    #[tokio::test]
    async fn shutdown_marks_a_pending_write_uncertain_before_goodbye() {
        let mut h = harness(&[LINK_OUT]).await;
        h.radio.gated();
        h.wait_for("radio_state").await;
        h.line(r#"{"v":1,"type":"send_public","request_id":"pending","text":"maybe"}"#).await;
        let queued = h.wait_for("send_result").await;
        h.line(r#"{"v":1,"type":"shutdown"}"#).await;
        let terminal = h.wait_for("send_result").await;
        assert_eq!(terminal["state"], "uncertain");
        assert_eq!(terminal["key"], queued["key"]);
        h.wait_for("goodbye").await;
        assert_eq!(h.finish().await, ShutdownReason::Requested);
    }

    #[tokio::test]
    async fn oversized_and_empty_texts_are_refused_before_queueing() {
        let mut h = harness(&[LINK_OUT]).await;
        h.wait_for("radio_state").await;
        let big = "x".repeat(MAX_TEXT_BYTES + 1);
        let line = format!(
            r#"{{"v":1,"type":"send_public","request_id":"big","text":{} }}"#,
            serde_json::to_string(&big).unwrap()
        );
        h.line(&line).await;
        let refused = h.wait_for("send_result").await;
        assert_eq!(refused["state"], "too_large");
        h.line(r#"{"v":1,"type":"send_public","request_id":"empty","text":""}"#).await;
        let refused = h.wait_for("send_result").await;
        assert_eq!(refused["state"], "invalid");
        h.line(r#"{"v":1,"type":"send_public","text":"no request id"}"#).await;
        let error = h.wait_for("error").await;
        assert!(error["reason"].as_str().unwrap().contains("request_id"));
        h.stop().await;
    }

    #[tokio::test]
    async fn malformed_and_versionless_lines_get_errors() {
        let mut h = harness(&[LINK_OUT]).await;
        h.wait_for("radio_state").await;
        h.line("not json at all").await;
        let error = h.wait_for("error").await;
        assert_eq!(error["reason"], "malformed json");
        h.line(r#"{"type":"send_public"}"#).await;
        let error = h.wait_for("error").await;
        assert!(error["reason"].as_str().unwrap().contains("version"));
        h.line(r#"{"v":1,"type":"dance"}"#).await;
        let error = h.wait_for("error").await;
        assert!(error["reason"].as_str().unwrap().contains("unknown type"));
        h.stop().await;
    }

    #[tokio::test]
    async fn announce_binding_updates_neighbor_count_immediately() {
        let mut h = harness(&[LINK_OUT, LINK_IN]).await;
        h.wait_for("radio_state").await;
        for link in [LINK_OUT, LINK_IN] {
            h.radio.send_event(BleEvent::Connected { id: link.into(), name: "peer".into() });
        }
        h.wait_for_matching("radio_state", |v| v["links"] == 2 && v["neighbors"] == 2).await;
        for link in [LINK_OUT, LINK_IN] {
            h.radio.send_event(BleEvent::Frame { from: link.into(), data: h.node.announce_frame() });
        }
        h.wait_for_matching("radio_state", |v| v["links"] == 2 && v["neighbors"] == 1).await;
        h.stop().await;
    }

    #[tokio::test]
    async fn lag_discards_stale_links_when_no_snapshot_is_available() {
        let mut h = harness(&[LINK_OUT]).await;
        h.wait_for("radio_state").await;
        h.radio.send_event(BleEvent::Connected { id: LINK_OUT.into(), name: "peer".into() });
        h.wait_for_matching("radio_state", |v| v["links"] == 1).await;
        h.radio.send_event(BleEvent::Disconnected(LINK_OUT.into()));
        for _ in 0..128 {
            h.radio.send_event(BleEvent::PeerFound { id: "peer".into(), name: "peer".into() });
        }
        let state = h.wait_for_matching("radio_state", |v| v["stats"]["channel_lagged"].as_u64().unwrap() > 0).await;
        assert_eq!(state["links"], 0);
        assert_eq!(state["ready"], false);
        assert_eq!(state["reason"], "BLE state unavailable");
        h.stop().await;
    }

    #[tokio::test]
    async fn a_down_radio_reports_honest_reasons_and_send_states() {
        let mut h = harness(&[LINK_OUT]).await;
        h.wait_for("radio_state").await;
        h.radio.send_event(BleEvent::Radio { ready: false, detail: "adapter off".into() });
        h.radio.set_default_links(&[]);
        let state = h.wait_for_matching("radio_state", |v| v["ready"] == false).await;
        assert_eq!(state["reason"], "adapter off");
        h.line(r#"{"v":1,"type":"send_public","request_id":"down","text":"still tried"}"#).await;
        let done = h.wait_for_matching("send_result", |v| v["state"] != "queued").await;
        assert_eq!(done["state"], "no_link", "the send is honestly not delivered");
        h.stop().await;
    }

    #[cfg(unix)]
    #[test]
    fn process_stays_alive_past_the_former_shutdown_budget() {
        use std::io::{BufRead, BufReader, Write};
        use std::os::unix::net::UnixStream;

        let (mut client, input) = UnixStream::pair().unwrap();
        let (output, events) = UnixStream::pair().unwrap();
        events.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut events = BufReader::new(events);
        let (finished, completion) = std::sync::mpsc::channel();
        let process = std::thread::spawn(move || {
            let result = process::run_with(BufReader::new(input), output, |commands, events| async move {
                let radio = Arc::new(FakeRadio::new(&[LINK_OUT]));
                let (results_tx, results_rx) = mpsc::unbounded_channel();
                run_node(
                    Identity::generate("headless-test"),
                    RadioStartup { ready: true, advertising: false, reason: None, advertising_error: None },
                    Some(radio.clone()),
                    Some(radio.events()),
                    commands,
                    events,
                    results_tx,
                    results_rx,
                    None,
                )
                .await;
                Ok(())
            });
            let _ = finished.send(result);
        });
        let mut line = String::new();
        events.read_line(&mut line).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&line).unwrap()["type"], "hello");
        std::thread::sleep(Duration::from_millis(13_100));
        let exited_early = process.is_finished();
        assert!(!exited_early, "process stopped while stdin and radio were healthy");
        writeln!(client, r#"{{"v":1,"type":"shutdown"}}"#).unwrap();
        loop {
            line.clear();
            assert_ne!(events.read_line(&mut line).unwrap(), 0, "expected goodbye");
            if serde_json::from_str::<Value>(&line).unwrap()["type"] == "goodbye" {
                break;
            }
        }
        completion.recv_timeout(Duration::from_secs(5)).expect("process exits with stdin still open").unwrap();
        process.join().unwrap();
        drop(client);
    }

    #[tokio::test]
    async fn shutdown_command_releases_the_radio_within_bounds() {
        let mut h = harness(&[LINK_OUT]).await;
        h.wait_for("radio_state").await;
        h.line(r#"{"v":1,"type":"shutdown"}"#).await;
        let goodbye = h.wait_for("goodbye").await;
        assert_eq!(goodbye["reason"], "requested");
        assert_eq!(goodbye["radio_released"], true);
        assert!(h.radio.released());
        let report = h.finish().await;
        assert_eq!(report, ShutdownReason::Requested);
    }

    #[tokio::test]
    async fn stdin_eof_shuts_down_cleanly() {
        let mut h = harness(&[LINK_OUT]).await;
        h.wait_for("radio_state").await;
        let report = h.stop().await;
        assert_eq!(report, ShutdownReason::Eof);
    }

    #[tokio::test]
    async fn interrupt_shuts_down_cleanly() {
        let radio = Arc::new(FakeRadio::new(&[LINK_OUT]));
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let (evt_tx, mut evt_rx) = ProtocolOutput::for_test();
        let (results_tx, results_rx) = mpsc::unbounded_channel();
        let (stop_tx, stop_rx) = oneshot::channel();
        let events = radio.events();
        let task: tokio::task::JoinHandle<ShutdownReason> = tokio::spawn(run_node(
            Identity::generate("headless-node"),
            RadioStartup { ready: true, advertising: false, reason: None, advertising_error: None },
            Some(radio.clone()),
            Some(events),
            cmd_rx,
            evt_tx,
            results_tx,
            results_rx,
            Some(stop_rx),
        ));
        let _ = cmd_tx;
        // hello and the first radio_state arrive before the interrupt.
        for _ in 0..2 {
            let line = evt_rx.recv().await.unwrap();
            let _: Value = serde_json::from_str(&line).unwrap();
        }
        let _ = stop_tx.send(());
        let report = task.await.unwrap();
        assert_eq!(report, ShutdownReason::Interrupt);
        let mut drain = evt_rx;
        loop {
            let line = drain.recv().await.unwrap();
            let value: Value = serde_json::from_str(&line).unwrap();
            if value["type"] == "goodbye" {
                assert_eq!(value["reason"], "interrupt");
                assert_eq!(value["radio_released"], true);
                break;
            }
        }
    }
}

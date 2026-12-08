mod files;
mod lifecycle;
mod send;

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
    /// Per tracked broadcast, in order: the handoff result of each accepted
    /// link, in order. Absent entries keep their writer's handoff.
    receipts: VecDeque<Vec<bool>>,
    released: bool,
    release_report: Option<ShutdownReport>,
    release_gate: Option<(tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>)>,
    observed_links: Vec<(LinkKey, Instant)>,
    disconnected_links: HashSet<String>,
    scan_status: Option<(bool, String)>,
    next_generation: u64,
    packet_capacity: Option<usize>,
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

    /// Script the handoff result of the next tracked broadcasts, one list
    /// per broadcast, in order. An empty list models a writer whose frame
    /// was refused before any native call; a `false` entry models a write
    /// left in flight past its deadline.
    fn script_receipts(&self, receipts: &[Vec<bool>]) {
        self.state.lock().unwrap().receipts = receipts.iter().rev().cloned().collect();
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

    fn send_event(&self, mut event: BleEvent) {
        let mut state = self.state.lock().unwrap();
        match &mut event {
            BleEvent::Connected { id, generation, .. } => {
                state.disconnected_links.remove(id);
                state.next_generation += 1;
                *generation = state.next_generation;
                let generation = *generation;
                state.observed_links.retain(|(key, _)| key.id != *id);
                state.observed_links.push((LinkKey { id: id.clone(), generation }, Instant::now()));
            }
            BleEvent::Disconnected(id) => {
                state.disconnected_links.insert(id.clone());
                state.observed_links.retain(|(key, _)| key.id != *id);
            }
            BleEvent::Radio { ready, detail } => {
                state.scan_status = Some((*ready, detail.clone()));
            }
            BleEvent::Frame { from, generation, .. } if generation.is_none() => {
                *generation =
                    state.observed_links.iter().find(|(key, _)| key.id == *from).map(|(key, _)| key.generation);
            }
            _ => {}
        }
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
    async fn write(&self, frame: &[u8], skip: &[String], targets: Option<&[LinkKey]>) -> Vec<LinkKey> {
        let (accept, gate) = {
            let mut state = self.state.lock().unwrap();
            assert!(state.packet_capacity.is_none_or(|capacity| frame.len() <= capacity));
            state.frames.push((frame.to_vec(), skip.to_vec()));
            let accept = if let Some((first, second)) = &state.alternate {
                let flip = state.frames.len() % 2 == 1;
                (if flip { first } else { second }).clone()
            } else {
                state.schedule.pop_front().unwrap_or_else(|| state.default_links.clone())
            };
            let accepted = accept
                .into_iter()
                .filter(|id| !skip.contains(id) && !state.disconnected_links.contains(id))
                .map(|id| {
                    let generation =
                        state.observed_links.iter().find(|(key, _)| key.id == id).map_or(1, |(key, _)| key.generation);
                    LinkKey { id, generation }
                })
                .filter(|link| targets.is_none_or(|keys| keys.contains(link)))
                .collect();
            let gate = self.gate.lock().unwrap().clone();
            (accepted, gate)
        };
        if let Some(gate) = gate {
            gate.acquire().await.unwrap().forget();
        }
        accept
    }
}

impl FrameSink for FakeRadio {
    async fn broadcast(&self, frame: &[u8], skip: &[String], targets: Option<&[LinkKey]>) -> usize {
        self.write(frame, skip, targets).await.len()
    }

    async fn broadcast_tracked(
        &self,
        frame: &[u8],
        skip: &[String],
        targets: Option<&[LinkKey]>,
        _file: bool,
    ) -> Vec<witchat_ble::LinkHandoff> {
        let links = self.write(frame, skip, targets).await;
        let scripted = self.state.lock().unwrap().receipts.pop_front();
        links
            .into_iter()
            .enumerate()
            .filter_map(|(index, link)| match &scripted {
                // Unscheduled broadcasts hand off. A scheduled broadcast
                // reports only the links its list names, like the central
                // reporting a refused frame as no entry at all.
                None => Some(witchat_ble::LinkHandoff { link, handed_off: true }),
                Some(receipts) => {
                    receipts.get(index).map(|handed_off| witchat_ble::LinkHandoff { link, handed_off: *handed_off })
                }
            })
            .collect()
    }

    async fn link_targets(&self) -> Option<Vec<witchat_ble::LinkTarget>> {
        let state = self.state.lock().unwrap();
        let capacity = state.packet_capacity?;
        Some(
            state
                .observed_links
                .iter()
                .map(|(key, _)| witchat_ble::LinkTarget {
                    key: key.clone(),
                    write_limit: Some(capacity),
                    packet_capacity: Some(capacity),
                    long_write: false,
                })
                .collect(),
        )
    }

    async fn write_limit(&self) -> Option<usize> {
        Some(244)
    }
}

impl HeadlessRadio for FakeRadio {
    async fn snapshot(&self) -> RadioSnapshot {
        let state = self.state.lock().unwrap();
        RadioSnapshot { writable: state.observed_links.clone(), scan_status: state.scan_status.clone() }
    }

    async fn release(&self) -> ShutdownReport {
        let gate = self.state.lock().unwrap().release_gate.take();
        if let Some((started, finish)) = gate {
            started.send(()).unwrap();
            finish.await.unwrap();
        }
        let mut state = self.state.lock().unwrap();
        state.released = true;
        state.release_report.take().unwrap_or(ShutdownReport {
            radio_released: true,
            os_held_links: Vec::new(),
            os_held_links_known: true,
            os_disconnected_links: Vec::new(),
            os_unknown_links: Vec::new(),
        })
    }

    async fn retire(&self, _old: &LinkKey, _replacement: &LinkKey) -> bool {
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
    harness_with_files(default_links, false).await
}

async fn harness_with_files(default_links: &[&str], public_files: bool) -> Harness {
    let radio = Arc::new(FakeRadio::new(default_links));
    let node = PeerNode::new();
    let (cmd_tx, cmd_rx) = mpsc::channel(32);
    let (evt_tx, evt_rx) = ProtocolOutput::for_test();
    let events = radio.events();
    let task: tokio::task::JoinHandle<ShutdownReason> = tokio::spawn(run_node(
        Identity::generate("headless-node"),
        public_files,
        RadioStartup {
            ready: true,
            advertising: false,
            reason: None,
            advertising_error: None,
            ..RadioStartup::default()
        },
        Some(radio.clone()),
        Some(events),
        cmd_rx,
        evt_tx,
    ));
    Harness { radio, node, cmd_tx, evt_rx, task: Some(task) }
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
        self.wait_for_within(kind, pred, Duration::from_secs(5)).await
    }

    async fn wait_for_within(&mut self, kind: &str, pred: impl Fn(&Value) -> bool, budget: Duration) -> Value {
        let deadline = tokio::time::Instant::now() + budget;
        loop {
            assert!(tokio::time::Instant::now() < deadline, "timed out waiting for a {kind} event");
            let line = tokio::time::timeout_at(deadline, self.evt_rx.recv())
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
        self.radio.send_event(BleEvent::Connected { id: LINK_IN.to_string(), name: "phone".into(), generation: 1 });
        let announce = self.node.announce_frame();
        self.radio.send_event(BleEvent::Frame { from: LINK_IN.to_string(), generation: None, data: announce });
        self.wait_for_matching("radio_state", |v| v["neighbors"].as_u64().unwrap_or(0) >= 1).await;
    }

    async fn feed_message(&mut self, frame: Vec<u8>) {
        self.radio.send_event(BleEvent::Frame { from: LINK_IN.to_string(), generation: None, data: frame });
    }

    /// End stdin (EOF) and join the node task.
    async fn stop(mut self) -> ShutdownReason {
        self.cmd_tx = mpsc::channel(1).0; // replacing the field drops the real sender
        drop(self.cmd_tx);
        let task = self.task.take().expect("task");
        let report = tokio::time::timeout(STOP_WAIT + Duration::from_secs(2), task)
            .await
            .expect("EOF shutdown timed out")
            .expect("node task");
        let _ = self.evt_rx.try_recv();
        report
    }

    /// Join the node task without ending stdin (after a shutdown command).
    async fn finish(mut self) -> ShutdownReason {
        let task = self.task.take().expect("task");
        tokio::time::timeout(STOP_WAIT + Duration::from_secs(2), task)
            .await
            .expect("requested shutdown timed out")
            .expect("node task")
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
    // The documented native key: prefix, sender hex, the packet timestamp,
    // then the SHA-256 of the UTF-8 body, built here without message_key().
    let expected = format!(
        "bitchat.pub.v1:{}:1700000000000:{}",
        hexutil::encode(&h.node.router.identity.sender_id()),
        hexutil::encode(&Sha256::digest("hello from the peer".as_bytes())),
    );
    assert_eq!(key, expected, "the key is the documented native format");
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
    let second_ingress = "in:CC";
    h2.radio.send_event(BleEvent::Connected { id: second_ingress.into(), name: "other phone".into(), generation: 1 });
    h2.radio.send_event(BleEvent::Frame {
        from: second_ingress.into(),
        generation: None,
        data: h.node.announce_frame(),
    });
    h2.radio.send_event(BleEvent::Frame { from: second_ingress.into(), generation: None, data: relayed });
    let relayed_event = h2.wait_for("message").await;
    assert_ne!(relayed_event["ingress"], direct["ingress"]);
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
    // Use a fresh receiver so deduplication cannot mask the direct path.
    let mut direct = harness(&[LINK_OUT]).await;
    direct.radio.send_event(BleEvent::Connected { id: LINK_IN.into(), name: "phone".into(), generation: 1 });
    direct.radio.send_event(BleEvent::Frame { from: LINK_IN.into(), generation: None, data: h.node.announce_frame() });
    direct.feed_message(full).await;
    let direct_event = direct.wait_for("message").await;
    assert_eq!(text_of(&direct_event), body);
    assert_eq!(event["key"], direct_event["key"]);
    direct.stop().await;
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
async fn disconnected_fixture_writer_cannot_accept_a_new_frame() {
    let radio = FakeRadio::new(&[LINK_OUT]);
    let target = LinkKey { id: LINK_OUT.into(), generation: 1 };
    radio.send_event(BleEvent::Disconnected(LINK_OUT.into()));
    assert!(radio.write(&[1], &[], Some(&[target])).await.is_empty());
}

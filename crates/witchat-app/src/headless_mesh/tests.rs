use super::*;
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use serde_json::json;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Default)]
struct FakeRadio {
    released: Mutex<usize>,
    sent: Mutex<Vec<Vec<u8>>>,
}

impl FrameSink for FakeRadio {
    async fn broadcast(&self, frame: &[u8], _skip: &[String]) -> usize {
        self.sent.lock().unwrap().push(frame.to_vec());
        1
    }

    async fn write_limit(&self) -> Option<usize> {
        Some(244)
    }
}

impl HeadlessRadio for FakeRadio {
    async fn release(&self) -> Vec<String> {
        *self.released.lock().unwrap() += 1;
        Vec::new()
    }

    async fn snapshot(&self) -> RadioSnapshot {
        RadioSnapshot::default()
    }

    async fn retire(&self, _old: &str) -> bool {
        false
    }

    async fn advertise(&self) -> Result<String, (bool, String)> {
        Ok("test peripheral".into())
    }
}

async fn next_line(rx: &mut mpsc::Receiver<String>) -> Value {
    let line = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("protocol line timeout")
        .expect("protocol channel closed");
    serde_json::from_str(&line).expect("valid JSON line")
}

async fn next_type(rx: &mut mpsc::Receiver<String>, ty: &str) -> Value {
    loop {
        let value = next_line(rx).await;
        if value.get("type").and_then(Value::as_str) == Some(ty) {
            return value;
        }
    }
}

fn spawn_node(
    public_files: bool,
    radio: Option<Arc<FakeRadio>>,
    events: Option<broadcast::Receiver<BleEvent>>,
) -> (mpsc::Sender<CommandLine>, mpsc::Receiver<String>, tokio::task::JoinHandle<ShutdownReason>) {
    let (output, rx) = ProtocolOutput::for_test();
    let (cmd_tx, cmd_rx) = mpsc::channel(16);
    let identity = Identity::generate("test-node");
    let startup = RadioStartup { ready: true, reason: None, advertise: false, pump: None };
    let handle =
        tokio::spawn(async move { run_node(identity, public_files, startup, radio, events, cmd_rx, output).await });
    (cmd_tx, rx, handle)
}

async fn shutdown(cmd: &mpsc::Sender<CommandLine>, handle: tokio::task::JoinHandle<ShutdownReason>) -> ShutdownReason {
    cmd.send(CommandLine::Text(r#"{"v":1,"type":"shutdown"}"#.into())).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), handle).await.expect("shutdown timeout").expect("node task")
}

#[tokio::test]
async fn hello_radio_state_and_goodbye_are_emitted() {
    let radio = Arc::new(FakeRadio::default());
    let (cmd, mut rx, handle) = spawn_node(false, Some(radio.clone()), None);
    let hello = next_type(&mut rx, "hello").await;
    assert_eq!(hello["protocol"], 1);
    assert_eq!(hello["node"]["nickname"], "test-node");
    assert_eq!(hello["advertise"], false);
    assert!(hello["public_file_max_bytes"].is_null());
    let state = next_type(&mut rx, "radio_state").await;
    assert_eq!(state["ready"], true);
    assert_eq!(state["stats"]["sends_admitted"], 0);

    let reason = shutdown(&cmd, handle).await;
    assert_eq!(reason, ShutdownReason::Requested);
    let goodbye = next_type(&mut rx, "goodbye").await;
    assert_eq!(goodbye["reason"], "requested");
    assert_eq!(goodbye["radio_released"], true);
    assert_eq!(goodbye["os_held_links"], json!([]));
    assert_eq!(*radio.released.lock().unwrap(), 1);
}

#[tokio::test]
async fn send_public_reports_refusals_and_tracked_terminal_results() {
    let radio = Arc::new(FakeRadio::default());
    let (cmd, mut rx, handle) = spawn_node(false, Some(radio), None);
    next_type(&mut rx, "hello").await;
    next_type(&mut rx, "radio_state").await;

    for (request_id, text, state) in [("empty", "", "invalid"), ("long", &"x".repeat(MAX_TEXT_BYTES + 1), "too_large")]
    {
        let line = json!({"v":1,"type":"send_public","request_id":request_id,"text":text}).to_string();
        cmd.send(CommandLine::Text(line)).await.unwrap();
        let result = next_type(&mut rx, "send_result").await;
        assert_eq!(result["state"], state);
        assert!(result["key"].is_null());
    }

    cmd.send(CommandLine::Text(json!({"v":1,"type":"send_public","request_id":"r1","text":"hello mesh"}).to_string()))
        .await
        .unwrap();
    let queued = next_type(&mut rx, "send_result").await;
    assert_eq!(queued["state"], "queued");
    assert!(queued["key"].as_str().unwrap().starts_with("bitchat.pub.v1:"));
    let terminal = next_type(&mut rx, "send_result").await;
    assert_eq!(terminal["state"], "sent");
    assert_eq!(terminal["request_id"], "r1");
    assert!(terminal["frames"].as_u64().unwrap() >= 1);
    assert_eq!(terminal["missed_frames"], 0);

    let reason = shutdown(&cmd, handle).await;
    assert_eq!(reason, ShutdownReason::Requested);
}

#[tokio::test]
async fn send_public_without_a_radio_is_refused() {
    let (cmd, mut rx, handle) = spawn_node(false, None, None);
    next_type(&mut rx, "hello").await;
    next_type(&mut rx, "radio_state").await;
    let line = json!({"v":1,"type":"send_public","request_id":"r1","text":"hello"}).to_string();
    cmd.send(CommandLine::Text(line)).await.unwrap();
    let result = next_type(&mut rx, "send_result").await;
    assert_eq!(result["state"], "no_radio");
    assert!(result["key"].is_null());
    let reason = shutdown(&cmd, handle).await;
    assert_eq!(reason, ShutdownReason::Requested);
}

#[tokio::test]
async fn inbound_public_message_carries_key_provenance_and_ingress() {
    let radio = Arc::new(FakeRadio::default());
    let (events_tx, events_rx) = broadcast::channel(8);
    let (cmd, mut rx, handle) = spawn_node(false, Some(radio), Some(events_rx));
    next_type(&mut rx, "hello").await;
    next_type(&mut rx, "radio_state").await;

    let alice = MeshRouter::new(Identity::generate("alice"));
    let announce = alice.build_announce().unwrap().encode(true).unwrap();
    events_tx.send(BleEvent::Frame { from: "link-a".into(), data: announce }).unwrap();
    let message = alice
        .build_public_message_at("hello from alice", witchat_protocol::packet::now_millis())
        .unwrap()
        .encode(true)
        .unwrap();
    events_tx.send(BleEvent::Frame { from: "link-a".into(), data: message }).unwrap();

    let message = next_type(&mut rx, "message").await;
    assert_eq!(message["text"], "hello from alice");
    assert_eq!(message["display_name"], "alice");
    assert_eq!(message["provenance"], "live");
    assert_eq!(message["ingress"], "link-a");
    assert_eq!(message["hops_left"], 7);
    assert!(message.get("verified").is_none());
    assert!(message["key"].as_str().unwrap().starts_with("bitchat.pub.v1:"));

    shutdown(&cmd, handle).await;
}

#[tokio::test]
async fn file_commands_are_disabled_unless_opted_in() {
    let radio = Arc::new(FakeRadio::default());
    let (cmd, mut rx, handle) = spawn_node(false, Some(radio), None);
    next_type(&mut rx, "hello").await;
    next_type(&mut rx, "radio_state").await;
    let line = json!({"v":1,"type":"send_public_file","request_id":"f1","mime_type":"image/gif","data_b64":"R0lGODlh"})
        .to_string();
    cmd.send(CommandLine::Text(line)).await.unwrap();
    let error = next_type(&mut rx, "error").await;
    assert_eq!(error["request_id"], "f1");
    assert!(error["reason"].as_str().unwrap().contains("unknown type"));
    shutdown(&cmd, handle).await;

    let radio = Arc::new(FakeRadio::default());
    let (cmd, mut rx, handle) = spawn_node(true, Some(radio), None);
    let hello = next_type(&mut rx, "hello").await;
    assert_eq!(hello["public_file_max_bytes"], 96 * 1024);
    next_type(&mut rx, "radio_state").await;
    let bytes = B64.encode(b"GIF89a-not-really-a-cat");
    let line = json!({"v":1,"type":"send_public_file","request_id":"f1","filename":"cat.gif","mime_type":"image/gif","data_b64":bytes}).to_string();
    cmd.send(CommandLine::Text(line)).await.unwrap();
    let queued = next_type(&mut rx, "send_result").await;
    assert_eq!(queued["state"], "queued");
    let terminal = next_type(&mut rx, "send_result").await;
    assert_eq!(terminal["state"], "sent");
    shutdown(&cmd, handle).await;
}

#[tokio::test]
async fn malformed_or_unversioned_input_gets_errors_and_the_node_continues() {
    let radio = Arc::new(FakeRadio::default());
    let (cmd, mut rx, handle) = spawn_node(false, Some(radio), None);
    next_type(&mut rx, "hello").await;
    next_type(&mut rx, "radio_state").await;
    for (raw, needle) in [
        ("not json", "malformed json"),
        (r#"{"type":"radio_state"}"#, "unsupported protocol version"),
        (r#"{"v":2,"type":"radio_state"}"#, "unsupported protocol version"),
        (r#"{"v":1,"type":"nope"}"#, "unknown type"),
    ] {
        cmd.send(CommandLine::Text(raw.into())).await.unwrap();
        let error = next_type(&mut rx, "error").await;
        assert!(error["reason"].as_str().unwrap().contains(needle), "{raw} -> {error}");
    }
    cmd.send(CommandLine::Text(r#"{"v":1,"type":"radio_state"}"#.into())).await.unwrap();
    let state = next_type(&mut rx, "radio_state").await;
    assert_eq!(state["ready"], true);
    shutdown(&cmd, handle).await;
}

#[tokio::test]
async fn inbound_public_file_event_is_emitted_when_opted_in() {
    let radio = Arc::new(FakeRadio::default());
    let (events_tx, events_rx) = broadcast::channel(8);
    let (cmd, mut rx, handle) = spawn_node(true, Some(radio), Some(events_rx));
    next_type(&mut rx, "hello").await;
    next_type(&mut rx, "radio_state").await;

    let alice = MeshRouter::new_public_with_files(Identity::generate("alice"));
    events_tx
        .send(BleEvent::Frame { from: "link-a".into(), data: alice.build_announce().unwrap().encode(true).unwrap() })
        .unwrap();
    let file = witchat_protocol::FilePacket {
        name: Some("cat.gif".into()),
        mime: Some("image/gif".into()),
        content: b"GIF89a-not-really-a-cat".to_vec(),
    };
    let frame = alice.build_public_file(&file).unwrap().encode(true).unwrap();
    events_tx.send(BleEvent::Frame { from: "link-a".into(), data: frame }).unwrap();

    let event = next_type(&mut rx, "file").await;
    assert_eq!(event["filename"], "cat.gif");
    assert_eq!(event["mime_type"], "image/gif");
    assert_eq!(event["kind"], "image");
    assert_eq!(event["provenance"], "live");
    assert_eq!(event["data_b64"], B64.encode(b"GIF89a-not-really-a-cat"));
    assert!(event["key"].as_str().unwrap().starts_with("bitchat.file.v1:"));
    shutdown(&cmd, handle).await;
}

#[tokio::test]
async fn claim_radio_refuses_a_taken_lock_with_protocol_json() {
    let mut output = Vec::new();
    let error = match claim_radio(Ok(crate::instance::Claim::Taken { owner: "relay".into() }), &mut output) {
        Err(error) => error,
        Ok(_) => panic!("a taken claim was accepted"),
    };
    assert!(error.to_string().contains("headless relay"));
    let line: Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(line["v"], 1);
    assert_eq!(line["type"], "error");
    assert_eq!(line["request_id"], Value::Null);
    assert_eq!(line["reason"], "Bluetooth is in use by a headless relay (witchat --relay)");
}

#[tokio::test]
async fn a_sent_public_file_is_kept_for_repair() {
    let radio = Arc::new(FakeRadio::default());
    let (events_tx, events_rx) = broadcast::channel(16);
    let (cmd, mut rx, handle) = spawn_node(true, Some(radio.clone()), Some(events_rx));
    next_type(&mut rx, "hello").await;
    next_type(&mut rx, "radio_state").await;

    let mut content = b"GIF89a".to_vec();
    content.extend((0..700u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8));
    let line = json!({
        "v": 1,
        "type": "send_public_file",
        "request_id": "f1",
        "filename": "cat.gif",
        "mime_type": "image/gif",
        "data_b64": B64.encode(&content),
    })
    .to_string();
    cmd.send(CommandLine::Text(line)).await.unwrap();
    assert_eq!(next_type(&mut rx, "send_result").await["state"], "queued");
    assert_eq!(next_type(&mut rx, "send_result").await["state"], "sent");

    let frames = |radio: &FakeRadio| -> Vec<witchat_protocol::Packet> {
        radio.sent.lock().unwrap().iter().filter_map(|f| Packet::decode(f)).collect()
    };
    let live_fragment = |packet: &witchat_protocol::Packet| {
        (!packet.is_rsr)
            .then(|| witchat_protocol::Fragment::decode(&packet.payload))
            .flatten()
            .filter(|f| f.original_type == witchat_protocol::MessageType::FileTransfer as u8)
    };
    let stream = frames(&radio).iter().find_map(live_fragment).expect("the file went out as fragments").id;
    let sent_pieces = frames(&radio).iter().filter_map(live_fragment).filter(|f| f.id == stream).count();
    assert!(sent_pieces > 1, "the fixture needs more than one piece");

    let alice = MeshRouter::new_public_with_files(Identity::generate("alice"));
    events_tx
        .send(BleEvent::Frame { from: "link-a".into(), data: alice.build_announce().unwrap().encode(true).unwrap() })
        .unwrap();
    let ask = witchat_protocol::RequestSync {
        types: Some(
            witchat_protocol::request_sync::PUBLIC_MESSAGES
                | (1 << witchat_protocol::request_sync::sync_bit(witchat_protocol::MessageType::Fragment).unwrap()),
        ),
        fragment_ids: Some(vec![stream]),
        ..witchat_protocol::RequestSync::empty_ask()
    };
    let mut request = witchat_protocol::Packet::new(
        witchat_protocol::MessageType::RequestSync as u8,
        alice.identity.sender_id(),
        ask.encode(),
    );
    request.ttl = 0;
    assert!(witchat_crypto::sign_packet(&mut request, alice.identity.signing_key()));
    events_tx.send(BleEvent::Frame { from: "link-a".into(), data: request.encode(true).unwrap() }).unwrap();

    let repaired = |radio: &FakeRadio| -> usize {
        frames(radio)
            .iter()
            .filter(|p| p.is_rsr)
            .filter_map(|p| witchat_protocol::Fragment::decode(&p.payload))
            .filter(|f| f.id == stream)
            .count()
    };
    let expected = sent_pieces.min(32);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while repaired(&radio) < expected {
        assert!(tokio::time::Instant::now() < deadline, "a sent file is never offered for repair");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(repaired(&radio), expected, "every piece of the sent file is served back");
    shutdown(&cmd, handle).await;
}

fn sync_request(router: &MeshRouter, types: u64, fragment_ids: Option<Vec<[u8; 8]>>) -> Vec<u8> {
    let ask = witchat_protocol::RequestSync {
        types: Some(types),
        fragment_ids,
        ..witchat_protocol::RequestSync::empty_ask()
    };
    let mut request = witchat_protocol::Packet::new(
        witchat_protocol::MessageType::RequestSync as u8,
        router.identity.sender_id(),
        ask.encode(),
    );
    request.ttl = 0;
    assert!(witchat_crypto::sign_packet(&mut request, router.identity.signing_key()));
    request.encode(true).unwrap()
}

#[tokio::test]
async fn a_small_sent_public_file_is_kept_as_a_single_fragment_for_repair() {
    let radio = Arc::new(FakeRadio::default());
    let (events_tx, events_rx) = broadcast::channel(16);
    let (cmd, mut rx, handle) = spawn_node(true, Some(radio.clone()), Some(events_rx));
    next_type(&mut rx, "hello").await;
    next_type(&mut rx, "radio_state").await;

    let content = b"GIF89a-small";
    let line = json!({
        "v": 1,
        "type": "send_public_file",
        "request_id": "f1",
        "filename": "tiny.gif",
        "mime_type": "image/gif",
        "data_b64": B64.encode(content),
    })
    .to_string();
    cmd.send(CommandLine::Text(line)).await.unwrap();
    assert_eq!(next_type(&mut rx, "send_result").await["state"], "queued");
    assert_eq!(next_type(&mut rx, "send_result").await["state"], "sent");

    let frames = |radio: &FakeRadio| -> Vec<Packet> {
        radio.sent.lock().unwrap().iter().filter_map(|f| Packet::decode(f)).collect()
    };
    let wire = frames(&radio);
    assert!(
        wire.iter().any(|p| !p.is_rsr && p.type_id == witchat_protocol::MessageType::FileTransfer as u8),
        "the small file went out whole, in one frame"
    );
    assert!(
        !wire.iter().any(|p| !p.is_rsr && p.type_id == witchat_protocol::MessageType::Fragment as u8),
        "no live fragment was sent for the small file"
    );

    let alice = MeshRouter::new_public_with_files(Identity::generate("alice"));
    events_tx
        .send(BleEvent::Frame { from: "link-a".into(), data: alice.build_announce().unwrap().encode(true).unwrap() })
        .unwrap();
    let types = witchat_protocol::request_sync::PUBLIC_MESSAGES
        | (1 << witchat_protocol::request_sync::sync_bit(witchat_protocol::MessageType::Fragment).unwrap());
    events_tx.send(BleEvent::Frame { from: "link-a".into(), data: sync_request(&alice, types, None) }).unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let piece = loop {
        let piece = frames(&radio)
            .into_iter()
            .filter(|p| p.is_rsr)
            .filter_map(|p| witchat_protocol::Fragment::decode(&p.payload))
            .find(|f| f.original_type == witchat_protocol::MessageType::FileTransfer as u8);
        if let Some(piece) = piece {
            break piece;
        }
        assert!(tokio::time::Instant::now() < deadline, "a small sent file is never offered for repair");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!((piece.index, piece.total), (0, 1), "the whole file is retained as one fragment piece");
    let original = Packet::decode(&piece.data).expect("the piece carries the whole file packet");
    assert_eq!(original.type_id, witchat_protocol::MessageType::FileTransfer as u8);
    let file = witchat_protocol::FilePacket::decode(&original.payload).expect("file payload");
    assert_eq!(file.content, content);
    shutdown(&cmd, handle).await;
}

#[tokio::test]
async fn a_fragmented_sent_public_message_is_kept_as_text_and_pieces() {
    let radio = Arc::new(FakeRadio::default());
    let (events_tx, events_rx) = broadcast::channel(16);
    let (cmd, mut rx, handle) = spawn_node(false, Some(radio.clone()), Some(events_rx));
    next_type(&mut rx, "hello").await;
    next_type(&mut rx, "radio_state").await;

    let mut state = 0x1234_5678u32;
    let text: String = (0..700)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            char::from(b'a' + (state >> 24) as u8 % 26)
        })
        .collect();
    let line = json!({"v":1,"type":"send_public","request_id":"m1","text":text});
    cmd.send(CommandLine::Text(line.to_string())).await.unwrap();
    assert_eq!(next_type(&mut rx, "send_result").await["state"], "queued");
    assert_eq!(next_type(&mut rx, "send_result").await["state"], "sent");

    let frames = |radio: &FakeRadio| -> Vec<Packet> {
        radio.sent.lock().unwrap().iter().filter_map(|f| Packet::decode(f)).collect()
    };
    let pieces: Vec<witchat_protocol::Fragment> = frames(&radio)
        .into_iter()
        .filter(|p| !p.is_rsr)
        .filter_map(|p| witchat_protocol::Fragment::decode(&p.payload))
        .filter(|f| f.original_type == witchat_protocol::MessageType::Message as u8)
        .collect();
    assert!(pieces.len() > 1, "the fixture is fragmented");

    let alice = MeshRouter::new_public_with_files(Identity::generate("alice"));
    events_tx
        .send(BleEvent::Frame { from: "link-a".into(), data: alice.build_announce().unwrap().encode(true).unwrap() })
        .unwrap();
    events_tx
        .send(BleEvent::Frame {
            from: "link-a".into(),
            data: sync_request(&alice, witchat_protocol::request_sync::PUBLIC_MESSAGES, None),
        })
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let wire = frames(&radio);
        let mut reply: Option<Vec<u8>> = wire
            .iter()
            .find(|p| p.is_rsr && p.type_id == witchat_protocol::MessageType::Message as u8)
            .map(|p| p.payload.clone());
        if reply.is_none() {
            let mut assembler = witchat_protocol::FragmentAssembler::new();
            for packet in wire.iter().filter(|p| p.is_rsr) {
                let Some(fragment) = witchat_protocol::Fragment::decode(&packet.payload) else {
                    continue;
                };
                let envelope = witchat_protocol::fragment::FragmentEnvelope {
                    sender: packet.sender_id,
                    broadcast: true,
                    rsr: true,
                };
                if let Some(done) = assembler.ingest(envelope, fragment) {
                    if done.type_id == witchat_protocol::MessageType::Message as u8 {
                        reply = Some(done.payload);
                        break;
                    }
                }
            }
        }
        if reply.as_deref() == Some(text.as_bytes()) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "the sent text is never offered for sync");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let stream = pieces[0].id;
    let types = witchat_protocol::request_sync::PUBLIC_MESSAGES
        | (1 << witchat_protocol::request_sync::sync_bit(witchat_protocol::MessageType::Fragment).unwrap());
    events_tx
        .send(BleEvent::Frame { from: "link-a".into(), data: sync_request(&alice, types, Some(vec![stream])) })
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let repaired = frames(&radio)
            .into_iter()
            .filter(|p| p.is_rsr)
            .filter_map(|p| witchat_protocol::Fragment::decode(&p.payload))
            .filter(|f| f.id == stream)
            .count();
        if repaired >= pieces.len() {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "the sent pieces are never offered for repair");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    shutdown(&cmd, handle).await;
}

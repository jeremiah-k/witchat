use super::*;
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use litchat_protocol::{FilePacket, Fragment, FragmentAssembler};

fn file(content: Vec<u8>) -> FilePacket {
    FilePacket { name: Some("note.bin".into()), mime: Some("application/octet-stream".into()), content }
}

fn command(data: &[u8]) -> String {
    json!({
        "v": 1, "type": "send_public_file", "request_id": "file-request",
        "filename": "note.bin", "mime_type": "application/octet-stream", "data_b64": B64.encode(data),
    })
    .to_string()
}

#[tokio::test]
async fn public_files_require_opt_in() {
    let mut h = harness(&[LINK_OUT]).await;
    let hello = h.wait_for("hello").await;
    assert!(hello["public_file_max_bytes"].is_null());
    h.line(&command(b"sample")).await;
    let error = h.wait_for("error").await;
    assert_eq!(error["request_id"], "file-request");
    assert_eq!(error["reason"], "send_public_file requires --headless-public-files");
    assert_eq!(h.stop().await, ShutdownReason::Eof);
}

#[tokio::test]
async fn public_file_fragment_roundtrip_has_stable_verified_evidence() {
    let mut h = harness_with_files(&[LINK_OUT], true).await;
    let hello = h.wait_for("hello").await;
    assert_eq!(hello["public_file_max_bytes"], litchat_core::PUBLIC_FILE_MAX_BYTES);
    h.connect_peer().await;
    let bytes: Vec<u8> = (0_u32..1_500).map(|n| (n.wrapping_mul(2_654_435_761) >> 24) as u8).collect();
    let mut packet = h.node.router.build_public_file_at(&file(bytes.clone()), 12345).unwrap();
    packet.recipient_id = Some([0xff; 8]);
    assert!(litchat_crypto::sign_packet(&mut packet, h.node.router.identity.signing_key()));
    let fragments = litchat_protocol::split_packet(&packet, Some(180)).unwrap();
    assert!(fragments.len() > 1);
    for fragment in fragments {
        h.feed_message(fragment.encode(false).unwrap()).await;
    }
    let received = h.wait_for("file").await;
    assert_eq!(B64.decode(received["data_b64"].as_str().unwrap()).unwrap(), bytes);
    assert_eq!(received["provenance"], "live");
    assert_eq!(received["verified"], true);
    assert_eq!(received["mime_type"], "application/octet-stream");
    let sender = hexutil::encode(&packet.sender_id);
    assert_eq!(received["peer_id"], sender);
    assert_eq!(received["key"], file_key(&sender, packet.timestamp, &Sha256::digest(&packet.payload)));
    assert_eq!(h.stop().await, ShutdownReason::Eof);
}

#[tokio::test]
async fn file_send_reuses_tracked_prequeue_and_handoff_contract() {
    let mut h = harness_with_files(&[LINK_OUT], true).await;
    h.line(&command(&vec![0; litchat_core::PUBLIC_FILE_MAX_BYTES + 1])).await;
    let refused = h.wait_for("send_result").await;
    assert_eq!(refused["state"], "too_large");
    assert!(refused["key"].is_null());

    let bytes: Vec<u8> = (0_u32..1_500).map(|n| (n.wrapping_mul(2_654_435_761) >> 24) as u8).collect();
    h.line(&command(&bytes)).await;
    let queued = h.wait_for("send_result").await;
    assert_eq!(queued["state"], "queued");
    let result = h.wait_for("send_result").await;
    assert_eq!(result["state"], "sent_local");
    assert_eq!(result["key"], queued["key"]);
    {
        let radio = h.radio.state.lock().unwrap();
        let mut assembler = FragmentAssembler::public_only();
        let observed = radio.frames.iter().find_map(|(frame, _)| {
            let packet = Packet::decode(frame).unwrap();
            match MessageType::from_u8(packet.type_id) {
                Some(MessageType::FileTransfer) => Some(packet),
                Some(MessageType::Fragment) => assembler.ingest(Fragment::decode(&packet.payload).unwrap()),
                _ => None,
            }
        });
        assert_eq!(FilePacket::decode(&observed.unwrap().payload).unwrap(), file(bytes));
    }
    assert_eq!(h.stop().await, ShutdownReason::Eof);
}

fn maximum_size_file_bytes() -> Vec<u8> {
    use rand::{RngCore, SeedableRng};

    let mut bytes = vec![0; litchat_core::PUBLIC_FILE_MAX_BYTES];
    rand::rngs::StdRng::seed_from_u64(5).fill_bytes(&mut bytes);
    bytes
}

#[tokio::test(start_paused = true)]
async fn public_file_bound_fits_the_wire_fragment_limit() {
    let mut h = harness_with_files(&[LINK_OUT], true).await;
    h.line(&command(&maximum_size_file_bytes())).await;
    assert_eq!(h.wait_for("send_result").await["state"], "queued");
    // A full transfer can need all 256 frame slots. Allow each
    // inter-fragment gap plus fake-radio processing and timer rounding.
    let gaps = (litchat_protocol::fragment::MAX_FRAGMENTS - 1) as u32;
    let budget = crate::outbound::FILE_FRAGMENT_GAP * gaps + Duration::from_secs(2);
    let result = h.wait_for_within("send_result", |_| true, budget).await;
    assert_eq!(result["state"], "sent_local");
    let frames = result["frames"].as_u64().unwrap();
    assert!(frames > 1 && frames <= litchat_protocol::fragment::MAX_FRAGMENTS as u64);
    assert_eq!(h.stop().await, ShutdownReason::Eof);
}

#[tokio::test(start_paused = true)]
async fn shutdown_reports_a_paced_file_that_cannot_finish_draining_as_uncertain() {
    let mut h = harness_with_files(&[LINK_OUT], true).await;
    h.line(&command(&maximum_size_file_bytes())).await;
    let queued = h.wait_for("send_result").await;
    assert_eq!(queued["state"], "queued");

    tokio::time::sleep(crate::outbound::FILE_FRAGMENT_GAP * 2).await;
    assert!(h.radio.state.lock().unwrap().frames.iter().any(|(frame, _)| {
        Packet::decode(frame).is_some_and(|packet| packet.type_id == MessageType::Fragment as u8)
    }));

    h.line(r#"{"v":1,"type":"shutdown"}"#).await;
    let terminal = h.wait_for("send_result").await;
    assert_eq!(terminal["request_id"], queued["request_id"]);
    assert_eq!(terminal["key"], queued["key"]);
    assert_eq!(terminal["state"], "uncertain");
    assert_eq!(h.wait_for("goodbye").await["reason"], "requested");
    assert_eq!(h.finish().await, ShutdownReason::Requested);
}

#[tokio::test(start_paused = true)]
async fn packet_capacity_refuses_large_files_without_refusing_smaller_files() {
    let mut h = harness_with_files(&[LINK_OUT], true).await;
    h.radio.state.lock().unwrap().packet_capacity = Some(185);
    h.radio.send_event(BleEvent::Connected { id: LINK_OUT.into(), name: "phone".into(), generation: 1 });
    h.wait_for_matching("radio_state", |state| state["links"] == 1).await;

    let bytes = maximum_size_file_bytes();
    h.line(&command(&bytes)).await;
    assert_eq!(h.wait_for("send_result").await["state"], "queued");
    assert_eq!(h.wait_for("send_result").await["state"], "no_link");
    assert!(!h.radio.state.lock().unwrap().frames.iter().any(|(frame, _)| {
        Packet::decode(frame).is_some_and(|packet| {
            packet.type_id == MessageType::FileTransfer as u8
                || (packet.type_id == MessageType::Fragment as u8
                    && Fragment::decode(&packet.payload)
                        .is_some_and(|fragment| fragment.original_type == MessageType::FileTransfer as u8))
        })
    }));

    h.line(&command(&bytes[..1024])).await;
    assert_eq!(h.wait_for("send_result").await["state"], "queued");
    let result = h.wait_for("send_result").await;
    assert_eq!(result["state"], "sent_local");
    assert!(result["frames"].as_u64().unwrap() > 1);
    h.stop().await;
}

#[tokio::test]
async fn inbound_stats_count_messages_and_files_separately() {
    let mut h = harness_with_files(&[LINK_OUT], true).await;
    h.wait_for("hello").await;
    h.connect_peer().await;
    h.feed_message(h.node.message("one text", 1_700_000_000_000, DEFAULT_TTL, false)).await;
    h.wait_for("message").await;
    let bytes: Vec<u8> = (0_u32..1_500).map(|n| (n.wrapping_mul(2_654_435_761) >> 24) as u8).collect();
    let packet = h.node.router.build_public_file_at(&file(bytes), 12_345).unwrap();
    for fragment in litchat_protocol::split_packet(&packet, Some(180)).unwrap() {
        h.feed_message(fragment.encode(false).unwrap()).await;
    }
    h.wait_for("file").await;
    h.line(r#"{"v":1,"type":"radio_state"}"#).await;
    let state = h.wait_for("radio_state").await;
    assert_eq!(state["stats"]["messages_in"], 1, "one text message, not the file");
    assert_eq!(state["stats"]["files_in"], 1, "one file, not the message");
    h.stop().await;
}

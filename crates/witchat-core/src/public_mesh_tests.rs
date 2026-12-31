use super::*;
use witchat_crypto::{sign_packet, Identity};
use witchat_protocol::request_sync::PUBLIC_MESSAGES;
use witchat_protocol::{FilePacket, Fragment, MessageType, RequestSync};

fn signed_public(router: &MeshRouter, content: &str, timestamp_ms: u64) -> Packet {
    let mut packet = Packet::new(MessageType::Message as u8, router.identity.sender_id(), content.as_bytes().to_vec());
    packet.ttl = DEFAULT_TTL;
    packet.timestamp = timestamp_ms;
    assert!(sign_packet(&mut packet, router.identity.signing_key()));
    packet
}

fn signed_request(router: &MeshRouter, peer: &MeshRouter, types: u64) -> Packet {
    let ask = RequestSync { types: Some(types), ..RequestSync::empty_ask() };
    let mut packet = Packet::new(MessageType::RequestSync as u8, router.identity.sender_id(), ask.encode())
        .with_recipient(peer.identity.peer_id().routing_bytes().unwrap());
    packet.ttl = 0;
    assert!(sign_packet(&mut packet, router.identity.signing_key()));
    packet
}

fn gif() -> FilePacket {
    FilePacket {
        name: Some("cat.gif".into()),
        mime: Some("image/gif".into()),
        content: b"GIF89a-not-really-a-cat".to_vec(),
    }
}

#[test]
fn a_public_router_announces_without_private_capabilities_or_asks() {
    let alice = MeshRouter::new_public(Identity::generate("alice"));
    let mut bob = MeshRouter::new_public(Identity::generate("bob"));
    let announce = alice.build_announce().unwrap();
    let decoded = Announcement::decode(&announce.payload).unwrap();
    assert!(decoded.capabilities.is_none(), "public-only does not advertise private capabilities");
    assert!(decoded.bridge_geohash.is_none(), "public-only does not advertise a bridge");

    let ingest = bob.ingest_packet(announce);
    let asks: Vec<&Packet> = ingest.outbox.iter().filter(|p| p.type_id == MessageType::RequestSync as u8).collect();
    assert!(!asks.is_empty(), "a direct public peer is still asked to sync");
    for ask in asks {
        let sync = RequestSync::decode(&ask.payload).unwrap();
        let allowed = PUBLIC_MESSAGES | (1 << witchat_protocol::request_sync::sync_bit(MessageType::Fragment).unwrap());
        assert_eq!(sync.types.map(|types| types & !allowed), Some(0), "only public message/fragment bits");
    }
    for packet in &ingest.outbox {
        let requested = RequestSync::decode(&packet.payload).and_then(|sync| sync.types);
        if let Some(types) = requested {
            let prekey = 1 << witchat_protocol::request_sync::sync_bit(MessageType::PrekeyBundle).unwrap();
            assert_eq!(types & prekey, 0, "no prekey ask in public-only mode");
        }
    }
}

#[test]
fn public_only_rejects_every_private_or_unsupported_type_before_state() {
    let alice = MeshRouter::new(Identity::generate("alice"));
    let mut bob = MeshRouter::new_public(Identity::generate("bob"));
    bob.ingest_packet(alice.build_announce().unwrap());
    let before = (bob.sync_stats().held_messages, bob.sync_stats().held_bundles);
    let seen_before = (bob.seen.clone(), bob.seen_order.clone());
    let rejected = [
        MessageType::NoiseHandshake,
        MessageType::NoiseEncrypted,
        MessageType::VoiceFrame,
        MessageType::PrekeyBundle,
        MessageType::CourierEnvelope,
        MessageType::BoardPost,
        MessageType::GroupMessage,
        MessageType::NostrCarrier,
        MessageType::Ping,
        MessageType::Pong,
        MessageType::AnnounceV2,
    ];
    for ty in rejected {
        let mut packet = Packet::new(ty as u8, alice.identity.sender_id(), vec![1; 16]);
        packet.ttl = DEFAULT_TTL;
        if ty == MessageType::NoiseEncrypted {
            packet.recipient_id = Some(bob.identity.peer_id().routing_bytes().unwrap());
        }
        let ingest = bob.ingest_packet(packet);
        assert!(ingest.events.is_empty(), "{ty:?}: event");
        assert!(ingest.relay.is_none(), "{ty:?}: relay");
        assert!(ingest.outbox.is_empty(), "{ty:?}: outbox");
    }
    assert_eq!(bob.sync_stats().held_messages, before.0);
    assert_eq!(bob.sync_stats().held_bundles, before.1);
    assert_eq!((bob.seen.clone(), bob.seen_order.clone()), seen_before, "rejected packets leave dedup state unchanged");

    let mut malformed_sync = Packet::new(MessageType::RequestSync as u8, alice.identity.sender_id(), vec![1; 16]);
    malformed_sync.ttl = 1;
    let ingest = bob.ingest_packet(malformed_sync);
    assert!(ingest.events.is_empty() && ingest.outbox.is_empty(), "relayed sync request is refused");
}

#[test]
fn public_messages_carry_live_and_gossip_provenance() {
    let alice = MeshRouter::new_public(Identity::generate("alice"));
    let mut bob = MeshRouter::new_public(Identity::generate("bob"));
    bob.ingest_packet(alice.build_announce().unwrap());
    let live = signed_public(&alice, "hello", witchat_protocol::packet::now_millis());
    let ingest = bob.ingest_packet(live);
    assert!(matches!(ingest.public_message, Some(PublicMessageEvidence { gossip: false, ttl: 7 })));
    assert!(ingest.events.iter().any(|e| matches!(e, MeshEvent::PublicMessage(l) if l.content == "hello")));

    assert!(bob.build_request_sync(&alice.local_peer_id()).is_some());
    let mut replay = signed_public(&alice, "old hello", witchat_protocol::packet::now_millis() - 10_000);
    replay.ttl = 0;
    replay.is_rsr = true;
    let ingest = bob.ingest_packet(replay);
    assert!(matches!(ingest.public_message, Some(PublicMessageEvidence { gossip: true, ttl: 0 })));
}

#[test]
fn public_files_are_opt_in_and_retry_after_a_late_announce() {
    let alice = MeshRouter::new_public(Identity::generate("alice"));
    let packet = alice.build_public_file(&gif()).unwrap();
    let mut no_files = MeshRouter::new_public(Identity::generate("bob"));
    no_files.ingest_packet(alice.build_announce().unwrap());
    let ingest = no_files.ingest_packet(packet.clone());
    assert!(ingest.events.is_empty() && ingest.relay.is_none(), "file mode is off");

    let mut bob = MeshRouter::new_public_with_files(Identity::generate("carol"));
    let early = bob.ingest_packet(packet.clone());
    assert!(early.events.is_empty() && early.relay.is_none(), "unknown sender is not relayed");
    bob.ingest_packet(alice.build_announce().unwrap());
    let ingest = bob.ingest_packet(packet);
    let file = ingest.events.iter().find_map(|e| match e {
        MeshEvent::FileReceived(file) => Some(file),
        _ => None,
    });
    let file = file.expect("retry after announce is admissible");
    assert_eq!(file.mime, "image/gif");
    assert!(ingest.public_file.is_some());
    assert!(ingest.relay.is_some());
}

#[test]
fn a_public_file_over_the_api_limit_is_refused_before_relay() {
    let alice = MeshRouter::new_public_with_files(Identity::generate("alice"));
    let mut bob = MeshRouter::new_public_with_files(Identity::generate("bob"));
    bob.ingest_packet(alice.build_announce().unwrap());
    let mut huge = gif();
    huge.content = vec![b'G', b'I', b'F', b'8', b'9', b'a'];
    huge.content.resize(crate::files::PUBLIC_FILE_MAX_BYTES + 1, 0);
    let packet = alice.build_public_file(&huge).unwrap();
    let ingest = bob.ingest_packet(packet);
    assert!(ingest.events.is_empty(), "over the API ceiling");
    assert!(ingest.relay.is_none(), "rejected files are not relayed");
}

#[test]
fn mixed_live_and_replayed_fragments_report_gossip_provenance() {
    let alice = MeshRouter::new_public(Identity::generate("alice"));
    let mut bob = MeshRouter::new_public(Identity::generate("bob"));
    bob.ingest_packet(alice.build_announce().unwrap());
    let text = "a public message long enough to require more than one fragment for this test";
    let packet = alice.build_public_message_at(text, witchat_protocol::packet::now_millis()).unwrap();
    let pieces = witchat_protocol::split_packet(&packet, Some(64)).unwrap();
    assert!(pieces.len() > 1, "the fixture needs fragments");
    assert!(bob.build_request_sync(&alice.local_peer_id()).is_some());
    let last = pieces.len() - 1;
    let mut final_ingest = Ingest::default();
    for (index, mut piece) in pieces.into_iter().enumerate() {
        if index == 0 {
            piece.is_rsr = true;
        }
        final_ingest = bob.ingest_packet(piece);
        if index < last {
            assert!(final_ingest.events.is_empty(), "the stream is still incomplete");
        }
    }
    assert!(matches!(final_ingest.public_message, Some(PublicMessageEvidence { gossip: true, .. })));
    assert!(final_ingest.events.iter().any(|e| matches!(e, MeshEvent::PublicMessage(line) if line.content == text)));
}

#[test]
fn public_file_fragments_are_remembered_for_repair() {
    let alice = MeshRouter::new_public_with_files(Identity::generate("alice"));
    let mut bob = MeshRouter::new_public_with_files(Identity::generate("bob"));
    bob.ingest_packet(alice.build_announce().unwrap());
    let file = alice.build_public_file(&gif()).unwrap();
    let pieces = witchat_protocol::split_packet(&file, Some(64)).unwrap();
    assert!(pieces.len() > 1, "the fixture needs fragments");
    bob.ingest_packet(pieces[0].clone());
    assert_eq!(bob.sync_stats().held_fragments, 1, "received file fragments stay in the repair filter");
}

#[test]
fn a_public_sync_request_answers_the_public_portion_only() {
    let alice = MeshRouter::new(Identity::generate("alice"));
    let mut bob = MeshRouter::new_public(Identity::generate("bob"));
    bob.ingest_packet(alice.build_announce().unwrap());
    let group_bit = 1 << witchat_protocol::request_sync::sync_bit(MessageType::GroupMessage).unwrap();
    let request = signed_request(&alice, &bob, PUBLIC_MESSAGES | group_bit);
    let ingest = bob.ingest_packet(request);
    assert!(
        ingest.outbox.iter().any(|p| p.type_id == MessageType::Announce as u8),
        "normal peers include GroupMessage in the default mask and still get the public reply"
    );
    assert!(
        ingest
            .outbox
            .iter()
            .filter(|p| p.type_id != MessageType::RequestSync as u8)
            .all(|p| bob.allows_public_packet(p)),
        "only public packets are answered"
    );
    let private_request = signed_request(&alice, &bob, group_bit);
    let ingest = bob.ingest_packet(private_request);
    assert!(ingest.outbox.is_empty(), "a selector with no public bits gets nothing");
}

#[test]
fn frames_a_confirmed_send_put_on_the_wire_are_served_for_repair() {
    let mut sender = MeshRouter::new_public_with_files(Identity::generate("sender"));
    let mut file = gif();
    file.content.extend((0..600u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8));
    let packet = sender.build_public_file_at(&file, witchat_protocol::packet::now_millis()).unwrap();
    let frames = frames_for_link(&packet, Some(244));
    assert!(frames.len() > 1, "the fixture is fragmented");
    for frame in &frames {
        let piece = Packet::decode(frame).expect("a frame that went to the radio decodes");
        sender.remember_public(&piece);
    }
    assert_eq!(sender.sync_stats().held_fragments, frames.len(), "every sent piece is kept");

    let stream = Fragment::decode(&Packet::decode(&frames[0]).unwrap().payload).unwrap().id;
    let fragment_bit = 1 << witchat_protocol::request_sync::sync_bit(MessageType::Fragment).unwrap();
    let ask = RequestSync {
        types: Some(PUBLIC_MESSAGES | fragment_bit),
        fragment_ids: Some(vec![stream]),
        ..RequestSync::empty_ask()
    };
    let reply = sender.gossip.answer_for(Some("requester"), &ask, witchat_protocol::packet::now_millis());
    assert_eq!(reply.len(), frames.len().min(32), "a repair request is answered from what was sent");
    assert!(
        reply.iter().all(|p| Fragment::decode(&p.payload).is_some_and(|f| f.id == stream)),
        "only pieces of the requested stream are sent"
    );
}

#[test]
fn a_large_live_broadcast_is_admitted_when_repaired_past_the_skew_window() {
    let alice = MeshRouter::new_public_with_files(Identity::generate("alice"));
    let mut bob = MeshRouter::new_public_with_files(Identity::generate("bob"));
    bob.ingest_packet(alice.build_announce().unwrap());
    let now = witchat_protocol::packet::now_millis();
    let mut file = gif();
    file.content.extend((0..40_000u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8));
    let content_len = file.content.len();
    // Older than the 120 s live skew window, fresher than the 15 min file age cap.
    let packet = alice.build_public_file_at(&file, now - 200_000).unwrap();
    let pieces = witchat_protocol::split_packet(&packet, Some(64)).unwrap();
    assert!(pieces.len() >= 600, "more pieces than 19 capped 32-piece replies can repair");
    let mut live = pieces[0].clone();
    live.timestamp = now;
    assert!(bob.ingest_packet(live).events.is_empty(), "one live piece does not complete the file");
    assert!(bob.build_request_sync(&alice.local_peer_id()).is_some(), "the repair ask admits alice's replies");
    let mut final_ingest = Ingest::default();
    for mut piece in pieces.into_iter().skip(1) {
        piece.is_rsr = true; // as a sync reply serves a held piece
        final_ingest = bob.ingest_packet(piece);
    }
    assert!(
        final_ingest.public_file.is_some_and(|evidence| evidence.gossip),
        "the repaired file keeps gossip provenance"
    );
    assert!(
        final_ingest
            .events
            .iter()
            .any(|e| matches!(e, MeshEvent::FileReceived(file) if file.content.len() == content_len)),
        "the repaired live broadcast is delivered"
    );
}

#[test]
fn an_all_live_broadcast_older_than_the_skew_window_is_still_refused() {
    let alice = MeshRouter::new_public_with_files(Identity::generate("alice"));
    let mut bob = MeshRouter::new_public_with_files(Identity::generate("bob"));
    bob.ingest_packet(alice.build_announce().unwrap());
    let now = witchat_protocol::packet::now_millis();
    let mut file = gif();
    file.content.extend((0..400u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8));
    let packet = alice.build_public_file_at(&file, now - 200_000).unwrap();
    let pieces = witchat_protocol::split_packet(&packet, Some(64)).unwrap();
    assert!(pieces.len() > 1);
    let mut final_ingest = Ingest::default();
    for mut piece in pieces {
        // Fresh envelopes, as each piece arriving live: no repair piece is involved.
        piece.timestamp = now;
        final_ingest = bob.ingest_packet(piece);
    }
    assert!(final_ingest.events.is_empty(), "a stale live assembly is still refused");
    assert!(final_ingest.public_file.is_none());
}

#[test]
fn a_fully_replayed_public_file_reassembles_after_a_fragment_ask() {
    let alice = MeshRouter::new_public_with_files(Identity::generate("alice"));
    let mut bob = MeshRouter::new_public_with_files(Identity::generate("bob"));
    bob.ingest_packet(alice.build_announce().unwrap());
    assert!(bob.build_request_sync(&alice.local_peer_id()).is_some(), "the ask admits replies from alice");
    let packet = alice.build_public_file(&gif()).unwrap();
    let pieces = witchat_protocol::split_packet(&packet, Some(64)).unwrap();
    assert!(pieces.len() > 1);
    let mut final_ingest = Ingest::default();
    for mut piece in pieces {
        piece.is_rsr = true;
        final_ingest = bob.ingest_packet(piece);
    }
    assert!(final_ingest.public_file.is_some(), "replayed file evidence");
    assert!(
        final_ingest.events.iter().any(|e| matches!(e, MeshEvent::FileReceived(_))),
        "a fully replayed public file is delivered"
    );
}

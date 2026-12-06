use super::*;
use witchat_crypto::{verify_packet_with, Identity};
use witchat_protocol::packet::now_millis;

fn message(router: &MeshRouter, text: &str, ts: u64) -> Packet {
    let mut packet = Packet::new(MessageType::Message as u8, router.identity.sender_id(), text.as_bytes().to_vec());
    packet.timestamp = ts;
    packet.ttl = 7;
    witchat_crypto::sign_packet(&mut packet, router.identity.signing_key());
    packet
}

fn request_from(asker: &mut MeshRouter, to: &MeshRouter) -> Packet {
    asker.build_request_sync(&to.local_peer_id()).unwrap()
}

#[test]
fn answers_only_what_the_requester_lacks() {
    // The asker's filter is a 1% Golomb code, so a false positive can hide
    // the one message this test is looking for. Draw again. Any other count
    // is a real failure and is not retried.
    for _ in 0..20 {
        if answers_only_what_the_requester_lacks_once() {
            return;
        }
    }
    panic!("the missing message was filtered out on every try");
}

fn answers_only_what_the_requester_lacks_once() -> bool {
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    let alice = MeshRouter::new(Identity::generate("alice"));
    let mut asker = MeshRouter::new(Identity::generate("asker"));
    let now = now_millis();
    let shared = message(&alice, "both have this", now - 2_000);
    let missing = message(&alice, "only the holder has this", now - 1_000);
    for p in [&shared, &missing] {
        holder.remember_public(p);
    }
    asker.remember_public(&shared);

    let ask = request_from(&mut asker, &holder);
    let mut out = Ingest::default();
    holder.handle_request_sync(&asker.local_peer_id(), &ask, &mut out);
    let replies: Vec<&Packet> = out.outbox.iter().filter(|p| p.type_id == MessageType::Message as u8).collect();
    if replies.is_empty() {
        return false;
    }
    assert_eq!(replies.len(), 1);
    let reply = replies[0];
    assert_eq!(reply.payload, missing.payload);
    assert_eq!((reply.ttl, reply.is_rsr, reply.recipient_id), (0, true, None));
    assert!(verify_packet_with(reply, &alice.identity.signing_public()), "replies stay verifiable");
    assert!(out.outbox.iter().any(|p| p.type_id == MessageType::RequestSync as u8), "asks back once");
    true
}

#[test]
fn keeps_the_newest_messages_and_honours_since() {
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    let alice = MeshRouter::new(Identity::generate("alice"));
    let now = now_millis();
    for i in 0..(MESSAGE_CAP as u64 + 10) {
        holder.remember_public(&message(&alice, &format!("m{i}"), now - 600_000 + i));
    }
    assert_eq!(holder.sync_stats().held_messages, MESSAGE_CAP);
    assert!(holder.gossip.messages.front().is_some_and(|(_, p)| p.payload == b"m10"), "oldest dropped");

    let req = RequestSync { since: Some(now - 600_000 + 200), ..RequestSync::empty_ask() };
    let sent = holder.gossip.answer(&req, now);
    assert_eq!(sent.len(), MESSAGE_CAP + 10 - 200);
    assert!(sent.iter().all(|p| p.timestamp >= now - 600_000 + 200));
}

#[test]
fn drops_stale_and_future_packets() {
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    let alice = MeshRouter::new(Identity::generate("alice"));
    let now = now_millis();
    holder.remember_public(&message(&alice, "old", now - MAX_AGE_MS - 1));
    holder.remember_public(&message(&alice, "future", now + MAX_FUTURE_MS + 1_000));
    holder.remember_public(&message(&alice, "dup", now));
    holder.remember_public(&message(&alice, "dup", now));
    assert_eq!(holder.sync_stats().held_messages, 1);
}

#[test]
fn public_router_refuses_private_sync_before_spending_answer_quota() {
    let mut holder = MeshRouter::new_public(Identity::generate("holder"));
    let asker = MeshRouter::new(Identity::generate("asker"));
    let mut ask = Packet::new(
        MessageType::RequestSync as u8,
        asker.identity.sender_id(),
        RequestSync { types: Some(bundle_types()), ..RequestSync::empty_ask() }.encode(),
    );
    let mut out = Ingest::default();
    for _ in 0..ANSWERS_PER_WINDOW {
        holder.handle_request_sync(&asker.local_peer_id(), &ask, &mut out);
    }
    assert!(out.outbox.is_empty());
    assert_eq!(holder.sync_stats().answered, 0);
    ask.payload = RequestSync::empty_ask().encode();
    holder.handle_request_sync(&asker.local_peer_id(), &ask, &mut out);
    assert_eq!(holder.sync_stats().answered, 1);
}

#[test]
fn public_router_accepts_fragmented_directed_public_sync() {
    let mut holder = MeshRouter::new_public(Identity::generate("holder"));
    let asker = MeshRouter::new(Identity::generate("asker"));
    let data = (0..400).map(|i| (i % 251) as u8).collect();
    let req = RequestSync { types: Some(PUBLIC_MESSAGES), data, ..RequestSync::empty_ask() };
    let ask = Packet::new(MessageType::RequestSync as u8, asker.identity.sender_id(), req.encode())
        .with_recipient(holder.identity.sender_id());
    let frames = crate::router::frames_for_link(&ask, Some(100));
    assert!(frames.len() > 1);
    for frame in frames {
        holder.ingest(&frame);
    }
    assert_eq!(holder.sync_stats().answered, 1);
}

#[test]
fn public_router_accepts_a_sync_request_addressed_to_broadcast() {
    let mut holder = MeshRouter::new_public(Identity::generate("holder"));
    let asker = MeshRouter::new(Identity::generate("asker"));
    let data = (0..400).map(|i| (i % 251) as u8).collect();
    let req = RequestSync { types: Some(PUBLIC_MESSAGES), data, ..RequestSync::empty_ask() };
    let ask =
        Packet::new(MessageType::RequestSync as u8, asker.identity.sender_id(), req.encode()).with_recipient([0xff; 8]);
    let frames = crate::router::frames_for_link(&ask, Some(100));
    assert!(frames.len() > 1);
    for frame in frames {
        holder.ingest(&frame);
    }
    assert_eq!(holder.sync_stats().answered, 1);
}

#[test]
fn desktop_router_answers_a_sync_request_addressed_to_broadcast() {
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    let alice = MeshRouter::new(Identity::generate("alice"));
    let asker = MeshRouter::new(Identity::generate("asker"));
    holder.remember_public(&message(&alice, "visible to everyone", now_millis()));
    let data = (0..400).map(|i| (i % 251) as u8).collect();
    let req = RequestSync { types: Some(PUBLIC_MESSAGES), data, ..RequestSync::empty_ask() };
    let ask =
        Packet::new(MessageType::RequestSync as u8, asker.identity.sender_id(), req.encode()).with_recipient([0xff; 8]);
    let frames = crate::router::frames_for_link(&ask, Some(100));
    assert!(frames.len() > 1);
    let mut replies = Vec::new();
    for frame in frames {
        replies.extend(holder.ingest(&frame).outbox);
    }
    assert_eq!(holder.sync_stats().answered, 1, "a broadcast sync request is answered");
    assert!(replies.iter().any(|p| p.type_id == MessageType::Message as u8), "the held message is answered");
}

#[test]
fn public_router_still_rejects_a_sync_request_addressed_to_another_peer() {
    let mut holder = MeshRouter::new_public(Identity::generate("holder"));
    let asker = MeshRouter::new(Identity::generate("asker"));
    let req = RequestSync { types: Some(PUBLIC_MESSAGES), ..RequestSync::empty_ask() };
    let ask =
        Packet::new(MessageType::RequestSync as u8, asker.identity.sender_id(), req.encode()).with_recipient([7u8; 8]);
    holder.ingest(&ask.encode(false).unwrap());
    assert_eq!(holder.sync_stats().answered, 0);
}

#[test]
fn rate_limits_answers_per_peer() {
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    let mut asker = MeshRouter::new(Identity::generate("asker"));
    let ask = request_from(&mut asker, &holder);
    for _ in 0..ANSWERS_PER_WINDOW + 3 {
        holder.handle_request_sync(&asker.local_peer_id(), &ask, &mut Ingest::default());
    }
    let stats = holder.sync_stats();
    assert_eq!(stats.answered, ANSWERS_PER_WINDOW as u64);
    assert_eq!(stats.rate_limited, 3);
}

#[test]
fn requests_for_someone_else_are_ignored() {
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    let other = MeshRouter::new(Identity::generate("other"));
    let mut asker = MeshRouter::new(Identity::generate("asker"));
    let ask = request_from(&mut asker, &other);
    holder.handle_request_sync(&asker.local_peer_id(), &ask, &mut Ingest::default());
    assert_eq!(holder.sync_stats().answered, 0);
}

/// Incompressible, so the packet really is cut into several fragments.
fn noise(len: usize) -> String {
    let mut x: u32 = 0x9e37_79b9;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            char::from(b'!' + (x % 90) as u8)
        })
        .collect()
}

fn fragments_of(packet: &Packet) -> Vec<Packet> {
    witchat_protocol::split_packet(packet, Some(64)).unwrap()
}

#[test]
fn rejected_reconstruction_does_not_reserve_the_stream() {
    let mut receiver = MeshRouter::new(Identity::generate("receiver"));
    let sender = MeshRouter::new(Identity::generate("sender"));
    let piece = |inner: Packet| {
        let fragment = Fragment {
            id: [7; 8],
            index: 0,
            total: 1,
            original_type: inner.type_id,
            data: inner.encode(false).unwrap(),
        };
        Packet::new(MessageType::Fragment as u8, inner.sender_id, fragment.encode())
    };
    let now = now_millis();
    let rejected = receiver.ingest_packet(piece(message(&sender, "", now)));
    assert!(rejected.events.is_empty());
    assert!(rejected.relay.is_none());
    assert!(receiver.completed_streams.is_empty());

    let valid = piece(message(&sender, "restored", now));
    let accepted = receiver.ingest_packet(valid.clone());
    assert!(
        matches!(accepted.events.as_slice(), [crate::events::MeshEvent::PublicMessage(line)] if line.content == "restored")
    );
    assert_eq!(receiver.completed_streams.len(), 1);
    assert!(receiver.ingest_packet(valid).events.is_empty());
}

#[test]
fn an_unusable_fragment_piece_is_dropped_and_counted_at_ingest() {
    let mut receiver = MeshRouter::new(Identity::generate("receiver"));
    let sender = MeshRouter::new(Identity::generate("sender"));
    let piece = |index: u16, total: u16| {
        let fragment =
            Fragment { id: [9; 8], index, total, original_type: MessageType::Message as u8, data: b"payload".to_vec() };
        Packet::new(MessageType::Fragment as u8, sender.identity.sender_id(), fragment.encode())
    };
    let out = receiver.ingest_packet(piece(0, 0));
    assert!(out.relay.is_none() && out.events.is_empty());
    assert_eq!(
        receiver.stats().drops.get("fragment metadata invalid"),
        Some(&1),
        "a piece with total == 0 takes the drop accounting"
    );
    let out = receiver.ingest_packet(piece(3, 2));
    assert!(out.relay.is_none() && out.events.is_empty());
    assert_eq!(
        receiver.stats().drops.get("fragment metadata invalid"),
        Some(&2),
        "an index past the total takes the drop accounting"
    );
    assert_eq!(receiver.sync_stats().held_fragments, 0, "no unusable piece occupies cache capacity");
    // A valid partial piece stays eligible for repair.
    let _ = receiver.ingest_packet(piece(0, 2));
    assert_eq!(receiver.sync_stats().held_fragments, 1);
    assert!(!receiver.stats().drops.contains_key("fragment undecodable"));
}

#[test]
fn holds_broadcast_fragments_within_budget() {
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    let alice = MeshRouter::new(Identity::generate("alice"));
    let pieces = fragments_of(&message(&alice, &noise(300), now_millis()));
    for piece in &pieces {
        holder.remember_public(piece);
        holder.remember_public(piece);
    }
    let mut directed = pieces[0].clone();
    directed.recipient_id = Some([1; 8]);
    directed.payload[0] ^= 1;
    holder.remember_public(&directed);
    assert_eq!(holder.sync_stats().held_fragments, pieces.len(), "deduped, broadcast only");

    let now = now_millis();
    for i in 0..(FRAGMENT_CAP as u64 + 5) {
        let mut piece = pieces[0].clone();
        piece.timestamp = now - 1_000 + i;
        holder.remember_public(&piece);
    }
    assert_eq!(holder.sync_stats().held_fragments, FRAGMENT_CAP);
    assert!(holder.gossip.fragment_bytes <= FRAGMENT_BYTES);
}

#[test]
fn a_fragment_reply_stays_bounded_and_repeat_requests_carry_the_rest() {
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    let mut receiver = MeshRouter::new(Identity::generate("receiver"));
    let alice = MeshRouter::new(Identity::generate("alice"));
    let now = now_millis();
    let mut total = 0;
    for n in 0..8u64 {
        let pieces = fragments_of(&message(&alice, &noise(300), now - n * 1_000));
        for piece in &pieces {
            holder.remember_public(piece);
        }
        total += pieces.len();
    }
    assert!(total > FRAGMENTS_PER_ANSWER, "the fixture must exceed one reply budget");

    let mut out = Ingest::default();
    let ask = Packet::new(
        MessageType::RequestSync as u8,
        receiver.identity.sender_id(),
        receiver.fragment_request(now, None).encode(),
    );
    holder.handle_request_sync(&receiver.local_peer_id(), &ask, &mut out);
    let first: Vec<Packet> = out.outbox.into_iter().filter(|p| p.type_id == MessageType::Fragment as u8).collect();
    assert_eq!(first.len(), FRAGMENTS_PER_ANSWER);

    for piece in &first {
        receiver.ingest_packet(piece.clone());
    }
    let mut out2 = Ingest::default();
    let ask2 = Packet::new(
        MessageType::RequestSync as u8,
        receiver.identity.sender_id(),
        receiver.fragment_request(now, None).encode(),
    );
    holder.handle_request_sync(&receiver.local_peer_id(), &ask2, &mut out2);
    let second: Vec<Packet> = out2.outbox.into_iter().filter(|p| p.type_id == MessageType::Fragment as u8).collect();
    assert!(!second.is_empty(), "repeat requests must still make progress");
    let first_payloads: std::collections::HashSet<&[u8]> = first.iter().map(|p| p.payload.as_slice()).collect();
    assert!(
        second.iter().all(|p| !first_payloads.contains(p.payload.as_slice())),
        "a repeat reply must not resend pieces the requester already holds"
    );
    assert!(first.len() + second.len() <= total);
}

#[test]
fn a_stalled_public_packet_is_completed_by_a_neighbor() {
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    let mut asker = MeshRouter::new(Identity::generate("asker"));
    let alice = MeshRouter::new(Identity::generate("alice"));
    let mut pieces = fragments_of(&message(&alice, &noise(301), now_millis()));
    assert!(pieces.len() > 2);
    // Select a fixture where the Golomb filter can distinguish the missing
    // piece. Vary only the stream ID, leaving the signed message intact.
    let stream = (0_u64..256)
        .map(u64::to_be_bytes)
        .find(|stream| {
            for piece in &mut pieces {
                piece.payload[..stream.len()].copy_from_slice(stream);
            }
            let held: Vec<_> = pieces[1..].iter().map(gcs::packet_id).collect();
            let filter = gcs::build(&held, GCS_MAX_BYTES, GCS_FPR);
            !Membership::new(filter.p, filter.m, &filter.data).might_contain(&gcs::packet_id(&pieces[0]))
        })
        .expect("a stream with a distinguishable missing fragment");
    for piece in &pieces {
        holder.ingest_packet(piece.clone());
    }
    for piece in &pieces[1..] {
        asker.ingest_packet(piece.clone());
    }

    let later = Instant::now() + FRAGMENT_STALL;
    let stalled = asker.assembler.stalled_broadcast(FRAGMENT_STALL, FRAGMENT_RETRY, later);
    assert_eq!(stalled, [stream]);
    let ask = asker.fragment_request(now_millis(), Some(stalled));
    assert_eq!(ask.types, Some(1 << 5));
    assert_eq!(ask.fragment_ids.as_deref(), Some(&[stream][..]));
    let ask = asker.sync_packet(&holder.local_peer_id(), ask).unwrap();
    let mut out = Ingest::default();
    holder.handle_request_sync(&asker.local_peer_id(), &ask, &mut out);
    let replies: Vec<Packet> = out.outbox.into_iter().filter(|p| p.type_id == MessageType::Fragment as u8).collect();
    assert_eq!(replies.len(), 1, "only the piece the asker lacks");
    assert_eq!(replies[0].payload, pieces[0].payload);
    assert!(replies[0].is_rsr);

    let done = asker.ingest_packet(replies[0].clone());
    assert!(done.events.iter().any(|e| matches!(e, crate::events::MeshEvent::PublicMessage(_))));
}

#[test]
fn a_repair_can_rebuild_an_expired_fragment_assembly() {
    let mut receiver = MeshRouter::new(Identity::generate("receiver"));
    let sender = MeshRouter::new(Identity::generate("sender"));
    let packet = message(&sender, &noise(301), now_millis());
    let pieces = fragments_of(&packet);
    assert!(pieces.len() > 1);
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    for piece in &pieces {
        holder.ingest_packet(piece.clone());
    }
    receiver.ingest_packet(pieces[0].clone());
    let live = receiver.fragment_request(now_millis(), None);
    assert!(Membership::new(live.p, live.m, &live.data).might_contain(&gcs::packet_id(&pieces[0])));
    receiver.assembler.gc(Duration::ZERO);
    let expired = receiver.fragment_request(now_millis(), None);
    assert!(expired.data.is_empty(), "a cached piece cannot stand in for an expired assembly");
    let ask = receiver.sync_packet(&holder.local_peer_id(), expired).unwrap();
    let mut out = Ingest::default();
    holder.handle_request_sync(&receiver.local_peer_id(), &ask, &mut out);
    let replies: Vec<_> = out.outbox.into_iter().filter(|p| p.type_id == MessageType::Fragment as u8).collect();
    assert_eq!(replies.len(), pieces.len());
    let mut received = 0;
    for piece in replies {
        received += receiver
            .ingest_packet(piece)
            .events
            .iter()
            .filter(|event| matches!(event, crate::events::MeshEvent::PublicMessage(_)))
            .count();
    }
    assert_eq!(received, 1);
    for (index, piece) in pieces.iter().enumerate() {
        assert!(!receiver
            .ingest_packet(piece.clone())
            .events
            .iter()
            .any(|event| matches!(event, crate::events::MeshEvent::PublicMessage(_))));
        if index == 0 {
            let duplicate = Fragment::decode(&piece.payload).unwrap();
            assert!(!receiver.assembler.holds_from(piece.sender_id, &duplicate));
        }
    }
    let duplicate = Fragment::decode(&pieces[0].payload).unwrap();
    assert!(
        !receiver.assembler.holds_from(pieces[0].sender_id, &duplicate),
        "completed streams cannot reopen an assembly"
    );
}

#[test]
fn the_fragment_filter_overrides_since_and_unknown_streams_get_nothing() {
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    let alice = MeshRouter::new(Identity::generate("alice"));
    let pieces = fragments_of(&message(&alice, &noise(302), now_millis()));
    for piece in &pieces {
        holder.remember_public(piece);
    }
    let stream: [u8; 8] = pieces[0].payload[..8].try_into().unwrap();
    let future = Some(now_millis() + 60_000);
    let types = Some(1 << 5);
    let by_id = RequestSync { types, since: future, fragment_ids: Some(vec![stream]), ..RequestSync::empty_ask() };
    assert_eq!(holder.gossip.answer(&by_id, now_millis()).len(), pieces.len());
    let by_time = RequestSync { types, since: future, ..RequestSync::empty_ask() };
    assert!(holder.gossip.answer(&by_time, now_millis()).is_empty());
    let other = RequestSync { types, fragment_ids: Some(vec![[0; 8]]), ..RequestSync::empty_ask() };
    assert!(holder.gossip.answer(&other, now_millis()).is_empty());
}

#[test]
fn fragment_filter_covers_every_retained_piece_and_excludes_unrelated_streams() {
    let now = now_millis();
    let mut cache = Gossip::default();
    let mut retained = Vec::new();
    for i in 0..FRAGMENT_CAP {
        let stream = if i < 256 { [1; 8] } else { [2; 8] };
        let fragment = Fragment {
            id: stream,
            index: (i % 256) as u16,
            total: 256,
            original_type: MessageType::Message as u8,
            data: (i as u16).to_be_bytes().to_vec(),
        };
        let mut packet = Packet::new(MessageType::Fragment as u8, [3; 8], fragment.encode());
        packet.timestamp = now;
        cache.seen(&packet, now);
        retained.push(packet);
    }
    let all = cache.ask_fragments(now, None, std::iter::empty(), |_| true);
    let have = Membership::new(all.p, all.m, &all.data);
    assert!(retained.iter().all(|p| have.might_contain(&gcs::packet_id(p))));
    assert!(all.data.len() <= 1024);
    let targeted = cache.ask_fragments(now, Some(vec![[1; 8]]), std::iter::empty(), |_| true);
    let have = Membership::new(targeted.p, targeted.m, &targeted.data);
    assert!(retained[..256].iter().all(|p| have.might_contain(&gcs::packet_id(p))));
    assert_eq!(targeted.fragment_ids, Some(vec![[1; 8]]));
    assert!(targeted.data.len() < all.data.len());
}

#[test]
fn a_full_fragment_ask_roundtrips_within_the_request_packet_limit() {
    // A saturated filter (the 1024-byte budget) plus the maximum id list
    // (60 ids of 16 hex chars plus separators) stays far inside
    // `max_payload_bytes(RequestSync)`, so neither the filter nor the ids
    // can crowd the other out of the packet.
    let ids: Vec<[u8; 8]> = (0..witchat_protocol::request_sync::MAX_FRAGMENT_IDS as u8).map(|i| [i; 8]).collect();
    let ask = RequestSync { data: vec![0xA5; 1024], fragment_ids: Some(ids), ..RequestSync::empty_ask() };
    let mut packet = Packet::new(MessageType::RequestSync as u8, [1; 8], ask.encode());
    packet.version = 2;
    let frame = packet.encode(false).expect("the full ask fits a packet");
    let decoded = Packet::decode(&frame).expect("the frame decodes");
    let back = RequestSync::decode(&decoded.payload).expect("the ask decodes");
    assert_eq!(back.data, ask.data);
    assert_eq!(back.fragment_ids, ask.fragment_ids);
}

#[test]
fn a_full_fragment_filter_does_not_hide_older_missing_pieces() {
    let now = now_millis();
    let mut receiver = Gossip::default();
    let mut holder = Gossip::default();
    let cap = gcs::estimate_max_elements(GCS_MAX_BYTES, gcs::derive_p(GCS_FPR));
    assert!(cap < FRAGMENT_CAP);
    let piece = |id: [u8; 8], timestamp| {
        let fragment =
            Fragment { id, index: 0, total: 1, original_type: MessageType::Message as u8, data: b"piece".to_vec() };
        let mut packet = Packet::new(MessageType::Fragment as u8, id, fragment.encode());
        packet.timestamp = timestamp;
        packet
    };
    for index in 0..=cap {
        receiver.seen(&piece((index as u64).to_be_bytes(), now), now);
    }
    let ask = receiver.ask_fragments(now, None, std::iter::empty(), |_| true);
    assert!(ask.since.is_none());
    // A probabilistic membership filter may false-positive, but the time
    // cursor must never categorically suppress every older missing piece.
    let have = Membership::new(ask.p, ask.m, &ask.data);
    let old = (0..=255u8)
        .filter_map(|byte| {
            let packet = piece([byte; 8], now.saturating_sub(1000));
            (!have.might_contain(&gcs::packet_id(&packet))).then_some(packet)
        })
        .next()
        .expect("a missing piece not suppressed by the probabilistic filter");
    holder.seen(&old, now);
    assert!(holder.answer(&ask, now).iter().any(|p| p.payload == old.payload));
}

/// A fragment packet whose metadata no receiver can assemble.
fn unusable_fragment(id: u8, index: u16, total: u16) -> Packet {
    let fragment =
        Fragment { id: [id; 8], index, total, original_type: MessageType::Message as u8, data: b"chunk".to_vec() };
    Packet::new(MessageType::Fragment as u8, [id; 8], fragment.encode())
}

#[test]
fn an_unusable_fragment_piece_is_neither_cached_nor_answered() {
    let now = now_millis();
    let mut cache = Gossip::default();
    let short_payload = Packet::new(MessageType::Fragment as u8, [1; 8], vec![0; 8]);
    let pieces = [short_payload, unusable_fragment(2, 0, 0), unusable_fragment(3, 2, 1)];
    for piece in &pieces {
        let mut packet = piece.clone();
        packet.timestamp = now;
        cache.seen(&packet, now);
    }
    assert!(cache.fragments.is_empty(), "an unusable piece never occupies cache capacity");
    let ask = cache.ask_fragments(now, None, std::iter::empty(), |_| true);
    assert!(ask.data.is_empty(), "the filter must not cover unusable pieces");
    let req = RequestSync { types: Some(fragment_types()), ..RequestSync::empty_ask() };
    assert!(cache.answer(&req, now).is_empty());
}

#[test]
fn a_capped_fragment_reply_holds_usable_pieces_only() {
    let now = now_millis();
    let mut cache = Gossip::default();
    // Seeded directly, past ingest validation: the answer-side exclusion is
    // the second line of defence for caches written by other builds.
    for index in 0..FRAGMENTS_PER_ANSWER as u16 {
        let mut packet = Packet::new(
            MessageType::Fragment as u8,
            [4; 8],
            Fragment {
                id: [4; 8],
                index,
                total: 0,
                original_type: MessageType::Message as u8,
                data: b"chunk".to_vec(),
            }
            .encode(),
        );
        packet.timestamp = now;
        cache.fragments.push_back((gcs::packet_id(&packet), packet));
    }
    let missing = {
        let mut packet = Packet::new(
            MessageType::Fragment as u8,
            [5; 8],
            Fragment {
                id: [5; 8],
                index: 0,
                total: 3,
                original_type: MessageType::Message as u8,
                data: b"chunk".to_vec(),
            }
            .encode(),
        );
        packet.timestamp = now.saturating_sub(1_000);
        packet
    };
    cache.fragments.push_back((gcs::packet_id(&missing), missing.clone()));
    let reply = cache.answer(&RequestSync { types: Some(fragment_types()), ..RequestSync::empty_ask() }, now);
    assert!(reply.iter().all(|p| p.payload[..8] != [4; 8]), "no unusable piece is served");
    assert!(
        reply.iter().any(|p| p.payload == missing.payload),
        "the usable missing piece is not starved behind the reply cap"
    );
}

#[test]
fn public_file_repair_is_cached_only_after_sender_verification() {
    use witchat_protocol::{split_packet, FilePacket};

    let mut holder = MeshRouter::new_public_with_files(Identity::generate("holder"));
    let sender = MeshRouter::new_public_with_files(Identity::generate("sender"));
    let file = FilePacket {
        name: Some("note.bin".into()),
        mime: Some("application/octet-stream".into()),
        content: (0..1024).map(|i| (i % 251) as u8).collect(),
    };
    let packet = sender.build_public_file(&file).unwrap();
    // A relayed stream no longer carries the builder's default TTL, so the
    // cached identity has to come from the stream itself, not a default.
    let mut packet = packet;
    packet.ttl = 5;
    assert!(witchat_crypto::sign_packet(&mut packet, sender.identity.signing_key()));
    let fragments = split_packet(&packet, Some(180)).unwrap();
    assert!(fragments.len() > 1);
    for fragment in &fragments {
        assert!(holder.ingest_packet(fragment.clone()).public_file.is_none());
    }
    assert_eq!(holder.sync_stats().held_fragments, 0);
    holder.ingest_packet(sender.build_announce().unwrap());
    let accepted =
        fragments.iter().filter(|fragment| holder.ingest_packet((**fragment).clone()).public_file.is_some()).count();
    assert_eq!(accepted, 1);
    assert_eq!(holder.sync_stats().held_fragments, fragments.len());
    // Each cached piece keeps the original stream's signed envelope —
    // sender, recipient, timestamp and TTL — so a served repair replay is
    // indistinguishable from the stream it rebuilds.
    let (stream_sender, stream_recipient, stream_timestamp, stream_ttl) =
        (packet.sender_id, packet.recipient_id, packet.timestamp, packet.ttl);
    let cached: Vec<&Packet> = holder.gossip.fragments.iter().map(|(_, piece)| piece).collect();
    assert_eq!(cached.len(), fragments.len());
    for piece in cached {
        assert_eq!(piece.sender_id, stream_sender);
        assert_eq!(piece.recipient_id, stream_recipient);
        assert_eq!(piece.timestamp, stream_timestamp);
        assert_eq!(piece.ttl, stream_ttl);
    }
    for fragment in fragments {
        assert!(holder.ingest_packet(fragment).public_file.is_none());
    }
}

#[test]
fn a_public_file_repair_advances_across_bounded_replies() {
    use witchat_protocol::{split_packet, FilePacket};

    let sender = MeshRouter::new_public_with_files(Identity::generate("sender"));
    let mut holder = MeshRouter::new_public_with_files(Identity::generate("holder"));
    let mut receiver = MeshRouter::new_public_with_files(Identity::generate("receiver"));
    for router in [&mut holder, &mut receiver] {
        router.ingest_packet(sender.build_announce().unwrap());
    }
    let file = FilePacket {
        name: Some("note.bin".into()),
        mime: Some("application/octet-stream".into()),
        content: noise(4096).into_bytes(),
    };
    let packet = sender.build_public_file(&file).unwrap();
    let pieces = split_packet(&packet, Some(64)).unwrap();
    assert!(pieces.len() > FRAGMENTS_PER_ANSWER, "the file must span more than one reply");
    let id = Fragment::decode(&pieces[0].payload).unwrap().id;
    let count = pieces.len();
    for piece in pieces {
        holder.ingest_packet(piece);
    }
    assert_eq!(holder.sync_stats().held_fragments, count);

    let now = now_millis();
    let first_ask = receiver.fragment_request(now, Some(vec![id]));
    let first = holder.gossip.answer(&first_ask, now);
    assert_eq!(first.len(), FRAGMENTS_PER_ANSWER);
    for piece in &first {
        assert!(receiver.ingest_packet(piece.clone()).public_file.is_none());
    }
    assert_eq!(receiver.sync_stats().held_fragments, 0, "unverified pieces stay out of the reply cache");
    let next_ask = receiver.fragment_request(now, Some(vec![id]));
    let next = holder.gossip.answer(&next_ask, now);
    assert!((1..=FRAGMENTS_PER_ANSWER).contains(&next.len()));
    assert!(next.iter().all(|piece| !first.contains(piece)));

    receiver.assembler.gc(Duration::ZERO);
    let retry = receiver.fragment_request(now, Some(vec![id]));
    assert_eq!(holder.gossip.answer(&retry, now), first, "expired pieces are requested again");
}

#[test]
fn public_file_retry_survives_unknown_sender_without_fragments() {
    let mut holder = MeshRouter::new_public_with_files(Identity::generate("holder"));
    let sender = MeshRouter::new_public_with_files(Identity::generate("sender"));
    let file = witchat_protocol::FilePacket {
        name: Some("note.bin".into()),
        mime: Some("application/octet-stream".into()),
        content: vec![1, 2, 3],
    };
    let packet = sender.build_public_file(&file).unwrap();
    assert!(holder.ingest_packet(packet.clone()).public_file.is_none());
    holder.ingest_packet(sender.build_announce().unwrap());
    assert!(holder.ingest_packet(packet.clone()).public_file.is_some());
    assert!(holder.ingest_packet(packet).public_file.is_none());
}

#[test]
fn public_file_completed_by_repair_is_delivered_without_relay() {
    use witchat_protocol::{split_packet, FilePacket};

    let sender = MeshRouter::new_public_with_files(Identity::generate("sender"));
    let file = FilePacket {
        name: Some("note.bin".into()),
        mime: Some("application/octet-stream".into()),
        content: (0..1024).map(|i| (i % 251) as u8).collect(),
    };
    let fragments = split_packet(&sender.build_public_file(&file).unwrap(), Some(180)).unwrap();
    assert!(fragments.len() > 1);

    for repaired in [false, true] {
        let mut receiver = MeshRouter::new_public_with_files(Identity::generate("receiver"));
        receiver.ingest_packet(sender.build_announce().unwrap());
        let mut fragments = fragments.clone();
        if repaired {
            let piece = fragments.last_mut().unwrap();
            piece.ttl = 0;
            piece.is_rsr = true;
        }
        let mut delivered = fragments.into_iter().filter_map(|piece| {
            let out = receiver.ingest_packet(piece);
            out.public_file.map(|evidence| (evidence, out.relay, out.events))
        });
        let (evidence, relay, events) = delivered.next().expect("file delivered");
        assert_eq!(evidence.gossip, repaired);
        assert_eq!(relay.is_some(), !repaired);
        assert!(matches!(&events[..], [crate::MeshEvent::FileReceived(received)] if received.content == file.content));
        assert!(delivered.next().is_none());
    }
}

#[test]
fn a_signed_directed_file_is_outside_public_mesh_scope() {
    let sender = MeshRouter::new_public_with_files(Identity::generate("sender"));
    let mut receiver = MeshRouter::new_public_with_files(Identity::generate("receiver"));
    receiver.ingest_packet(sender.build_announce().unwrap());
    let file = witchat_protocol::FilePacket {
        name: Some("note.bin".into()),
        mime: Some("application/octet-stream".into()),
        content: vec![1, 2, 3],
    };
    let mut packet = sender.build_public_file(&file).unwrap();
    packet.recipient_id = Some(receiver.identity.sender_id());
    assert!(witchat_crypto::sign_packet(&mut packet, sender.identity.signing_key()));
    let out = receiver.ingest_packet(packet.clone());
    assert!(out.public_file.is_none() && out.events.is_empty() && out.relay.is_none());

    packet.recipient_id = Some([0xff; 8]);
    assert!(witchat_crypto::sign_packet(&mut packet, sender.identity.signing_key()));
    assert!(receiver.ingest_packet(packet).public_file.is_some());
}

#[test]
fn a_files_off_router_counts_file_traffic_as_drops_and_caches_none() {
    use witchat_protocol::{split_packet, FilePacket};

    let sender = MeshRouter::new_public_with_files(Identity::generate("sender"));
    let mut receiver = MeshRouter::new_public(Identity::generate("receiver"));
    let file = FilePacket {
        name: Some("note.bin".into()),
        mime: Some("application/octet-stream".into()),
        content: (0..1024).map(|i| (i % 251) as u8).collect(),
    };
    let packet = sender.build_public_file(&file).unwrap();
    let fragment = split_packet(&packet, Some(180)).unwrap().remove(0);
    for refused in [packet, fragment] {
        let out = receiver.ingest_packet(refused);
        assert!(out.public_file.is_none() && out.relay.is_none() && out.events.is_empty() && out.outbox.is_empty());
    }
    let stats = receiver.stats();
    assert_eq!(receiver.sync_stats().held_fragments, 0, "no cache entry for the refused fragment");
    assert_eq!(receiver.sync_stats().held_messages, 0, "no cache entry for the refused packet");
    assert_eq!(stats.drops.get("outside public mesh scope"), Some(&2), "both refusals count a drop");
}

#[test]
fn a_files_on_router_serves_file_traffic() {
    use witchat_protocol::FilePacket;

    let sender = MeshRouter::new_public_with_files(Identity::generate("sender"));
    let mut receiver = MeshRouter::new_public_with_files(Identity::generate("receiver"));
    receiver.ingest_packet(sender.build_announce().unwrap());
    let file = FilePacket {
        name: Some("note.bin".into()),
        mime: Some("application/octet-stream".into()),
        content: vec![1, 2, 3],
    };
    let packet = sender.build_public_file(&file).unwrap();
    let out = receiver.ingest_packet(packet);
    assert!(out.public_file.is_some(), "the same traffic is in scope once files are on");
}

#[test]
fn an_answer_names_its_announces_and_bundles_newest_first() {
    use witchat_protocol::PrekeyBundle;

    let mut holder = MeshRouter::new(Identity::generate("holder"));
    let now = now_millis();
    let mut routers = Vec::new();
    for k in 0..12u64 {
        let router = MeshRouter::new(Identity::generate(format!("peer{k}")));
        let mut announce = router.build_announce().unwrap();
        announce.timestamp = now - 1_000 * (k + 1);
        holder.remember_public(&announce);
        routers.push(router);
    }
    let served = holder.gossip.answer(&RequestSync::empty_ask(), now);
    let announces: Vec<u64> =
        served.iter().filter(|p| p.type_id == MessageType::Announce as u8).map(|p| p.timestamp).collect();
    assert_eq!(announces.len(), 12);
    let mut newest_first = announces.clone();
    newest_first.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(announces, newest_first, "announces are served newest first");
    // Distinct owners, so every bundle serves; the owner's Noise key is
    // what the ride-along announce lookup matches on.
    for (k, router) in routers.iter().enumerate() {
        let bundle = PrekeyBundle {
            noise_static: router.identity.noise_public(),
            prekeys: vec![witchat_protocol::Prekey { id: 1, public: [k as u8; 32] }],
            generated_at: 0,
            signature: [0; 64],
        };
        let mut packet =
            Packet::new(MessageType::PrekeyBundle as u8, router.identity.sender_id(), bundle.encode().unwrap());
        // Order bundle generations opposite to the announce timestamps.
        packet.timestamp = now - 1_000 * (routers.len() - k) as u64;
        holder.gossip.bundles.insert(router.identity.noise_public(), packet);
    }
    let req = RequestSync { types: Some(bundle_types()), ..RequestSync::empty_ask() };
    let served = holder.gossip.answer(&req, now);
    assert_eq!(served.len(), 24);
    assert!(served[..12].iter().all(|p| p.type_id == MessageType::Announce as u8));
    let riding_announces: Vec<_> = served[..12].iter().map(|p| p.timestamp).collect();
    assert_eq!(riding_announces, announces, "owner announces are served newest first as well");
    let bundles: Vec<u64> =
        served.iter().filter(|p| p.type_id == MessageType::PrekeyBundle as u8).map(|p| p.timestamp).collect();
    assert_eq!(bundles.len(), 12);
    let mut newest_first = bundles.clone();
    newest_first.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(bundles, newest_first, "bundles are served newest first");
}

#[test]
fn bundle_sync_keeps_the_newest_verified_publication_across_envelope_timestamps() {
    let owner = MeshRouter::new(Identity::generate("owner"));
    let mut holder = MeshRouter::new(Identity::generate("holder"));
    holder.ingest_packet(owner.build_announce().unwrap());
    let now = now_millis();
    let publication = |generation, timestamp, id| {
        let mut bundle = PrekeyBundle {
            noise_static: owner.identity.noise_public(),
            prekeys: vec![witchat_protocol::Prekey { id, public: [id as u8; 32] }],
            generated_at: generation,
            signature: [0; 64],
        };
        witchat_crypto::prekey::sign_bundle(&mut bundle, owner.identity.signing_key());
        let mut packet =
            Packet::new(MessageType::PrekeyBundle as u8, owner.identity.sender_id(), bundle.encode().unwrap());
        packet.timestamp = timestamp;
        assert!(witchat_crypto::sign_packet(&mut packet, owner.identity.signing_key()));
        packet
    };
    let older = publication(now - 4_000, now - 2_000, 1);
    let newer = publication(now - 3_000, now - 3_000, 2);
    let late_older = publication(now - 4_000, now - 1_000, 1);
    let conflicting = publication(now - 3_000, now - 500, 3);
    let refreshed = publication(now - 3_000, now, 2);
    let req = RequestSync { types: Some(bundle_types()), ..RequestSync::empty_ask() };

    for (packet, expected) in [
        (&older, &older),
        (&newer, &newer),
        (&late_older, &newer),
        (&conflicting, &newer),
        (&refreshed, &refreshed),
        (&newer, &refreshed),
    ] {
        assert!(holder.ingest_packet(packet.clone()).accepted);
        let replies: Vec<_> = holder
            .gossip
            .answer(&req, now)
            .into_iter()
            .filter(|p| p.type_id == MessageType::PrekeyBundle as u8)
            .collect();
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].payload, expected.payload);
        assert_eq!(replies[0].timestamp, expected.timestamp);
        assert!(verify_packet_with(&replies[0], &owner.identity.signing_public()));
    }
    let assigned = holder.prekeys.bundles.assign("message", &owner.identity.noise_public(), now).unwrap();
    assert_eq!(assigned.id, 2, "local sealing and gossip agree on the newest generation");
}

use super::*;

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
    // The sync handler queues its entire response before the next command.
    // This short tracked message follows those urgent jobs, so its terminal
    // result fences the complete replay, not merely the first replay frame.
    h.line(r#"{"v":1,"type":"send_public","request_id":"barrier","text":"barrier"}"#).await;
    h.wait_for_matching("send_result", |v| v["request_id"] == "barrier" && v["state"] != "queued").await;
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
    assert_eq!(replays, [b"confirmed".to_vec()]);
    h.stop().await;
}

#[tokio::test]
async fn fragment_repair_reuses_the_transmitted_stream_id() {
    let mut h = harness(&[LINK_OUT]).await;
    h.wait_for("radio_state").await;
    let command = json!({"v":1, "type":"send_public", "request_id":"repair", "text":incompressible(1200)});
    h.line(&command.to_string()).await;
    let done = h.wait_for_matching("send_result", |v| v["state"] != "queued").await;
    assert_eq!(done["state"], "sent_local");
    assert!(done["frames"].as_u64().unwrap() > 1);
    let originals: Vec<_> = h
        .radio
        .state
        .lock()
        .unwrap()
        .frames
        .iter()
        .filter_map(|(frame, _)| {
            let packet = Packet::decode(frame)?;
            (packet.type_id == MessageType::Fragment as u8 && !packet.is_rsr).then_some(packet.payload)
        })
        .collect();
    let stream = originals[0][..8].try_into().unwrap();
    let ask = witchat_protocol::RequestSync {
        types: Some(1 << 5),
        fragment_ids: Some(vec![stream]),
        ..witchat_protocol::RequestSync::empty_ask()
    };
    let sync = Packet::new(MessageType::RequestSync as u8, h.node.router.identity.sender_id(), ask.encode());
    h.feed_message(sync.encode(false).unwrap()).await;

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let mut replayed: Vec<_> = h
                .radio
                .state
                .lock()
                .unwrap()
                .frames
                .iter()
                .filter_map(|(frame, _)| {
                    let packet = Packet::decode(frame)?;
                    (packet.type_id == MessageType::Fragment as u8 && packet.is_rsr).then_some(packet.payload)
                })
                .collect();
            if replayed.len() == originals.len() {
                let mut originals = originals.clone();
                originals.sort();
                replayed.sort();
                assert_eq!(replayed, originals);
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
async fn a_write_left_in_flight_is_partial_with_uncertainty_not_no_link() {
    // A native deadline that expires after the write was submitted arrives
    // as a handoff entry without a handoff. That is not a refusal: the
    // result must stay partial and uncertain, never no_link.
    let mut h = harness(&[LINK_OUT]).await;
    h.radio.script_receipts(&[vec![false]]);
    h.wait_for("radio_state").await;
    h.line(r#"{"v":1,"type":"send_public","request_id":"r4","text":"maybe out"}"#).await;
    let done = h.wait_for_matching("send_result", |v| v["state"] != "queued").await;
    assert_eq!(done["state"], "partial");
    assert_eq!(done["uncertain"], true);
    h.stop().await;
}

#[tokio::test]
async fn a_writer_refused_before_any_submission_reports_no_link() {
    // No handoff entry at all models a refusal before a native call: with
    // the only writer refusing, the send falls to no_link without
    // uncertainty, which is what keeps the parent's retry decision honest.
    let mut h = harness(&[LINK_OUT]).await;
    h.radio.script_receipts(&[vec![]]);
    h.wait_for("radio_state").await;
    h.line(r#"{"v":1,"type":"send_public","request_id":"r5","text":"refused"}"#).await;
    let done = h.wait_for_matching("send_result", |v| v["state"] != "queued").await;
    assert_eq!(done["state"], "no_link");
    assert_eq!(done["uncertain"], Value::Null);
    h.stop().await;
}

#[tokio::test]
async fn loss_of_the_remaining_writer_reports_partial() {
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
    assert_eq!(per_frame[0].as_array().unwrap().len(), 1);
    assert!(per_frame[1..].iter().all(|links| links.as_array().unwrap().is_empty()));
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
    h.line(r#"{"v":1,"type":"send_public","request_id":"g0","text":"duplicate at capacity"}"#).await;
    let duplicate = h.wait_for("error").await;
    assert_eq!(duplicate["request_id"], "g0");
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
    h.line(r#"{"v":1,"type":"send_public","request_id":"same","text":""}"#).await;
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
    h.radio.release_broadcasts(1); // allow the initial announce, not the public write
    tokio::time::timeout(Duration::from_secs(2), async {
        while h.radio.message_frames() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("tracked write never reached the radio");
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
    h.line(r#"{"v":2,"type":"send_public","request_id":"future"}"#).await;
    let error = h.wait_for("error").await;
    assert_eq!(error["request_id"], "future");
    h.line(r#"{"v":1,"type":"dance"}"#).await;
    let error = h.wait_for("error").await;
    assert!(error["reason"].as_str().unwrap().contains("unknown type"));
    h.stop().await;
}

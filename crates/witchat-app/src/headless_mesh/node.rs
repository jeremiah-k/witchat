use super::*;
use crate::outbound::{QueueError, Queued, SentFrames, TrackedOutcome};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use rand::Rng;
use witchat_core::router::{PublicFileEvidence, PublicMessageEvidence};
use witchat_core::{
    relay_policy, safe_public_filename, ChatLine, IncomingFile, MeshEvent, PUBLIC_FILE_MAX_BYTES,
    PUBLIC_FILE_MIME_BYTES,
};
use witchat_protocol::{FilePacket, MediaKind, MessageType, PeerId};

impl<S: HeadlessRadio> Node<S> {
    pub(super) fn emit(&self, mut value: Value) {
        value["v"] = json!(PROTOCOL_VERSION);
        if let Ok(line) = serde_json::to_string(&value) {
            self.evt_tx.send(line);
        }
    }

    pub(super) fn send_announce(&mut self) {
        if self.evt_tx.stop.reason().is_some_and(|reason| !reason.drains_commands()) {
            return;
        }
        if let Some(packet) = self.router.build_announce() {
            self.router.remember_public(&packet);
            self.out.send(&packet);
        }
    }

    pub(super) fn start_advertising(&mut self) {
        if self.advertise_pending || !self.advertise.wanted() {
            return;
        }
        let Some(radio) = self.out.central().cloned() else {
            self.advertise_error = Some("central-only: no radio attached".into());
            return;
        };
        self.advertise_pending = true;
        let tx = self.advertise_tx.clone();
        tokio::spawn(async move {
            let result = radio.advertise().await;
            let _ = tx.send(result);
        });
    }

    pub(super) fn on_advertise_result(&mut self, result: AdvertiseResult) {
        self.advertise_pending = false;
        match result {
            Ok(status) => {
                self.advertise.started();
                self.advertise_error = None;
                tracing::info!(%status, retry = false, "BLE role");
            }
            Err((transient, detail)) => {
                self.advertise.failed(Instant::now(), transient);
                self.advertise_error = Some(format!("central-only: {detail}"));
                tracing::info!(%detail, retry = self.advertise.pending(), "BLE role");
            }
        }
        self.radio_state();
    }

    pub(super) fn check_advertising(&mut self) {
        if self.advertise.due(Instant::now()) && !self.advertise_pending {
            self.start_advertising();
        }
    }

    pub(super) fn radio_state(&self) {
        let (link_ids, neighbors, link_count) = {
            let guard = self.out.links();
            (guard.views().iter().map(|l| l.id.to_string()).collect::<Vec<_>>(), guard.degree(), guard.views().len())
        };
        self.emit(json!({
            "type": "radio_state",
            "ready": self.ready,
            "reason": self.reason.as_ref().or(self.advertise_error.as_ref()),
            "advertising": self.advertise.up(),
            "advertising_error": self.advertise_error,
            "links": link_count,
            "link_ids": link_ids,
            "neighbors": neighbors,
            "stats": {
                "frames_in": self.stats.frames_in,
                "messages_in": self.stats.messages_in,
                "files_in": self.stats.files_in,
                "relay_scheduled": self.stats.relay_scheduled,
                "relay_cancelled": self.stats.relay_cancelled,
                "dedup_drops": self.stats.dedup_drops,
                "channel_lagged": self.stats.channel_lagged,
                "sends_admitted": self.stats.sends_admitted,
                "sends_sent": self.stats.sends_sent,
                "sends_partial": self.stats.sends_partial,
                "sends_uncertain": self.stats.sends_uncertain,
                "sends_no_link": self.stats.sends_no_link,
                "sends_refused": self.stats.sends_refused,
                "outbound_drops": self.out.stats().queue_dropped,
                "sync_reply_drops": self.stats.sync_reply_drops,
            },
        }));
    }

    pub(super) fn error(&self, request_id: Option<&str>, reason: &str) {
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
        outcome: Option<&TrackedOutcome>,
        extra: Value,
    ) {
        let mut value = json!({
            "type": "send_result",
            "request_id": request_id,
            "state": state,
            "key": key,
            "frames": outcome.map(|o| o.frames),
            "missed_frames": outcome.map(|o| o.missed),
        });
        if let (Some(object), Some(map)) = (value.as_object_mut(), extra.as_object()) {
            for (k, v) in map {
                object.insert(k.clone(), v.clone());
            }
        }
        self.emit(value);
    }

    fn cancel_relay(&mut self, key: &str) {
        if self.relays.cancel(key) {
            self.stats.relay_cancelled += 1;
        }
    }

    fn schedule_relay(&mut self, packet: Packet, link: &str) {
        let range = relay_policy::relay_delay_ms(&packet, self.router.link_degree);
        let delay = Duration::from_millis(rand::thread_rng().gen_range(range));
        let key = MeshRouter::dedup_key(&packet);
        let out = self.out.clone();
        let ingress = link.to_string();
        self.relays.schedule(key, delay, async move { out.relay(&packet, &ingress) });
        self.stats.relay_scheduled += 1;
    }

    fn bind_link(&mut self, link: &str, peer: &str) {
        let (first, retire, bound) = {
            let mut links = self.out.links();
            let first = links.peer_of(link).is_none();
            let retire = links.bind(link, peer);
            (first, retire, links.peer_of(link).is_some())
        };
        if first && bound {
            tracing::info!(link = %link, peer = %peer, "BLE link bound to peer");
        }
        if let Some(central) = self.out.central().cloned() {
            for old in retire {
                self.out.links().down(&old);
                let central = central.clone();
                tokio::spawn(async move {
                    central.retire(&old).await;
                });
            }
        }
    }

    fn sync_links(&mut self, known: &[(String, Instant)]) -> bool {
        let before = self.out.links().views().len();
        let changed = self.out.links().reconcile(known);
        let after = self.out.links().views().len();
        if !changed.is_empty() {
            self.send_announce();
        }
        if !changed.is_empty() || before != after {
            self.out.flush_spool();
        }
        !changed.is_empty() || before != after
    }

    pub(super) async fn refresh_live_links(&mut self) {
        if let Some(radio) = self.out.central().cloned() {
            let snapshot = tokio::select! {
                biased;
                _ = self.evt_tx.stop.wait() => return,
                snapshot = radio.snapshot() => snapshot,
            };
            let has_inbound = snapshot.links.iter().any(|(id, _)| id.starts_with("in:"));
            if has_inbound {
                self.advertise.phone_subscribed();
            }
            if self.sync_links(&snapshot.links) {
                self.radio_state();
            }
        }
    }

    pub(super) async fn recover_lagged_state(&mut self) {
        let snapshot = match self.out.central().cloned() {
            Some(radio) => tokio::select! {
                biased;
                _ = self.evt_tx.stop.wait() => return,
                snapshot = radio.snapshot() => snapshot,
            },
            None => RadioSnapshot::default(),
        };
        self.sync_links(&snapshot.links);
        let (ready, detail) = snapshot.scan_status.unwrap_or_else(|| (false, "BLE state unavailable".into()));
        self.ready = ready;
        self.reason = (!ready).then_some(detail);
        if ready {
            self.advertise.radio_back(Instant::now());
            if snapshot.links.iter().any(|(id, _)| id.starts_with("in:")) {
                self.advertise.phone_subscribed();
            }
        } else {
            self.advertise.radio_off();
        }
        self.check_advertising();
        self.radio_state();
    }

    pub(super) fn clear_links(&mut self) {
        let ids: Vec<String> = self.out.links().views().iter().map(|l| l.id.to_string()).collect();
        for id in ids {
            self.out.links().down(&id);
        }
    }

    pub(super) async fn on_ble(&mut self, event: BleEvent) {
        match event {
            BleEvent::Adapter(_) => {}
            BleEvent::Radio { ready, detail } => {
                self.ready = ready;
                self.reason = (!ready).then_some(detail);
                if ready {
                    self.advertise.radio_back(Instant::now());
                } else {
                    self.advertise.radio_off();
                    self.refresh_live_links().await;
                }
                self.check_advertising();
                self.radio_state();
            }
            BleEvent::PeerFound { .. } => {}
            BleEvent::Report(_) => {} // handled by a fresh snapshot in run_node
            BleEvent::Connected { id, name, since } => {
                tracing::info!(%name, "BLE link up");
                if id.starts_with("in:") {
                    self.advertise.phone_subscribed();
                }
                self.out.links().up(&id, since);
                self.send_announce();
                self.out.flush_spool();
                self.radio_state();
            }
            BleEvent::Disconnected(id) => {
                if id == "in:bluez" {
                    self.out.links().down_inbound();
                } else {
                    self.out.links().down(&id);
                }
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
        if let Some(peer) = self.router.direct_announcer(data) {
            self.bind_link(from, &peer.hex);
        }
        self.router.link_degree = self.out.links().degree();
        let neighbor = self.out.links().peer_of(from).map(PeerId::from_hex);
        let mut ingest = self.router.ingest_via(data, neighbor.as_ref());
        if let Some(key) = ingest.duplicate.take() {
            self.stats.dedup_drops += 1;
            if self.router.link_degree > relay_policy::CANCEL_ABOVE_DEGREE {
                self.cancel_relay(&key);
            }
        }
        for packet in ingest.outbox.drain(..) {
            if packet.is_rsr {
                self.queue_sync_reply(packet);
            } else {
                self.out.send(&packet);
            }
        }
        self.flush_sync_replies();
        if let Some(relay) = ingest.relay.take() {
            self.schedule_relay(relay, from);
        }
        for event in ingest.events {
            match event {
                MeshEvent::PublicMessage(line) => {
                    if let Some(evidence) = ingest.public_message.take() {
                        self.emit_message(line, evidence, from);
                    }
                }
                MeshEvent::FileReceived(file) => {
                    if let Some(evidence) = ingest.public_file.take() {
                        self.emit_file(file, evidence, from);
                    }
                }
                _ => {}
            }
        }
    }

    fn queue_sync_reply(&mut self, packet: Packet) {
        let bytes = packet.retained_payload_bytes();
        if self.sync_replies.len() >= MAX_SYNC_REPLIES
            || bytes > MAX_SYNC_REPLY_BYTES.saturating_sub(self.sync_reply_bytes)
        {
            self.stats.sync_reply_drops += 1;
            return;
        }
        self.sync_reply_bytes += bytes;
        self.sync_replies.push_back((packet, Instant::now()));
    }

    pub(super) fn flush_sync_replies(&mut self) {
        if self.evt_tx.stop.reason().is_some() {
            return;
        }
        // One replay at a time keeps the background continuation from
        // monopolizing the bounded outbound admission budget.
        if let Some(receipt) = self.sync_receipt.as_mut() {
            match receipt.try_recv() {
                Ok(_) => {}
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => return,
                Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {}
            }
            self.sync_receipt = None;
        }
        loop {
            let Some((packet, since)) = self.sync_replies.front() else { return };
            let expired = since.elapsed() >= SYNC_REPLY_LIFETIME;
            let bytes = packet.retained_payload_bytes();
            if expired {
                self.stats.sync_reply_drops += 1;
                self.sync_reply_bytes = self.sync_reply_bytes.saturating_sub(bytes);
                self.sync_replies.pop_front();
                continue;
            }
            let packet = packet.clone();
            match self.out.send_tracked(&packet) {
                Ok(receipt) => {
                    self.sync_reply_bytes = self.sync_reply_bytes.saturating_sub(bytes);
                    self.sync_replies.pop_front();
                    self.sync_receipt = Some(receipt);
                    return;
                }
                Err(QueueError::Full) => return,
                Err(QueueError::NoRadio | QueueError::Closed) => {
                    self.stats.sync_reply_drops += 1;
                    self.sync_reply_bytes = self.sync_reply_bytes.saturating_sub(bytes);
                    self.sync_replies.pop_front();
                }
            }
        }
    }

    fn first_inbound_key(&mut self, key: &str) -> bool {
        if !self.seen_messages.insert(key.to_owned()) {
            self.stats.dedup_drops += 1;
            return false;
        }
        self.message_order.push_back(key.to_owned());
        if self.message_order.len() > MAX_MESSAGE_KEYS {
            if let Some(oldest) = self.message_order.pop_front() {
                self.seen_messages.remove(&oldest);
            }
        }
        true
    }

    fn emit_message(&mut self, line: ChatLine, evidence: PublicMessageEvidence, ingress: &str) {
        let Some(peer) = line.peer_id else { return };
        let key = message_key(&peer.hex, line.timestamp_ms, &line.content);
        if !self.first_inbound_key(&key) {
            return;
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
            "ingress": ingress,
            "hops_left": evidence.ttl,
        }));
    }

    fn emit_file(&mut self, file: IncomingFile, evidence: PublicFileEvidence, ingress: &str) {
        let key = file_key(&file.peer_id.hex, file.timestamp_ms, &evidence.payload_digest);
        if !self.first_inbound_key(&key) {
            return;
        }
        self.stats.files_in += 1;
        self.emit(json!({
            "type": "file",
            "key": key,
            "peer_id": file.peer_id.hex,
            "display_name": file.from,
            "timestamp_ms": file.timestamp_ms,
            "kind": match file.kind { MediaKind::Image => "image", MediaKind::Audio => "audio", MediaKind::File => "file" },
            "filename": file.name,
            "mime_type": file.mime,
            "data_b64": B64.encode(&file.content),
            "provenance": if evidence.gossip { "gossip" } else { "live" },
            "ingress": ingress,
            "hops_left": evidence.ttl,
        }));
    }

    pub(super) fn handle_line(&mut self, raw: &str) {
        if self.evt_tx.stop.output_failed() || self.evt_tx.stop.reason().is_some_and(|reason| !reason.drains_commands())
        {
            return;
        }
        if raw.len() > MAX_LINE_BYTES {
            self.error(None, "line too long");
            return;
        }
        let Ok(value) = serde_json::from_str::<Value>(raw) else {
            self.error(None, "malformed json");
            return;
        };
        if process::is_shutdown_command(raw) {
            self.shutdown = Some(ShutdownReason::Requested);
            return;
        }
        let request_id = value.get("request_id").and_then(Value::as_str).map(str::to_string);
        match value.get("v").and_then(Value::as_u64) {
            Some(version) if version == PROTOCOL_VERSION as u64 => {}
            _ => {
                self.error(request_id.as_deref(), "unsupported protocol version (expected 1)");
                return;
            }
        }
        match value.get("type").and_then(Value::as_str).unwrap_or("") {
            "send_public" => self.send_public(request_id, &value),
            "send_public_file" if self.public_files => self.send_public_file(request_id, &value),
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
        if !self.new_send_id(&request_id) {
            return;
        }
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
        if !self.has_send_slot(&request_id) {
            return;
        }
        let Some(timestamp) = self.next_public_timestamp() else {
            self.error(Some(&request_id), "no fresh send timestamp available");
            return;
        };
        let Some(packet) = self.router.build_public_message_at(text, timestamp) else {
            self.error(Some(&request_id), "could not build the public message packet");
            return;
        };
        let key = message_key(&hexutil::encode(&packet.sender_id), packet.timestamp, text);
        self.queue_public(request_id, packet, key);
    }

    fn send_public_file(&mut self, request_id: Option<String>, value: &Value) {
        let Some(request_id) = request_id else {
            self.error(None, "send_public_file requires a string request_id");
            return;
        };
        if !self.new_send_id(&request_id) {
            return;
        }
        let file = match decode_public_file(value) {
            Ok(file) => file,
            Err((state, detail)) => {
                self.stats.sends_refused += 1;
                self.send_result(&request_id, state, None, None, json!({"detail": detail}));
                return;
            }
        };
        if !self.has_send_slot(&request_id) {
            return;
        }
        let Some(timestamp) = self.next_public_timestamp() else {
            self.error(Some(&request_id), "no fresh send timestamp available");
            return;
        };
        let Some(packet) = self.router.build_public_file_at(&file, timestamp) else {
            self.error(Some(&request_id), "could not build the public file packet");
            return;
        };
        let key = file_key(&hexutil::encode(&packet.sender_id), packet.timestamp, &Sha256::digest(&packet.payload));
        self.queue_public(request_id, packet, key);
    }

    fn new_send_id(&mut self, request_id: &str) -> bool {
        if self.pending_sends.contains_key(request_id) {
            self.stats.sends_refused += 1;
            self.error(Some(request_id), "request_id is already in flight");
            return false;
        }
        true
    }

    fn has_send_slot(&mut self, request_id: &str) -> bool {
        if self.pending_sends.len() >= MAX_INFLIGHT_SENDS {
            self.stats.sends_refused += 1;
            self.send_result(request_id, "overflow", None, None, json!({"detail": "too many sends in flight"}));
            return false;
        }
        true
    }

    fn queue_public(&mut self, request_id: String, packet: Packet, key: String) {
        let admission = self.evt_tx.admit(|| {
            let queued = self.out.send_tracked_recorded(&packet);
            let mut line = match &queued {
                Ok(_) => json!({
                    "state": "queued",
                    "key": key,
                    "detail": Value::Null,
                }),
                Err(error) => {
                    let (state, detail) = match error {
                        QueueError::NoRadio => ("no_radio", "no radio attached"),
                        QueueError::Full => ("overflow", "outbound queue is full"),
                        QueueError::Closed => ("no_radio", "outbound worker has stopped"),
                    };
                    json!({"state": state, "key": null, "detail": detail})
                }
            };
            line["v"] = json!(PROTOCOL_VERSION);
            line["type"] = json!("send_result");
            line["request_id"] = json!(request_id);
            line["frames"] = Value::Null;
            line["missed_frames"] = Value::Null;
            (line.to_string(), queued)
        });
        let Some(admission) = admission else { return };
        let Ok((rx, fragments)) = admission else {
            self.stats.sends_refused += 1;
            return;
        };
        self.public_clock.record(packet.timestamp);
        self.stats.sends_admitted += 1;
        self.pending_sends.insert(request_id.clone(), PendingSend { key, packet, fragments });
        let results = self.results_tx.clone();
        tokio::spawn(async move {
            let outcome = rx.await.ok();
            let _ = results.send((request_id, outcome));
        });
    }

    fn next_public_timestamp(&self) -> Option<u64> {
        self.public_clock.next(witchat_protocol::packet::now_millis())
    }

    pub(super) fn on_send_result(&mut self, request_id: String, outcome: Option<TrackedOutcome>) {
        let Some(PendingSend { key, packet, fragments }) = self.pending_sends.remove(&request_id) else { return };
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
        match outcome.queued {
            Queued::All => {
                // A failed or uncertain send remains the parent's decision. Do
                // not publish it later in response to a sync request.
                self.remember_sent(&packet, &fragments);
                self.stats.sends_sent += 1;
                self.send_result(&request_id, "sent", Some(&key), Some(&outcome), json!({}));
            }
            Queued::Partly => {
                self.stats.sends_partial += 1;
                self.send_result(
                    &request_id,
                    "partial",
                    Some(&key),
                    Some(&outcome),
                    json!({"detail": "some frames reached no link"}),
                );
            }
            Queued::None => {
                self.stats.sends_no_link += 1;
                self.send_result(
                    &request_id,
                    "no_link",
                    Some(&key),
                    Some(&outcome),
                    json!({"detail": "no link took any frame"}),
                );
            }
        }
    }

    /// Keep what a confirmed send put on the wire for sync repair: the exact
    /// frames the outbound worker sent, decoded (a file lives only as its
    /// fragment pieces), or the packet itself when nothing was recorded.
    /// The original packet is kept too: fragments expire after 15 minutes,
    /// while text stays servable for six hours.
    fn remember_sent(&mut self, packet: &Packet, fragments: &SentFrames) {
        let recorded = {
            let mut held = fragments.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::take(&mut *held)
        };
        self.router.remember_public(packet);
        for frame in &recorded {
            self.router.remember_public(frame);
        }
        // A small public file can fit one frame and go out whole; keep it as
        // a single-piece fragment so sync can still carry and repair it.
        if packet.type_id == MessageType::FileTransfer as u8
            && !recorded.iter().any(|frame| frame.type_id == MessageType::Fragment as u8)
        {
            if let Some(piece) = witchat_protocol::fragment_single(packet) {
                self.router.remember_public(&piece);
            }
        }
    }

    pub(super) async fn goodbye(
        &mut self,
        reason: ShutdownReason,
        results: &mut mpsc::UnboundedReceiver<(String, Option<TrackedOutcome>)>,
    ) -> ShutdownReason {
        let cancelled = self.relays.clear();
        self.stats.relay_cancelled += cancelled;
        let started_at = self.evt_tx.stop.started_at().map_or_else(tokio::time::Instant::now, Into::into);
        let deadline = started_at + STOP_WAIT;
        // Retiring the scheduler must not consume the whole native cleanup budget.
        let worker_deadline = deadline - Duration::from_millis(500);
        let drain_deadline = (tokio::time::Instant::now() + SEND_DRAIN).min(worker_deadline);
        let _ = tokio::time::timeout_at(drain_deadline, async {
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
        let _ = tokio::time::timeout_at(worker_deadline, self.out.shutdown()).await;
        let no_radio = self.out.central().is_none();
        let mut radio_released = no_radio;
        let mut os_held_links = Vec::new();
        if let Some(radio) = self.out.central().cloned() {
            if let Ok(held) = tokio::time::timeout_at(deadline, radio.release()).await {
                radio_released = true;
                os_held_links = held;
            }
        }
        let reason = self.evt_tx.stop.reason().unwrap_or(reason);
        self.emit(json!({
            "type": "goodbye",
            "reason": reason.as_str(),
            "radio_released": radio_released,
            "os_held_links": os_held_links,
        }));
        reason
    }
}

fn decode_public_file(value: &Value) -> Result<FilePacket, (&'static str, &'static str)> {
    let invalid = |detail| ("invalid", detail);
    let name = match value.get("filename") {
        None | Some(Value::Null) => None,
        Some(Value::String(name)) if safe_public_filename(name) => Some(name.clone()),
        _ => return Err(invalid("filename must be a safe basename")),
    };
    let mime = value["mime_type"]
        .as_str()
        .filter(|mime| mime.len() <= PUBLIC_FILE_MIME_BYTES)
        .ok_or_else(|| invalid("invalid MIME type"))?;
    let data = value["data_b64"].as_str().ok_or_else(|| invalid("missing file bytes"))?;
    if data.len() > PUBLIC_FILE_MAX_BYTES.div_ceil(3) * 4 {
        return Err(("too_large", "file exceeds public mesh byte limit"));
    }
    let content = B64.decode(data).map_err(|_| invalid("malformed base64"))?;
    if content.len() > PUBLIC_FILE_MAX_BYTES {
        return Err(("too_large", "file exceeds public mesh byte limit"));
    }
    let file = FilePacket { name, mime: Some(mime.to_owned()), content };
    file.validate().ok_or_else(|| invalid("unsupported MIME type or file contents"))?;
    Ok(file)
}

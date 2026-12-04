//! Per-link GATT writer. Each link owns one task so a slow or dying phone
//! only delays its own frames.
//!
//! A frame that fits the negotiated ATT MTU normally goes as write-without-response:
//! one radio packet, no round trip, like iOS centrals. Larger frames (or an
//! MTU not yet known) use write-with-response, which Windows turns into a
//! multi-round-trip long write - correct, but around 200 ms per frame.

use crate::backoff::AttachBackoff;
use crate::central::{AddressHistory, BleEvent, Link};
use crate::link_limit::LinkLimit;
use crate::native::{BtleplugGatt, NativeGatt};
use crate::scan_error::{explain_write_error, is_closed_link_error, is_stale_object_error, is_transient_write_error};
use crate::write_frame::{WriteFence, WriteFrame};
use btleplug::api::{CharPropFlags, Characteristic, WriteType};
use btleplug::platform::Peripheral;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, watch, Mutex};
use tracing::{debug, info, warn};

/// Frames waiting for one phone. Shallow, so an ack queued behind a file
/// transfer waits about a second; broadcasts wait for room instead.
pub(crate) const LINK_QUEUE: usize = 24;
/// Gap after each unacknowledged write. iOS spaces fragments 25-30 ms so the
/// receiver's buffers keep up. File transfers have additional pacing in
/// the outbound scheduler.
const FAST_WRITE_GAP: Duration = Duration::from_millis(8);
/// Bound the entire native frame attempt, including any alternate mode or
/// transient retry, within the tracked sender's five-second receipt budget.
const WRITE_DEADLINE: Duration = Duration::from_secs(2);
#[derive(Clone)]
pub(crate) struct WriterCtx {
    pub links: Arc<Mutex<HashMap<String, Link>>>,
    pub backoff: Arc<Mutex<AttachBackoff>>,
    pub events: broadcast::Sender<BleEvent>,
    pub write_fence: Arc<WriteFence>,
    pub writers: Arc<Mutex<HashSet<String>>>,
    pub shutdown_cleanup_failed: Arc<Mutex<AddressHistory>>,
    pub native_operation_unknown: Arc<AtomicBool>,
    pub unsettled_addresses: Arc<Mutex<AddressHistory>>,
    pub stop: watch::Receiver<bool>,
}

pub(crate) fn spawn(
    id: String,
    peripheral: Peripheral,
    characteristic: Characteristic,
    limit: Arc<LinkLimit>,
    ctx: WriterCtx,
) -> mpsc::Sender<WriteFrame> {
    let (tx, rx) = mpsc::channel::<WriteFrame>(LINK_QUEUE);
    let gatt = BtleplugGatt::new(peripheral);
    tokio::spawn(run_link(id, gatt, characteristic, limit, ctx, tx.downgrade(), rx));
    tx
}

/// The link's write loop, driven through its [`NativeGatt`] surface so a
/// simulated OS object lifecycle can exercise the recovery paths.
pub(crate) async fn run_link<G: NativeGatt>(
    id: String,
    gatt: G,
    characteristic: Characteristic,
    limit: Arc<LinkLimit>,
    ctx: WriterCtx,
    current: mpsc::WeakSender<WriteFrame>,
    mut rx: mpsc::Receiver<WriteFrame>,
) {
    let mut logged_limit = None;
    let mut stop = ctx.stop.clone();
    while !*stop.borrow() {
        let frame = tokio::select! {
            biased;
            _ = stop.changed() => None,
            frame = rx.recv() => frame,
        };
        let Some(frame) = frame else { break };
        if frame.abandoned() {
            continue;
        }
        let Some(_permit) = ctx.write_fence.enter() else {
            frame.refuse();
            break;
        };
        if !ctx.links.lock().await.get(&id).is_some_and(|link| link.is_writer(&current)) {
            frame.refuse();
            break;
        }
        let reliable = reliable_write_type(&characteristic);
        let fast_ok = characteristic.properties.contains(CharPropFlags::WRITE_WITHOUT_RESPONSE);
        let max_write = limit.max_write();
        if max_write.is_some() && max_write != logged_limit {
            info!(%id, max_write, fast_ok, "BLE link write size");
            logged_limit = max_write;
        }
        let acknowledged = frame.prefer_response && characteristic.properties.contains(CharPropFlags::WRITE);
        let kind = pick_write_type(frame.data.len(), fast_ok, max_write, reliable, acknowledged);
        if frame.abandoned() || ctx.write_fence.is_closed() {
            frame.refuse();
            continue;
        }
        let may_retry = || async {
            ctx.links.lock().await.get(&id).is_some_and(|link| link.is_writer(&current))
                && !frame.abandoned()
                && !ctx.write_fence.is_closed()
        };
        let mut native_in_progress = false;
        let started = Instant::now();
        let result = tokio::time::timeout(WRITE_DEADLINE, async {
            let result = write_frame(&gatt, &characteristic, kind, &frame, may_retry(), &mut native_in_progress).await;
            if matches!(&result, Err(msg) if is_transient_write_error(msg)) {
                debug!(%id, "transient GATT write error; retrying once");
                tokio::time::sleep(Duration::from_millis(150)).await;
                if may_retry().await {
                    return write_frame(&gatt, &characteristic, kind, &frame, may_retry(), &mut native_in_progress)
                        .await;
                }
            }
            result
        })
        .await;
        if frame.prefer_response {
            tracing::trace!(
                %id, ?kind, bytes = frame.data.len(), elapsed_us = started.elapsed().as_micros() as u64,
                success = matches!(&result, Ok(Ok(_))), "file GATT write outcome"
            );
        }
        let Ok(result) = result else {
            // Dropping the future does not settle the OS operation. Retire
            // this generation without trying the same frame in another mode.
            if native_in_progress {
                ctx.native_operation_unknown.store(true, Ordering::SeqCst);
                ctx.unsettled_addresses.lock().await.observe(&id);
            }
            warn!(%id, bytes = frame.data.len(), native_in_progress, "GATT frame deadline expired");
            frame.complete(false);
            if native_in_progress {
                drop_dead_link(&id, &current, &ctx).await;
                break;
            }
            // The deadline can expire in local backoff after a native error.
            // No operation remains pending, so keep the writer available.
            continue;
        };
        let msg = match result {
            Ok(kind) => {
                frame.complete(true);
                if kind == WriteType::WithoutResponse {
                    tokio::time::sleep(FAST_WRITE_GAP).await;
                }
                continue;
            }
            Err(msg) => msg,
        };
        let size = frame.data.len();
        frame.complete(false);
        if is_stale_object_error(&msg) {
            // Rediscovery may establish a different native session. Retire
            // both directions so its prefix and writer evidence cannot cross
            // the connection boundary.
            info!(%id, "the OS retired the GATT objects behind this link; dropping it");
            drop_dead_link(&id, &current, &ctx).await;
            break;
        }
        if is_closed_link_error(&msg) {
            // Expected when a phone walks away; the scan loop reattaches.
            info!(%id, "BLE link closed by the peer; dropping it");
            drop_dead_link(&id, &current, &ctx).await;
            break;
        }
        warn!(%id, bytes = size, error = %msg, "GATT write failed");
        // Mesh traffic is retried at the protocol layer; only
        // surface errors that need the user to do something.
        if !is_transient_write_error(&msg) {
            let _ = ctx.events.send(BleEvent::Error(explain_write_error(&id, &msg)));
        }
    }
    drop(rx);
    let needs_disconnect = {
        let mut links = ctx.links.lock().await;
        if links.get(&id).is_some_and(|link| link.is_writer(&current)) {
            links.remove(&id);
            let _ = ctx.events.send(BleEvent::Disconnected(id.clone()));
        }
        !links.contains_key(&id)
    };
    if needs_disconnect {
        // Keep the address reservation until native cleanup returns.
        let result = tokio::time::timeout(crate::central::SHUTDOWN_DISCONNECT, gatt.disconnect()).await;
        let mut failed = ctx.shutdown_cleanup_failed.lock().await;
        match result {
            Ok(Ok(())) => {
                failed.forget(&id);
            }
            result => {
                if result.is_err() {
                    ctx.native_operation_unknown.store(true, Ordering::SeqCst);
                    ctx.unsettled_addresses.lock().await.observe(&id);
                }
                failed.observe(&id);
                warn!(%id, ?result, "could not confirm writer disconnect");
            }
        }
    }
    // Attach will not publish a replacement while this reservation exists.
    ctx.writers.lock().await.remove(&id);
    debug!(%id, "link writer stopped");
}

/// Retire a link whose GATT objects died with the connection: the writer
/// owns the link table entry, and the scan loop reattaches after the usual
/// cooldown.
async fn drop_dead_link(id: &str, current: &mpsc::WeakSender<WriteFrame>, ctx: &WriterCtx) {
    let mut links = ctx.links.lock().await;
    if links.get(id).is_some_and(|link| link.is_writer(current)) {
        links.remove(id);
        ctx.backoff.lock().await.dropped(id, Instant::now());
        let _ = ctx.events.send(BleEvent::Disconnected(id.to_string()));
    }
}

/// Unacknowledged when the frame fits one ATT packet, else the reliable type.
fn pick_write_type(
    len: usize,
    fast_ok: bool,
    max_write: Option<usize>,
    reliable: WriteType,
    acknowledged: bool,
) -> WriteType {
    if acknowledged {
        return WriteType::WithResponse;
    }
    match max_write {
        Some(max) if fast_ok && len <= max => WriteType::WithoutResponse,
        _ => reliable,
    }
}

async fn write_frame(
    gatt: &dyn NativeGatt,
    characteristic: &Characteristic,
    preferred: WriteType,
    frame: &WriteFrame,
    may_retry: impl std::future::Future<Output = bool>,
    native_in_progress: &mut bool,
) -> Result<WriteType, String> {
    let write = |kind| gatt.write(characteristic, &frame.data, kind);
    *native_in_progress = true;
    let result = write(preferred).await;
    *native_in_progress = false;
    match result {
        Ok(()) => Ok(preferred),
        Err(err) => {
            // A retired object or closed link needs a fresh attachment.
            if (frame.prefer_response && preferred == WriteType::WithResponse)
                || is_stale_object_error(&err)
                || is_closed_link_error(&err)
                || !may_retry.await
            {
                return Err(err);
            }
            let (other, capability) = match preferred {
                WriteType::WithResponse => (WriteType::WithoutResponse, CharPropFlags::WRITE_WITHOUT_RESPONSE),
                WriteType::WithoutResponse => (WriteType::WithResponse, CharPropFlags::WRITE),
            };
            if !characteristic.properties.contains(capability) {
                return Err(err);
            }
            *native_in_progress = true;
            let alternate = write(other).await;
            *native_in_progress = false;
            match alternate {
                Ok(()) => Ok(other),
                Err(alternate) if is_stale_object_error(&alternate) || is_closed_link_error(&alternate) => {
                    Err(alternate)
                }
                Err(_) => Err(err),
            }
        }
    }
}

/// The write type for frames that may exceed the MTU. On Windows only
/// write-with-response can do long (prepared) writes.
fn reliable_write_type(ch: &Characteristic) -> WriteType {
    let props = ch.properties;
    #[cfg(windows)]
    {
        if props.contains(CharPropFlags::WRITE) {
            WriteType::WithResponse
        } else {
            WriteType::WithoutResponse
        }
    }
    #[cfg(not(windows))]
    {
        if props.contains(CharPropFlags::WRITE_WITHOUT_RESPONSE) {
            WriteType::WithoutResponse
        } else {
            WriteType::WithResponse
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use btleplug::api::CharPropFlags;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;
    use witchat_protocol::constants::{CHARACTERISTIC_UUID, SERVICE_UUID_MAINNET};

    const STALE_WRITE: &str =
        r#"Method "WriteValue" with signature "aya{sv}" on interface "org.bluez.GattCharacteristic1" doesn't exist"#;
    const STALE_DISCONNECT: &str = "D-Bus error: Method \"Disconnect\" with signature \"\" on interface \"org.bluez.Device1\" doesn't exist\n(org.freedesktop.DBus.Error.UnknownObject)";

    /// Outcomes queued for one native call, taken in order.
    type Script<T> = Arc<std::sync::Mutex<VecDeque<Result<T, String>>>>;

    fn characteristic() -> Characteristic {
        Characteristic {
            uuid: CHARACTERISTIC_UUID,
            service_uuid: SERVICE_UUID_MAINNET,
            properties: CharPropFlags::WRITE | CharPropFlags::WRITE_WITHOUT_RESPONSE | CharPropFlags::NOTIFY,
            descriptors: Default::default(),
        }
    }

    /// Scripted native link: each call takes the next outcome in order and
    /// panics once the script runs dry, so a test fails loudly when the
    /// writer talks to the OS more often than the scenario allows. Clones
    /// share the scripts and the call counters.
    #[derive(Clone)]
    struct FakeGatt {
        writes: Script<()>,
        stall_write: bool,
        disconnects: Script<()>,
        write_calls: Arc<AtomicU32>,
        disconnect_calls: Arc<AtomicU32>,
    }

    fn script<T: Clone>(s: &std::sync::Mutex<VecDeque<Result<T, String>>>) -> Result<T, String> {
        s.lock().unwrap().pop_front().unwrap_or_else(|| panic!("script ran dry"))
    }

    impl FakeGatt {
        fn new(writes: Vec<Result<(), String>>) -> Self {
            Self {
                writes: Arc::new(std::sync::Mutex::new(writes.into())),
                stall_write: false,
                disconnects: Arc::new(std::sync::Mutex::new(VecDeque::from([Ok(())]))),
                write_calls: Arc::new(AtomicU32::new(0)),
                disconnect_calls: Arc::new(AtomicU32::new(0)),
            }
        }

        fn with_disconnects(self, disconnects: Vec<Result<(), String>>) -> Self {
            *self.disconnects.lock().unwrap() = disconnects.into();
            self
        }

        fn calls(&self) -> (u32, u32) {
            (self.write_calls.load(Ordering::SeqCst), self.disconnect_calls.load(Ordering::SeqCst))
        }
    }

    #[async_trait::async_trait]
    impl NativeGatt for FakeGatt {
        async fn connect(&self) -> Result<(), String> {
            unreachable!("the writer never connects")
        }

        async fn discover(&self) -> Result<Vec<Characteristic>, String> {
            unreachable!("a writer cannot rediscover across sessions")
        }

        async fn notifications(&self) -> Result<crate::native::Notifications, String> {
            unreachable!("the writer does not open receive streams")
        }

        async fn write(&self, _: &Characteristic, _data: &[u8], _kind: WriteType) -> Result<(), String> {
            self.write_calls.fetch_add(1, Ordering::SeqCst);
            if self.stall_write {
                std::future::pending().await
            } else {
                script(&self.writes)
            }
        }

        async fn subscribe(&self, _characteristic: &Characteristic) -> Result<(), String> {
            unreachable!("subscription belongs to the attachment")
        }

        async fn disconnect(&self) -> Result<(), String> {
            self.disconnect_calls.fetch_add(1, Ordering::SeqCst);
            script(&self.disconnects)
        }
    }

    /// One published link with its writer running in the background, the way
    /// [`spawn`] wires it.
    struct Harness {
        ctx: WriterCtx,
        limit: Arc<LinkLimit>,
        events: broadcast::Receiver<BleEvent>,
        stop: watch::Sender<bool>,
    }

    impl Harness {
        fn new() -> Self {
            let (events, _) = broadcast::channel(64);
            let (stop, stop_rx) = watch::channel(false);
            let ctx = WriterCtx {
                links: Arc::new(Mutex::new(HashMap::new())),
                backoff: Arc::new(Mutex::new(AttachBackoff::default())),
                events: events.clone(),
                write_fence: Arc::new(WriteFence::default()),
                writers: Arc::new(Mutex::new(HashSet::new())),
                shutdown_cleanup_failed: Default::default(),
                native_operation_unknown: Default::default(),
                unsettled_addresses: Default::default(),
                stop: stop_rx,
            };
            Self { ctx, limit: Arc::new(LinkLimit::unknown()), events: events.subscribe(), stop }
        }

        async fn run(&self, id: &str, gatt: FakeGatt) -> mpsc::Sender<WriteFrame> {
            let (tx, rx) = mpsc::channel(LINK_QUEUE);
            self.ctx.links.lock().await.insert(id.to_string(), Link::new(tx.clone(), self.limit.clone()));
            self.ctx.writers.lock().await.insert(id.to_string());
            tokio::spawn(run_link(
                id.to_string(),
                gatt,
                characteristic(),
                self.limit.clone(),
                self.ctx.clone(),
                tx.downgrade(),
                rx,
            ));
            tx
        }

        /// Wait until the writer task published its exit (writers.remove).
        async fn writer_exited(&self) {
            tokio::time::timeout(Duration::from_secs(2), async {
                while !self.ctx.writers.lock().await.is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("writer did not stop");
        }
    }

    async fn wait_for_event(events: &mut broadcast::Receiver<BleEvent>) -> BleEvent {
        tokio::time::timeout(Duration::from_secs(2), events.recv()).await.unwrap().unwrap()
    }

    #[tokio::test]
    async fn a_stale_writer_does_not_continue_a_fragment_stream() {
        let mut h = Harness::new();
        let gatt = FakeGatt::new(vec![Ok(()), Err(STALE_WRITE.into())]);
        let tx = h.run("AA:BB", gatt.clone()).await;

        let (first, receipt) = WriteFrame::tracked(vec![1]);
        tx.send(first).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap(),
            crate::write_frame::WriteResult::HandedOff
        );
        let (second, receipt) = WriteFrame::tracked(vec![2]);
        tx.send(second).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap(),
            crate::write_frame::WriteResult::Uncertain
        );
        assert_eq!(wait_for_event(&mut h.events).await, BleEvent::Disconnected("AA:BB".into()));
        h.writer_exited().await;
        assert_eq!(gatt.calls(), (2, 1));
        assert!(!h.ctx.links.lock().await.contains_key("AA:BB"));
    }

    #[tokio::test]
    async fn shutdown_wakes_an_idle_writer_with_a_retained_sender() {
        let h = Harness::new();
        let gatt = FakeGatt::new(Vec::new());
        let sender = h.run("AA:BB", gatt.clone()).await;

        h.ctx.write_fence.close();
        h.stop.send_replace(true);

        h.writer_exited().await;
        assert!(sender.is_closed());
        assert_eq!(gatt.calls(), (0, 1));
    }

    #[tokio::test]
    async fn a_stalled_native_write_retires_its_writer_without_replaying() {
        let mut h = Harness::new();
        let mut gatt = FakeGatt::new(Vec::new());
        gatt.stall_write = true;
        let tx = h.run("AA:BB", gatt.clone()).await;
        let (first, receipt) = WriteFrame::tracked(vec![1]);
        let (second, queued) = WriteFrame::tracked(vec![2]);
        tx.send(first).await.unwrap();
        tx.send(second).await.unwrap();

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), receipt).await.unwrap().unwrap(),
            crate::write_frame::WriteResult::Uncertain
        );
        assert_eq!(wait_for_event(&mut h.events).await, BleEvent::Disconnected("AA:BB".into()));
        h.writer_exited().await;
        assert!(queued.await.is_err());
        assert!(h.ctx.native_operation_unknown.load(Ordering::SeqCst));
        assert!(h.ctx.unsettled_addresses.lock().await.blocks_attach("AA:BB"));
        assert!(!h.ctx.unsettled_addresses.lock().await.blocks_attach("CC:DD"));
        assert_eq!(gatt.calls(), (1, 1));
        assert!(!h.ctx.links.lock().await.contains_key("AA:BB"));
    }

    #[test]
    fn acknowledged_file_writes_use_a_response_even_when_the_frame_fits() {
        let reliable = WriteType::WithResponse;
        assert_eq!(pick_write_type(512, true, Some(514), reliable, true), WriteType::WithResponse);
        assert_eq!(pick_write_type(512, true, Some(514), reliable, false), WriteType::WithoutResponse);
    }

    #[tokio::test]
    async fn a_failed_acknowledged_write_does_not_switch_to_unacknowledged() {
        let gatt = FakeGatt::new(vec![Err("write refused".into())]);
        let (mut frame, _receipt) = WriteFrame::tracked(vec![1]);
        frame.prefer_response = true;
        assert!(write_frame(&gatt, &characteristic(), WriteType::WithResponse, &frame, async { true }, &mut false)
            .await
            .is_err());
        assert_eq!(gatt.calls().0, 1);
    }

    #[tokio::test]
    async fn alternate_write_requires_current_ownership() {
        for owns_link in [false, true] {
            let mut writes = vec![Err("write refused".into())];
            if owns_link {
                writes.push(Ok(()));
            }
            let gatt = FakeGatt::new(writes);
            let frame = WriteFrame::untracked(vec![1]);
            let result = write_frame(
                &gatt,
                &characteristic(),
                WriteType::WithoutResponse,
                &frame,
                async { owns_link },
                &mut false,
            )
            .await;
            assert_eq!(result.is_ok(), owns_link);
            assert_eq!(gatt.calls().0, 1 + u32::from(owns_link));
        }
    }

    #[tokio::test]
    async fn deadline_while_waiting_for_local_retry_permission_leaves_native_settled() {
        let gatt = FakeGatt::new(vec![Err("write refused".into())]);
        let frame = WriteFrame::untracked(vec![1]);
        let mut active = false;
        let characteristic = characteristic();
        let attempt = write_frame(
            &gatt,
            &characteristic,
            WriteType::WithoutResponse,
            &frame,
            std::future::pending(),
            &mut active,
        );

        assert!(tokio::time::timeout(Duration::ZERO, attempt).await.is_err());
        assert!(!active);
        assert_eq!(gatt.calls().0, 1);
    }

    #[tokio::test]
    async fn alternate_write_reports_successful_mode() {
        let gatt = FakeGatt::new(vec![Err("write refused".into()), Ok(())]);
        let frame = WriteFrame::untracked(vec![1]);
        let result =
            write_frame(&gatt, &characteristic(), WriteType::WithResponse, &frame, async { true }, &mut false).await;
        assert_eq!(result, Ok(WriteType::WithoutResponse));
    }

    #[tokio::test]
    async fn only_a_confirmed_disconnect_clears_release_uncertainty() {
        // A link the silent-link sweep already removed: the writer wakes on
        // the next frame, finds itself retired, and disconnects natively.
        for (disconnect, released) in
            [(Ok(()), true), (Err(STALE_DISCONNECT.into()), false), (Err("link busy".into()), false)]
        {
            let h = Harness::new();
            let gatt = FakeGatt::new(Vec::new()).with_disconnects(vec![disconnect.clone()]);
            let id = "AA:BB";
            let tx = h.run(id, gatt).await;
            // Seed the evidence first, so the successful case proves the
            // writer forgets it rather than that nothing was ever recorded.
            h.ctx.shutdown_cleanup_failed.lock().await.observe(id);
            h.ctx.links.lock().await.remove(id);
            tx.send(WriteFrame::untracked(vec![1])).await.unwrap();
            h.writer_exited().await;
            let failed = h.ctx.shutdown_cleanup_failed.lock().await;
            assert_eq!(failed.confirmed_empty(), released, "release evidence for a {disconnect:?} disconnect");
        }
    }
}

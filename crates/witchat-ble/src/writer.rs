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
use tokio::sync::{broadcast, mpsc, watch, Mutex, MutexGuard};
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
    pub unsettled_addresses: Arc<Mutex<HashSet<String>>>,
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
            // Nothing started, so the refusal is evidence the sender can
            // retry on instead of a channel closure.
            frame.refuse();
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
        let max_write = limit.single_write_capacity();
        if max_write.is_some() && max_write != logged_limit {
            info!(%id, max_write, fast_ok, "BLE link write size");
            logged_limit = max_write;
        }
        if !limit.accepts_frame(frame.data.len()) {
            frame.refuse();
            continue;
        }
        let acknowledged = frame.prefer_response && characteristic.properties.contains(CharPropFlags::WRITE);
        let kind = pick_write_type(frame.data.len(), fast_ok, max_write, reliable, acknowledged);
        if frame.abandoned() || ctx.write_fence.is_closed() {
            frame.refuse();
            continue;
        }
        let deadline = tokio::time::Instant::now() + WRITE_DEADLINE;
        let deadline = frame.deadline().map_or(deadline, |tracked| tracked.min(deadline));
        let may_retry = || async {
            ctx.links.lock().await.get(&id).is_some_and(|link| link.is_writer(&current))
                && !frame.abandoned()
                && !ctx.write_fence.is_closed()
                && tokio::time::Instant::now() < deadline
        };
        let admit = |mode| {
            let (ctx, id, current, frame, limit) = (&ctx, &id, &current, &frame, &limit);
            async move {
                let links = ctx.links.lock().await;
                links.get(id).is_some_and(|link| link.is_writer(current))
                    && tokio::time::Instant::now() < deadline
                    && admission_allows(limit, frame.data.len(), mode)
                    && ctx.write_fence.try_start(frame)
            }
        };
        let mut native_in_progress = false;
        let started = Instant::now();
        let result = tokio::time::timeout_at(deadline, async {
            if tokio::time::Instant::now() >= deadline {
                return Err(WriteAttempt::LocalRefusal);
            }
            let result =
                write_frame(&gatt, &characteristic, kind, &frame, &limit, admit, &mut native_in_progress).await;
            if matches!(&result, Err(WriteAttempt::Native(msg)) if is_transient_write_error(msg)) {
                debug!(%id, "transient GATT write error; retrying once");
                tokio::time::sleep(Duration::from_millis(150)).await;
                if may_retry().await {
                    return write_frame(&gatt, &characteristic, kind, &frame, &limit, admit, &mut native_in_progress)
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
                ctx.unsettled_addresses.lock().await.insert(id.clone());
            }
            warn!(%id, bytes = frame.data.len(), native_in_progress, "GATT frame deadline expired");
            frame.fail();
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
            Err(WriteAttempt::LocalRefusal) => {
                // Nothing reached the radio, so the refusal is evidence the
                // sender can retry on and the writer keeps serving.
                frame.refuse();
                continue;
            }
            Err(WriteAttempt::Native(msg)) => msg,
        };
        let size = frame.data.len();
        frame.fail();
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
    // The loop settled every frame it dequeued; frames still queued never
    // reached a native call, so refusing them is evidence, not a guess: a
    // tracked sender learns the frame was never offered to the radio.
    // Enqueue always deposits fully sent frames, so a non-blocking drain
    // sees every one and cannot delay the native disconnect behind an
    // outstanding channel reservation.
    rx.close();
    while let Ok(frame) = rx.try_recv() {
        frame.refuse();
    }
    drop(rx);
    // The fence and the stop signal close together at shutdown, before the
    // shutdown report drains the link table and tears the inbound links
    // down; a writer that sees either is exiting during that teardown and
    // disconnects as usual. Only a mid-run exit leaves the device to a
    // live inbound link.
    let (needs_disconnect, left_to_inbound) = {
        let mut links = ctx.links.lock().await;
        let stopping = ctx.write_fence.is_closed() || *ctx.stop.borrow();
        if links.get(&id).is_some_and(|link| link.is_writer(&current)) {
            links.remove(&id);
            let _ = ctx.events.send(BleEvent::Disconnected(id.clone()));
        }
        // A link entry still present belongs to a newer generation; its own
        // writer owns the device and will disconnect on its exit.
        if links.contains_key(&id) {
            (false, false)
        } else {
            // A phone can hold an inbound link on the same ACL this writer
            // opened (a phone that subscribes to our server while we are
            // also connected). Disconnecting the device mid-run would tear
            // that shared link down and, on BlueZ, disable the untrusted
            // phone's incoming connections until an outbound connect the
            // address quarantine may never make; leave the shared ACL to
            // the phone and the OS.
            let inbound_live = links.iter().any(|(other, link)| {
                link.is_writable()
                    && inbound_address(other).is_some_and(|address| same_device_address(&id, address))
                    && same_adapter(&id, link)
            });
            (stopping || !inbound_live, !stopping && inbound_live)
        }
    };
    if needs_disconnect {
        // Keep the address reservation until native cleanup returns.
        let result = tokio::time::timeout(crate::central::NATIVE_DISCONNECT, gatt.disconnect()).await;
        let mut failed = ctx.shutdown_cleanup_failed.lock().await;
        match result {
            Ok(Ok(())) => {
                failed.forget(&id);
            }
            result => {
                if result.is_err() {
                    ctx.native_operation_unknown.store(true, Ordering::SeqCst);
                    ctx.unsettled_addresses.lock().await.insert(id.clone());
                }
                failed.observe(&id);
                warn!(%id, ?result, "could not confirm writer disconnect");
            }
        }
    } else if left_to_inbound {
        // This is an intentional handoff, not a failed native disconnect.
        // The attach history already retains the address for the OS census.
        info!(%id, "inbound link still holds the device; leaving the connection to it");
    }
    // Attach will not publish a replacement while this reservation exists.
    ctx.writers.lock().await.remove(&id);
    debug!(%id, "link writer stopped");
}

/// An outbound writer id and an inbound link belong on the same adapter:
/// the writer id is a BlueZ device path, the inbound link names its
/// advertising adapter.
#[cfg(target_os = "linux")]
pub(crate) fn same_adapter(id: &str, link: &Link) -> bool {
    writer_adapter(id).zip(link.inbound_adapter.as_deref()).is_some_and(|(central, inbound)| central == inbound)
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn same_adapter(_id: &str, _link: &Link) -> bool {
    true
}

pub(crate) fn inbound_address(link_id: &str) -> Option<&str> {
    link_id.strip_prefix("in:bluez:").or_else(|| link_id.strip_prefix("in:"))
}

/// A writer id is the phone's address on Windows and a BlueZ device path
/// (`/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF`) on Linux; both name the device
/// an inbound link id carries. Every "same device" verdict — the writer's
/// own teardown check and the central's inbound-ownership and publication
/// deferral checks — reads this one comparison.
pub(crate) fn same_device_address(writer_id: &str, address: &str) -> bool {
    let device = writer_id.rsplit('/').next().unwrap_or(writer_id);
    let id = device.strip_prefix("dev_").map_or(writer_id.to_owned(), |suffix| suffix.replace('_', ":"));
    id.eq_ignore_ascii_case(address)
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

/// How long an inbound publication may wait for an outbound teardown of the
/// same device to clear. The teardown's own disconnect is bounded by
/// `NATIVE_DISCONNECT`; the extra slack covers the writer's remaining exit
/// path before it drops the reservation.
#[cfg(target_os = "linux")]
pub(crate) const INBOUND_PUBLICATION_PATIENCE: Duration =
    Duration::from_secs(crate::central::NATIVE_DISCONNECT.as_secs() + 1);

/// True while an outbound writer for the same device still holds its
/// address reservation with no live link entry: it has lost the link and is
/// tearing the device down, and its native disconnect would close the shared
/// connection a fresh inbound publication is about to join. The caller
/// compares under the link table lock so the verdict cannot age past a
/// publication.
#[cfg(target_os = "linux")]
pub(crate) fn outbound_teardown_pending(
    writers: &HashSet<String>,
    links: &HashMap<String, Link>,
    id: &str,
    inbound_adapter: Option<&str>,
) -> bool {
    let Some(address) = inbound_address(id) else { return false };
    writers.iter().any(|writer| {
        !links.contains_key(writer)
            && same_device_address(writer, address)
            && inbound_adapter.is_none_or(|adapter| writer_adapter(writer) == Some(adapter))
    })
}

/// The link table and the writer reservations, locked together in the
/// crate's order: links first, then writers, the order `begin_shutdown`
/// reads them in. The attach insert and the inbound publication prologue
/// both need both tables at once; a site that held the reservations while
/// waiting for the link table would deadlock against the prologue, so
/// every site that needs both takes them here.
pub(crate) async fn lock_links_and_writers<'a>(
    links: &'a Mutex<HashMap<String, Link>>,
    writers: &'a Mutex<HashSet<String>>,
) -> (MutexGuard<'a, HashMap<String, Link>>, MutexGuard<'a, HashSet<String>>) {
    let links = links.lock().await;
    let writers = writers.lock().await;
    (links, writers)
}

/// The adapter segment of a BlueZ device path, `hci0` in
/// `/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF`.
#[cfg(target_os = "linux")]
fn writer_adapter(id: &str) -> Option<&str> {
    id.rsplit_once('/').and_then(|(path, _)| path.rsplit('/').next())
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

/// The size checks for one admission. An unmeasured command size is not a
/// refusal: Windows and Linux publish their conservative default through
/// `single_write_capacity`, and a platform without any measurement keeps its
/// prior behaviour.
fn admission_allows(limit: &LinkLimit, len: usize, mode: WriteType) -> bool {
    limit.accepts_frame(len)
        && (mode != WriteType::WithoutResponse || limit.single_write_capacity().is_none_or(|capacity| len <= capacity))
}

/// One attempted frame. A local refusal proves no native call started, so it
/// settles the frame as refused evidence instead of reporting a radio error.
#[derive(Debug, PartialEq, Eq)]
enum WriteAttempt {
    LocalRefusal,
    Native(String),
}

async fn write_frame<F: std::future::Future<Output = bool>>(
    gatt: &dyn NativeGatt,
    characteristic: &Characteristic,
    preferred: WriteType,
    frame: &WriteFrame,
    limit: &LinkLimit,
    admit: impl Fn(WriteType) -> F,
    native_in_progress: &mut bool,
) -> Result<WriteType, WriteAttempt> {
    let write = |kind| gatt.write(characteristic, &frame.data, kind);
    if !admit(preferred).await {
        return Err(WriteAttempt::LocalRefusal);
    }
    *native_in_progress = true;
    let result = write(preferred).await;
    *native_in_progress = false;
    match result {
        Ok(()) => Ok(preferred),
        Err(err) => {
            // A retired object or closed link needs a fresh attachment. A
            // frame that asked for an acknowledged write must not fall back
            // to one the receiver cannot account for.
            if (frame.prefer_response && preferred == WriteType::WithResponse)
                || is_stale_object_error(&err)
                || is_closed_link_error(&err)
            {
                return Err(WriteAttempt::Native(err));
            }
            let (other, capability) = match preferred {
                WriteType::WithResponse => (WriteType::WithoutResponse, CharPropFlags::WRITE_WITHOUT_RESPONSE),
                WriteType::WithoutResponse => (WriteType::WithResponse, CharPropFlags::WRITE),
            };
            // An unacknowledged write carries the whole frame in one ATT
            // packet; a frame that needed the reliable type's long write
            // cannot fall back to one.
            if !characteristic.properties.contains(capability)
                || (other == WriteType::WithoutResponse && !admission_allows(limit, frame.data.len(), other))
            {
                return Err(WriteAttempt::Native(err));
            }
            if !admit(other).await {
                return Err(WriteAttempt::Native(err));
            }
            *native_in_progress = true;
            let alternate = write(other).await;
            *native_in_progress = false;
            match alternate {
                Ok(()) => Ok(other),
                Err(alternate) if is_stale_object_error(&alternate) || is_closed_link_error(&alternate) => {
                    Err(WriteAttempt::Native(alternate))
                }
                Err(_) => Err(WriteAttempt::Native(err)),
            }
        }
    }
}

/// The write type for frames that may exceed the MTU. On Windows only
/// write-with-response can do long (prepared) writes.
fn reliable_write_type(ch: &Characteristic) -> WriteType {
    let props = ch.properties;
    if props.contains(CharPropFlags::WRITE) {
        WriteType::WithResponse
    } else {
        WriteType::WithoutResponse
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
        /// When set, writes wait for a release before running the script, so
        /// a test can stamp between enqueue and completion.
        hold_write: Option<Arc<tokio::sync::Notify>>,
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
                hold_write: None,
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
            if let Some(gate) = &self.hold_write {
                gate.notified().await;
            }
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
            Self::with_limit(LinkLimit::unknown())
        }

        fn with_limit(limit: LinkLimit) -> Self {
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
            Self { ctx, limit: Arc::new(limit), events: events.subscribe(), stop }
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
            tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap().result,
            crate::write_frame::WriteResult::HandedOff
        );
        let (second, receipt) = WriteFrame::tracked(vec![2]);
        tx.send(second).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap().result,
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
            tokio::time::timeout(Duration::from_secs(3), receipt).await.unwrap().unwrap().result,
            crate::write_frame::WriteResult::Uncertain
        );
        assert_eq!(wait_for_event(&mut h.events).await, BleEvent::Disconnected("AA:BB".into()));
        h.writer_exited().await;
        // The queued frame never reached a native call, so its refusal is
        // evidence a tracked sender can retry on.
        assert_eq!(queued.await.unwrap().result, crate::write_frame::WriteResult::Refused);
        assert!(h.ctx.native_operation_unknown.load(Ordering::SeqCst));
        assert!(h.ctx.unsettled_addresses.lock().await.contains("AA:BB"));
        assert!(!h.ctx.unsettled_addresses.lock().await.contains("CC:DD"));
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
        assert!(write_frame(
            &gatt,
            &characteristic(),
            WriteType::WithResponse,
            &frame,
            &LinkLimit::unknown(),
            |_| async { true },
            &mut false
        )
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
                &LinkLimit::unknown(),
                {
                    let admitted = std::cell::Cell::new(false);
                    move |_| {
                        let first = !admitted.replace(true);
                        std::future::ready(first || owns_link)
                    }
                },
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
        let limit = LinkLimit::unknown();
        let attempt = write_frame(
            &gatt,
            &characteristic,
            WriteType::WithoutResponse,
            &frame,
            &limit,
            {
                let admitted = std::cell::Cell::new(false);
                move |_| {
                    let retry = admitted.replace(true);
                    async move {
                        if retry {
                            std::future::pending::<()>().await;
                        }
                        true
                    }
                }
            },
            &mut active,
        );

        assert!(tokio::time::timeout(Duration::ZERO, attempt).await.is_err());
        assert!(!active);
        assert_eq!(gatt.calls().0, 1);
    }

    #[tokio::test]
    async fn alternate_write_reports_successful_mode() {
        let gatt = FakeGatt::new(vec![Err("write refused".into()), Ok(())]);
        let (frame, receipt) = WriteFrame::tracked(vec![1]);
        let result = write_frame(
            &gatt,
            &characteristic(),
            WriteType::WithResponse,
            &frame,
            &LinkLimit::unknown(),
            |_| std::future::ready(frame.try_start()),
            &mut false,
        )
        .await;
        assert_eq!(result, Ok(WriteType::WithoutResponse));
        assert_eq!(gatt.calls().0, 2);
        frame.complete(true);
        assert_eq!(receipt.await.unwrap().result, crate::write_frame::WriteResult::HandedOff);
    }

    #[tokio::test]
    async fn a_frame_that_needed_the_reliable_type_does_not_fall_back_below_the_write_size() {
        // Preferred WithResponse fails with an ordinary error on a 101-byte
        // frame; the unacknowledged alternate is only refused when the live
        // command capacity cannot carry it.
        #[cfg(target_os = "linux")]
        for (capacity, expected_calls) in [(64usize, 1u32), (100, 1), (101, 2)] {
            let gatt = FakeGatt::new(vec![Err("write refused".into()), Ok(())]);
            let frame = WriteFrame::untracked(vec![0; 101]);
            let limit = LinkLimit::for_notification(Arc::new(std::sync::atomic::AtomicUsize::new(capacity)), 512);
            let result = write_frame(
                &gatt,
                &characteristic(),
                WriteType::WithResponse,
                &frame,
                &limit,
                |_| async { true },
                &mut false,
            )
            .await;
            assert_eq!(result.is_ok(), expected_calls == 2, "capacity {capacity}");
            assert_eq!(gatt.calls().0, expected_calls, "capacity {capacity}");
        }

        // An unmeasured link keeps its conservative default: a long frame
        // cannot fall back to one unacknowledged packet, a small one can.
        for (len, expected_calls) in [(101usize, 1u32), (1, 2)] {
            let gatt = FakeGatt::new(vec![Err("write refused".into()), Ok(())]);
            let frame = WriteFrame::untracked(vec![0; len]);
            let result = write_frame(
                &gatt,
                &characteristic(),
                WriteType::WithResponse,
                &frame,
                &LinkLimit::unknown(),
                |_| async { true },
                &mut false,
            )
            .await;
            assert_eq!(result.is_ok(), expected_calls == 2, "length {len}");
            assert_eq!(gatt.calls().0, expected_calls, "length {len}");
        }
    }

    #[tokio::test]
    async fn a_receipt_stamps_when_the_writer_recorded_it() {
        // Hold the native write in flight after the enqueue, then release it:
        // an enqueue-time stamp would sit before the release.
        let h = Harness::new();
        let mut gatt = FakeGatt::new(vec![Ok(())]);
        let gate = Arc::new(tokio::sync::Notify::new());
        gatt.hold_write = Some(gate.clone());
        let tx = h.run("AA:BB", gatt.clone()).await;
        let (frame, receipt) = WriteFrame::tracked(vec![1]);
        tx.send(frame).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while gatt.calls().0 == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the write never started");
        let released = tokio::time::Instant::now();
        gate.notify_one();
        let settled = tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap();
        assert_eq!(settled.result, crate::write_frame::WriteResult::HandedOff);
        assert!(settled.completed_at >= released, "the stamp is the completion, not the send");
        assert!(settled.completed_at <= tokio::time::Instant::now());
    }

    #[tokio::test]
    async fn an_abandoned_frame_settles_as_refused_instead_of_vanishing() {
        // A frame whose deadline passed while queued never reaches the
        // radio; its sender must learn that as refused evidence rather than
        // by watching the channel close.
        let h = Harness::new();
        let gatt = FakeGatt::new(Vec::new());
        let tx = h.run("AA:BB", gatt.clone()).await;
        let (frame, receipt, _admission) = WriteFrame::tracked_until(vec![1], tokio::time::Instant::now());
        tx.send(frame).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap().result,
            crate::write_frame::WriteResult::Refused
        );
        h.ctx.write_fence.close();
        h.stop.send_replace(true);
        h.writer_exited().await;
        // No writes; the one disconnect is the writer's own teardown.
        assert_eq!(gatt.calls(), (0, 1), "an expired frame never reached the radio");
    }

    #[tokio::test]
    async fn teardown_refuses_queued_frames_that_never_reached_the_radio() {
        let h = Harness::new();
        let gatt = FakeGatt::new(Vec::new());
        let tx = h.run("AA:BB", gatt.clone()).await;
        let (first, receipt) = WriteFrame::tracked(vec![1]);
        let (second, queued) = WriteFrame::tracked(vec![2]);
        tx.send(first).await.unwrap();
        tx.send(second).await.unwrap();
        h.ctx.write_fence.close();
        h.stop.send_replace(true);

        // The fence refuses the dequeued frame; the queued one is refused at
        // teardown with the same evidence.
        assert_eq!(receipt.await.unwrap().result, crate::write_frame::WriteResult::Refused);
        assert_eq!(queued.await.unwrap().result, crate::write_frame::WriteResult::Refused);
        h.writer_exited().await;
        assert_eq!(gatt.calls(), (0, 1));
    }

    #[tokio::test]
    async fn teardown_leaves_a_live_inbound_link_on_the_same_device_connected() {
        let h = Harness::new();
        let gatt = FakeGatt::new(Vec::new());
        let address = "AA:BB:CC:DD:EE:FF";
        #[cfg(target_os = "linux")]
        let id = "/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF";
        #[cfg(not(target_os = "linux"))]
        let id = address;
        let tx = h.run(id, gatt.clone()).await;
        let (inbound_tx, _inbound_rx) = mpsc::channel(LINK_QUEUE);
        let link = Link::inbound(inbound_tx, h.limit.clone());
        #[cfg(target_os = "linux")]
        let link = {
            let mut link = link;
            link.inbound_adapter = Some("hci0".into());
            link
        };
        h.ctx.links.lock().await.insert(format!("in:{address}"), link);
        h.ctx.links.lock().await.remove(id);
        tx.send(WriteFrame::untracked(vec![1])).await.unwrap();
        h.writer_exited().await;
        assert_eq!(gatt.calls(), (0, 0), "the shared device connection stays with the inbound link");
        assert!(h.ctx.shutdown_cleanup_failed.lock().await.confirmed_empty());
    }

    #[tokio::test]
    async fn a_writer_exiting_during_shutdown_disconnects_even_with_a_live_inbound_link() {
        // Shutdown signals the writers before the report drains the link
        // table and tears the inbound links down, so a dual-role phone's
        // writer exits while its in: link is still present — and still
        // disconnects, keeping the release evidence it always produced.
        let h = Harness::new();
        let gatt = FakeGatt::new(Vec::new()).with_disconnects(vec![Ok(())]);
        let address = "AA:BB:CC:DD:EE:FF";
        #[cfg(target_os = "linux")]
        let id = "/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF";
        #[cfg(not(target_os = "linux"))]
        let id = address;
        h.run(id, gatt.clone()).await;
        let (inbound_tx, _inbound_rx) = mpsc::channel(LINK_QUEUE);
        let link = Link::inbound(inbound_tx, h.limit.clone());
        #[cfg(target_os = "linux")]
        let link = {
            let mut link = link;
            link.inbound_adapter = Some("hci0".into());
            link
        };
        h.ctx.links.lock().await.insert(format!("in:{address}"), link);
        h.ctx.shutdown_cleanup_failed.lock().await.observe(id);
        h.ctx.write_fence.close();
        h.stop.send_replace(true);
        h.writer_exited().await;
        assert_eq!(gatt.calls(), (0, 1), "exactly one disconnect on the shutdown path");
        assert!(h.ctx.shutdown_cleanup_failed.lock().await.confirmed_empty());
    }

    #[tokio::test]
    async fn a_writer_whose_entry_a_newer_generation_owns_records_nothing() {
        let h = Harness::new();
        let gatt = FakeGatt::new(Vec::new());
        let id = "AA:BB";
        let tx = h.run(id, gatt.clone()).await;
        // The link table now carries a replacement generation's entry; this
        // writer owns neither the entry nor the device.
        let (replacement_tx, _replacement_rx) = mpsc::channel(LINK_QUEUE);
        h.ctx.links.lock().await.insert(id.to_string(), Link::new(replacement_tx, h.limit.clone()));
        tx.send(WriteFrame::untracked(vec![1])).await.unwrap();
        h.writer_exited().await;
        assert_eq!(gatt.calls(), (0, 0), "the replacement's writer owns the disconnect");
        assert!(h.ctx.shutdown_cleanup_failed.lock().await.confirmed_empty(), "nothing was recorded");
        assert!(h.ctx.links.lock().await.contains_key(id), "the replacement entry stays");
    }

    #[tokio::test]
    async fn an_inbound_link_for_another_address_does_not_block_teardown() {
        let h = Harness::new();
        let gatt = FakeGatt::new(Vec::new()).with_disconnects(vec![Ok(())]);
        let id = "AA:BB";
        let tx = h.run(id, gatt.clone()).await;
        let (inbound_tx, _inbound_rx) = mpsc::channel(LINK_QUEUE);
        h.ctx.links.lock().await.insert("in:CC:DD".into(), Link::inbound(inbound_tx, h.limit.clone()));
        h.ctx.shutdown_cleanup_failed.lock().await.observe(id);
        h.ctx.links.lock().await.remove(id);
        tx.send(WriteFrame::untracked(vec![1])).await.unwrap();
        h.writer_exited().await;
        assert_eq!(gatt.calls(), (0, 1));
        assert!(h.ctx.shutdown_cleanup_failed.lock().await.confirmed_empty());
    }

    #[tokio::test]
    async fn the_both_tables_lock_never_holds_the_writer_reservations_behind_links() {
        // The attach insert and the inbound publication prologue both need
        // the link table and the writer reservations, so one lock order
        // must hold across the crate: links, then writers. While this task
        // holds links, the spawned both-tables lock must park on links and
        // leave the reservations free; one yield runs it to its first
        // pending await, so the probe needs no sleep on the passing path.
        let h = Harness::new();
        let links = h.ctx.links.lock().await;
        let ctx = h.ctx.clone();
        let task = tokio::spawn(async move {
            let _tables = lock_links_and_writers(&ctx.links, &ctx.writers).await;
        });
        tokio::task::yield_now().await;
        let probe = h.ctx.writers.try_lock();
        assert!(probe.is_ok(), "the both-tables lock took the writer reservations while the link table was still held");
        drop(probe);
        drop(links);
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("the both-tables lock resolves once links is released")
            .expect("the both-tables lock task did not panic");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn admission_reads_the_capacity_live_at_the_native_boundary() {
        let bound = Arc::new(std::sync::atomic::AtomicUsize::new(180));
        let limit = LinkLimit::for_notification(bound.clone(), 512);
        assert!(admission_allows(&limit, 100, WriteType::WithoutResponse));
        bound.store(64, std::sync::atomic::Ordering::Relaxed);
        assert!(
            !admission_allows(&limit, 100, WriteType::WithoutResponse),
            "a capacity that dropped while the frame waited must refuse it"
        );
        assert!(admission_allows(&limit, 64, WriteType::WithoutResponse));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_capacity_that_drops_while_a_frame_waits_is_not_admitted() {
        let bound = Arc::new(std::sync::atomic::AtomicUsize::new(180));
        let h = Harness::with_limit(LinkLimit::for_notification(bound.clone(), 512));
        let gatt = FakeGatt::new(Vec::new());
        let tx = h.run("AA:BB", gatt.clone()).await;
        // Hold the link table so the queued frame waits at admission, then
        // shrink the bound before the writer can re-acquire the lock.
        let links = h.ctx.links.lock().await;
        let (frame, receipt) = WriteFrame::tracked(vec![0; 100]);
        tx.send(frame).await.unwrap();
        bound.store(64, std::sync::atomic::Ordering::Relaxed);
        drop(links);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap().result,
            crate::write_frame::WriteResult::Refused
        );
        h.ctx.write_fence.close();
        h.stop.send_replace(true);
        h.writer_exited().await;
        assert_eq!(gatt.calls(), (0, 1), "the frame was never offered to the radio");
    }

    #[tokio::test]
    async fn a_locally_refused_frame_reports_no_error_event() {
        let mut h = Harness::new();
        let gatt = FakeGatt::new(vec![Ok(())]);
        let tx = h.run("AA:BB", gatt.clone()).await;
        // Park the writer before admission, then let the tracked caller give
        // up: cancellation is the refusal evidence, not a radio error, and
        // the writer must stay available.
        let links = h.ctx.links.lock().await;
        let (frame, receipt, admission) =
            WriteFrame::tracked_until(vec![1], tokio::time::Instant::now() + Duration::from_secs(30));
        tx.send(frame).await.unwrap();
        assert!(admission.cancel_before_start());
        drop(links);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap().result,
            crate::write_frame::WriteResult::Refused
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(100), h.events.recv()).await.is_err(),
            "a local refusal must not emit an error event"
        );
        let (frame, receipt) = WriteFrame::tracked(vec![2]);
        tx.send(frame).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap().result,
            crate::write_frame::WriteResult::HandedOff,
            "the writer keeps serving after a local refusal"
        );
        assert_eq!(gatt.calls(), (1, 0));
    }

    #[tokio::test]
    async fn a_native_failure_still_reports_its_error() {
        let mut h = Harness::new();
        let gatt = FakeGatt::new(vec![Err("permission denied".into()), Err("permission denied".into())]);
        let tx = h.run("AA:BB", gatt.clone()).await;
        tx.send(WriteFrame::untracked(vec![1])).await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(2), h.events.recv()).await.unwrap().unwrap();
        assert!(matches!(event, BleEvent::Error(_)), "a failed native write surfaces its error: {event:?}");
    }

    #[tokio::test]
    async fn a_sender_cloned_before_retirement_lands_no_frame_on_the_replaced_link() {
        // Admission rechecks link ownership under the link table lock right
        // before the native start, so a retired generation cannot write.
        let h = Harness::new();
        let gatt = FakeGatt::new(vec![Ok(())]);
        let tx = h.run("AA:BB", gatt.clone()).await;
        let (replacement_tx, _replacement_rx) = mpsc::channel(LINK_QUEUE);
        h.ctx.links.lock().await.insert("AA:BB".into(), Link::new(replacement_tx, h.limit.clone()));
        let (frame, receipt) = WriteFrame::tracked(vec![1]);
        tx.send(frame).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap().result,
            crate::write_frame::WriteResult::Refused,
            "the retired generation never owns the link again"
        );
        h.writer_exited().await;
        assert_eq!(gatt.calls(), (0, 0), "the replacement's writer owns the radio");
    }

    #[tokio::test]
    async fn a_started_frame_is_never_settled_as_refused_by_the_alternate_admission() {
        // The first write starts and fails; the alternate admission is then
        // refused. The receipt stays uncertain because the started
        // operation may still have reached the radio.
        let gatt = FakeGatt::new(vec![Err("write refused".into())]);
        let (frame, receipt) = WriteFrame::tracked(vec![1]);
        let admitted = std::cell::Cell::new(false);
        let result = write_frame(
            &gatt,
            &characteristic(),
            WriteType::WithoutResponse,
            &frame,
            &LinkLimit::unknown(),
            |_| {
                let first = !admitted.replace(true);
                std::future::ready(first && frame.try_start())
            },
            &mut false,
        )
        .await;
        assert_eq!(result, Err(WriteAttempt::Native("write refused".into())));
        frame.fail();
        assert_eq!(receipt.await.unwrap().result, crate::write_frame::WriteResult::Uncertain);
        assert_eq!(gatt.calls().0, 1, "exactly the first write started");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn inbound_publication_waits_only_for_a_teardown_on_the_same_device() {
        let writers =
            HashSet::from(["/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF".to_string(), "AA:BB:CC:11:22:33".to_string()]);
        let links = HashMap::new();
        assert!(outbound_teardown_pending(&writers, &links, "in:bluez:AA:BB:CC:DD:EE:FF", Some("hci0")));
        // The same device on another adapter is not this publication's
        // teardown.
        assert!(!outbound_teardown_pending(&writers, &links, "in:bluez:AA:BB:CC:DD:EE:FF", Some("hci1")));
        // An unrelated writer does not block the publication.
        assert!(!outbound_teardown_pending(&writers, &links, "in:bluez:11:22:33:44:55:66", Some("hci0")));
        // A writer whose link entry is still live owns the device; it is not
        // tearing it down.
        let (tx, _rx) = mpsc::channel(LINK_QUEUE);
        let live = HashMap::from([(
            "/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF".to_string(),
            Link::new(tx, Arc::new(LinkLimit::unknown())),
        )]);
        assert!(!outbound_teardown_pending(&writers, &live, "in:bluez:AA:BB:CC:DD:EE:FF", Some("hci0")));
        // A writer id without an adapter path matches on the address alone.
        assert!(outbound_teardown_pending(&writers, &links, "in:AA:BB:CC:11:22:33", None));
    }

    #[test]
    fn writer_ids_match_inbound_link_addresses_across_platforms() {
        // Windows: the writer id is the address itself.
        assert!(same_device_address("AA:BB:CC:DD:EE:FF", "aa:bb:cc:dd:ee:ff"));
        // BlueZ: the writer id is the device path.
        assert!(same_device_address("/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF", "aa:bb:cc:dd:ee:ff"));
        assert!(inbound_address("in:bluez:AA:BB:CC:DD:EE:FF")
            .is_some_and(|a| same_device_address("/org/bluez/hci1/dev_AA_BB_CC_DD_EE_FF", a)));
        assert!(!same_device_address("/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF", "11:22:33:44:55:66"));
        assert!(!same_device_address("AA:BB:CC:DD:EE:FF", "AA:BB:CC:DD:EE:F1"));
        assert_eq!(inbound_address("shared"), None);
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

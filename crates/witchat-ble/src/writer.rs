//! Per-link GATT writer. Each link owns one task so a slow or dying phone
//! only delays its own frames.
//!
//! A frame that fits the negotiated ATT MTU goes as write-without-response:
//! one radio packet, no round trip, like iOS centrals. Larger frames (or an
//! MTU not yet known) use write-with-response, which Windows turns into a
//! multi-round-trip long write - correct, but around 200 ms per frame.

use crate::backoff::AttachBackoff;
use crate::central::{BleEvent, Link};
use crate::link_limit::LinkLimit;
use crate::native::{supports_duplex, BtleplugGatt, NativeGatt};
use crate::scan_error::{explain_write_error, is_closed_link_error, is_stale_object_error, is_transient_write_error};
use crate::write_frame::{WriteFence, WriteFrame};
use btleplug::api::{CharPropFlags, Characteristic, WriteType};
use btleplug::platform::Peripheral;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, Mutex};
use tracing::{debug, info, warn};

/// Frames waiting for one phone. Shallow, so an ack queued behind a file
/// transfer waits about a second; broadcasts wait for room instead.
pub(crate) const LINK_QUEUE: usize = 24;
/// Gap after each unacknowledged write. iOS spaces fragments 25-30 ms so the
/// receiver's buffers keep up; Windows already awaits the controller, so a
/// shorter gap suffices.
const FAST_WRITE_GAP: Duration = Duration::from_millis(8);
/// Retired-proxy recoveries one link may attempt before the link is given up
/// for a fresh attach, which rebuilds every object from scratch.
const PROXY_RECOVERIES: u32 = 3;
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone)]
pub(crate) struct WriterCtx {
    pub links: Arc<Mutex<HashMap<String, Link>>>,
    pub backoff: Arc<Mutex<AttachBackoff>>,
    pub events: broadcast::Sender<BleEvent>,
    pub write_fence: Arc<WriteFence>,
    pub writers: Arc<Mutex<HashSet<String>>>,
    pub shutdown_cleanup_failed: Arc<Mutex<HashSet<String>>>,
    pub native_operation_unknown: Arc<AtomicBool>,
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
    mut characteristic: Characteristic,
    limit: Arc<LinkLimit>,
    ctx: WriterCtx,
    current: mpsc::WeakSender<WriteFrame>,
    mut rx: mpsc::Receiver<WriteFrame>,
) {
    let mut logged_limit = None;
    let mut recoveries = 0;
    while let Some(frame) = rx.recv().await {
        if frame.abandoned() {
            continue;
        }
        let Some(_permit) = ctx.write_fence.enter() else {
            frame.complete(false);
            break;
        };
        if !ctx.links.lock().await.get(&id).is_some_and(|link| link.is_writer(&current)) {
            frame.complete(false);
            break;
        }
        let reliable = reliable_write_type(&characteristic);
        let fast_ok = characteristic.properties.contains(CharPropFlags::WRITE_WITHOUT_RESPONSE);
        let max_write = limit.max_write();
        if max_write.is_some() && max_write != logged_limit {
            info!(%id, max_write, fast_ok, "BLE link write size");
            logged_limit = max_write;
        }
        let mut kind = pick_write_type(frame.data.len(), fast_ok, max_write, reliable);
        if frame.abandoned() || ctx.write_fence.is_closed() {
            frame.complete(false);
            continue;
        }
        let mut result = write_frame(&gatt, &characteristic, kind, &frame, &ctx.write_fence).await;
        if matches!(&result, Err(msg) if is_transient_write_error(msg)) {
            debug!(%id, "transient GATT write error; retrying once");
            tokio::time::sleep(Duration::from_millis(150)).await;
            if frame.abandoned() || ctx.write_fence.is_closed() {
                frame.complete(false);
                continue;
            }
            if !ctx.links.lock().await.get(&id).is_some_and(|link| link.is_writer(&current)) {
                frame.complete(false);
                break;
            }
            if frame.abandoned() || ctx.write_fence.is_closed() {
                frame.complete(false);
                continue;
            }
            result = write_frame(&gatt, &characteristic, kind, &frame, &ctx.write_fence).await;
        }
        if matches!(&result, Err(msg) if is_stale_object_error(msg)) {
            if frame.abandoned() || ctx.write_fence.is_closed() {
                frame.complete(false);
                drop_dead_link(&id, &current, &ctx).await;
                break;
            }
            let recovery =
                tokio::time::timeout(RECOVERY_TIMEOUT, resolve_characteristic(&gatt, &characteristic, &mut recoveries))
                    .await;
            match recovery {
                Ok(Ok(fresh)) => characteristic = fresh,
                Ok(Err(err)) => {
                    warn!(%id, error = %err, "could not recover retired GATT characteristic");
                    frame.complete(false);
                    drop_dead_link(&id, &current, &ctx).await;
                    break;
                }
                Err(_) => {
                    ctx.native_operation_unknown.store(true, Ordering::SeqCst);
                    warn!(%id, "GATT rediscovery timed out");
                    frame.complete(false);
                    drop_dead_link(&id, &current, &ctx).await;
                    break;
                }
            }
            if !ctx.links.lock().await.get(&id).is_some_and(|link| link.is_writer(&current)) {
                frame.complete(false);
                break;
            }
            if frame.abandoned() || ctx.write_fence.is_closed() {
                frame.complete(false);
                drop_dead_link(&id, &current, &ctx).await;
                break;
            }
            // Rediscovery may replace the native characteristic and its
            // subscription. A write-only recovery is not a live duplex link.
            let subscribed = tokio::time::timeout(RECOVERY_TIMEOUT, gatt.subscribe(&characteristic)).await;
            if subscribed.is_err() {
                ctx.native_operation_unknown.store(true, Ordering::SeqCst);
            }
            if !matches!(&subscribed, Ok(Ok(()))) {
                warn!(%id, ?subscribed, "could not restore notification subscription");
                frame.complete(false);
                drop_dead_link(&id, &current, &ctx).await;
                break;
            }
            if !ctx.links.lock().await.get(&id).is_some_and(|link| link.is_writer(&current))
                || frame.abandoned()
                || ctx.write_fence.is_closed()
            {
                frame.complete(false);
                break;
            }
            kind = pick_write_type(
                frame.data.len(),
                characteristic.properties.contains(CharPropFlags::WRITE_WITHOUT_RESPONSE),
                limit.max_write(),
                reliable_write_type(&characteristic),
            );
            result = write_frame(&gatt, &characteristic, kind, &frame, &ctx.write_fence).await;
        }
        let Err(msg) = result else {
            frame.complete(true);
            if kind == WriteType::WithoutResponse {
                tokio::time::sleep(FAST_WRITE_GAP).await;
            }
            continue;
        };
        let size = frame.data.len();
        frame.complete(false);
        if is_stale_object_error(&msg) {
            // Recovery could not rebuild a proxy the OS retired: the phone is
            // reachable again only through a fresh attach, which may land on
            // a new device object (MAC rotation).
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
    let needs_disconnect = {
        let mut links = ctx.links.lock().await;
        if links.get(&id).is_some_and(|link| link.is_writer(&current)) {
            links.remove(&id);
            let _ = ctx.events.send(BleEvent::Disconnected(id.clone()));
        }
        !links.contains_key(&id)
    };
    if needs_disconnect {
        // Keep ownership until the native connection has been released.
        let result = tokio::time::timeout(crate::central::SHUTDOWN_DISCONNECT, gatt.disconnect()).await;
        let mut failed = ctx.shutdown_cleanup_failed.lock().await;
        match result {
            Ok(Ok(())) => {
                failed.remove(&id);
            }
            result => {
                failed.insert(id.clone());
                warn!(%id, ?result, "could not confirm writer disconnect");
            }
        }
    }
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

/// A write hit an object the OS retired: BlueZ rebuilds the GATT tree when a
/// phone reconnects (rotating its MAC moves it to a new device object), and
/// the cached proxy keeps answering `doesn't exist` forever. Resolve the
/// characteristic on a fresh discovery and retry the frame there, a bounded
/// number of times per link; an error comes back while the object stays
/// retired, and the link is dropped for a fresh attach.
async fn resolve_characteristic<G: NativeGatt>(
    gatt: &G,
    characteristic: &Characteristic,
    recoveries: &mut u32,
) -> Result<Characteristic, String> {
    if *recoveries >= PROXY_RECOVERIES {
        return Err("the OS retired the GATT objects behind this link".into());
    }
    *recoveries += 1;
    let chars = gatt.discover().await.map_err(|err| format!("rediscover after a retired GATT object: {err}"))?;
    let uuid = characteristic.uuid;
    let service = characteristic.service_uuid;
    chars
        .into_iter()
        .find(|c| c.uuid == uuid && c.service_uuid == service && supports_duplex(c))
        .ok_or_else(|| format!("characteristic {uuid} missing from service {service} after rediscovery"))
}

/// Unacknowledged when the frame fits one ATT packet, else the reliable type.
fn pick_write_type(len: usize, fast_ok: bool, max_write: Option<usize>, reliable: WriteType) -> WriteType {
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
    fence: &WriteFence,
) -> Result<(), String> {
    match gatt.write(characteristic, &frame.data, preferred).await {
        Ok(()) => Ok(()),
        Err(err) => {
            // A retired object path fails in the other write mode too; give
            // the stale-proxy recovery a clean single answer.
            if frame.abandoned() || fence.is_closed() || is_stale_object_error(&err) {
                return Err(err);
            }
            let other = match preferred {
                WriteType::WithResponse => WriteType::WithoutResponse,
                WriteType::WithoutResponse => WriteType::WithResponse,
            };
            match gatt.write(characteristic, &frame.data, other).await {
                Ok(()) => Ok(()),
                Err(alternate) if is_stale_object_error(&alternate) => Err(alternate),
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
            properties: CharPropFlags::WRITE_WITHOUT_RESPONSE | CharPropFlags::NOTIFY,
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
        discoveries: Script<Vec<Characteristic>>,
        disconnects: Script<()>,
        write_calls: Arc<AtomicU32>,
        written_characteristics: Arc<std::sync::Mutex<Vec<Characteristic>>>,
        discovery_calls: Arc<AtomicU32>,
        disconnect_calls: Arc<AtomicU32>,
        subscribe_calls: Arc<AtomicU32>,
    }

    fn script<T: Clone>(s: &std::sync::Mutex<VecDeque<Result<T, String>>>) -> Result<T, String> {
        s.lock().unwrap().pop_front().unwrap_or_else(|| panic!("script ran dry"))
    }

    impl FakeGatt {
        fn new(writes: Vec<Result<(), String>>, discoveries: Vec<Result<Vec<Characteristic>, String>>) -> Self {
            Self {
                writes: Arc::new(std::sync::Mutex::new(writes.into())),
                discoveries: Arc::new(std::sync::Mutex::new(discoveries.into())),
                disconnects: Arc::new(std::sync::Mutex::new(VecDeque::from([Ok(())]))),
                write_calls: Arc::new(AtomicU32::new(0)),
                written_characteristics: Default::default(),
                discovery_calls: Arc::new(AtomicU32::new(0)),
                disconnect_calls: Arc::new(AtomicU32::new(0)),
                subscribe_calls: Arc::new(AtomicU32::new(0)),
            }
        }

        fn with_disconnects(self, disconnects: Vec<Result<(), String>>) -> Self {
            *self.disconnects.lock().unwrap() = disconnects.into();
            self
        }

        fn calls(&self) -> (u32, u32, u32) {
            (
                self.write_calls.load(Ordering::SeqCst),
                self.discovery_calls.load(Ordering::SeqCst),
                self.disconnect_calls.load(Ordering::SeqCst),
            )
        }
    }

    #[async_trait::async_trait]
    impl NativeGatt for FakeGatt {
        async fn connect(&self) -> Result<(), String> {
            unreachable!("the writer never connects")
        }

        async fn discover(&self) -> Result<Vec<Characteristic>, String> {
            self.discovery_calls.fetch_add(1, Ordering::SeqCst);
            script(&self.discoveries)
        }

        async fn write(&self, characteristic: &Characteristic, _data: &[u8], _kind: WriteType) -> Result<(), String> {
            self.written_characteristics.lock().unwrap().push(characteristic.clone());
            self.write_calls.fetch_add(1, Ordering::SeqCst);
            script(&self.writes)
        }

        async fn subscribe(&self, _characteristic: &Characteristic) -> Result<(), String> {
            self.subscribe_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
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
    }

    impl Harness {
        fn new() -> Self {
            let (events, _) = broadcast::channel(64);
            let ctx = WriterCtx {
                links: Arc::new(Mutex::new(HashMap::new())),
                backoff: Arc::new(Mutex::new(AttachBackoff::default())),
                events: events.clone(),
                write_fence: Arc::new(WriteFence::default()),
                writers: Arc::new(Mutex::new(HashSet::new())),
                shutdown_cleanup_failed: Arc::new(Mutex::new(HashSet::new())),
                native_operation_unknown: Default::default(),
            };
            Self { ctx, limit: Arc::new(LinkLimit::unknown()), events: events.subscribe() }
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
    async fn a_reconnect_that_retires_the_proxy_resolves_a_fresh_one_and_the_write_succeeds() {
        let h = Harness::new();
        // First write hits a proxy the reconnect retired; discovery hands
        // back the rebuilt characteristic and the retry succeeds there.
        let mut fresh = characteristic();
        fresh.properties = CharPropFlags::WRITE | CharPropFlags::NOTIFY;
        let mut other_service = characteristic();
        other_service.service_uuid = witchat_protocol::constants::SERVICE_UUID_TESTNET;
        let gatt =
            FakeGatt::new(vec![Err(STALE_WRITE.into()), Ok(()), Ok(())], vec![Ok(vec![other_service, fresh.clone()])]);
        let tx = h.run("AA:BB", gatt.clone()).await;
        let (frame, receipt) = WriteFrame::tracked(vec![1, 2, 3]);
        tx.send(frame).await.unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap());
        // The link survived: the next frame goes straight through the fresh proxy.
        let (frame, receipt) = WriteFrame::tracked(vec![4]);
        tx.send(frame).await.unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap());
        assert!(h.ctx.links.lock().await.contains_key("AA:BB"), "the recovered link stays published");
        assert_eq!(gatt.calls(), (3, 1, 0), "one recovery discovery between the failed and the fresh write");
        assert_eq!(*gatt.written_characteristics.lock().unwrap(), vec![characteristic(), fresh.clone(), fresh]);
        assert_eq!(gatt.subscribe_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_proxy_that_stays_retired_drops_the_link_instead_of_writing_into_the_void() {
        let mut h = Harness::new();
        // One failed write and one failed recovery discovery: the device
        // object is gone, so the writer must retire the link, not keep
        // writing at the dead object path.
        let gatt = FakeGatt::new(vec![Err(STALE_WRITE.into())], vec![Err("permission denied".into())]);
        let tx = h.run("AA:BB", gatt.clone()).await;
        let (frame, receipt) = WriteFrame::tracked(vec![1]);
        tx.send(frame).await.unwrap();
        assert!(!tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap());
        assert_eq!(wait_for_event(&mut h.events).await, BleEvent::Disconnected("AA:BB".into()));
        assert!(!h.ctx.links.lock().await.contains_key("AA:BB"), "the dead link is retired");
        h.writer_exited().await;
        assert_eq!(gatt.calls(), (1, 1, 1), "no further writes after the recovery failed");
    }

    #[tokio::test]
    async fn rediscovery_without_a_duplex_characteristic_on_the_original_service_drops_the_link() {
        let mut h = Harness::new();
        // A MAC rotation rebuilt the GATT tree without the bitchat
        // characteristic: the recovery's own verdict must retire the link at
        // once, not leave it to the silent-link sweep.
        let mut other_service = characteristic();
        other_service.service_uuid = witchat_protocol::constants::SERVICE_UUID_TESTNET;
        let mut receive_only = characteristic();
        receive_only.properties = CharPropFlags::NOTIFY;
        let gatt = FakeGatt::new(vec![Err(STALE_WRITE.into())], vec![Ok(vec![other_service, receive_only])]);
        let tx = h.run("AA:BB", gatt.clone()).await;
        let (frame, receipt) = WriteFrame::tracked(vec![1]);
        tx.send(frame).await.unwrap();
        assert!(!tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap());
        assert_eq!(wait_for_event(&mut h.events).await, BleEvent::Disconnected("AA:BB".into()));
        assert!(!h.ctx.links.lock().await.contains_key("AA:BB"), "the dead link is retired");
        h.writer_exited().await;
        assert_eq!(gatt.calls(), (1, 1, 1), "one rediscovery; no writes after it came up empty");
    }

    #[tokio::test]
    async fn writes_on_a_service_the_os_tore_down_drop_the_link_after_one_recovery() {
        let mut h = Harness::new();
        // Rediscovery resolves a characteristic, but BlueZ answers every
        // write on the retired service with "Service with UUID ... not
        // found.": one recovery write, then the link retires for a fresh
        // attach under the phone's new MAC.
        let service_gone = format!("Service with UUID {} not found.", SERVICE_UUID_MAINNET);
        let gatt = FakeGatt::new(vec![Err(service_gone.clone()), Err(service_gone)], vec![Ok(vec![characteristic()])]);
        let tx = h.run("AA:BB", gatt.clone()).await;
        let (frame, receipt) = WriteFrame::tracked(vec![1]);
        tx.send(frame).await.unwrap();
        assert!(!tokio::time::timeout(Duration::from_secs(2), receipt).await.unwrap().unwrap());
        assert_eq!(wait_for_event(&mut h.events).await, BleEvent::Disconnected("AA:BB".into()));
        assert!(!h.ctx.links.lock().await.contains_key("AA:BB"), "the dead link is retired");
        h.writer_exited().await;
        assert_eq!(gatt.calls(), (2, 1, 1), "one recovery write between the failure and the drop");
    }

    #[tokio::test]
    async fn only_a_confirmed_disconnect_clears_release_uncertainty() {
        // A link the silent-link sweep already removed: the writer wakes on
        // the next frame, finds itself retired, and disconnects natively.
        for (disconnect, released) in
            [(Ok(()), true), (Err(STALE_DISCONNECT.into()), false), (Err("link busy".into()), false)]
        {
            let h = Harness::new();
            let gatt = FakeGatt::new(Vec::new(), Vec::new()).with_disconnects(vec![disconnect.clone()]);
            let id = "AA:BB";
            let tx = h.run(id, gatt).await;
            h.ctx.links.lock().await.remove(id);
            tx.send(WriteFrame::untracked(vec![1])).await.unwrap();
            h.writer_exited().await;
            let failed = h.ctx.shutdown_cleanup_failed.lock().await;
            assert_eq!(failed.contains(id), !released, "release evidence for a {disconnect:?} disconnect");
        }
    }
}

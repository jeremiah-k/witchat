//! GATT server / advertise role, so phones can connect to the PC.
//!
//! Official nodes are dual-role. Witchat publishes the bitchat service with
//! one characteristic (read, write, write-without-response, notify; as iOS
//! `BLEService+LinkLayerPeripheralRole`). On Windows a phone that
//! subscribes becomes an ordinary link in [`BleCentral`]'s table, keyed
//! `in:<address>`, so broadcasts and fragment sizing reach it unchanged.
//! Linux uses packet-oriented BlueZ notification sockets which may be shared. Incoming
//! writes are reassembled per phone and arrive as
//! [`BleEvent::Frame`].
//!
//! Many desktop adapters cannot advertise; then this fails with
//! [`PeripheralError::Unsupported`] and witchat stays central-only.

use crate::central::BleCentral;
use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

#[derive(Debug, thiserror::Error)]
pub enum PeripheralError {
    #[error("{0}")]
    Unsupported(&'static str),
    #[error("{0}")]
    Other(String),
}

#[cfg(windows)]
pub(crate) type Startup = tokio::task::JoinHandle<Result<Server, PeripheralError>>;

/// Settle the registered Windows startup: wait for it within
/// `PERIPHERAL_STARTUP_BOUND`, install its server, or shut the server down
/// behind the closed write fence, because the radio owner is stopping and
/// `Drop for Server` is only a best-effort cleanup. The registry entry is
/// taken by whoever settles it first, so concurrent attempts cannot both
/// act on one startup.
#[cfg(windows)]
async fn settle_windows_startup(
    startup: &tokio::sync::Mutex<Option<Startup>>,
    fence: &crate::write_frame::WriteFence,
    latch: &std::sync::atomic::AtomicBool,
    server: &std::sync::Mutex<Option<Server>>,
) -> Result<(), PeripheralError> {
    let mut startup = startup.lock().await;
    let Some(task) = startup.as_mut() else {
        return Ok(());
    };
    match tokio::time::timeout(crate::central::PERIPHERAL_STARTUP_BOUND, &mut *task).await {
        // The startup task stays registered for the next caller to
        // settle, so a stalled native start cannot hold the caller
        // forever.
        Err(_) => Err(PeripheralError::Other(format!(
            "Windows peripheral startup did not settle within {:?}",
            crate::central::PERIPHERAL_STARTUP_BOUND
        ))),
        Ok(result) => {
            startup.take();
            let started = result.map_err(|err| {
                latch.store(true, std::sync::atomic::Ordering::SeqCst);
                PeripheralError::Other(err.to_string())
            })??;
            if fence.is_closed() {
                let released = started.shutdown().await;
                tracing::info!(
                    released,
                    "shut down a Windows GATT server that finished starting after the radio stopped"
                );
                return Err(PeripheralError::Unsupported("BLE radio is stopping"));
            }
            *server.lock().unwrap_or_else(|p| p.into_inner()) = Some(started);
            Ok(())
        }
    }
}

/// One more bounded settlement attempt for a startup that outlived the
/// shutdown's gate wait: wait for the gate within the disconnect bound,
/// then run the same settlement, which shuts a late server down behind the
/// closed write fence. The report that spawned this stays conservative;
/// the gate serializes the attempt against a start that still runs, and
/// whoever takes the registry entry first settles it, so no server is
/// shut down twice.
#[cfg(windows)]
pub(crate) fn settle_startup_detached(
    gate: std::sync::Arc<tokio::sync::Mutex<()>>,
    startup: std::sync::Arc<tokio::sync::Mutex<Option<Startup>>>,
    fence: std::sync::Arc<crate::write_frame::WriteFence>,
    latch: std::sync::Arc<std::sync::atomic::AtomicBool>,
    server: std::sync::Arc<std::sync::Mutex<Option<Server>>>,
) {
    tokio::spawn(async move {
        let _gate = match tokio::time::timeout(crate::central::SHUTDOWN_DISCONNECT, gate.lock()).await {
            Ok(gate) => gate,
            Err(_) => return,
        };
        let _ = settle_windows_startup(&startup, &fence, &latch, &server).await;
    });
}

impl BleCentral {
    // Both callers hold peripheral_gate. The handle remains in the registry
    // if the caller waiting for startup is cancelled or the wait elapses.
    #[cfg(windows)]
    pub(crate) async fn finish_windows_startup(&self) -> Result<(), PeripheralError> {
        settle_windows_startup(
            &self.peripheral_startup,
            &self.write_fence,
            &self.native_operation_unknown,
            &self.server,
        )
        .await
    }

    /// Read the advertising status of the running server. Returns `Ok(Some)`
    /// with the status line while advertising, `Ok(None)` when the provider
    /// confirmed the advertisement stopped, and `Err` when the read failed
    /// or did not settle within the bound — the state is then unknown, and
    /// the caller must not report `central-only` for a server that still
    /// accepts subscribers. Only one query is outstanding: one whose thread
    /// has not returned is reused, only the wait is bounded, and a
    /// timed-out wait stays tracked without latching the owner.
    #[cfg(windows)]
    async fn windows_advertising_status(&self) -> Result<Option<String>, PeripheralError> {
        let provider = self
            .server
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(Server::provider)
            .ok_or_else(|| PeripheralError::Other("Windows peripheral startup produced no server".into()))?;
        let task = {
            let mut query = self.advertising_status_query.lock().unwrap_or_else(|p| p.into_inner());
            match query.as_ref() {
                Some(task) if !task.is_settled() => task.clone(),
                _ => {
                    let task = self.native_tasks.spawn(move || server::advertising_status(&provider));
                    *query = Some(task.clone());
                    task
                }
            }
        };
        match task.wait(crate::central::SHUTDOWN_DISCONNECT).await {
            crate::native_tasks::NativeWait::Settled(outcome) => match &*outcome {
                crate::native_tasks::NativeOutcome::Done(Ok(Some(line))) => Ok(Some((*line).to_owned())),
                crate::native_tasks::NativeOutcome::Done(Ok(None)) => Ok(None),
                crate::native_tasks::NativeOutcome::Done(Err(err)) => {
                    Err(PeripheralError::Other(format!("advertising status: {err}")))
                }
                crate::native_tasks::NativeOutcome::Panic(err) => {
                    Err(PeripheralError::Other(format!("advertising status: {err}")))
                }
            },
            crate::native_tasks::NativeWait::TimedOut => {
                Err(PeripheralError::Other("Windows advertising status query did not settle".into()))
            }
        }
    }

    /// Publish the bitchat service and advertise it. Returns a status line.
    pub async fn start_peripheral(&self) -> Result<String, PeripheralError> {
        #[cfg(any(windows, target_os = "linux"))]
        let _startup = self.peripheral_gate.lock().await;
        #[cfg(any(windows, target_os = "linux"))]
        {
            if self.write_fence.is_closed() {
                return Err(PeripheralError::Unsupported("BLE radio is stopping"));
            }
            #[cfg(target_os = "linux")]
            if let Some(server) = self.server.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
                return Ok(server.status());
            }
            #[cfg(windows)]
            if self.server.lock().unwrap_or_else(|p| p.into_inner()).is_some() {
                match self.windows_advertising_status().await {
                    Ok(Some(line)) => return Ok(line),
                    // The provider confirmed the advertisement stopped while
                    // the server stayed installed: shut the dead server down
                    // and fall through to start a fresh one.
                    Ok(None) => {
                        let server = self.server.lock().unwrap_or_else(|p| p.into_inner()).take();
                        if let Some(server) = server {
                            let released = server.shutdown().await;
                            if !released {
                                tracing::warn!("the replaced Windows server did not confirm advertising stopped");
                            }
                        }
                    }
                    // A failed read is like a timed-out one: the server still
                    // accepts subscribers, so this must not report central-only.
                    Err(_) => {
                        return Ok("advertising bitchat service (status unknown; phones may still connect)".into())
                    }
                }
            }
        }
        #[cfg(any(windows, target_os = "linux"))]
        let service = if self.include_testnet {
            witchat_protocol::constants::SERVICE_UUID_TESTNET
        } else {
            witchat_protocol::constants::SERVICE_UUID_MAINNET
        };
        #[cfg(windows)]
        {
            let mut startup = self.peripheral_startup.lock().await;
            if startup.is_none() {
                let ctx = server::Ctx {
                    links: self.links.clone(),
                    events: self.events.clone(),
                    assemblers: Default::default(),
                    subscriber_sessions: Default::default(),
                    observed_addresses: self.observed_addresses.clone(),
                    resumed_sessions: Default::default(),
                    subscriber_refresh: Default::default(),
                    subscriber_callbacks: Default::default(),
                    failed_notifiers: Default::default(),
                    pending_announces: Default::default(),
                    refresh_needed: Default::default(),
                    refresh_ready: Default::default(),
                    stopping: tokio::sync::watch::channel(false).0,
                    notifiers: Default::default(),
                    write_fence: self.write_fence.clone(),
                    startup_uncertain: self.native_operation_unknown.clone(),
                };
                *startup = Some(tokio::task::spawn_blocking(move || server::Server::start(service, ctx)));
            }
            drop(startup);
            self.finish_windows_startup().await?;
            match self.windows_advertising_status().await {
                Ok(Some(line)) => Ok(line),
                Ok(None) => Err(PeripheralError::Other("GATT server is not advertising".into())),
                Err(err) => Err(err),
            }
        }
        #[cfg(target_os = "linux")]
        {
            let ctx = crate::bluez_server::Ctx {
                links: self.links.clone(),
                events: self.events.clone(),
                write_fence: self.write_fence.clone(),
                writers: self.writers.clone(),
            };
            let started = crate::bluez_server::start(service, ctx).await?;
            let status = started.status();
            *self.server.lock().unwrap_or_else(|p| p.into_inner()) = Some(started);
            Ok(status)
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            Err(PeripheralError::Unsupported("peripheral role is not implemented on this OS"))
        }
    }
}

/// `BluetoothAdapter.IsPeripheralRoleSupported` for the default adapter.
#[cfg(windows)]
pub fn adapter_peripheral_support() -> Result<bool, String> {
    use windows::Devices::Bluetooth::BluetoothAdapter;
    let adapter =
        BluetoothAdapter::GetDefaultAsync().and_then(|op| op.get()).map_err(|e| format!("no default adapter: {e}"))?;
    adapter.IsPeripheralRoleSupported().map_err(|e| e.to_string())
}

/// `BluetoothLE#BluetoothLE<local>-<remote>` -> `in:<REMOTE>`, so a phone's
/// inbound link never collides with the outbound one we opened to it.
#[cfg_attr(not(windows), allow(dead_code))]
fn inbound_link_id(device_id: &str) -> String {
    let remote = device_id.rsplit('-').next().filter(|r| r.len() == 17).unwrap_or(device_id);
    format!("in:{}", remote.to_ascii_uppercase())
}

/// Write-callback accounting for the Windows server's shutdown: `closed`
/// stops subscriber refresh work in callbacks that race handler removal,
/// and the in-flight count lets shutdown wait for write callbacks that
/// entered before their handler was removed.
#[cfg_attr(not(windows), allow(dead_code))]
#[derive(Default)]
pub(crate) struct CallbackGate {
    closed: StdMutex<bool>,
    entered: StdMutex<usize>,
    drained: tokio::sync::Notify,
}

impl CallbackGate {
    #[cfg_attr(not(windows), allow(dead_code))]
    fn close(&self) {
        *self.closed.lock().unwrap_or_else(|p| p.into_inner()) = true;
    }

    #[cfg_attr(not(windows), allow(dead_code))]
    fn is_closed(&self) -> bool {
        *self.closed.lock().unwrap_or_else(|p| p.into_inner())
    }

    #[cfg_attr(not(windows), allow(dead_code))]
    fn enter(&self) -> CallbackGuard<'_> {
        *self.entered.lock().unwrap_or_else(|p| p.into_inner()) += 1;
        CallbackGuard(self)
    }

    /// Resolves once no counted callback is in flight.
    #[cfg_attr(not(windows), allow(dead_code))]
    async fn wait_drained(&self) {
        loop {
            let notified = self.drained.notified();
            if *self.entered.lock().unwrap_or_else(|p| p.into_inner()) == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// Counts one in-flight write callback until its deferral is complete.
struct CallbackGuard<'a>(&'a CallbackGate);

impl Drop for CallbackGuard<'_> {
    fn drop(&mut self) {
        let mut entered = self.0.entered.lock().unwrap_or_else(|p| p.into_inner());
        *entered -= 1;
        if *entered == 0 {
            self.0.drained.notify_waiters();
        }
    }
}

/// Retry schedule for a subscriber whose notifications failed. The first
/// retry waits one refresh interval and each further failure doubles the
/// wait up to [`NOTIFY_RETRY_MAX`]: a phone that turned notifications off
/// and on again gets its writer back within one interval, while a link that
/// cannot be reached stops costing a reconciliation attempt on every
/// unrelated refresh.
#[cfg_attr(not(windows), allow(dead_code))]
pub(crate) struct NotifierRetry {
    next: Instant,
    attempts: u32,
}

/// Subscriber reconciliation cadence: the refresh thread's tick and the
/// first retry delay for a failed notifier.
#[cfg_attr(not(windows), allow(dead_code))]
const REFRESH_INTERVAL: Duration = Duration::from_secs(1);

/// Ceiling for the failed-notifier backoff. Beyond this, only a subscriber
/// change the snapshot can see restarts the schedule, so a dead link stays
/// quiet instead of retrying forever at a fixed rate.
#[cfg_attr(not(windows), allow(dead_code))]
const NOTIFY_RETRY_MAX: Duration = Duration::from_secs(30);

impl NotifierRetry {
    #[cfg_attr(not(windows), allow(dead_code))]
    fn first(now: Instant) -> Self {
        Self { next: now + REFRESH_INTERVAL, attempts: 1 }
    }

    #[cfg_attr(not(windows), allow(dead_code))]
    fn next(&self, now: Instant) -> Self {
        let doubling = self.attempts.min(16);
        let delay =
            REFRESH_INTERVAL.saturating_mul(1u32.checked_shl(doubling).unwrap_or(u32::MAX)).min(NOTIFY_RETRY_MAX);
        Self { next: now.checked_add(delay).unwrap_or(now), attempts: self.attempts.saturating_add(1) }
    }

    #[cfg_attr(not(windows), allow(dead_code))]
    fn ready(&self, now: Instant) -> bool {
        now >= self.next
    }
}

/// Wait for one blocking snapshot within `bound` and record
/// it in the address history; return whether it settled within the bound.
/// A snapshot that outlives the bound marks the history incomplete so the
/// census never claims a complete answer, and records nothing further
/// itself: the blocking task cannot be cancelled, so a detached task
/// records the result when it arrives, provided the history is still
/// alive then.
#[cfg_attr(not(windows), allow(dead_code))]
async fn bounded_snapshot<T, R>(
    snapshot: tokio::task::JoinHandle<T>,
    record: R,
    history: &std::sync::Arc<tokio::sync::Mutex<crate::central::AddressHistory>>,
    bound: Duration,
) -> bool
where
    R: Fn(&mut crate::central::AddressHistory, &T) + Send + 'static,
    T: Send + 'static,
{
    let mut snapshot = snapshot;
    match tokio::time::timeout(bound, &mut snapshot).await {
        Ok(recorded) => {
            let mut history = history.lock().await;
            match recorded {
                Ok(value) => record(&mut history, &value),
                Err(_) => history.mark_incomplete(),
            }
            true
        }
        Err(_) => {
            history.lock().await.mark_incomplete();
            let history = std::sync::Arc::downgrade(history);
            tokio::spawn(async move {
                if let Ok(value) = snapshot.await {
                    if let Some(history) = history.upgrade() {
                        let mut history = history.lock().await;
                        record(&mut history, &value);
                    }
                }
            });
            false
        }
    }
}

/// The reply to one Windows write, decided entirely by whether the phone
/// asked for an acknowledgement and whether the frame was retained: every
/// request gets exactly one answer, and a write whose pending prefix was
/// dropped reports Insufficient Resources instead of a success the phone
/// would read as delivered.
#[cfg_attr(not(windows), allow(dead_code))]
#[derive(Debug, PartialEq, Eq)]
enum WriteReply {
    /// A write without response is never acknowledged.
    None,
    /// The frame was accepted: acknowledge it.
    Success,
    /// A pending prefix was dropped for capacity.
    InsufficientResources,
}

#[cfg_attr(not(windows), allow(dead_code))]
fn write_reply(with_response: bool, retained: bool) -> WriteReply {
    match (with_response, retained) {
        (false, _) => WriteReply::None,
        (true, true) => WriteReply::Success,
        (true, false) => WriteReply::InsufficientResources,
    }
}

#[cfg(target_os = "linux")]
pub(crate) use crate::bluez_server::Server;
#[cfg(windows)]
pub(crate) use server::Server;

#[cfg(windows)]
mod server {
    use super::{
        adapter_peripheral_support, bounded_snapshot, inbound_link_id, write_reply, NotifierRetry, PeripheralError,
        WriteReply,
    };
    use crate::central::{AddressHistory, BleEvent, Link};
    use crate::link_limit::LinkLimit;
    use crate::write_frame::WriteFrame;
    use crate::writer::LINK_QUEUE;
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::{Duration, Instant};
    use tokio::sync::{broadcast, mpsc, Mutex};
    use tracing::{debug, info, warn};
    use uuid::Uuid;
    use windows::core::GUID;
    use windows::Devices::Bluetooth::BluetoothError;
    use windows::Devices::Bluetooth::GenericAttributeProfile::{
        GattCharacteristicProperties, GattCommunicationStatus, GattLocalCharacteristic,
        GattLocalCharacteristicParameters, GattProtectionLevel, GattReadRequestedEventArgs, GattServiceProvider,
        GattServiceProviderAdvertisementStatus, GattServiceProviderAdvertisementStatusChangedEventArgs,
        GattServiceProviderAdvertisingParameters, GattSession, GattSubscribedClient, GattWriteOption,
        GattWriteRequestedEventArgs,
    };
    use windows::Foundation::TypedEventHandler;
    use windows::Storage::Streams::{DataReader, DataWriter, IBuffer};
    use witchat_protocol::constants::CHARACTERISTIC_UUID;
    use witchat_protocol::{NotificationStreamAssembler, Packet};

    const STREAM_TIMEOUT: Duration = Duration::from_secs(30);
    const STREAM_CAPACITY: usize = 16;
    use super::REFRESH_INTERVAL;

    pub(super) struct PendingAnnounce {
        id: String,
        seen: Instant,
        data: Vec<u8>,
    }

    /// What the server shares with the central role.
    pub(crate) struct Ctx {
        pub links: Arc<Mutex<HashMap<String, Link>>>,
        pub events: broadcast::Sender<BleEvent>,
        pub assemblers: StdMutex<Vec<(String, Instant, NotificationStreamAssembler)>>,
        pub subscriber_sessions: StdMutex<HashMap<String, GattSession>>,
        pub subscriber_refresh: StdMutex<()>,
        pub subscriber_callbacks: super::CallbackGate,
        pub failed_notifiers: StdMutex<HashMap<String, NotifierRetry>>,
        pub observed_addresses: Arc<Mutex<AddressHistory>>,
        // A write on an address whose writer was retired permits writer
        // recreation at the next reconciliation.
        pub resumed_sessions: StdMutex<HashSet<String>>,
        pub(super) pending_announces: StdMutex<Vec<PendingAnnounce>>,
        pub refresh_needed: AtomicBool,
        pub refresh_ready: AtomicBool,
        pub stopping: tokio::sync::watch::Sender<bool>,
        pub notifiers: StdMutex<Vec<tokio::sync::oneshot::Receiver<()>>>,
        pub write_fence: Arc<crate::write_frame::WriteFence>,
        pub startup_uncertain: Arc<AtomicBool>,
    }

    /// Keeps the WinRT objects alive; dropping it stops advertising.
    pub(crate) struct Server {
        provider: GattServiceProvider,
        characteristic: GattLocalCharacteristic,
        tokens: [i64; 3],
        advertising: bool,
        stop_requested: bool,
        handlers_removed: bool,
        ctx: Arc<Ctx>,
        refresh_stop: std::sync::mpsc::Sender<()>,
        refresh_done: Option<tokio::sync::oneshot::Receiver<()>>,
    }

    fn guid(id: Uuid) -> GUID {
        GUID::from_u128(id.as_u128())
    }

    fn bt_error(what: &str, err: BluetoothError) -> PeripheralError {
        match err {
            BluetoothError::RadioNotAvailable => PeripheralError::Unsupported("Bluetooth radio is off or missing"),
            BluetoothError::NotSupported => PeripheralError::Unsupported("this adapter cannot host a GATT server"),
            BluetoothError::DisabledByPolicy | BluetoothError::DisabledByUser => {
                PeripheralError::Unsupported("Bluetooth peripheral role is disabled by Windows settings or policy")
            }
            other => PeripheralError::Other(format!("{what}: Bluetooth error {}", other.0)),
        }
    }

    fn win(what: &str) -> impl Fn(windows::core::Error) -> PeripheralError + '_ {
        move |e| PeripheralError::Other(format!("{what}: {e}"))
    }

    /// Advertising starts asynchronously; wait briefly for it to settle.
    fn settle(provider: &GattServiceProvider) -> Result<GattServiceProviderAdvertisementStatus, PeripheralError> {
        let mut status = GattServiceProviderAdvertisementStatus::Created;
        for _ in 0..20 {
            std::thread::sleep(std::time::Duration::from_millis(100));
            status = provider.AdvertisementStatus().map_err(win("advertising status"))?;
            debug!(status = status.0, "advertising status");
            if status == GattServiceProviderAdvertisementStatus::Started
                || status == GattServiceProviderAdvertisementStatus::StartedWithoutAllAdvertisementData
            {
                break;
            }
        }
        Ok(status)
    }

    /// Owns an accepted advertising request inside [`Server::start`]: every
    /// error return stops the request before the failed startup is dropped,
    /// so a retry's shutdown report cannot claim the radio released while
    /// the failed request still holds it.
    struct AdvertisingStop<'a>(&'a GattServiceProvider, &'a AtomicBool);

    impl AdvertisingStop<'_> {
        fn settle(self) {
            std::mem::forget(self);
        }
    }

    impl Drop for AdvertisingStop<'_> {
        fn drop(&mut self) {
            if let Err(err) = self.0.StopAdvertising() {
                warn!(%err, "could not stop a failed Windows advertising request");
                self.1.store(true, Ordering::SeqCst);
            } else if self.0.AdvertisementStatus().ok() != Some(GattServiceProviderAdvertisementStatus::Stopped) {
                self.1.store(true, Ordering::SeqCst);
            }
        }
    }

    fn session_link_id(session: &GattSession) -> windows::core::Result<String> {
        Ok(inbound_link_id(&session.DeviceId()?.Id()?.to_string()))
    }

    fn bytes_of(buffer: &IBuffer) -> windows::core::Result<Vec<u8>> {
        let reader = DataReader::FromBuffer(buffer)?;
        let mut bytes = vec![0u8; buffer.Length()? as usize];
        reader.ReadBytes(&mut bytes)?;
        Ok(bytes)
    }

    fn buffer_of(bytes: &[u8]) -> windows::core::Result<IBuffer> {
        let writer = DataWriter::new()?;
        writer.WriteBytes(bytes)?;
        writer.DetachBuffer()
    }

    impl Server {
        pub(crate) fn start(service: Uuid, ctx: Ctx) -> Result<Self, PeripheralError> {
            match adapter_peripheral_support() {
                Ok(true) => {}
                Ok(false) => {
                    return Err(PeripheralError::Unsupported("this Bluetooth adapter reports no peripheral role"))
                }
                Err(err) => return Err(PeripheralError::Other(format!("could not ask the Bluetooth adapter: {err}"))),
            }

            let created = GattServiceProvider::CreateAsync(guid(service))
                .and_then(|op| op.get())
                .map_err(win("create GATT service"))?;
            let err = created.Error().map_err(win("create GATT service"))?;
            if err != BluetoothError::Success {
                return Err(bt_error("create GATT service", err));
            }
            let provider = created.ServiceProvider().map_err(win("create GATT service"))?;

            let params = GattLocalCharacteristicParameters::new().map_err(win("characteristic parameters"))?;
            let props = GattCharacteristicProperties::Read
                | GattCharacteristicProperties::Write
                | GattCharacteristicProperties::WriteWithoutResponse
                | GattCharacteristicProperties::Notify;
            params.SetCharacteristicProperties(props).map_err(win("characteristic properties"))?;
            params.SetReadProtectionLevel(GattProtectionLevel::Plain).map_err(win("read protection"))?;
            params.SetWriteProtectionLevel(GattProtectionLevel::Plain).map_err(win("write protection"))?;
            let made = provider
                .Service()
                .and_then(|s| s.CreateCharacteristicAsync(guid(CHARACTERISTIC_UUID), &params))
                .and_then(|op| op.get())
                .map_err(win("create characteristic"))?;
            let err = made.Error().map_err(win("create characteristic"))?;
            if err != BluetoothError::Success {
                return Err(bt_error("create characteristic", err));
            }
            let characteristic = made.Characteristic().map_err(win("create characteristic"))?;

            let ctx = Arc::new(ctx);
            let tokens = [
                characteristic.WriteRequested(&on_write(ctx.clone())).map_err(win("write handler"))?,
                characteristic.ReadRequested(&on_read()).map_err(win("read handler"))?,
                characteristic
                    .SubscribedClientsChanged(&on_subscribers(ctx.clone()))
                    .map_err(win("subscription handler"))?,
            ];

            let adv = GattServiceProviderAdvertisingParameters::new().map_err(win("advertising parameters"))?;
            adv.SetIsConnectable(true).map_err(win("advertising parameters"))?;
            adv.SetIsDiscoverable(true).map_err(win("advertising parameters"))?;
            let last_error = Arc::new(StdMutex::new(BluetoothError::Success));
            let seen = last_error.clone();
            let status_token = provider
                .AdvertisementStatusChanged(&TypedEventHandler::new(
                    move |_, args: windows::core::Ref<GattServiceProviderAdvertisementStatusChangedEventArgs>| {
                        if let Some(args) = args.as_ref() {
                            let (status, error) = (args.Status()?, args.Error()?);
                            debug!(status = status.0, error = error.0, "advertisement status changed");
                            *seen.lock().unwrap_or_else(|p| p.into_inner()) = error;
                        }
                        Ok(())
                    },
                ))
                .map_err(win("advertising status handler"))?;
            provider.StartAdvertisingWithParameters(&adv).map_err(win("start advertising"))?;
            let advertising = AdvertisingStop(&provider, &ctx.startup_uncertain);
            let status = settle(&provider)?;
            let _ = provider.RemoveAdvertisementStatusChanged(status_token);
            info!(%service, status = status.0, "GATT server advertising status");
            if status != GattServiceProviderAdvertisementStatus::Started
                && status != GattServiceProviderAdvertisementStatus::StartedWithoutAllAdvertisementData
            {
                let error = *last_error.lock().unwrap_or_else(|p| p.into_inner());
                return Err(match error {
                    BluetoothError::Success => {
                        PeripheralError::Other(format!("Windows did not start advertising (status {})", status.0))
                    }
                    error => bt_error("advertising", error),
                });
            }
            let (refresh_stop, stop) = std::sync::mpsc::channel();
            let (finished, refresh_done) = tokio::sync::oneshot::channel();
            let refresh_ctx = ctx.clone();
            let refresh_characteristic = characteristic.clone();
            if let Err(err) = std::thread::Builder::new().name("witchat-subscriptions".into()).spawn(move || {
                while matches!(stop.recv_timeout(REFRESH_INTERVAL), Err(std::sync::mpsc::RecvTimeoutError::Timeout)) {
                    if refresh_ctx.write_fence.is_closed() {
                        break;
                    }
                    refresh_ctx
                        .assemblers
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .retain(|(_, seen, _)| seen.elapsed() < STREAM_TIMEOUT);
                    refresh_ctx
                        .pending_announces
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .retain(|announce| announce.seen.elapsed() < STREAM_TIMEOUT);
                    if refresh_ctx.refresh_ready.load(Ordering::Acquire)
                        && refresh_ctx.refresh_needed.swap(false, Ordering::AcqRel)
                    {
                        if let Err(err) = sync_subscribers(&refresh_characteristic, &refresh_ctx) {
                            warn!(%err, "could not refresh Windows subscribers");
                            refresh_ctx.refresh_needed.store(true, Ordering::Release);
                        }
                    }
                }
                drop(refresh_characteristic);
                drop(refresh_ctx);
                let _ = finished.send(());
            }) {
                // Advertising was accepted, and a subscriber may already
                // have arrived before the refresh worker was published.
                ctx.startup_uncertain.store(true, Ordering::SeqCst);
                let snapshot = subscriber_snapshot(&characteristic);
                record_subscribers(&mut ctx.observed_addresses.blocking_lock(), &snapshot);
                let _ = characteristic.RemoveWriteRequested(tokens[0]);
                let _ = characteristic.RemoveReadRequested(tokens[1]);
                let _ = characteristic.RemoveSubscribedClientsChanged(tokens[2]);
                return Err(PeripheralError::Other(format!("could not start subscriber refresh: {err}")));
            }
            advertising.settle();
            ctx.refresh_ready.store(true, Ordering::Release);
            ctx.refresh_needed.store(true, Ordering::Release);
            Ok(Self {
                provider,
                characteristic,
                tokens,
                advertising: true,
                stop_requested: false,
                handlers_removed: false,
                ctx,
                refresh_stop,
                refresh_done: Some(refresh_done),
            })
        }

        /// Tear the Windows server down and report whether every step
        /// settled. Each of the seven waits inside is bounded at
        /// `SHUTDOWN_DISCONNECT`, so the whole teardown can take up to
        /// seven times that bound; a caller bounded tighter, as
        /// `settle_shutdown` is at one bound, then reads the shutdown as
        /// not released while the detached completion records its outcome
        /// for a later report. `true` still means everything settled.
        pub(crate) async fn shutdown(mut self) -> bool {
            self.ctx.stopping.send_replace(true);
            let _ = self.refresh_stop.send(());
            self.stop_requested = true;
            let provider = self.provider.clone();
            // Every wait below is bounded at SHUTDOWN_DISCONNECT: a stalled
            // native call must not park the remaining teardown. A step that
            // outlives its bound leaves the rest to Drop's detached cleanup
            // — the unsettled fields keep their values, so Drop stops or
            // removes exactly what never settled — and the `false` return
            // reports it. The stop must be requested even if subscriber
            // enumeration never returns. The shutdown task owns both native
            // operations.
            let stop = tokio::task::spawn_blocking(move || stop_and_confirm(&provider));
            let mut snapshots = self.observe_current_subscribers().await;
            let stopped = tokio::time::timeout(crate::central::SHUTDOWN_DISCONNECT, stop)
                .await
                .is_ok_and(|joined| joined.unwrap_or(false));
            if stopped {
                self.advertising = false;
            }
            let refresh_joined = match self.refresh_done.take() {
                Some(done) => tokio::time::timeout(crate::central::SHUTDOWN_DISCONNECT, done)
                    .await
                    .is_ok_and(|joined| joined.is_ok()),
                None => true,
            };
            snapshots = self.observe_current_subscribers().await && snapshots;
            let characteristic = self.characteristic.clone();
            let tokens = self.tokens;
            let ctx = self.ctx.clone();
            let handlers = tokio::time::timeout(
                crate::central::SHUTDOWN_DISCONNECT,
                tokio::task::spawn_blocking(move || {
                    let removed = remove_handlers(&characteristic, tokens);
                    // Stop refresh work in callbacks that raced the removal.
                    ctx.subscriber_callbacks.close();
                    removed
                }),
            )
            .await
            .is_ok_and(|joined| joined.unwrap_or(false));
            self.handlers_removed = handlers;
            // Callbacks that entered before removal may still own a deferral;
            // the radio is not released until they drain or the bound passes.
            let drained =
                tokio::time::timeout(crate::central::SHUTDOWN_DISCONNECT, self.ctx.subscriber_callbacks.wait_drained())
                    .await
                    .is_ok();
            self.ctx.links.lock().await.retain(|id, _| !id.starts_with("in:"));
            let notifiers = std::mem::take(&mut *self.ctx.notifiers.lock().unwrap_or_else(|p| p.into_inner()));
            let joined =
                tokio::time::timeout(crate::central::SHUTDOWN_DISCONNECT, futures::future::join_all(notifiers))
                    .await
                    .is_ok_and(|results| results.into_iter().all(|result| result.is_ok()));
            stopped && refresh_joined && handlers && joined && drained && snapshots
        }

        /// One subscriber snapshot for the shutdown census, bounded like
        /// every wait in `shutdown`. A snapshot that does not settle within
        /// the bound leaves the history incomplete and reports the wait
        /// unsettled; the blocking task itself is not cancellable, so its
        /// result still reaches the history when it arrives.
        async fn observe_current_subscribers(&self) -> bool {
            let characteristic = self.characteristic.clone();
            let snapshot = tokio::task::spawn_blocking(move || subscriber_snapshot(&characteristic));
            bounded_snapshot(
                snapshot,
                record_subscribers,
                &self.ctx.observed_addresses,
                crate::central::SHUTDOWN_DISCONNECT,
            )
            .await
        }

        pub(super) fn provider(&self) -> GattServiceProvider {
            self.provider.clone()
        }
    }

    /// One blocking advertising status read: `Ok(Some)` carries the status
    /// line while the provider advertises, `Ok(None)` means it confirmed
    /// the advertisement stopped, and `Err` is a failed read.
    pub(super) fn advertising_status(provider: &GattServiceProvider) -> Result<Option<&'static str>, String> {
        match provider.AdvertisementStatus() {
            Err(err) => Err(err.to_string()),
            Ok(status) => match status {
                GattServiceProviderAdvertisementStatus::Started => {
                    Ok(Some("advertising bitchat service: phones can connect to this PC"))
                }
                GattServiceProviderAdvertisementStatus::StartedWithoutAllAdvertisementData => {
                    Ok(Some("advertising bitchat service (Windows trimmed some advertisement data)"))
                }
                _ => Ok(None),
            },
        }
    }

    fn stop_and_confirm(provider: &GattServiceProvider) -> bool {
        if let Err(err) = provider.StopAdvertising() {
            warn!(%err, "could not confirm Windows advertising stopped");
            return false;
        }
        for _ in 0..20 {
            if provider.AdvertisementStatus().ok() == Some(GattServiceProviderAdvertisementStatus::Stopped) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        false
    }

    fn remove_handlers(characteristic: &GattLocalCharacteristic, tokens: [i64; 3]) -> bool {
        let write = characteristic.RemoveWriteRequested(tokens[0]);
        let read = characteristic.RemoveReadRequested(tokens[1]);
        let subscribers = characteristic.RemoveSubscribedClientsChanged(tokens[2]);
        write.is_ok() && read.is_ok() && subscribers.is_ok()
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.ctx.stopping.send_replace(true);
            let _ = self.refresh_stop.send(());
            if !self.advertising && self.handlers_removed {
                return;
            }
            // A dropped shutdown owner cannot certify native settlement.
            // Never block the async caller, or start a second stop beside
            // a stop it already requested.
            self.ctx.startup_uncertain.store(true, Ordering::SeqCst);
            let stop = self.advertising && !self.stop_requested;
            let remove = !self.handlers_removed;
            let provider = self.provider.clone();
            let characteristic = self.characteristic.clone();
            let tokens = self.tokens;
            let ctx = self.ctx.clone();
            let _ = std::thread::Builder::new().name("witchat-peripheral-cleanup".into()).spawn(move || {
                if stop {
                    let _ = stop_and_confirm(&provider);
                }
                if remove {
                    let _ = remove_handlers(&characteristic, tokens);
                    ctx.subscriber_callbacks.close();
                }
            });
        }
    }

    /// A phone wrote to us. Retain only incomplete streams, keyed by the
    /// phone's address: a WinRT session object may be re-created for one
    /// connection, so object identity must not decide stream continuity.
    /// Complete requests after the local admission decision, including
    /// refused writes.
    fn on_write(ctx: Arc<Ctx>) -> TypedEventHandler<GattLocalCharacteristic, GattWriteRequestedEventArgs> {
        TypedEventHandler::new(
            move |sender: windows::core::Ref<GattLocalCharacteristic>,
                  args: windows::core::Ref<GattWriteRequestedEventArgs>| {
                // Counted until the deferral completes, rejected requests
                // included: shutdown waits for this count after handler
                // removal.
                let _in_flight = ctx.subscriber_callbacks.enter();
                let Some(args) = args.as_ref() else { return Ok(()) };
                let permit = ctx.write_fence.enter();
                let deferral = args.GetDeferral()?;
                let result = (|| -> windows::core::Result<()> {
                    let request = args.GetRequestAsync()?.get()?;
                    let with_response = request.Option()? == GattWriteOption::WriteWithResponse;
                    if permit.is_none() || *ctx.stopping.borrow() || ctx.write_fence.is_closed() {
                        if with_response {
                            request.RespondWithProtocolError(0x03)?; // Write Not Permitted
                        }
                        return Ok(());
                    }
                    let data = bytes_of(&request.Value()?)?;
                    if data.is_empty() {
                        // Nothing was retained or dropped: the same
                        // (with response, retained) verdict answers an
                        // accepted write.
                        match write_reply(with_response, true) {
                            WriteReply::None => {}
                            WriteReply::Success => request.Respond()?,
                            WriteReply::InsufficientResources => request.RespondWithProtocolError(0x11)?,
                        }
                        return Ok(());
                    }
                    let session = args.Session()?;
                    let from = session_link_id(&session)?;
                    let (retained, known) = {
                        let links = ctx.links.blocking_lock();
                        if *ctx.stopping.borrow() || ctx.write_fence.is_closed() {
                            drop(links);
                            if with_response {
                                request.RespondWithProtocolError(0x03)?;
                            }
                            return Ok(());
                        }
                        ctx.observed_addresses.blocking_lock().observe(&from);
                        // The generation comes from the live link for this
                        // address, not from a session comparison: an
                        // identity mismatch must degrade to "same address,
                        // continue", never to "never binds".
                        let generation = links.get(&from).map(Link::generation);
                        let mut streams = ctx.assemblers.lock().unwrap_or_else(|p| p.into_inner());
                        let now = Instant::now();
                        streams.retain(|(_, seen, _)| now.duration_since(*seen) < STREAM_TIMEOUT);
                        let existing = streams.iter().position(|(id, _, _)| *id == from);
                        // The retention verdict is decided here and the
                        // reply sent after the lock is released: a slow
                        // WinRT Respond must not block the other phones'
                        // writers or begin_shutdown.
                        let (frames, retained) = if let Some(index) = existing {
                            let (_, seen, stream) = &mut streams[index];
                            *seen = now;
                            let frames = stream.append(&data).frames;
                            if !stream.is_pending() {
                                streams.swap_remove(index);
                            }
                            (frames, true)
                        } else {
                            let mut stream = NotificationStreamAssembler::new();
                            let frames = stream.append(&data).frames;
                            let retained = !stream.is_pending() || streams.len() < STREAM_CAPACITY;
                            if retained && stream.is_pending() {
                                streams.push((from.clone(), now, stream));
                            }
                            (frames, retained)
                        };
                        // Publish under the links lock shared by begin_shutdown.
                        if retained {
                            if let Some(link) = links.get(&from) {
                                link.touch();
                            }
                            if !frames.is_empty() && generation.is_none() {
                                ctx.resumed_sessions.lock().unwrap_or_else(|p| p.into_inner()).insert(from.clone());
                            }
                            for data in frames {
                                if generation.is_none()
                                    && Packet::decode(&data)
                                        .is_some_and(|packet| packet.is_direct_announce() && packet.signature.is_some())
                                {
                                    let mut pending = ctx.pending_announces.lock().unwrap_or_else(|p| p.into_inner());
                                    if pending.len() < STREAM_CAPACITY
                                        && !pending.iter().any(|announce| announce.id == from && announce.data == data)
                                    {
                                        pending.push(PendingAnnounce {
                                            id: from.clone(),
                                            seen: now,
                                            data: data.clone(),
                                        });
                                    }
                                }
                                debug!(%from, bytes = data.len(), "frame from inbound link");
                                let _ = ctx.events.send(BleEvent::Frame { from: from.clone(), generation, data });
                            }
                        }
                        (retained, generation.is_some())
                    };
                    // Exactly one response per request: the same
                    // (with response, retained) verdict decides every
                    // post-admission reply.
                    match write_reply(with_response, retained) {
                        WriteReply::None => {}
                        WriteReply::Success => request.Respond()?,
                        WriteReply::InsufficientResources => request.RespondWithProtocolError(0x11)?,
                    }
                    if !retained {
                        let _ = ctx.events.send(BleEvent::Error("incoming BLE stream capacity exhausted".into()));
                    }
                    // Subscription changes are normally reported separately.
                    // Defer a fresh snapshot rather than blocking the write reply.
                    if !known && sender.as_ref().is_some() {
                        ctx.refresh_needed.store(true, Ordering::Release);
                    }
                    Ok(())
                })();
                let completed = deferral.Complete();
                result?;
                completed
            },
        )
    }

    fn on_read() -> TypedEventHandler<GattLocalCharacteristic, GattReadRequestedEventArgs> {
        TypedEventHandler::new(|_, args: windows::core::Ref<GattReadRequestedEventArgs>| {
            let Some(args) = args.as_ref() else { return Ok(()) };
            let deferral = args.GetDeferral()?;
            let request = args.GetRequestAsync()?.get()?;
            request.RespondWithValue(&buffer_of(&[])?)?;
            deferral.Complete()
        })
    }

    /// Diff the subscriber list against our links: new phones get a link and
    /// a notify thread; phones that left are dropped.
    fn on_subscribers(ctx: Arc<Ctx>) -> TypedEventHandler<GattLocalCharacteristic, windows::core::IInspectable> {
        TypedEventHandler::new(move |sender: windows::core::Ref<GattLocalCharacteristic>, _| {
            let Some(characteristic) = sender.as_ref() else { return Ok(()) };
            if ctx.subscriber_callbacks.is_closed() {
                return Ok(());
            }
            let result = sync_subscribers(characteristic, &ctx).map(|_| ());
            if result.is_err() {
                ctx.refresh_needed.store(true, Ordering::Release);
            }
            result
        })
    }

    type Subscribers = HashMap<String, (GattSession, GattSubscribedClient)>;
    type SubscriberSnapshot = windows::core::Result<(Subscribers, bool)>;

    fn subscriber_snapshot(characteristic: &GattLocalCharacteristic) -> SubscriberSnapshot {
        let mut known = HashMap::new();
        let mut complete = true;
        let clients = characteristic.SubscribedClients()?;
        let cursor = clients.First()?;
        loop {
            // An enumeration failure mid-walk must not discard the
            // subscribers already identified: return them with the census
            // marked incomplete so shutdown keeps querying for the rest.
            let has_current = match cursor.HasCurrent() {
                Ok(has) => has,
                Err(err) => {
                    warn!(%err, "could not walk the Windows subscriber list");
                    complete = false;
                    break;
                }
            };
            if !has_current {
                break;
            }
            let client = match cursor.Current() {
                Ok(client) => client,
                Err(err) => {
                    warn!(%err, "could not read the current Windows subscriber");
                    complete = false;
                    break;
                }
            };
            match client.Session().and_then(|session| session_link_id(&session).map(|id| (id, session))) {
                Ok((id, session)) => {
                    known.insert(id, (session, client));
                }
                Err(err) => {
                    warn!(%err, "could not identify a Windows subscriber");
                    complete = false;
                }
            }
            if cursor.MoveNext().is_err() {
                complete = false;
                break;
            }
        }
        Ok((known, complete))
    }

    fn record_subscribers(history: &mut crate::central::AddressHistory, snapshot: &SubscriberSnapshot) {
        match snapshot {
            Ok((known, complete)) => {
                for id in known.keys() {
                    history.observe(id);
                }
                if !complete {
                    history.mark_incomplete();
                }
            }
            Err(_) => history.mark_incomplete(),
        }
    }

    /// What one subscriber reconciliation pass did.
    enum Reconciliation {
        /// The snapshot diffed into links; new writers may have been
        /// published.
        Reconciled,
        /// Reconciliation declined: the fence refused it, or the radio is
        /// stopping. The subscriber snapshot was still recorded, so a
        /// subscriber that was present here and gone by the shutdown
        /// snapshots still reaches the census.
        ObservedOnly,
    }

    fn sync_subscribers(
        characteristic: &GattLocalCharacteristic,
        ctx: &Arc<Ctx>,
    ) -> windows::core::Result<Reconciliation> {
        let snapshot = subscriber_snapshot(characteristic);
        record_subscribers(&mut ctx.observed_addresses.blocking_lock(), &snapshot);
        let Some(_permit) = ctx.write_fence.enter() else {
            return snapshot.map(|_| Reconciliation::ObservedOnly);
        };
        let _refresh = ctx.subscriber_refresh.lock().unwrap_or_else(|p| p.into_inner());
        if *ctx.stopping.borrow() || ctx.write_fence.is_closed() || !ctx.refresh_ready.load(Ordering::Acquire) {
            return snapshot.map(|_| Reconciliation::ObservedOnly);
        }
        let (current, complete) = snapshot?;
        if !complete {
            // The refresh already cleared refresh_needed. A subscriber the
            // snapshot could not identify must not wait for an unrelated
            // subscription event; ask for another snapshot until it is.
            ctx.refresh_needed.store(true, Ordering::Release);
        }
        let mut links = ctx.links.blocking_lock();
        if *ctx.stopping.borrow() || ctx.write_fence.is_closed() {
            return Ok(Reconciliation::ObservedOnly);
        }
        let mut sessions = ctx.subscriber_sessions.lock().unwrap_or_else(|p| p.into_inner());
        let mut failed = ctx.failed_notifiers.lock().unwrap_or_else(|p| p.into_inner());
        let mut resumed = ctx.resumed_sessions.lock().unwrap_or_else(|p| p.into_inner());
        let same_session =
            |id: &str| current.get(id).map_or(!complete, |(session, _)| sessions.get(id) == Some(session));
        failed.retain(|id, _| same_session(id));
        let gone: Vec<String> = links.keys().filter(|id| id.starts_with("in:") && !same_session(id)).cloned().collect();
        // A subscriber removal, or an observed session change, ends the
        // retained state kept for that address.
        let mut streams = ctx.assemblers.lock().unwrap_or_else(|p| p.into_inner());
        let mut pending = ctx.pending_announces.lock().unwrap_or_else(|p| p.into_inner());
        for id in &gone {
            ctx.observed_addresses.blocking_lock().observe(id);
            streams.retain(|(stream_id, _, _)| stream_id != id);
            resumed.remove(id);
            pending.retain(|announce| &announce.id != id);
            links.remove(id);
            info!(%id, "phone unsubscribed from our GATT server");
            let _ = ctx.events.send(BleEvent::Disconnected(id.clone()));
        }
        drop(streams);
        resumed.retain(|id| current.contains_key(id.as_str()) || !complete);
        pending.retain(|announce| announce.seen.elapsed() < STREAM_TIMEOUT);
        sessions.retain(|id, session| current.get(id).map_or(!complete, |(known, _)| known == session));
        for (id, (session, client)) in current {
            if links.contains_key(&id) {
                continue;
            }
            match failed.get(&id) {
                Some(retry) if !retry.ready(Instant::now()) => {
                    // The failure is on backoff; ask for another pass when
                    // its retry instant arrives.
                    ctx.refresh_needed.store(true, Ordering::Release);
                    continue;
                }
                None if sessions.get(&id) == Some(&session) && !resumed.contains(&id) => {
                    // A silent sweep removed this writer. Unrelated refreshes
                    // must not block the outbound attach it was retired for.
                    continue;
                }
                _ => {}
            }
            let limit = Arc::new(LinkLimit::for_client(client.clone()));
            let Some(tx) = spawn_notifier(id.clone(), characteristic.clone(), client, ctx.clone()) else {
                ctx.refresh_needed.store(true, Ordering::Release);
                continue;
            };
            failed.remove(&id);
            resumed.remove(&id);
            sessions.insert(id.clone(), session.clone());
            let link = Link::inbound(tx, limit);
            let generation = link.generation();
            links.insert(id.clone(), link);
            info!(%id, "phone subscribed to our GATT server");
            let _ = ctx.events.send(BleEvent::Connected { name: id.clone(), id: id.clone(), generation });
            for announce in pending.extract_if(.., |announce| announce.id == id) {
                let link = crate::LinkKey { id: id.clone(), generation };
                let _ = ctx.events.send(BleEvent::BindAnnounce { link, data: announce.data });
            }
        }
        Ok(Reconciliation::Reconciled)
    }

    /// One thread per subscribed phone: WinRT notify calls block, and a slow
    /// phone must only delay its own frames.
    fn spawn_notifier(
        id: String,
        characteristic: GattLocalCharacteristic,
        client: GattSubscribedClient,
        ctx: Arc<Ctx>,
    ) -> Option<mpsc::Sender<WriteFrame>> {
        let mut notifiers = ctx.notifiers.lock().unwrap_or_else(|p| p.into_inner());
        notifiers.retain_mut(|done| matches!(done.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)));
        if notifiers.len() >= 16 {
            warn!("Windows notification link capacity exhausted");
            return None;
        }
        let (finished, done) = tokio::sync::oneshot::channel();
        let (tx, mut rx) = mpsc::channel::<WriteFrame>(LINK_QUEUE);
        let current = tx.downgrade();
        let ctx = ctx.clone();
        let spawned = std::thread::Builder::new().name(format!("witchat-notify-{id}")).spawn(move || {
            // The server can be dropped without an async shutdown. A local
            // stop flag breaks the ctx -> link sender -> worker ownership cycle.
            let mut stop = ctx.stopping.subscribe();
            while !*stop.borrow() {
                let frame = futures::executor::block_on(async {
                    tokio::select! {
                        biased;
                        _ = stop.changed() => None,
                        frame = rx.recv() => frame,
                    }
                });
                let Some(frame) = frame else { break };
                if frame.abandoned() {
                    frame.refuse();
                    continue;
                }
                let Some(_permit) = ctx.write_fence.enter() else {
                    frame.refuse();
                    break;
                };
                let owned = ctx.links.blocking_lock().get(&id).is_some_and(|link| link.is_writer(&current));
                if !owned {
                    frame.refuse();
                    break;
                }
                if frame.abandoned() {
                    frame.refuse();
                    continue;
                }
                let buffer = match buffer_of(&frame.data) {
                    Ok(buffer) => buffer,
                    Err(err) => {
                        warn!(%id, %err, "could not prepare notification buffer");
                        frame.refuse();
                        continue;
                    }
                };
                let admitted = {
                    let links = ctx.links.blocking_lock();
                    let owned = links.get(&id).is_some_and(|link| link.is_writer(&current)) && !frame.abandoned();
                    // Android parses each notification as one complete
                    // packet. The maximum is read live at the admission
                    // boundary because WinRT can change it after this frame
                    // was planned; a change racing with the NotifyValueAsync
                    // call itself cannot be observed.
                    let fits = owned && frame.data.len() <= client.MaxNotificationSize().map(usize::from).unwrap_or(20);
                    fits && ctx.write_fence.try_start(&frame)
                };
                if !admitted {
                    frame.refuse();
                    continue;
                }
                let handed_off = match notify(&characteristic, &client, &buffer) {
                    Ok(GattCommunicationStatus::Success) => true,
                    Ok(status) => {
                        warn!(%id, status = status.0, "notification refused; retiring writer");
                        false
                    }
                    Err(err) => {
                        warn!(%id, %err, "notification failed; retiring writer");
                        false
                    }
                };
                if !handed_off {
                    // Never append later frames to a failed writer. The
                    // block is time-bounded: the first retry waits one
                    // refresh interval and further failures back off, so a
                    // phone that toggles notifications recovers while a dead
                    // link stays quiet.
                    let mut links = ctx.links.blocking_lock();
                    if links.get(&id).is_some_and(|link| link.is_writer(&current)) {
                        links.remove(&id);
                        let now = Instant::now();
                        let mut failed = ctx.failed_notifiers.lock().unwrap_or_else(|p| p.into_inner());
                        let retry = failed.get(&id).map_or_else(|| NotifierRetry::first(now), |retry| retry.next(now));
                        failed.insert(id.clone(), retry);
                        ctx.refresh_needed.store(true, Ordering::Release);
                        let _ = ctx.events.send(BleEvent::Disconnected(id.clone()));
                    }
                    frame.complete(false);
                    break;
                }
                frame.complete(true);
            }
            {
                let mut links = ctx.links.blocking_lock();
                if links.get(&id).is_some_and(|link| link.is_writer(&current)) {
                    links.remove(&id);
                    let _ = ctx.events.send(BleEvent::Disconnected(id.clone()));
                }
            }
            drop(rx);
            drop(characteristic);
            drop(client);
            drop(ctx);
            let _ = finished.send(());
            debug!(%id, "notify thread stopped");
        });
        if let Err(err) = spawned {
            warn!(%err, "could not start notify thread");
            return None;
        }
        notifiers.push(done);
        Some(tx)
    }

    fn notify(
        characteristic: &GattLocalCharacteristic,
        client: &GattSubscribedClient,
        buffer: &IBuffer,
    ) -> windows::core::Result<GattCommunicationStatus> {
        characteristic.NotifyValueForSubscribedClientAsync(buffer, client)?.get()?.Status()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type History = std::sync::Arc<tokio::sync::Mutex<crate::central::AddressHistory>>;

    #[test]
    fn the_write_reply_is_decided_by_response_and_retention_alone() {
        assert_eq!(write_reply(true, true), WriteReply::Success);
        assert_eq!(write_reply(true, false), WriteReply::InsufficientResources);
        assert_eq!(write_reply(false, true), WriteReply::None);
        assert_eq!(write_reply(false, false), WriteReply::None);
    }

    #[tokio::test]
    async fn a_snapshot_within_the_bound_records_its_result() {
        let history = History::default();
        let settled = bounded_snapshot(
            tokio::task::spawn_blocking(|| "AA".to_string()),
            |history, address| history.observe(address),
            &history,
            Duration::from_millis(250),
        )
        .await;
        assert!(settled, "a snapshot that settles within the bound reports settled");
        assert!(history.lock().await.blocks_attach("AA"));
    }

    #[tokio::test]
    async fn a_snapshot_past_the_bound_marks_the_history_incomplete_and_records_when_it_lands() {
        let history = History::default();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let snapshot = tokio::task::spawn_blocking(move || {
            // Park until the test lets go; the dropped sender ends the wait.
            let _ = held.recv();
            "BB".to_string()
        });
        let settled = bounded_snapshot(
            snapshot,
            |history, address| history.observe(address),
            &history,
            Duration::from_millis(250),
        )
        .await;
        assert!(!settled, "a snapshot that outlives the bound does not report settled");
        assert!(!history.lock().await.confirmed_empty(), "the bound expiry marks the history incomplete");
        drop(release);
        let deadline = Instant::now() + Duration::from_secs(2);
        while !history.lock().await.blocks_attach("BB") {
            assert!(Instant::now() < deadline, "the late snapshot was never recorded");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!history.lock().await.confirmed_empty(), "the history stays incomplete after a late record");
    }

    #[tokio::test]
    async fn a_snapshot_that_settles_after_the_history_is_gone_records_nothing() {
        let history = History::default();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let snapshot = tokio::task::spawn_blocking(move || {
            let _ = held.recv();
            "CC".to_string()
        });
        let settled = bounded_snapshot(
            snapshot,
            |history, address| history.observe(address),
            &history,
            Duration::from_millis(250),
        )
        .await;
        assert!(!settled);
        drop(release);
        drop(history);
        // The detached record must not panic or resurrect the dropped
        // history; give the runtime a bounded chance to run it.
        tokio::time::timeout(Duration::from_millis(100), tokio::task::yield_now())
            .await
            .expect("the runtime runs the detached record");
    }

    #[tokio::test]
    async fn a_panicking_snapshot_marks_the_history_incomplete_and_reports_settled() {
        let history = History::default();
        let settled = bounded_snapshot(
            tokio::task::spawn_blocking(|| -> u32 { panic!("the snapshot crashed") }),
            |history, _| history.observe("never"),
            &history,
            Duration::from_millis(250),
        )
        .await;
        assert!(settled, "a settled wait reports settled even when the snapshot failed");
        assert!(!history.lock().await.confirmed_empty(), "the failed snapshot marks the history incomplete");
    }

    #[test]
    fn inbound_ids_use_the_remote_address() {
        assert_eq!(
            inbound_link_id("BluetoothLE#BluetoothLE00:11:22:33:44:55-AA:BB:CC:12:34:56"),
            "in:AA:BB:CC:12:34:56"
        );
        assert_eq!(inbound_link_id("weird"), "in:WEIRD");
    }

    #[test]
    fn a_failed_notifier_recovers_within_one_interval_and_backs_off_after() {
        let now = Instant::now();
        let first = NotifierRetry::first(now);
        assert!(!first.ready(now), "a fresh failure does not retry immediately");
        assert!(first.ready(now + REFRESH_INTERVAL), "the first retry waits one refresh interval");
        let second = first.next(now);
        assert!(!second.ready(now + REFRESH_INTERVAL), "the second failure doubles the wait");
        assert!(second.ready(now + REFRESH_INTERVAL * 2));
        let mut ceiling = first;
        for _ in 0..12 {
            ceiling = ceiling.next(now);
        }
        assert!(ceiling.ready(now + NOTIFY_RETRY_MAX), "the backoff stops growing at the ceiling");
        assert!(!ceiling.ready(now + NOTIFY_RETRY_MAX - Duration::from_millis(1)));
    }

    #[tokio::test]
    async fn the_callback_drain_resolves_only_when_every_write_callback_exits() {
        let gate = CallbackGate::default();
        let first = gate.enter();
        let second = gate.enter();
        let wait = gate.wait_drained();
        tokio::pin!(wait);
        assert!(futures::poll!(&mut wait).is_pending(), "entered callbacks hold the drain");
        drop(first);
        assert!(futures::poll!(&mut wait).is_pending());
        drop(second);
        tokio::time::timeout(Duration::from_millis(100), &mut wait)
            .await
            .expect("the drain resolves when the count reaches zero");
        assert!(!gate.is_closed());
        gate.close();
        assert!(gate.is_closed());
    }

    /// Hardware check: `cargo test -p witchat-ble adapter_role -- --ignored --nocapture`.
    #[cfg(windows)]
    #[test]
    #[ignore = "asks the real Bluetooth adapter"]
    fn adapter_role() {
        println!("IsPeripheralRoleSupported: {:?}", adapter_peripheral_support());
    }

    /// Hardware check: publishes the testnet service for a few seconds.
    /// `cargo test -p witchat-ble gatt_server_publishes -- --ignored --nocapture`
    #[cfg(windows)]
    #[test]
    #[ignore = "advertises on the real Bluetooth adapter"]
    fn gatt_server_publishes() {
        let ctx = server::Ctx {
            links: Default::default(),
            events: tokio::sync::broadcast::channel(8).0,
            assemblers: Default::default(),
            subscriber_sessions: Default::default(),
            observed_addresses: Default::default(),
            resumed_sessions: Default::default(),
            subscriber_refresh: Default::default(),
            subscriber_callbacks: Default::default(),
            failed_notifiers: Default::default(),
            pending_announces: Default::default(),
            refresh_needed: Default::default(),
            refresh_ready: Default::default(),
            stopping: tokio::sync::watch::channel(false).0,
            notifiers: Default::default(),
            write_fence: Default::default(),
            startup_uncertain: Default::default(),
        };
        match Server::start(witchat_protocol::constants::SERVICE_UUID_TESTNET, ctx) {
            Ok(server) => {
                println!("{:?}", server::advertising_status(&server.provider()));
                std::thread::sleep(std::time::Duration::from_secs(5));
            }
            Err(err) => println!("GATT server failed: {err}"),
        }
    }
}

use crate::attach;
use crate::backoff::{AttachBackoff, SILENT_COOLDOWN};
use crate::denials::{self, DenialWatch};
use crate::gatt_probe;
use crate::link_limit::LinkLimit;
use crate::native::BtleplugGatt;
use crate::report::{LinkEntry, RadioReport, ScanEntry};
use crate::scan_error::{
    explain_scan_error, is_already_scanning, is_definitive_scan_rejection, is_expected_attach_error,
    is_retryable_scan_error, radio_off_hint,
};
use crate::write_frame::{WriteFence, WriteFrame};
use crate::writer::{self, WriterCtx};
use btleplug::api::{Central, CentralState, CharPropFlags, Manager as _, Peripheral as _, ScanFilter};
use btleplug::platform::{Adapter, Manager, Peripheral};
use futures::StreamExt;
use litchat_protocol::constants::{SERVICE_UUID_MAINNET, SERVICE_UUID_TESTNET};
use litchat_protocol::NotificationStreamAssembler;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, watch, Mutex};
use tracing::{debug, info, trace, warn};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BleEvent {
    Adapter(String),
    Radio {
        ready: bool,
        detail: String,
    },
    PeerFound {
        id: String,
        name: String,
    },
    Frame {
        from: String,
        /// Known writable session, or None for a write-only ingress.
        generation: Option<u64>,
        data: Vec<u8>,
    },
    /// A buffered direct announce can bind a subscribed writer without
    /// ingesting the same packet a second time.
    BindAnnounce {
        link: LinkKey,
        data: Vec<u8>,
    },
    Connected {
        id: String,
        name: String,
        generation: u64,
    },
    Disconnected(String),
    Error(String),
    /// Bluetooth is stuck in a way only turning it off and on fixes; the
    /// text says so for the user.
    NeedsReset(String),
    Report(RadioReport),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScanStatus {
    Ready,
    PoweredOff,
    Failed,
}

const MAX_LINKS: usize = 8;
const MAX_INFLIGHT: usize = 3;
const MAX_CENSUS_PEERS: usize = 64;
const CENSUS_EVERY: Duration = Duration::from_secs(5);

/// A link whose queue stays full this long is dying; drop its copy.
const LINK_STALL: Duration = Duration::from_secs(5);
/// Phones announce on every link at least every ~38 s (iOS: 30 s + 8 s
/// jitter when dense), so a link quiet this long is dead even if Windows
/// still reports it connected or subscribed.
const SILENT_LINK: Duration = Duration::from_secs(75);
const DUPLICATE_HOLD: Duration = Duration::from_secs(10 * 60);
pub(crate) const SHUTDOWN_DISCONNECT: Duration = Duration::from_secs(2);
/// Longest one wait on the native scan start, within shutdown's stop
/// budget: a call that never answers must not keep `scan_owned` away from
/// that stop.
const SCAN_START_BOUND: Duration = SHUTDOWN_DISCONNECT;
/// Longest one wait on the Windows GATT session query; the tracker keeps
/// the query itself registered past it.
#[cfg(windows)]
const SESSION_QUERY_BOUND: Duration = Duration::from_secs(5);
/// Longest one wait on a Windows peripheral startup task; the task stays
/// registered past it and the error names the unsettled startup.
#[cfg(windows)]
pub(crate) const PERIPHERAL_STARTUP_BOUND: Duration = SHUTDOWN_DISCONNECT;
#[cfg(target_os = "linux")]
pub(crate) const NATIVE_DISCONNECT: Duration = Duration::from_secs(4);
#[cfg(not(target_os = "linux"))]
pub(crate) const NATIVE_DISCONNECT: Duration = SHUTDOWN_DISCONNECT;
const WRITER_SETTLE: Duration = Duration::from_millis(NATIVE_DISCONNECT.as_millis() as u64 + 250);
pub const DESKTOP_SHUTDOWN_TIMEOUT: Duration =
    Duration::from_secs(4 * SHUTDOWN_DISCONNECT.as_secs() + NATIVE_DISCONNECT.as_secs());
/// On battery the scan rests between windows, as phones do. Phones
/// advertise continuously, so a 5 s window still hears every one nearby.
const DUTY_SCAN: Duration = Duration::from_secs(5);
const DUTY_REST: Duration = Duration::from_secs(10);
const SCAN_RECHECK: Duration = Duration::from_secs(2);

/// A scan that hears no advertiser at all, not even a non-bitchat one, has
/// a stuck radio more often than an empty room: restart the scan once, then
/// tell the user.
const DEAF_RESTART: Duration = Duration::from_secs(45);
const DEAF_WARN: Duration = Duration::from_secs(90);
const DEAF_HINT: &str = "Bluetooth hears no devices at all; the radio reports on but is not receiving. If \
                         phones are nearby, press \"reset Bluetooth\" to turn it off and on and restart litchat \
                         (or restart the PC).";

/// Two phones, so one phone that is busy or walking away is not enough.
const STALLED_PHONES: usize = 2;
/// Marks an attach that timed out on a connection Windows already held
/// before we asked; one such phone is enough to offer a reset.
const LEFTOVER: &str = " on a connection Windows already held";

#[derive(Debug, PartialEq, Eq)]
enum DeafStep {
    Fine,
    RestartScan,
    Warn,
}

#[derive(Default)]
struct DeafWatch {
    since: Option<Instant>,
    restarted: bool,
    warned: bool,
}

impl DeafWatch {
    fn check(&mut self, scanning: bool, ads_seen: usize, now: Instant) -> DeafStep {
        if !scanning || ads_seen > 0 {
            *self = Self::default();
            return DeafStep::Fine;
        }
        let deaf_for = now.saturating_duration_since(*self.since.get_or_insert(now));
        if deaf_for >= DEAF_WARN && !self.warned {
            self.warned = true;
            DeafStep::Warn
        } else if deaf_for >= DEAF_RESTART && !self.restarted {
            self.restarted = true;
            DeafStep::RestartScan
        } else {
            DeafStep::Fine
        }
    }
}

/// What `maintain_scan` does next with a running scan.
#[derive(Debug, PartialEq, Eq)]
enum ScanStep {
    /// Keep scanning; look again after this long.
    Keep(Duration),
    /// Stop scanning and rest this long.
    Rest(Duration),
}

fn next_scan_step(low_power: bool, scanned_for: Duration) -> ScanStep {
    if !low_power {
        return ScanStep::Keep(SCAN_RECHECK);
    }
    match DUTY_SCAN.checked_sub(scanned_for) {
        Some(left) if !left.is_zero() => ScanStep::Keep(left.min(SCAN_RECHECK)),
        _ => ScanStep::Rest(DUTY_REST),
    }
}

/// A live GATT link with its own writer task: one we opened to a phone
/// (see `writer`), or a phone subscribed to our server (see `peripheral`).
pub(crate) struct Link {
    tx: tokio::sync::mpsc::Sender<WriteFrame>,
    generation: u64,
    limit: Arc<LinkLimit>,
    since: Instant,
    /// When the phone last sent, when used for quiet-link retirement.
    heard: Option<Arc<Heard>>,
    frames_out: u64,
    bytes_out: u64,
    #[cfg(target_os = "linux")]
    pub(crate) inbound_adapter: Option<String>,
}

impl Link {
    pub(crate) fn new(tx: tokio::sync::mpsc::Sender<WriteFrame>, limit: Arc<LinkLimit>) -> Self {
        static NEXT_GENERATION: AtomicU64 = AtomicU64::new(1);
        let generation = NEXT_GENERATION.fetch_add(1, Ordering::Relaxed);
        Self {
            tx,
            generation,
            limit,
            since: Instant::now(),
            heard: None,
            frames_out: 0,
            bytes_out: 0,
            #[cfg(target_os = "linux")]
            inbound_adapter: None,
        }
    }

    fn outbound(tx: tokio::sync::mpsc::Sender<WriteFrame>, limit: Arc<LinkLimit>, heard: Arc<Heard>) -> Self {
        Self { heard: Some(heard), ..Self::new(tx, limit) }
    }

    /// A phone subscribed to our server; [`Self::touch`] on each write.
    #[cfg_attr(not(windows), allow(dead_code))]
    pub(crate) fn inbound(tx: tokio::sync::mpsc::Sender<WriteFrame>, limit: Arc<LinkLimit>) -> Self {
        Self { heard: Some(Arc::new(Heard::new())), ..Self::new(tx, limit) }
    }

    #[cfg_attr(not(windows), allow(dead_code))]
    pub(crate) fn touch(&self) {
        if let Some(heard) = &self.heard {
            heard.touch();
        }
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    pub(crate) fn is_writable(&self) -> bool {
        !self.tx.is_closed()
    }

    pub(crate) fn is_writer(&self, writer: &mpsc::WeakSender<WriteFrame>) -> bool {
        writer.upgrade().is_some_and(|sender| self.tx.same_channel(&sender))
    }

    fn entry(&self, id: &str) -> LinkEntry {
        LinkEntry {
            id: id.to_string(),
            inbound: id.starts_with("in:"),
            max_write: self.limit.max_write(),
            rssi: None,
            up_for: self.since.elapsed(),
            heard_ago: self.heard.as_ref().map(|h| h.quiet_for()),
            frames_out: self.frames_out,
            bytes_out: self.bytes_out,
        }
    }
}

/// A link's receive clock, touched by its notification task without
/// taking the link table lock.
struct Heard {
    start: Instant,
    last_ms: AtomicU64,
}

impl Heard {
    fn new() -> Self {
        Self { start: Instant::now(), last_ms: AtomicU64::new(0) }
    }

    fn touch(&self) {
        let ms = u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.last_ms.store(ms, Ordering::Relaxed);
    }

    fn quiet_for(&self) -> Duration {
        self.start.elapsed().saturating_sub(Duration::from_millis(self.last_ms.load(Ordering::Relaxed)))
    }
}

/// An address can reconnect while a fragmented packet is in flight.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct LinkKey {
    pub id: String,
    pub generation: u64,
}

/// A writer's identity and framing constraints, captured together.
#[derive(Debug, Clone)]
pub struct LinkTarget {
    pub key: LinkKey,
    pub write_limit: Option<usize>,
    pub packet_capacity: Option<usize>,
    /// Whether the writer can hand off a frame larger than its
    /// `write_limit` natively. Windows turns write-with-response into a
    /// prepared long write; Linux writes carry one ATT payload per call,
    /// so a stream writer above its measured limit cannot be planned for.
    pub long_write: bool,
}

#[derive(Debug)]
pub struct LinkHandoff {
    pub link: LinkKey,
    pub handed_off: bool,
}

/// Release of local radio resources and the independent OS connection census.
/// An incomplete census does not itself imply that local release failed.
#[derive(Debug)]
pub struct ShutdownReport {
    /// Settled local ownership: the scan, the GATT server and the native
    /// writers stopped. This is not an OS acknowledgement. On Linux BlueR
    /// queues the daemon unregistration on drop and discards the reply;
    /// on Windows the stop result is the local WinRT call's outcome.
    pub radio_released: bool,
    /// Addresses the OS still reports connected after local release.
    pub os_held_links: Vec<String>,
    /// Addresses conclusively disconnected on every relevant queried adapter.
    pub os_disconnected_links: Vec<String>,
    /// Queryable addresses whose connection state is unknown: the query
    /// failed or never ran. They are neither held nor confirmed gone, and
    /// the next census must ask about them again.
    pub os_unknown_links: Vec<String>,
    /// True only when every connection the radio owner observed was
    /// queried and answered: a failed query, an omitted peer, or native
    /// operations that may still change the census keep it false.
    pub os_held_links_known: bool,
}

/// A bounded set of addresses, plus an incompleteness mark for the census
/// evidence when the bound overflowed. Quarantine is a separate exact set;
/// census overflow must not allow an unsettled address to attach again.
#[derive(Default)]
pub(crate) struct AddressHistory {
    addresses: HashSet<String>,
    incomplete: bool,
}

impl AddressHistory {
    pub(crate) fn observe(&mut self, id: &str) {
        if self.addresses.len() < MAX_CENSUS_PEERS {
            self.addresses.insert(id.to_owned());
        } else if !self.addresses.contains(id) {
            self.incomplete = true;
        }
    }

    pub(crate) fn forget(&mut self, id: &str) {
        self.addresses.remove(id);
    }

    #[cfg(test)]
    pub(crate) fn blocks_attach(&self, id: &str) -> bool {
        self.addresses.contains(id)
    }

    pub(crate) fn confirmed_empty(&self) -> bool {
        self.addresses.is_empty() && !self.incomplete
    }

    pub(crate) fn mark_incomplete(&mut self) {
        self.incomplete = true;
    }
}

pub struct BleCentral {
    adapter: Adapter,
    pub(crate) links: Arc<Mutex<HashMap<String, Link>>>,
    inflight: Arc<Mutex<HashSet<String>>>,
    // A retired writer owns its address until native teardown finishes.
    // The peripheral server reads it to defer a fresh publication while
    // the teardown of the same device is unsettled.
    pub(crate) writers: Arc<Mutex<HashSet<String>>>,
    // Serialize native scan ownership separately from attach preparation.
    // A successful maintenance stop releases the scan before shutdown.
    scan_owned: Mutex<bool>,
    attach_gate: Mutex<()>,
    pub(crate) observed_addresses: Arc<Mutex<AddressHistory>>,
    stop_signal: watch::Sender<bool>,
    shutdown_cleanup_failed: Arc<Mutex<AddressHistory>>,
    // A cancelled native operation may outlive its Rust future.
    pub(crate) native_operation_unknown: Arc<AtomicBool>,
    /// Blocking native calls whose thread may still be running (see
    /// `native_tasks`).
    pub(crate) native_tasks: crate::native_tasks::NativeTasks,
    unsettled_addresses: Arc<Mutex<HashSet<String>>>,
    backoff: Arc<Mutex<AttachBackoff>>,
    denials: Mutex<DenialWatch>,
    /// Phones that connected but timed out, for [`denials::STALL_HINT`].
    stalls: Mutex<DenialWatch>,
    /// Phones that timed out on a connection Windows already held.
    jammed: Mutex<DenialWatch>,
    scan_alive: AtomicBool,
    // Even epochs allow outbound attachment. Odd epochs mark power-off.
    radio_epoch: AtomicU64,
    scan_status: std::sync::Mutex<Option<(ScanStatus, String)>>,
    low_power: AtomicBool,
    /// Set by [`Self::shutdown`]: no more scanning or attaching.
    stopping: AtomicBool,
    pub(crate) write_fence: Arc<WriteFence>,
    pub(crate) events: broadcast::Sender<BleEvent>,
    pub(crate) include_testnet: bool,
    // The server slot, the startup registry and the peripheral gate are
    // shared so a shutdown that gave up its gate can spawn one detached
    // settlement attempt with owned clones.
    #[cfg(any(windows, target_os = "linux"))]
    pub(crate) server: std::sync::Arc<std::sync::Mutex<Option<crate::peripheral::Server>>>,
    #[cfg(windows)]
    pub(crate) peripheral_startup: std::sync::Arc<Mutex<Option<crate::peripheral::Startup>>>,
    /// The outstanding Windows advertising status query, reused until it
    /// settles (see `windows_advertising_status`).
    #[cfg(windows)]
    pub(crate) advertising_status_query:
        std::sync::Mutex<Option<crate::native_tasks::NativeTask<AdvertisingStatusRead>>>,
    #[cfg(windows)]
    peripheral_shutdown: Mutex<Option<watch::Receiver<Option<bool>>>>,
    #[cfg(target_os = "linux")]
    peripheral_shutdown: Mutex<Option<watch::Receiver<Option<crate::bluez_server::ServerShutdown>>>>,
    #[cfg(target_os = "linux")]
    notification_adapter: std::sync::Mutex<Option<bluer::Adapter>>,
    #[cfg(any(windows, target_os = "linux"))]
    pub(crate) peripheral_gate: std::sync::Arc<Mutex<()>>,
}

/// Name and power state of the first adapter, without scanning.
pub async fn probe_adapter() -> Result<String, String> {
    let manager = Manager::new().await.map_err(|e| e.to_string())?;
    let adapters = manager.adapters().await.map_err(|e| e.to_string())?;
    let count = adapters.len();
    let adapter = adapters.into_iter().next().ok_or("no Bluetooth adapter")?;
    let info = adapter.adapter_info().await.unwrap_or_else(|_| "unknown".into());
    let state = adapter.adapter_state().await.unwrap_or(CentralState::Unknown);
    Ok(format!("{info} ({state:?}, {count} adapter(s))"))
}

impl BleCentral {
    pub async fn connect_adapter() -> Result<Self, String> {
        let manager = Manager::new().await.map_err(|e| e.to_string())?;
        let adapters = manager.adapters().await.map_err(|e| e.to_string())?;
        let count = adapters.len();
        let adapter = adapters.into_iter().next().ok_or("no Bluetooth adapter")?;
        let info = adapter.adapter_info().await.unwrap_or_else(|_| "unknown".into());
        info!(adapter = %info, count, "opened Bluetooth adapter");
        let (events, _) = broadcast::channel(256);
        let _ = events.send(BleEvent::Adapter(info));
        Ok(Self {
            adapter,
            links: Arc::new(Mutex::new(HashMap::new())),
            inflight: Arc::new(Mutex::new(HashSet::new())),
            writers: Default::default(),
            scan_owned: Mutex::new(false),
            attach_gate: Mutex::new(()),
            observed_addresses: Default::default(),
            stop_signal: watch::channel(false).0,
            shutdown_cleanup_failed: Default::default(),
            native_operation_unknown: Arc::new(AtomicBool::new(false)),
            native_tasks: Default::default(),
            unsettled_addresses: Default::default(),
            backoff: Arc::new(Mutex::new(AttachBackoff::default())),
            denials: Mutex::new(DenialWatch::default()),
            stalls: Mutex::new(DenialWatch::needing(STALLED_PHONES)),
            jammed: Mutex::new(DenialWatch::needing(1)),
            scan_alive: AtomicBool::new(false),
            radio_epoch: AtomicU64::new(0),
            scan_status: Default::default(),
            low_power: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            write_fence: Default::default(),
            events,
            include_testnet: false,
            #[cfg(any(windows, target_os = "linux"))]
            server: std::sync::Arc::new(std::sync::Mutex::new(None)),
            #[cfg(windows)]
            peripheral_startup: std::sync::Arc::new(Mutex::new(None)),
            #[cfg(windows)]
            advertising_status_query: std::sync::Mutex::new(None),
            #[cfg(windows)]
            peripheral_shutdown: Mutex::new(None),
            #[cfg(target_os = "linux")]
            peripheral_shutdown: Mutex::new(None),
            #[cfg(target_os = "linux")]
            notification_adapter: std::sync::Mutex::new(None),
            #[cfg(any(windows, target_os = "linux"))]
            peripheral_gate: std::sync::Arc::new(Mutex::new(())),
        })
    }

    pub fn subscribe(&self) -> broadcast::Receiver<BleEvent> {
        self.events.subscribe()
    }

    pub fn include_testnet(&mut self, yes: bool) {
        self.include_testnet = yes;
    }

    /// Scan in windows instead of continuously (on battery). Takes effect at
    /// the next scan check.
    pub fn set_low_power(&self, on: bool) {
        if self.low_power.swap(on, Ordering::SeqCst) != on {
            info!(low_power = on, "BLE scan duty cycle {}", if on { "on" } else { "off" });
        }
    }

    fn service_uuids(&self) -> Vec<Uuid> {
        // Always scan both: store/release phones use mainnet, debug builds use testnet.
        let mut ids = vec![SERVICE_UUID_MAINNET, SERVICE_UUID_TESTNET];
        if self.include_testnet {
            ids.push(SERVICE_UUID_TESTNET);
        }
        ids.sort();
        ids.dedup();
        ids
    }

    async fn radio_state(&self) -> CentralState {
        self.adapter.adapter_state().await.unwrap_or(CentralState::Unknown)
    }

    async fn start_scan_now(&self) -> Result<(), String> {
        let mut scan_owned = self.scan_owned.lock().await;
        if self.stopping.load(Ordering::SeqCst) {
            return Err("BLE shutting down".into());
        }
        // Windows UUID filters drop iOS/Android ads that put the service in
        // the scan response. Scan everything, match in software.
        let filter = if cfg!(windows) {
            debug!("Windows BLE scan is unfiltered; matching bitchat UUIDs in software");
            ScanFilter::default()
        } else {
            ScanFilter { services: self.service_uuids() }
        };
        if *scan_owned && !self.scan_alive.load(Ordering::SeqCst) && !self.stop_owned_scan(&mut scan_owned).await {
            return Err("previous BLE scan did not settle".into());
        }
        if self.stopping.load(Ordering::SeqCst) {
            return Err("BLE shutting down".into());
        }
        // Record the potential native owner before the await. A dropped
        // start future does not prove discovery was never started.
        let prior_owner = *scan_owned;
        *scan_owned = true;
        // The native start is bounded so a call that never answers cannot
        // keep `scan_owned` away from shutdown's stop; the bound is within
        // that stop's own budget.
        let (owner, result) = bounded_scan_start(SCAN_START_BOUND, prior_owner, self.adapter.start_scan(filter)).await;
        *scan_owned = owner;
        if result.is_ok() && !self.stopping.load(Ordering::SeqCst) {
            self.scan_alive.store(true, Ordering::SeqCst);
        }
        result
    }

    async fn stop_scan_for_maintenance(&self) {
        let mut scan_owned = self.scan_owned.lock().await;
        if !self.stopping.load(Ordering::SeqCst) {
            self.stop_owned_scan(&mut scan_owned).await;
        }
    }

    async fn stop_owned_scan(&self, scan_owned: &mut bool) -> bool {
        // Discovery is no longer usable even if native ownership is uncertain.
        // The next start must settle that owner before attempting a new scan.
        self.scan_alive.store(false, Ordering::SeqCst);
        if !*scan_owned {
            return true;
        }
        match self.adapter.stop_scan().await {
            Ok(()) => {
                *scan_owned = false;
                true
            }
            #[cfg(target_os = "linux")]
            Err(err) if crate::scan_error::is_scan_already_stopped(&err.to_string()) => {
                *scan_owned = false;
                true
            }
            Err(err) => {
                warn!(%err, "could not confirm BLE scan stopped");
                false
            }
        }
    }

    /// One-shot scan. Prefer [`Self::maintain_scan`] in the app so a powered-off
    /// radio is retried instead of treated as a fatal start-up error.
    pub async fn scan_and_connect(&self) -> Result<(), String> {
        self.start_scan_now().await.map_err(|e| explain_scan_error(&e))
    }

    fn publish_scan_status(&self, state: ScanStatus, detail: String) {
        let mut status = self.scan_status.lock().unwrap_or_else(|p| p.into_inner());
        if status.as_ref().is_some_and(|(previous, message)| *previous == state && *message == detail) {
            return;
        }
        *status = Some((state, detail.clone()));
        let event = match state {
            ScanStatus::Ready => {
                info!(%detail, "BLE scan ready");
                BleEvent::Radio { ready: true, detail }
            }
            ScanStatus::PoweredOff => BleEvent::Radio { ready: false, detail },
            ScanStatus::Failed => BleEvent::Error(detail),
        };
        let _ = self.events.send(event);
    }

    /// Latest scan readiness for callers that missed the matching radio
    /// event: `Ready` reads as ready, every other state does not.
    pub fn scan_status(&self) -> Option<(bool, String)> {
        let (state, detail) = self.scan_status.lock().unwrap_or_else(|p| p.into_inner()).clone()?;
        Some((matches!(state, ScanStatus::Ready), detail))
    }

    /// Capture actual attachment age and writer generation under the same lock.
    pub async fn writable_link_snapshot(&self) -> Vec<(LinkKey, Instant)> {
        let mut links: Vec<_> = self
            .links
            .lock()
            .await
            .iter()
            .filter(|(_, link)| !link.tx.is_closed())
            .map(|(id, link)| (LinkKey { id: id.clone(), generation: link.generation }, link.since))
            .collect();
        links.sort_by(|(a, _), (b, _)| a.cmp(b));
        links
    }

    /// Watch the adapter forever: if the user turns Bluetooth off, wait; when it
    /// comes back, start scanning again without requiring an app restart.
    pub async fn maintain_scan(&self) {
        if let Ok(info) = self.adapter.adapter_info().await {
            let _ = self.events.send(BleEvent::Adapter(info));
        }

        let mut scanning = false;
        let mut scan_started = Instant::now();
        let mut delay = Duration::from_millis(400);

        loop {
            if self.stopping.load(Ordering::SeqCst) {
                // Shutdown owns the final stop_scan operation.
                return;
            }
            let state = self.radio_state().await;
            if self.stopping.load(Ordering::SeqCst) {
                return;
            }
            if scanning && !self.scan_alive.load(Ordering::SeqCst) {
                scanning = false;
                self.stop_scan_for_maintenance().await;
            }
            if matches!(state, CentralState::PoweredOff) {
                if scanning {
                    self.stop_scan_for_maintenance().await;
                    scanning = false;
                }
                self.scan_alive.store(false, Ordering::SeqCst);
                self.drop_all_links().await;
                self.publish_scan_status(ScanStatus::PoweredOff, radio_off_hint().into());
                tokio::time::sleep(Duration::from_secs(2)).await;
                delay = Duration::from_millis(400);
                continue;
            }

            if matches!(state, CentralState::PoweredOn) {
                self.radio_epoch.fetch_and(!1, Ordering::SeqCst);
            }
            if scanning {
                match next_scan_step(self.low_power.load(Ordering::SeqCst), scan_started.elapsed()) {
                    ScanStep::Keep(wait) => tokio::time::sleep(wait).await,
                    ScanStep::Rest(rest) => {
                        self.stop_scan_for_maintenance().await;
                        scanning = false;
                        trace!(rest_s = rest.as_secs(), "BLE scan resting");
                        tokio::time::sleep(rest).await;
                    }
                }
                continue;
            }

            let started = self.start_scan_now().await;
            if self.stopping.load(Ordering::SeqCst) {
                return;
            }
            match started {
                Ok(()) => {
                    scanning = true;
                    scan_started = Instant::now();
                    delay = Duration::from_millis(400);
                    self.publish_scan_status(ScanStatus::Ready, "BLE scan started for official service UUID".into());
                }
                Err(err) => {
                    scanning = false;
                    self.scan_alive.store(false, Ordering::SeqCst);
                    // Scan failure alone does not end an established GATT connection.
                    self.publish_scan_status(ScanStatus::Failed, explain_scan_error(&err));
                    if !is_retryable_scan_error(&err) {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    } else {
                        tokio::time::sleep(delay).await;
                        delay = (delay.saturating_mul(2)).min(Duration::from_secs(10));
                    }
                }
            }
        }
    }

    async fn drop_all_links(&self) {
        let mut links = self.links.lock().await;
        if self.stopping.load(Ordering::SeqCst) {
            return;
        }
        let epoch = self.radio_epoch.load(Ordering::SeqCst);
        if epoch & 1 == 0 {
            self.radio_epoch.store(epoch.wrapping_add(3), Ordering::SeqCst);
        }
        let mut history = self.observed_addresses.lock().await;
        for id in links.keys() {
            history.observe(id);
        }
        // Publish each removal while the links lock still excludes a
        // replacement for the same address; see `drop_silent_links`.
        for (id, _) in links.drain() {
            let _ = self.events.send(BleEvent::Disconnected(id));
        }
    }

    pub async fn pump(&self) -> Result<(), String> {
        let mut last_census = Instant::now() - Duration::from_secs(10);
        let mut deaf = DeafWatch::default();
        loop {
            tokio::time::sleep(Duration::from_millis(800)).await;
            if self.stopping.load(Ordering::SeqCst) {
                return Ok(());
            }
            let peripherals = match self.adapter.peripherals().await {
                Ok(list) => list,
                Err(err) => {
                    warn!("peripheral list: {err}");
                    self.scan_alive.store(false, Ordering::SeqCst);
                    continue;
                }
            };
            if last_census.elapsed() >= CENSUS_EVERY {
                last_census = Instant::now();
                let report = self.census(&peripherals).await;
                debug!(ads = report.ads_seen, bitchat = report.bitchat.len(), links = report.links.len(), "BLE census");
                match deaf.check(report.scanning, report.ads_seen, Instant::now()) {
                    DeafStep::Fine => {}
                    DeafStep::RestartScan => {
                        warn!("BLE scan hears no devices at all; restarting it");
                        self.scan_alive.store(false, Ordering::SeqCst);
                    }
                    DeafStep::Warn => {
                        warn!("BLE scan still hears no devices after a restart; telling the user");
                        let _ = self.events.send(BleEvent::NeedsReset(DEAF_HINT.into()));
                    }
                }
                let _ = self.events.send(BleEvent::Report(report));
                self.drop_silent_links().await;
            }
            for p in peripherals {
                if self.stopping.load(Ordering::SeqCst) {
                    return Ok(());
                }
                let id = p.id().to_string();
                if self.writers.lock().await.contains(&id) || self.unsettled_addresses.lock().await.contains(&id) {
                    continue;
                }
                // Peripheral IDs are platform-specific. Match inbound writers
                // by the phone's Bluetooth address in both backends.
                let address = p.address().to_string();
                {
                    // A live inbound writer can substitute for an outbound
                    // attachment only on the same adapter and for its observed
                    // address. Read its current announce capacity each time.
                    let links = self.links.lock().await;
                    let addressed = links.iter().any(|(link_id, link)| {
                        link.is_writable()
                            && link.limit.accepts_announce()
                            && writer::inbound_address(link_id)
                                .is_some_and(|suffix| suffix.eq_ignore_ascii_case(&address))
                            && writer::same_adapter(&id, link)
                    });
                    if addressed
                        || links.contains_key(&id)
                        || links.get(&format!("in:{id}")).is_some_and(|link| {
                            link.is_writable() && link.limit.accepts_announce() && writer::same_adapter(&id, link)
                        })
                    {
                        continue;
                    }
                }
                if self.inflight.lock().await.contains(&id) {
                    continue;
                }
                if !self.backoff.lock().await.ready(&id, Instant::now()) {
                    continue;
                }
                {
                    let links = self.links.lock().await;
                    if !outbound_attach_fits(links.keys(), self.inflight.lock().await.len()) {
                        continue;
                    }
                }
                let props = p.properties().await.ok().flatten();
                let name = props.as_ref().and_then(|pr| pr.local_name.clone()).unwrap_or_else(|| id.clone());
                let wanted = self.service_uuids();
                if !advertisement_matches(props.as_ref(), &wanted) {
                    continue;
                }
                info!(%id, %name, "bitchat advertisement matched; attaching");
                let _ = self.events.send(BleEvent::PeerFound { id: id.clone(), name: name.clone() });
                if let Err(err) = self.attach(p.clone(), id.clone(), name).await {
                    let now = Instant::now();
                    let wait = if err.contains(gatt_probe::NO_SERVICE) {
                        self.backoff.lock().await.failed_without_service(&id, now)
                    } else if err.contains(gatt_probe::ACCESS_DENIED) {
                        if self.denials.lock().await.denied(&id, now) {
                            warn!("several phones refused access; telling the user");
                            let _ = self.events.send(BleEvent::Error(denials::HINT.into()));
                        }
                        self.backoff.lock().await.busy(&id, now)
                    } else {
                        let jammed = err.ends_with(LEFTOVER) && self.jammed.lock().await.denied(&id, now);
                        let stalled = err.contains("timed out")
                            && self.links.lock().await.is_empty()
                            && self.stalls.lock().await.denied(&id, now);
                        if jammed || stalled {
                            warn!(jammed, stalled, "phones in range connect but never answer; offering a reset");
                            let _ = self.events.send(BleEvent::NeedsReset(denials::STALL_HINT.into()));
                        }
                        self.backoff.lock().await.failed(&id, now)
                    };
                    info!(%id, %err, retry_in_s = wait.as_secs(), "attach failed; backing off");
                    if !is_expected_attach_error(&err) {
                        let _ = self.events.send(BleEvent::Error(err));
                    }
                    let _ = self.events.send(BleEvent::Disconnected(id));
                }
            }
        }
    }

    async fn attach(&self, peripheral: Peripheral, id: String, name: String) -> Result<(), String> {
        let attach = self.attach_gate.lock().await;
        if self.stopping.load(Ordering::SeqCst)
            || self.write_fence.is_closed()
            || self.writers.lock().await.contains(&id)
            || self.unsettled_addresses.lock().await.contains(&id)
        {
            return Ok(());
        }
        {
            let mut inflight = self.inflight.lock().await;
            if !inflight.insert(id.clone()) {
                return Ok(());
            }
        }
        self.observed_addresses.lock().await.observe(&id);
        // A phone that connected in to our GATT server also shows connected,
        // so this only means something when the attach then times out.
        let held = until_stopping(&self.stop_signal, peripheral.is_connected()).await;
        let Some(held) = held else {
            self.inflight.lock().await.remove(&id);
            return Ok(());
        };
        let result = self.attach_inner(peripheral.clone(), id.clone(), name).await;
        if result.is_err() {
            // Hand cleanup its own address reservation before releasing the
            // attach gate. Other phones can attach while it disconnects.
            let inflight = self.inflight.clone();
            let failed = self.shutdown_cleanup_failed.clone();
            let links = self.links.clone();
            let fence = self.write_fence.clone();
            let cleanup_id = id.clone();
            let unknown = self.native_operation_unknown.clone();
            let unsettled = self.unsettled_addresses.clone();
            failed.lock().await.observe(&id);
            tokio::spawn(async move {
                // A phone subscribed to our server owns the same connection;
                // BlueZ's Device1.Disconnect would end its inbound session
                // with ours. Shutdown keeps the full disconnect, since the
                // whole link table is being released.
                let owned_by_inbound = !fence.is_closed() && {
                    let links = links.lock().await;
                    inbound_link_owns(&links, &cleanup_id)
                };
                let result = if owned_by_inbound {
                    info!(id = %cleanup_id, "inbound link owns the device; leaving the connection to it");
                    Ok(Ok(()))
                } else {
                    tokio::time::timeout(NATIVE_DISCONNECT, peripheral.disconnect()).await
                };
                match result {
                    Ok(Ok(())) => {
                        failed.lock().await.forget(&cleanup_id);
                    }
                    result => {
                        if result.is_err() {
                            unknown.store(true, Ordering::SeqCst);
                            unsettled.lock().await.insert(cleanup_id.clone());
                        }
                        warn!(id = %cleanup_id, ?result, "attach disconnect did not complete successfully");
                    }
                }
                inflight.lock().await.remove(&cleanup_id);
            });
        } else {
            self.inflight.lock().await.remove(&id);
        }
        drop(attach);
        if self.stopping.load(Ordering::SeqCst) {
            return Ok(());
        }
        let held = held.unwrap_or(false);
        result.map_err(|err| if held && err.contains("timed out") { format!("{err}{LEFTOVER}") } else { err })
    }

    /// The Windows limit for one attach: the GATT session query is a
    /// blocking native call, so it runs through the tracker; elsewhere the
    /// constructor owns its own bounded queries.
    async fn link_limit(&self, id: &str, fast_only: bool, service_uuid: Uuid) -> Result<LinkLimit, String> {
        #[cfg(windows)]
        {
            let _ = service_uuid;
            Ok(LinkLimit::from_source(self.tracked_session(id).await?, fast_only))
        }
        #[cfg(not(windows))]
        LinkLimit::open(id, fast_only, service_uuid).await
    }

    /// The Windows GATT session query, tracked: a timed-out wait reserves
    /// the address only until the query thread returns, and never latches
    /// the owner for its lifetime. A thread that failed outright
    /// quarantines nothing.
    #[cfg(windows)]
    async fn tracked_session(&self, id: &str) -> Result<Option<crate::link_limit::Source>, String> {
        let Some(address) = crate::link_limit::parse_address(id) else {
            return Ok(None);
        };
        let task = self.native_tasks.spawn(move || crate::link_limit::Source::open(address));
        match task.wait(SESSION_QUERY_BOUND).await {
            crate::native_tasks::NativeWait::Settled(outcome) => match &*outcome {
                crate::native_tasks::NativeOutcome::Done(source) => Ok(source.clone()),
                crate::native_tasks::NativeOutcome::Panic(err) => {
                    Err(format!("native GATT session query failed: {err}"))
                }
            },
            crate::native_tasks::NativeWait::TimedOut => {
                {
                    let mut unsettled = self.unsettled_addresses.lock().await;
                    update_session_reservation(&mut unsettled, id, false);
                }
                let unsettled = self.unsettled_addresses.clone();
                let waiter = task.clone();
                let reserved = id.to_owned();
                tokio::spawn(async move {
                    waiter.settled().await;
                    let mut unsettled = unsettled.lock().await;
                    update_session_reservation(&mut unsettled, &reserved, true);
                });
                Err("native GATT session query timed out".into())
            }
        }
    }

    /// Quarantine evidence for a dropped async native future: no pinned
    /// backend offers a settlement signal for it — WinRT cancels a dropped
    /// `IAsyncOperation` without acknowledgment and btleplug keeps no
    /// per-operation handle to query, and on BlueZ dropping the future only
    /// discards the D-Bus reply while the daemon may still be processing
    /// the call — so the latch lasts for this radio owner's lifetime, and a
    /// later connect or disconnect on the same device proves only itself,
    /// never the earlier operation. A blocking call registered in
    /// `native_tasks` is different: the tracker knows when its thread
    /// returned, so it counts only until then. The designed recovery is a
    /// radio cycle: a fresh `BleCentral` starts with an empty quarantine
    /// (see `NeedsReset`).
    fn note_cancelled_attach(&self) {
        self.native_operation_unknown.store(true, Ordering::SeqCst);
    }

    async fn attach_inner(&self, peripheral: Peripheral, id: String, name: String) -> Result<(), String> {
        let epoch = self.radio_epoch.load(Ordering::SeqCst);
        if epoch & 1 != 0 {
            return Ok(());
        }
        let native = AtomicBool::new(false);
        let link = BtleplugGatt::new(peripheral.clone());
        let prepared = until_stopping(&self.stop_signal, attach::prepare_attach(&link, &id, &name, &native)).await;
        // A dropped future leaves a native operation unacknowledged; a later
        // OS census cannot settle it.
        if native.load(Ordering::SeqCst) {
            self.note_cancelled_attach();
            self.unsettled_addresses.lock().await.insert(id.clone());
            return Err(match prepared {
                Some(Err(err)) => err,
                _ => format!("{name}: native attach did not settle"),
            });
        }
        let (characteristic, notifications) = match prepared {
            Some(found) => found?,
            None => return Err(format!("{name}: shutting down")),
        };
        // On Windows the GATT session query is a blocking native call: the
        // tracker keeps it registered until its thread returns, so a
        // timed-out wait never reports successful release.
        let fast_only = !characteristic.properties.contains(CharPropFlags::WRITE)
            && characteristic.properties.contains(CharPropFlags::WRITE_WITHOUT_RESPONSE);
        let limit = Arc::new(self.link_limit(&id, fast_only, characteristic.service_uuid).await?);
        // A command-only link that cannot carry a mesh announce would publish a
        // writer the planner can never use, and the published address blocks a
        // fresh attach. Refuse it on every platform.
        if fast_only && !limit.accepts_announce() {
            return Err(format!("{name}: write-command capacity cannot carry a mesh announce"));
        }
        let heard = Arc::new(Heard::new());
        if self.stopping.load(Ordering::SeqCst) {
            return Err(format!("{name}: shutting down"));
        }
        let characteristic_uuid = characteristic.uuid;
        let ctx = WriterCtx {
            links: self.links.clone(),
            backoff: self.backoff.clone(),
            events: self.events.clone(),
            write_fence: self.write_fence.clone(),
            writers: self.writers.clone(),
            shutdown_cleanup_failed: self.shutdown_cleanup_failed.clone(),
            native_operation_unknown: self.native_operation_unknown.clone(),
            unsettled_addresses: self.unsettled_addresses.clone(),
            stop: self.stop_signal.subscribe(),
        };
        {
            // The reservation and the link entry change together; the tables
            // are taken in the crate's lock order (links, then writers) so
            // this insert cannot deadlock against the publication prologue,
            // which holds links while it checks the reservations.
            let (mut links, mut writers) = writer::lock_links_and_writers(&self.links, &self.writers).await;
            if self.stopping.load(Ordering::SeqCst) || self.write_fence.is_closed() {
                return Err(format!("{name}: shutting down"));
            }
            if self.radio_epoch.load(Ordering::SeqCst) != epoch {
                return Err(format!("{name}: radio power changed during attach"));
            }
            writers.insert(id.clone());
            let tx = writer::spawn(id.clone(), peripheral.clone(), characteristic, limit.clone(), ctx);
            let link = Link::outbound(tx, limit, heard.clone());
            let generation = link.generation();
            links.insert(id.clone(), link);
            let _ = self.events.send(BleEvent::Connected { id: id.clone(), name, generation });
        }
        self.backoff.lock().await.succeeded(&id);
        self.denials.lock().await.linked();
        self.stalls.lock().await.linked();
        self.jammed.lock().await.linked();
        {
            let events = self.events.clone();
            let links = self.links.clone();
            let stopping = self.stop_signal.clone();
            #[cfg(windows)]
            let notifications = {
                let (links, id, heard) = (links.clone(), id.clone(), heard.clone());
                while_connected(notifications, move || {
                    let (links, id, heard, peripheral) = (links.clone(), id.clone(), heard.clone(), peripheral.clone());
                    async move {
                        let status = peripheral.is_connected().await;
                        let links = links.lock().await;
                        if !links.get(&id).and_then(|link| link.heard.as_ref()).is_some_and(|h| Arc::ptr_eq(h, &heard))
                        {
                            return Ok(false);
                        }
                        status
                    }
                })
            };
            let mut notifications = notifications;
            tokio::spawn(async move {
                let mut assembler = NotificationStreamAssembler::new();
                while let Some(n) = until_stopping(&stopping, notifications.next()).await.flatten() {
                    if n.uuid != characteristic_uuid {
                        continue;
                    }
                    let current = links.lock().await;
                    let Some(link) =
                        current.get(&id).filter(|link| link.heard.as_ref().is_some_and(|h| Arc::ptr_eq(h, &heard)))
                    else {
                        break;
                    };
                    heard.touch();
                    for data in assembler.append(&n.value).frames {
                        debug!(from = %id, bytes = data.len(), "assembled mesh frame");
                        let _ =
                            events.send(BleEvent::Frame { from: id.clone(), generation: Some(link.generation), data });
                    }
                }
                let mut current = links.lock().await;
                if current.get(&id).and_then(|link| link.heard.as_ref()).is_some_and(|h| Arc::ptr_eq(h, &heard)) {
                    current.remove(&id);
                    let _ = events.send(BleEvent::Disconnected(id));
                }
            });
        }
        Ok(())
    }

    pub async fn link_targets(&self) -> Vec<LinkTarget> {
        let snapshot: Vec<_> = self
            .links
            .lock()
            .await
            .iter()
            .filter(|(_, link)| !link.tx.is_closed())
            .map(|(id, link)| (LinkKey { id: id.clone(), generation: link.generation }, link.limit.clone()))
            .collect();
        let mut targets: Vec<_> = snapshot
            .into_iter()
            .map(|(key, limit)| {
                let packet_capacity = limit.packet_capacity();
                LinkTarget {
                    key,
                    write_limit: packet_capacity.or_else(|| limit.stream_limit()),
                    packet_capacity,
                    long_write: limit.long_writes(),
                }
            })
            .collect();
        targets.sort_by(|a, b| a.key.cmp(&b.key));
        targets
    }

    async fn link_writers(
        &self,
        frame_bytes: usize,
        skip: &[String],
        targets: Option<&[LinkKey]>,
    ) -> Vec<(LinkKey, mpsc::Sender<WriteFrame>)> {
        let snapshot: Vec<_> = self
            .links
            .lock()
            .await
            .iter()
            .filter(|(id, link)| {
                !skip.contains(id)
                    && targets.is_none_or(|targets| {
                        targets.iter().any(|key| key.id.as_str() == id.as_str() && key.generation == link.generation)
                    })
            })
            .map(|(id, link)| {
                (LinkKey { id: id.clone(), generation: link.generation }, link.tx.clone(), link.limit.clone())
            })
            .collect();
        let mut writers: Vec<_> = snapshot
            .into_iter()
            .filter(|(_, _, limit)| limit.accepts_frame(frame_bytes))
            .map(|(key, tx, _)| (key, tx))
            .collect();
        writers.sort_by(|(a, _), (b, _)| a.cmp(b));
        writers
    }

    async fn count_queued(&self, key: &LinkKey, size: usize) {
        if let Some(link) = self.links.lock().await.get_mut(&key.id).filter(|l| l.generation == key.generation) {
            link.frames_out += 1;
            link.bytes_out += size as u64;
        }
    }

    /// Collect local write/notify results on the exact link generations used.
    /// A queued frame without a positive result remains uncertain.
    pub async fn broadcast_tracked(&self, frame: &[u8], skip: &[String]) -> Vec<LinkHandoff> {
        self.broadcast_tracked_on(frame, skip, None).await
    }

    /// Dispatch only to the generations selected for a packet's frame plan.
    pub async fn broadcast_tracked_on(
        &self,
        frame: &[u8],
        skip: &[String],
        targets: Option<&[LinkKey]>,
    ) -> Vec<LinkHandoff> {
        self.broadcast_tracked_with_preference(frame, skip, targets, false).await
    }

    /// As for a tracked send, preferring a peer-acknowledged ATT write on
    /// central links that advertise the capability.
    pub async fn broadcast_tracked_acknowledged_on(
        &self,
        frame: &[u8],
        skip: &[String],
        targets: Option<&[LinkKey]>,
    ) -> Vec<LinkHandoff> {
        self.broadcast_tracked_with_preference(frame, skip, targets, true).await
    }

    async fn broadcast_tracked_with_preference(
        &self,
        frame: &[u8],
        skip: &[String],
        targets: Option<&[LinkKey]>,
        prefer_response: bool,
    ) -> Vec<LinkHandoff> {
        let writers = self.link_writers(frame.len(), skip, targets).await;
        let results = futures::future::join_all(writers.into_iter().map(|(link, tx)| async move {
            let deadline = tokio::time::Instant::now() + LINK_STALL;
            let (mut write, mut receipt, admission) = WriteFrame::tracked_until(frame.to_vec(), deadline);
            write.prefer_response = prefer_response;
            if tx.send_timeout(write, deadline.saturating_duration_since(tokio::time::Instant::now())).await.is_err() {
                return None;
            }
            self.count_queued(&link, frame.len()).await;
            let result = tokio::select! {
                biased;
                result = &mut receipt => result.ok(),
                _ = tokio::time::sleep_until(deadline) => receipt.try_recv().ok(),
            };
            match result {
                // No handoff entry: the frame was refused without a native
                // call, so the caller keeps its retry.
                Some(receipt) if receipt.result == crate::write_frame::WriteResult::Refused => None,
                Some(receipt) => Some(LinkHandoff { link, handed_off: handoff_on_time(&receipt, deadline) }),
                None if admission.cancel_before_start() => None,
                None => Some(LinkHandoff { link, handed_off: false }),
            }
        }))
        .await;
        results.into_iter().flatten().collect()
    }

    /// Queue a frame on every live link not in `skip` and count admissions.
    pub async fn broadcast(&self, frame: &[u8], skip: &[String]) -> Result<usize, String> {
        self.broadcast_on(frame, skip, None).await
    }

    pub async fn broadcast_on(
        &self,
        frame: &[u8],
        skip: &[String],
        targets: Option<&[LinkKey]>,
    ) -> Result<usize, String> {
        let deadline = tokio::time::Instant::now() + LINK_STALL;
        let writers = self.link_writers(frame.len(), skip, targets).await;
        let results = futures::future::join_all(writers.into_iter().map(|(link, tx)| async move {
            match tx
                .send_timeout(
                    WriteFrame::untracked(frame.to_vec()),
                    deadline.saturating_duration_since(tokio::time::Instant::now()),
                )
                .await
            {
                Ok(()) => {
                    self.count_queued(&link, frame.len()).await;
                    true
                }
                Err(tokio::sync::mpsc::error::SendTimeoutError::Timeout(_)) => {
                    warn!(id = %link.id, "link stalled; frame dropped");
                    false
                }
                Err(tokio::sync::mpsc::error::SendTimeoutError::Closed(_)) => false,
            }
        }))
        .await;
        Ok(results.into_iter().filter(|queued| *queued).count())
    }

    /// The smallest negotiated single-write size across live links, so
    /// fragments can be cut to fit one radio packet. None until known.
    pub async fn write_limit(&self) -> Option<usize> {
        self.links.lock().await.values().filter_map(|l| l.limit.max_write()).min()
    }

    pub async fn connected_count(&self) -> usize {
        self.links.lock().await.len()
    }

    /// Drop an outbound link; the scan loop may reattach after the usual
    /// cooldown. Phones connected in cannot be dropped from our side.
    pub async fn disconnect(&self, id: &str) -> bool {
        if id.starts_with("in:") {
            return false;
        }
        let dropped = {
            let mut links = self.links.lock().await;
            // Publish the removal while the links lock still excludes a
            // replacement for the same address; see `drop_silent_links`.
            let dropped = links.remove(id).is_some();
            if dropped {
                let _ = self.events.send(BleEvent::Disconnected(id.to_string()));
            }
            dropped
        };
        if !dropped {
            return false;
        }
        self.backoff.lock().await.dropped(id, Instant::now());
        info!(%id, "BLE link dropped on request");
        true
    }

    /// Drop links the phone stopped sending on (see [`SILENT_LINK`]).
    /// Outbound writers then disconnect, and the phone is retried after
    /// [`SILENT_COOLDOWN`]. A phone connected in stays subscribed as far as
    /// Windows knows, but leaving its link would block an outbound attach
    /// to the same address forever; it comes back if it writes again.
    async fn drop_silent_links(&self) {
        let silent = {
            let mut links = self.links.lock().await;
            if self.stopping.load(Ordering::SeqCst) {
                return;
            }
            let mut history = self.observed_addresses.lock().await;
            publish_silent_removals(&mut links, &mut history, &self.events)
        };
        // Only logging and cooldown follow: the departure event was already
        // published once per removal under the links lock.
        let now = Instant::now();
        for (id, quiet) in silent {
            if id.starts_with("in:") {
                info!(%id, quiet_s = quiet.as_secs(), "phone connected in went silent; dropping its link");
            } else {
                self.backoff.lock().await.hold(&id, now, SILENT_COOLDOWN);
                info!(%id, quiet_s = quiet.as_secs(), "BLE link went silent; dropping it");
            }
        }
    }

    /// Retire only the exact old generation, and only while the replacement
    /// generation still exists. A delayed duplicate decision cannot remove
    /// a reconnected address or leave the peer without its surviving link.
    pub async fn retire_duplicate_if_current(&self, old: &LinkKey, replacement: &LinkKey) -> bool {
        let mut links = self.links.lock().await;
        if self.stopping.load(Ordering::SeqCst) || !duplicate_is_current(&links, old, replacement) {
            return false;
        }
        links.remove(&old.id);
        self.backoff.lock().await.hold(&old.id, Instant::now(), DUPLICATE_HOLD);
        let _ = self.events.send(BleEvent::Disconnected(old.id.clone()));
        true
    }

    /// Release the radio before the process exits or the radio is reset:
    /// stop scanning and advertising, drop the GATT server and close our
    /// links. Windows may still keep a phone's connection open afterwards;
    /// the log line counts those, since they jam the next run.
    /// Preserve the completeness of the OS census for desktop recovery.
    pub async fn shutdown(&self, saved_peers: Vec<String>) -> ShutdownReport {
        let progress = Arc::new(std::sync::Mutex::new(Vec::new()));
        // The fallback census candidates are known before the timed block:
        // begin_shutdown makes no native call.
        let mut candidates = self.begin_shutdown().await;
        candidates.extend(saved_peers.into_iter().map(|id| format!("in:{id}")));
        candidates.extend(self.observed_addresses.lock().await.addresses.iter().cloned());
        match tokio::time::timeout(DESKTOP_SHUTDOWN_TIMEOUT, async {
            // A write permit held past this bound must not consume the
            // whole deadline: the scan stop lives in the report, and the
            // report marks its own census and release evidence incomplete
            // when native writes never settle.
            let _ = tokio::time::timeout(SHUTDOWN_DISCONNECT, self.write_fence.wait_settled()).await;
            self.shutdown_report(false, candidates.clone(), progress.clone()).await
        })
        .await
        {
            Ok(report) => report,
            Err(_) => {
                warn!("BLE desktop shutdown timed out without a complete OS census");
                let mut held = progress.lock().unwrap_or_else(|p| p.into_inner()).clone();
                held.sort_unstable();
                held.dedup();
                let unknown = census_unknown_candidates(&candidates, &held);
                ShutdownReport {
                    radio_released: false,
                    os_held_links: held,
                    os_disconnected_links: Vec::new(),
                    os_unknown_links: unknown,
                    os_held_links_known: false,
                }
            }
        }
    }

    async fn shutdown_report(
        &self,
        wait_for_writers: bool,
        observed_ids: Vec<String>,
        #[cfg_attr(not(windows), allow(unused_variables))] progress: Arc<std::sync::Mutex<Vec<String>>>,
    ) -> ShutdownReport {
        self.scan_alive.store(false, Ordering::SeqCst);
        let scan_stopped = tokio::time::timeout(SHUTDOWN_DISCONNECT, async {
            let mut scan_owned = self.scan_owned.lock().await;
            self.stop_owned_scan(&mut scan_owned).await
        })
        .await
        .unwrap_or(false);
        // The gate is held by a start that may be waiting on a stalled
        // native startup. Acquiring it is bounded: when it cannot be
        // acquired, the shutdown proceeds with the startup unsettled and
        // the report stays conservative.
        #[cfg(any(windows, target_os = "linux"))]
        let startup_gate = match tokio::time::timeout(SHUTDOWN_DISCONNECT, self.peripheral_gate.lock()).await {
            Ok(gate) => Some(gate),
            Err(_) => {
                warn!("peripheral startup still holds its gate; the shutdown report stays conservative");
                // The registered startup would otherwise never be settled:
                // one detached attempt waits for the gate and runs the
                // same bounded settlement, which shuts a late server down
                // behind the closed write fence. This report stays
                // conservative regardless of how that attempt ends.
                #[cfg(windows)]
                crate::peripheral::settle_startup_detached(
                    self.peripheral_gate.clone(),
                    self.peripheral_startup.clone(),
                    self.write_fence.clone(),
                    self.native_operation_unknown.clone(),
                    self.server.clone(),
                );
                None
            }
        };
        #[cfg(windows)]
        let startup_settled = match startup_gate.as_ref() {
            Some(_) => match self.finish_windows_startup().await {
                Ok(()) => true,
                Err(err) => {
                    warn!(%err, "could not confirm Windows peripheral startup settled");
                    false
                }
            },
            None => false,
        };
        let mut observed_ids = observed_ids;
        #[cfg(any(windows, target_os = "linux"))]
        let server = self.server.lock().unwrap_or_else(|p| p.into_inner()).take();
        #[cfg(any(windows, target_os = "linux"))]
        let advertised = server.is_some();
        #[cfg(target_os = "linux")]
        let notification_adapter = {
            let mut adapter = self.notification_adapter.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(server) = server.as_ref() {
                *adapter = Some(server.adapter());
            }
            adapter.clone()
        };
        #[cfg(target_os = "linux")]
        let (peripheral_released, subscribers, census_overflow) = {
            let mut cleanup = self.peripheral_shutdown.lock().await;
            if let Some(server) = server {
                let (finished, result) = watch::channel(None);
                *cleanup = Some(result);
                tokio::spawn(async move { finished.send_replace(Some(server.shutdown().await)) });
            }
            match cleanup.as_mut() {
                // BlueR confirms local teardown only: a settled shutdown
                // result proves the local teardown completed, while the
                // daemon acknowledgement stays unexposed and the observed
                // addresses are kept, including on repeated shutdown
                // reports. A supervisor join error or a stop that has not
                // settled leaves the release unconfirmed.
                Some(result) => match settle_shutdown(result, wait_for_writers).await {
                    Some(shutdown) => (shutdown.tasks_settled, shutdown.addresses, shutdown.census_incomplete),
                    None => (false, Vec::new(), false),
                },
                None => (true, Vec::new(), false),
            }
        };
        #[cfg(windows)]
        let peripheral_released = {
            let mut cleanup = self.peripheral_shutdown.lock().await;
            if let Some(server) = server {
                let (finished, result) = watch::channel(None);
                *cleanup = Some(result);
                tokio::spawn(async move { finished.send_replace(Some(server.shutdown().await)) });
            }
            match cleanup.as_mut() {
                Some(result) => settle_shutdown(result, wait_for_writers).await.unwrap_or(false),
                None => startup_settled,
            }
        };
        #[cfg(not(any(windows, target_os = "linux")))]
        let peripheral_released = true;
        #[cfg(not(any(windows, target_os = "linux")))]
        let advertised = false;
        // Attach preparation has been notified already; finish its cleanup
        // before draining the published links. Advertising and scanning do
        // not have to wait for that phone's native disconnect.
        let _attach = self.attach_gate.lock().await;
        // Record candidates before removing their only live registry entry.
        // No await separates publication of the history from the drain.
        let (ids, history_incomplete) = {
            let mut links = self.links.lock().await;
            let mut history = self.observed_addresses.lock().await;
            let ids: Vec<String> = links.keys().cloned().collect();
            for id in &ids {
                history.observe(id);
            }
            observed_ids.extend(history.addresses.iter().cloned());
            links.clear();
            (ids, history.incomplete)
        };
        // Only the writer owns disconnect, even for a retired link. Do not
        // issue a second native disconnect from the desktop reset path.
        let wait = async {
            while !self.writers.lock().await.is_empty() || !self.inflight.lock().await.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let writers_finished = if wait_for_writers {
            wait.await;
            true
        } else {
            tokio::time::timeout(WRITER_SETTLE, wait).await.is_ok()
        };
        let (disconnected, cleanup_incomplete) = {
            let failed = self.shutdown_cleanup_failed.lock().await;
            #[cfg(any(windows, target_os = "linux"))]
            observed_ids.extend(failed.addresses.iter().cloned());
            (writers_finished && failed.confirmed_empty(), failed.incomplete)
        };
        if !disconnected {
            warn!("could not confirm every BLE disconnect completed");
        }
        let links = ids.len();
        #[cfg(target_os = "linux")]
        {
            let mut history = self.observed_addresses.lock().await;
            for id in &subscribers {
                history.observe(id);
            }
            // An omitted peer was never queried, so its connection state is
            // not evidence of anything; keep every later census incomplete
            // for the radio owner's lifetime.
            if census_overflow {
                history.incomplete = true;
            }
        }
        #[cfg(target_os = "linux")]
        let history_incomplete = history_incomplete || self.observed_addresses.lock().await.incomplete;
        #[cfg(target_os = "linux")]
        observed_ids.extend(ids.into_iter().chain(subscribers));
        #[cfg(target_os = "linux")]
        let (held, held_known, mut disconnected_links, mut unknown_links) = {
            let has_notification_adapter = notification_adapter.is_some();
            let inbound = match notification_adapter {
                Some(adapter) => crate::bluez_server::connected_subscribers(&adapter, &observed_ids, &progress).await,
                None => Vec::new(),
            };
            // A saved address can be held by any adapter in the system: the
            // OS census asks every present adapter, so one adapter's
            // negative is never the whole answer.
            let outbound = linux_held_outbound(&observed_ids, has_notification_adapter, &progress).await;
            merge_held_observations(inbound, outbound)
        };
        #[cfg(windows)]
        let (held, held_known, mut disconnected_links, mut unknown_links) = {
            observed_ids.extend(ids);
            observed_ids.sort_unstable();
            observed_ids.dedup();
            tokio::task::spawn_blocking(move || held_by_os(&observed_ids, &progress))
                .await
                .unwrap_or_else(|_| (Vec::new(), false, Vec::new(), Vec::new()))
        };
        #[cfg(not(any(windows, target_os = "linux")))]
        let (held, held_known, disconnected_links, unknown_links) = (
            Vec::<String>::new(),
            ids.is_empty() && observed_ids.is_empty(),
            Vec::<String>::new(),
            Vec::<String>::new(),
        );
        let native_settled = !self.native_operation_unknown.load(Ordering::SeqCst)
            && self.write_fence.is_settled()
            && self.native_tasks.outstanding() == 0;
        // Confirmed negatives only count once every native operation that
        // could still change the census has settled; the same settlement
        // gate applies on Windows and Linux.
        #[cfg(any(windows, target_os = "linux"))]
        if !native_settled || !peripheral_released || !writers_finished || !disconnected || cleanup_incomplete {
            veto_census_negatives(&mut disconnected_links, &mut unknown_links);
        }
        // A native operation can still change the census after a query returns.
        let held_known = held_known
            && peripheral_released
            && writers_finished
            && native_settled
            && !history_incomplete
            && !cleanup_incomplete;
        let held_known = held_known && disconnected;
        let released = scan_stopped && peripheral_released && disconnected && native_settled;
        // A startup that still holds its gate may install or hold a server
        // after this report, so an unacquired gate is never a release.
        #[cfg(any(windows, target_os = "linux"))]
        let released = released && startup_gate.is_some();
        info!(
            advertised,
            links,
            radio_released = released,
            observed_held = held.len(),
            os_held_links_known = held_known,
            "BLE shutdown report"
        );
        ShutdownReport {
            radio_released: released,
            os_held_links: held,
            os_disconnected_links: disconnected_links,
            os_unknown_links: unknown_links,
            os_held_links_known: held_known,
        }
    }

    /// Headless shutdown fences native writes before releasing the links.
    /// The process supervisor bounds this wait; if a native call stalls, the
    /// parent receives radio_released=false rather than a false success.
    pub async fn shutdown_headless(&self) -> ShutdownReport {
        let observed_ids = self.begin_shutdown().await;
        self.write_fence.wait_settled().await;
        // Wait for native writer ownership to end before the OS census;
        // the caller owns the overall deadline, including this wait.
        self.shutdown_report(true, observed_ids, Default::default()).await
    }

    async fn begin_shutdown(&self) -> Vec<String> {
        // Observe the published links before closing the fence and waking
        // their owners. They may disappear before native cleanup finishes.
        let links = self.links.lock().await;
        self.stopping.store(true, Ordering::SeqCst);
        self.write_fence.close();
        self.stop_signal.send_replace(true);
        let mut ids: Vec<_> = links.keys().cloned().collect();
        drop(links);
        ids.extend(self.writers.lock().await.iter().cloned());
        ids.extend(self.inflight.lock().await.iter().cloned());
        ids.extend(self.shutdown_cleanup_failed.lock().await.addresses.iter().cloned());
        ids.sort_unstable();
        ids.dedup();
        {
            let mut history = self.observed_addresses.lock().await;
            for id in &ids {
                history.observe(id);
            }
        }
        ids
    }

    /// Forget an attach backoff so the next scan pass tries the device.
    pub async fn retry_now(&self, id: &str) {
        self.backoff.lock().await.succeeded(id);
        info!(%id, "BLE attach retry requested");
    }

    async fn census(&self, peripherals: &[Peripheral]) -> RadioReport {
        let wanted = self.service_uuids();
        let mut report = RadioReport {
            scanning: self.scan_alive.load(Ordering::SeqCst),
            low_power: self.low_power.load(Ordering::SeqCst),
            ads_seen: peripherals.len(),
            max_links: MAX_LINKS,
            attaching: self.inflight.lock().await.len(),
            links: self.links.lock().await.iter().map(|(id, l)| l.entry(id)).collect(),
            bitchat: Vec::new(),
        };
        report.links.sort_by(|a, b| a.id.cmp(&b.id));
        let now = Instant::now();
        for p in peripherals {
            let id = p.id().to_string();
            let props = p.properties().await.ok().flatten();
            let name = props.as_ref().and_then(|pr| pr.local_name.clone());
            let rssi = props.as_ref().and_then(|pr| pr.rssi);
            if !advertisement_matches(props.as_ref(), &wanted) {
                trace!(%id, ?name, ?rssi, "advertisement (not bitchat)");
                continue;
            }
            debug!(%id, ?name, ?rssi, "bitchat advertisement");
            let linked = report.links.iter().any(|l| l.id == id || l.id == format!("in:{id}"));
            let retry_in = self.backoff.lock().await.wait(&id, now);
            report.bitchat.push(ScanEntry { id, name, rssi, linked, retry_in });
        }
        report.join_rssi();
        report
    }
}

/// btleplug's WinRT notification channel stays open across disconnects.
/// Check the same peripheral's connection status, which btleplug updates
/// from the native callback even after removing it from the adapter list.
#[cfg(any(windows, test))]
fn while_connected<E, F: Future<Output = Result<bool, E>> + Send>(
    notifications: crate::native::Notifications,
    mut connected: impl FnMut() -> F + Send + 'static,
) -> crate::native::Notifications {
    Box::pin(notifications.take_until(async move {
        let mut ticks = tokio::time::interval(Duration::from_secs(1));
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            if matches!(connected().await, Ok(false)) {
                break;
            }
        }
    }))
}

/// Windows GATT queries against a phone that stopped answering run ~30 s
/// each; attaches are serial, so one such phone would stall every other.
/// The links' phones the OS still reports connected: a connection outliving
/// litchat is what jams the next run.
#[cfg(windows)]
fn held_by_os(
    ids: &[String],
    progress: &std::sync::Mutex<Vec<String>>,
) -> (Vec<String>, bool, Vec<String>, Vec<String>) {
    let mut phones: Vec<&str> = ids.iter().map(|id| id.trim_start_matches("in:")).collect();
    phones.sort_unstable();
    phones.dedup();
    summarize_held(phones.into_iter().map(|id| {
        let connected = crate::radio::os_connected(id);
        if connected == Some(true) {
            progress.lock().unwrap_or_else(|p| p.into_inner()).push(id.to_owned());
        }
        (id.to_owned(), connected)
    }))
}

/// The ids the central adapter is asked about, and which of those have an
/// unknown adapter origin (`in:` without `in:bluez:`: a saved address could
/// sit on either adapter). Outbound ids are always this adapter's. Ids the
/// advertising adapter was asked about separately are skipped when this
/// adapter has no device object for them: an absent device cannot hold a
/// connection, so their answer comes from the other adapter alone.
#[cfg(target_os = "linux")]
fn central_adapter_query(ids: &[String], server_ids_covered: bool) -> (Vec<String>, HashSet<String>) {
    let mut wanted: Vec<String> = ids.iter().filter(|id| !id.starts_with("in:")).cloned().collect();
    let mut dual_origin: HashSet<String> = HashSet::new();
    for id in ids.iter().filter(|id| id.starts_with("in:") && !id.starts_with("in:bluez:")) {
        wanted.push(id.clone());
        if server_ids_covered {
            dual_origin.insert(id.clone());
        }
    }
    if !server_ids_covered {
        wanted.extend(ids.iter().filter(|id| id.starts_with("in:bluez:")).cloned());
    }
    wanted.sort_unstable();
    wanted.dedup();
    (wanted, dual_origin)
}

/// A device object this adapter does not have cannot be held by it, so the
/// absence counts as a negative answer for that adapter; a connected
/// query that failed or never answered stays unknown.
#[cfg(target_os = "linux")]
fn device_object_verdict(present: bool, connected: Option<bool>) -> Option<bool> {
    if present {
        connected
    } else {
        Some(false)
    }
}

/// Query every adapter present in the system for the connections it could
/// hold — not only the ones this run keeps a handle to: a saved peer can
/// be connected on a second adapter this run never opened. An address is
/// held when any present adapter reports a live connection; it is
/// disconnected only when every present adapter answered negative or has
/// no device object for it, and any other outcome is unknown.
#[cfg(target_os = "linux")]
async fn linux_held_outbound(
    ids: &[String],
    server_ids_covered: bool,
    progress: &std::sync::Mutex<Vec<String>>,
) -> Vec<(String, Option<bool>)> {
    const QUERY: Duration = Duration::from_millis(200);
    let (wanted, _covered_elsewhere) = central_adapter_query(ids, server_ids_covered);
    if wanted.is_empty() {
        return Vec::new();
    }
    let unknown = || wanted.iter().map(|id| (observation_address(id), None)).collect::<Vec<(String, Option<bool>)>>();
    let Ok(Ok(session)) = tokio::time::timeout(QUERY, bluer::Session::new()).await else {
        return unknown();
    };
    let Ok(Ok(names)) = tokio::time::timeout(QUERY, session.adapter_names()).await else {
        return unknown();
    };
    let mut observations = Vec::new();
    for name in &names {
        match session.adapter(name) {
            Ok(adapter) => observations.extend(query_adapter_observations(&adapter, &wanted, progress).await),
            Err(_) => observations.extend(unknown()),
        }
    }
    observations
}

/// One adapter's connection observations for the wanted ids. Addresses are
/// matched against the adapter's own device objects, so every id form
/// (bare address, `in:bluez:` prefix, a BlueZ device path) resolves on any
/// adapter.
#[cfg(target_os = "linux")]
async fn query_adapter_observations(
    adapter: &bluer::Adapter,
    wanted: &[String],
    progress: &std::sync::Mutex<Vec<String>>,
) -> Vec<(String, Option<bool>)> {
    const QUERY: Duration = Duration::from_millis(200);
    let Ok(Ok(addresses)) = tokio::time::timeout(QUERY, adapter.device_addresses()).await else {
        return wanted.iter().map(|id| (observation_address(id), None)).collect();
    };
    let held = &addresses.into_iter().collect::<HashSet<_>>();
    futures::future::join_all(wanted.iter().map(|id| {
        let address = observation_address(id);
        async move {
            let parsed = address.parse::<bluer::Address>().ok();
            let connected = match parsed {
                Some(address) if held.contains(&address) => {
                    let connected =
                        tokio::time::timeout(QUERY, async { adapter.device(address).ok()?.is_connected().await.ok() })
                            .await
                            .ok()
                            .flatten();
                    device_object_verdict(true, connected)
                }
                Some(_) => device_object_verdict(false, None),
                // An id whose address cannot be parsed cannot be asked.
                None => None,
            };
            if connected == Some(true) {
                progress.lock().unwrap_or_else(|p| p.into_inner()).push(address.clone());
            }
            (address, connected)
        }
    }))
    .await
}

/// Merge per-adapter connection observations for the same addresses: an
/// address is held when any adapter reports a live connection, and its
/// state is known only when every adapter that observed it answered
/// definitively. Addresses no adapter observed stay unknown.
#[cfg(target_os = "linux")]
fn observation_address(id: &str) -> String {
    let raw = id.strip_prefix("in:bluez:").or_else(|| id.strip_prefix("in:")).unwrap_or(id);
    raw.rsplit('/')
        .next()
        .and_then(|part| part.strip_prefix("dev_"))
        .map_or_else(|| raw.to_ascii_uppercase(), |part| part.replace('_', ":").to_ascii_uppercase())
}

#[cfg(target_os = "linux")]
fn merge_held_observations(
    first: Vec<(String, Option<bool>)>,
    second: Vec<(String, Option<bool>)>,
) -> (Vec<String>, bool, Vec<String>, Vec<String>) {
    let mut by_id: HashMap<String, (bool, bool)> = HashMap::new();
    for (id, connected) in first.into_iter().chain(second) {
        let entry = by_id.entry(observation_address(&id)).or_insert((false, true));
        match connected {
            Some(true) => entry.0 = true,
            Some(false) => {}
            None => entry.1 = false,
        }
    }
    let mut held: Vec<String> = by_id.iter().filter(|(_, (is_held, _))| *is_held).map(|(id, _)| id.clone()).collect();
    let known = by_id.values().all(|(_, known)| *known);
    held.sort_unstable();
    held.dedup();
    let mut disconnected: Vec<_> =
        by_id.iter().filter(|(_, (held, known))| !held && *known).map(|(id, _)| id.clone()).collect();
    // Neither held nor answered: the query failed or never ran, so the
    // address is neither held nor a confirmed negative.
    let mut unknown: Vec<_> =
        by_id.iter().filter(|(_, (held, known))| !held && !known).map(|(id, _)| id.clone()).collect();
    disconnected.sort_unstable();
    unknown.sort_unstable();
    (held, known, disconnected, unknown)
}

/// Retain positive observations without treating failed queries as a
/// negative. A query that answered `Some(false)` is a confirmed negative;
/// a failed or absent query stays unknown and is reported separately.
#[cfg(any(windows, test))]
pub(crate) fn summarize_held(
    observations: impl IntoIterator<Item = (String, Option<bool>)>,
) -> (Vec<String>, bool, Vec<String>, Vec<String>) {
    let mut held = Vec::new();
    let mut disconnected = Vec::new();
    let mut unknown = Vec::new();
    let mut known = true;
    for (id, connected) in observations {
        match connected {
            Some(true) => held.push(id),
            Some(false) => disconnected.push(id),
            None => {
                unknown.push(id);
                known = false;
            }
        }
    }
    held.sort_unstable();
    held.dedup();
    disconnected.sort_unstable();
    disconnected.dedup();
    unknown.sort_unstable();
    unknown.dedup();
    (held, known, disconnected, unknown)
}

/// Ownership after a scan start the backend rejected: a rejected start
/// registered no discovery owner, so only a prior owner (whose scan may
/// still be running) or a start with no verdict keeps the provisional owner.
fn scan_owner_after_start_failure(prior_owner: bool, err: &str) -> bool {
    prior_owner || !is_definitive_scan_rejection(err)
}

/// One bounded native scan start: `true` keeps the recorded owner, with
/// the verdict for the caller. A start whose reply never arrived may still
/// have started discovery, so its provisional owner stays and the verdict
/// is an error that says the start timed out — never a success.
async fn bounded_scan_start<E: ToString>(
    bound: Duration,
    prior_owner: bool,
    start: impl Future<Output = Result<(), E>>,
) -> (bool, Result<(), String>) {
    match tokio::time::timeout(bound, start).await {
        Ok(Ok(())) => (true, Ok(())),
        Ok(Err(msg)) if is_already_scanning(&msg.to_string()) => (true, Ok(())),
        Ok(Err(msg)) => {
            let msg = msg.to_string();
            (scan_owner_after_start_failure(prior_owner, &msg), Err(msg))
        }
        Err(_) => (true, Err(format!("BLE scan start did not settle within {bound:?}; it timed out"))),
    }
}

/// Whether a live inbound link already owns this device's connection: a
/// phone subscribed to our server on the same adapter and address, whose
/// session a native disconnect would tear down with ours.
fn inbound_link_owns(links: &HashMap<String, Link>, id: &str) -> bool {
    links.iter().any(|(link_id, link)| {
        link.is_writable()
            && writer::inbound_address(link_id).is_some_and(|address| writer::same_device_address(id, address))
            && writer::same_adapter(id, link)
    })
}

/// A session query whose thread outlived its wait keeps the address
/// reserved exactly while that thread may still be running.
#[cfg(any(windows, test))]
fn update_session_reservation(unsettled: &mut HashSet<String>, id: &str, thread_returned: bool) {
    if thread_returned {
        unsettled.remove(id);
    } else {
        unsettled.insert(id.to_owned());
    }
}

/// A settlement veto turns confirmed negatives into unknown addresses
/// (sorted, deduplicated): the evidence is withdrawn, not discarded, so
/// the app's save_report can retain every observed address — including a
/// peer first seen this run that appears in neither list.
#[cfg_attr(not(any(windows, target_os = "linux")), allow(dead_code))]
fn veto_census_negatives(disconnected: &mut Vec<String>, unknown: &mut Vec<String>) {
    unknown.append(disconnected);
    unknown.sort_unstable();
    unknown.dedup();
}

/// A census candidate in the report's address form.
#[cfg_attr(not(any(windows, target_os = "linux")), allow(dead_code))]
fn census_address(id: &str) -> String {
    #[cfg(target_os = "linux")]
    {
        observation_address(id)
    }
    #[cfg(not(target_os = "linux"))]
    {
        id.trim_start_matches("in:").to_owned()
    }
}

/// Every fallback census candidate the timed census never confirmed held.
/// The candidates are known even when the answers are not, so the app can
/// keep them quarantined for the next run.
#[cfg_attr(not(any(windows, target_os = "linux")), allow(dead_code))]
fn census_unknown_candidates(candidates: &[String], held: &[String]) -> Vec<String> {
    let mut unknown: Vec<String> =
        candidates.iter().map(|id| census_address(id)).filter(|address| !held.contains(address)).collect();
    unknown.sort_unstable();
    unknown.dedup();
    unknown
}

/// Waits for a spawned peripheral stop to record its outcome and returns it.
/// `None` means the stop has not settled: a later report reuses this record
/// instead of claiming release without a stop that finished.
async fn settle_shutdown<T: Clone>(result: &mut watch::Receiver<Option<T>>, wait_for_writers: bool) -> Option<T> {
    let wait = async { result.wait_for(Option::is_some).await.is_ok() };
    let settled = if wait_for_writers {
        wait.await
    } else {
        tokio::time::timeout(SHUTDOWN_DISCONNECT, wait).await.unwrap_or(false)
    };
    if settled {
        result.borrow_and_update().clone()
    } else {
        None
    }
}

#[cfg(test)]
mod shutdown_settle_tests {
    use super::settle_shutdown;

    #[tokio::test]
    async fn an_unsettled_peripheral_stop_stays_unconfirmed_and_a_later_report_reuses_it() {
        let (tx, mut rx) = tokio::sync::watch::channel(None::<bool>);
        assert_eq!(settle_shutdown(&mut rx, false).await, None);
        assert_eq!(settle_shutdown(&mut rx, false).await, None);
        tx.send_replace(Some(true));
        assert_eq!(settle_shutdown(&mut rx, false).await, Some(true));
    }

    #[tokio::test]
    async fn a_failed_peripheral_stop_reports_failure_not_release() {
        let (tx, mut rx) = tokio::sync::watch::channel(None::<bool>);
        tx.send_replace(Some(false));
        assert_eq!(settle_shutdown(&mut rx, false).await, Some(false));
    }
}

// A retained watch value also stops preparation that starts after shutdown
// was requested. Only pre-publication operations use this cancellation path.
async fn wait_for_stop(signal: &watch::Sender<bool>) {
    let mut receiver = signal.subscribe();
    let _ = receiver.wait_for(|stopping| *stopping).await;
}

async fn until_stopping<T>(signal: &watch::Sender<bool>, work: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        biased;
        _ = wait_for_stop(signal) => None,
        result = work => Some(result),
    }
}

fn duplicate_is_current(links: &HashMap<String, Link>, old: &LinkKey, replacement: &LinkKey) -> bool {
    old.id != replacement.id
        && !old.id.starts_with("in:")
        && !replacement.id.starts_with("in:")
        && links.get(&old.id).is_some_and(|link| link.generation == old.generation)
        && links
            .get(&replacement.id)
            .is_some_and(|link| link.generation == replacement.generation && !link.tx.is_closed())
}

/// One Windows advertising status read: `Some` carries the status line
/// while advertising, `None` marks a stopped advertisement, and the error
/// is a failed read.
#[cfg(windows)]
pub(crate) type AdvertisingStatusRead = Result<Option<&'static str>, String>;

/// Whether one more outbound attachment fits the budget. Only outbound
/// links consume it: inbound links are the phone's own connections to our
/// server and keep their own worker limits (the BlueZ notification cap,
/// the Windows notifier cap). In-flight attempts reserve their slot.
fn outbound_attach_fits<'a>(link_ids: impl IntoIterator<Item = &'a String>, inflight: usize) -> bool {
    let outbound = link_ids.into_iter().filter(|id| !id.starts_with("in:")).count();
    outbound < MAX_LINKS && inflight < MAX_INFLIGHT && outbound + inflight < MAX_LINKS
}

fn take_silent(links: &mut HashMap<String, Link>) -> Vec<(String, Duration)> {
    let found: Vec<(String, Duration)> = links
        .iter()
        .filter_map(|(id, l)| l.heard.as_ref().map(|h| (id.clone(), h.quiet_for())))
        .filter(|(_, quiet)| *quiet >= SILENT_LINK)
        .collect();
    for (id, _) in &found {
        links.remove(id);
    }
    found
}

/// Remove silent links and publish exactly one departure per removal while
/// the caller still holds the link table lock, so a replacement generation
/// is never ordered behind the retired link's event. The event carries no
/// generation, so a send reordered behind a fresh Connected would retire
/// the replacement's live binding.
fn publish_silent_removals(
    links: &mut HashMap<String, Link>,
    history: &mut AddressHistory,
    events: &broadcast::Sender<BleEvent>,
) -> Vec<(String, Duration)> {
    let silent = take_silent(links);
    for (id, _) in &silent {
        history.observe(id);
        let _ = events.send(BleEvent::Disconnected(id.clone()));
    }
    silent
}

/// A handoff counts against a link's deadline when the writer recorded it
/// before the deadline, not when the caller's poll happened to read it:
/// a receipt can be ready alongside its timer, so a frame finishing
/// just after the deadline would otherwise ride an on-time poll, and a frame
/// finishing before it stays on-time however late the read.
fn handoff_on_time(receipt: &crate::write_frame::WriteReceipt, deadline: tokio::time::Instant) -> bool {
    receipt.result == crate::write_frame::WriteResult::HandedOff && receipt.completed_at <= deadline
}

fn advertisement_matches(props: Option<&btleplug::api::PeripheralProperties>, wanted: &[Uuid]) -> bool {
    let Some(pr) = props else {
        return false;
    };
    pr.services.iter().any(|s| wanted.contains(s)) || pr.service_data.keys().any(|s| wanted.contains(s))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A live inbound link owns its device's connection, so a native
    /// disconnect from the failed-attach cleanup would tear the phone's
    /// inbound session down with ours.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_live_inbound_link_owns_its_device_but_a_closed_or_foreign_one_does_not() {
        let (tx, rx) = mpsc::channel(1);
        let mut link = Link::new(tx, Arc::new(LinkLimit::unknown()));
        link.inbound_adapter = Some("hci0".into());
        let mut links = HashMap::from([("in:bluez:AA:BB:CC:DD:EE:FF".to_string(), link)]);
        let id = "/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF";
        assert!(inbound_link_owns(&links, id));
        assert!(!inbound_link_owns(&links, "/org/bluez/hci0/dev_AA_BB_CC_DD_EE_00"));
        assert!(
            !inbound_link_owns(&links, "/org/bluez/hci1/dev_AA_BB_CC_DD_EE_FF"),
            "another adapter owns nothing here"
        );
        let (tx, rx2) = mpsc::channel(1);
        drop(rx2);
        links.insert("in:bluez:AA:BB:CC:DD:EE:00".to_string(), Link::new(tx, Arc::new(LinkLimit::unknown())));
        assert!(
            !inbound_link_owns(&links, "/org/bluez/hci0/dev_AA_BB_CC_DD_EE_00"),
            "a closed inbound link owns nothing"
        );
        drop(rx);
        assert!(!inbound_link_owns(&links, id), "a closed inbound link owns nothing");
        let (tx, _) = mpsc::channel(1);
        links.insert("AA:BB:CC:DD:EE:08".to_string(), Link::new(tx, Arc::new(LinkLimit::unknown())));
        assert!(!inbound_link_owns(&links, "AA:BB:CC:DD:EE:08"), "an outbound link is not an inbound owner");
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn a_live_inbound_link_owns_its_device_but_a_closed_or_foreign_one_does_not() {
        let (tx, rx) = mpsc::channel(1);
        let links =
            HashMap::from([("in:AA:BB:CC:DD:EE:FF".to_string(), Link::new(tx, Arc::new(LinkLimit::unknown())))]);
        assert!(inbound_link_owns(&links, "AA:BB:CC:DD:EE:FF"));
        assert!(inbound_link_owns(&links, "aa:bb:cc:dd:ee:ff"), "the address compares case-insensitively");
        assert!(!inbound_link_owns(&links, "AA:BB:CC:DD:EE:00"));
        let (tx, _) = mpsc::channel(1);
        let mut links =
            HashMap::from([("AA:BB:CC:DD:EE:08".to_string(), Link::new(tx, Arc::new(LinkLimit::unknown())))]);
        drop(rx);
        assert!(!inbound_link_owns(&links, "AA:BB:CC:DD:EE:FF"), "a closed inbound link owns nothing");
        links.insert("AA:BB:CC:DD:EE:08".to_string(), Link::new(mpsc::channel(1).0, Arc::new(LinkLimit::unknown())));
        assert!(!inbound_link_owns(&links, "AA:BB:CC:DD:EE:08"), "an outbound link is not an inbound owner");
    }

    #[test]
    fn the_timeout_fallback_reports_every_unconfirmed_candidate_unknown() {
        let candidates = vec![
            "AA:BB:CC:DD:EE:01".to_string(),
            "in:AA:BB:CC:DD:EE:01".to_string(),
            "in:AA:BB:CC:DD:EE:02".to_string(),
        ];
        let held = vec!["AA:BB:CC:DD:EE:01".to_string()];
        assert_eq!(census_unknown_candidates(&candidates, &held), vec!["AA:BB:CC:DD:EE:02".to_string()]);
        let all_held = ["AA:BB:CC:DD:EE:01".to_string(), "AA:BB:CC:DD:EE:02".to_string()];
        assert!(census_unknown_candidates(&candidates, &all_held).is_empty());
    }

    #[test]
    fn cleanup_overflow_cannot_be_reported_as_confirmed_release() {
        let mut failures = AddressHistory::default();
        for n in 0..MAX_CENSUS_PEERS {
            failures.observe(&n.to_string());
        }
        failures.observe("overflow");
        assert_eq!(failures.addresses.len(), MAX_CENSUS_PEERS);
        for n in 0..MAX_CENSUS_PEERS {
            failures.forget(&n.to_string());
        }
        assert!(failures.addresses.is_empty());
        assert!(!failures.confirmed_empty());
    }

    #[test]
    fn quarantine_membership_is_independent_of_census_capacity() {
        let mut history = AddressHistory::default();
        let mut quarantine = HashSet::new();
        for n in 0..=MAX_CENSUS_PEERS {
            history.observe(&n.to_string());
            quarantine.insert(n.to_string());
        }
        assert!(history.incomplete);
        assert!(quarantine.contains(&MAX_CENSUS_PEERS.to_string()));
        assert!(!quarantine.contains("fresh:phone"));
    }

    #[test]
    fn a_handoff_counts_on_completion_time_not_poll_order() {
        let deadline = tokio::time::Instant::now();
        use crate::write_frame::WriteResult;
        let receipt = |result: WriteResult, completed_at: tokio::time::Instant| crate::write_frame::WriteReceipt {
            result,
            completed_at,
        };
        let on_time = receipt(WriteResult::HandedOff, deadline - Duration::from_millis(1));
        let late = receipt(WriteResult::HandedOff, deadline + Duration::from_millis(1));
        let settled_late_but_before_deadline = receipt(WriteResult::Uncertain, deadline - Duration::from_millis(1));
        let refused = receipt(WriteResult::Refused, deadline - Duration::from_millis(1));
        assert!(handoff_on_time(&on_time, deadline));
        assert!(!handoff_on_time(&late, deadline), "a late completion is not an on-time handoff");
        assert!(!handoff_on_time(&settled_late_but_before_deadline, deadline));
        assert!(!handoff_on_time(&refused, deadline));
    }

    #[tokio::test]
    async fn a_scan_start_that_never_answers_times_out_with_its_owner_kept() {
        let bound = Duration::from_millis(50);
        let (owner, verdict) = bounded_scan_start(bound, false, std::future::pending::<Result<(), String>>()).await;
        assert!(owner, "discovery may have started; the provisional owner stays");
        let err = verdict.expect_err("a never-answering start never reports success");
        assert!(err.contains("timed out"), "the error names the timeout: {err}");
    }

    #[tokio::test]
    async fn a_scan_start_answer_is_reported_within_the_bound() {
        let bound = Duration::from_millis(50);
        let (owner, verdict) = bounded_scan_start(bound, true, std::future::ready(Ok::<(), String>(()))).await;
        assert!(owner);
        assert!(verdict.is_ok());
        // A backend rejection still classifies through the same path.
        let (owner, verdict) = bounded_scan_start(
            bound,
            false,
            std::future::ready(Err::<(), String>("Resource temporarily unavailable".into())),
        )
        .await;
        assert!(!owner, "a definitive rejection registered no owner");
        assert_eq!(verdict.err().as_deref(), Some("Resource temporarily unavailable"));
    }

    #[test]
    fn inbound_links_do_not_consume_the_outbound_attach_budget() {
        let inbound: Vec<String> = (0..MAX_LINKS).map(|n| format!("in:AA:BB:CC:DD:EE:{n:02X}")).collect();
        assert!(outbound_attach_fits(inbound.iter(), 0), "inbound sockets keep their own worker limits");
        let mut one_outbound_free = inbound.clone();
        one_outbound_free.push("AA:BB:CC:DD:EE:FF".into());
        assert!(outbound_attach_fits(one_outbound_free.iter(), 0));
        let mut budget_exhausted: Vec<String> = (0..MAX_LINKS - 1).map(|n| format!("AA:BB:CC:DD:EE:{n:02X}")).collect();
        budget_exhausted.push("in:AA:BB:CC:DD:EE:FF".into());
        assert!(
            !outbound_attach_fits(budget_exhausted.iter(), 1),
            "outbound links plus in-flight attempts consume the budget"
        );
        assert!(
            outbound_attach_fits(budget_exhausted.iter(), 0),
            "the inbound link sharing the address consumes nothing"
        );
        let full: Vec<String> = (0..MAX_LINKS).map(|n| format!("AA:BB:CC:DD:EE:{n:02X}")).collect();
        assert!(!outbound_attach_fits(full.iter(), 0));
        let single = ["AA:BB:CC:DD:EE:FF".to_string()];
        assert!(!outbound_attach_fits(single.iter(), MAX_INFLIGHT), "in-flight attempts keep their own cap");
    }

    #[cfg(any(windows, test))]
    #[test]
    fn a_session_query_reservation_tracks_its_thread() {
        let mut unsettled = HashSet::new();
        update_session_reservation(&mut unsettled, "AA:BB", false);
        assert!(unsettled.contains("AA:BB"), "an outstanding thread reserves the address");
        update_session_reservation(&mut unsettled, "AA:BB", true);
        assert!(!unsettled.contains("AA:BB"), "a returned thread releases the reservation");
    }

    #[test]
    fn a_definitive_scan_rejection_releases_a_fresh_owner_but_keeps_a_prior_one() {
        assert!(!scan_owner_after_start_failure(false, "Resource temporarily unavailable"));
        assert!(!scan_owner_after_start_failure(false, "adapter removed"));
        assert!(scan_owner_after_start_failure(true, "Resource temporarily unavailable"));
        // No verdict: the start may still have registered an owner.
        assert!(scan_owner_after_start_failure(false, "Timeout waiting for reply"));
        assert!(scan_owner_after_start_failure(false, "Operation already in progress"));
    }

    #[test]
    fn vetoed_census_negatives_are_withdrawn_to_unknown_not_dropped() {
        let mut disconnected = vec!["BB".to_string(), "AA".to_string(), "AA".to_string()];
        let mut unknown = vec!["CC".to_string()];
        veto_census_negatives(&mut disconnected, &mut unknown);
        assert!(disconnected.is_empty(), "the veto withdraws every negative");
        assert_eq!(
            unknown,
            ["AA".to_string(), "BB".to_string(), "CC".to_string()],
            "sorted and deduplicated into unknown"
        );
    }

    #[test]
    fn held_connection_observations_distinguish_empty_from_incomplete() {
        assert_eq!(summarize_held([]), (Vec::<String>::new(), true, Vec::<String>::new(), Vec::<String>::new()));
        assert_eq!(
            summarize_held([("AA".into(), Some(false))]),
            (Vec::<String>::new(), true, vec!["AA".to_owned()], Vec::<String>::new())
        );
        assert_eq!(
            summarize_held([("AA".into(), None)]),
            (Vec::<String>::new(), false, Vec::<String>::new(), vec!["AA".to_owned()])
        );
        assert_eq!(
            summarize_held([("BB".into(), Some(true)), ("AA".into(), None), ("BB".into(), Some(true))]),
            (vec!["BB".to_string()], false, Vec::<String>::new(), vec!["AA".to_owned()])
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_absent_device_object_is_a_negative_but_a_failed_query_is_unknown() {
        assert_eq!(device_object_verdict(false, None), Some(false));
        assert_eq!(device_object_verdict(true, Some(true)), Some(true));
        assert_eq!(device_object_verdict(true, Some(false)), Some(false));
        assert_eq!(device_object_verdict(true, None), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn three_adapter_observations_fold_into_one_conservative_verdict() {
        // Every present adapter answered negative or has no device object:
        // a confirmed disconnect.
        assert_eq!(
            merge_held_observations(Vec::new(), vec![("AA".into(), Some(false)), ("AA".into(), Some(false))]),
            (Vec::<String>::new(), true, vec!["AA".to_owned()], Vec::<String>::new())
        );
        // One adapter whose query never answered keeps the address unknown.
        assert_eq!(
            merge_held_observations(
                Vec::new(),
                vec![("AA".into(), Some(false)), ("AA".into(), Some(false)), ("AA".into(), None)],
            ),
            (Vec::<String>::new(), false, Vec::<String>::new(), vec!["AA".to_owned()])
        );
        // One live connection among the negatives is held.
        let (held, _, _, _) = merge_held_observations(
            Vec::new(),
            vec![("AA".into(), Some(false)), ("AA".into(), Some(true)), ("AA".into(), Some(false))],
        );
        assert_eq!(held, vec!["AA".to_string()]);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_central_adapter_query_distinguishes_known_from_unknown_origins() {
        let ids = ["out:1".to_string(), "in:bluez:AA".to_string(), "in:AA:BB:CC:DD:EE:FF".to_string()];
        let (wanted, dual) = central_adapter_query(&ids, true);
        assert_eq!(wanted, vec!["in:AA:BB:CC:DD:EE:FF".to_string(), "out:1".to_string()]);
        assert_eq!(dual, HashSet::from(["in:AA:BB:CC:DD:EE:FF".to_string()]));
        let (wanted, dual) = central_adapter_query(&ids, false);
        assert_eq!(wanted, vec!["in:AA:BB:CC:DD:EE:FF".to_string(), "in:bluez:AA".to_string(), "out:1".to_string()]);
        assert!(dual.is_empty(), "without the advertising query nothing is covered elsewhere");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn merged_adapter_observations_held_on_either_adapter_and_known_only_when_all_answered() {
        // A saved phone disconnected on the advertising adapter but still
        // held by the central adapter's adapter must report held.
        let (held, known, disconnected, unknown) =
            merge_held_observations(vec![("AA".into(), Some(false))], vec![("AA".into(), Some(true))]);
        assert!(disconnected.is_empty());
        assert_eq!(held, vec!["AA".to_string()]);
        assert!(known);
        assert!(unknown.is_empty());
        // Disconnected on both adapters is a complete negative.
        assert_eq!(
            merge_held_observations(vec![("AA".into(), Some(false))], vec![("AA".into(), Some(false))]),
            (Vec::<String>::new(), true, vec!["AA".to_owned()], Vec::<String>::new())
        );
        // An address only the advertising adapter answered stays conclusive.
        assert_eq!(
            merge_held_observations(vec![("AA".into(), Some(false))], Vec::new()),
            (Vec::<String>::new(), true, vec!["AA".to_owned()], Vec::<String>::new())
        );
        // A failed query on one adapter keeps the address unknown even when
        // the other adapter answered.
        assert_eq!(
            merge_held_observations(vec![("AA".into(), None)], vec![("AA".into(), Some(false))]),
            (Vec::<String>::new(), false, Vec::<String>::new(), vec!["AA".to_owned()])
        );
        assert_eq!(
            merge_held_observations(Vec::new(), vec![("AA".into(), None)]),
            (Vec::<String>::new(), false, Vec::<String>::new(), vec!["AA".to_owned()])
        );
    }

    #[tokio::test]
    async fn attach_preparation_observes_shutdown_before_and_during_a_native_wait() {
        let (signal, _) = watch::channel(false);
        assert_eq!(until_stopping(&signal, async { 7 }).await, Some(7));
        let (entered, started) = tokio::sync::oneshot::channel();
        let task_signal = signal.clone();
        let task = tokio::spawn(async move {
            until_stopping(&task_signal, async {
                let _ = entered.send(());
                std::future::pending::<()>().await;
            })
            .await
        });
        tokio::time::timeout(Duration::from_secs(1), started).await.unwrap().unwrap();
        signal.send_replace(true);
        assert_eq!(tokio::time::timeout(Duration::from_secs(1), task).await.unwrap().unwrap(), None);
        assert_eq!(until_stopping(&signal, async { 7 }).await, None);
    }

    #[tokio::test]
    async fn a_native_disconnect_ends_an_open_notification_stream() {
        let mut status = [Err(()), Ok(false)].into_iter();
        let mut notifications = while_connected(Box::pin(futures::stream::pending()), move || {
            std::future::ready(status.next().expect("stopped at first confirmed disconnect"))
        });
        assert!(tokio::time::timeout(Duration::from_millis(50), notifications.next()).await.is_err());
        assert!(tokio::time::timeout(Duration::from_secs(2), notifications.next()).await.unwrap().is_none());
    }

    #[test]
    fn duplicate_retirement_requires_both_live_generations() {
        let mut receivers = Vec::new();
        let mut make_link = || {
            let (tx, rx) = mpsc::channel(1);
            receivers.push(rx);
            Link::new(tx, Arc::new(LinkLimit::unknown()))
        };
        let mut links = HashMap::from([("old".into(), make_link()), ("new".into(), make_link())]);
        let key = |id: &str, links: &HashMap<String, Link>| LinkKey { id: id.into(), generation: links[id].generation };
        let old = key("old", &links);
        let new = key("new", &links);
        assert!(duplicate_is_current(&links, &old, &new));
        links.remove("new");
        assert!(!duplicate_is_current(&links, &old, &new));
        links.insert("new".into(), make_link());
        assert!(!duplicate_is_current(&links, &old, &new));
        let new = key("new", &links);
        links.insert("old".into(), make_link());
        assert!(!duplicate_is_current(&links, &old, &new));
        let old = key("old", &links);
        assert!(duplicate_is_current(&links, &old, &new));
        drop(receivers);
        assert!(!duplicate_is_current(&links, &old, &new));
    }

    #[test]
    fn on_mains_the_scan_never_rests() {
        assert_eq!(next_scan_step(false, Duration::from_secs(3600)), ScanStep::Keep(SCAN_RECHECK));
    }

    #[test]
    fn on_battery_the_scan_rests_after_each_window() {
        assert_eq!(next_scan_step(true, Duration::ZERO), ScanStep::Keep(SCAN_RECHECK));
        assert_eq!(next_scan_step(true, Duration::from_millis(4200)), ScanStep::Keep(Duration::from_millis(800)));
        assert_eq!(next_scan_step(true, DUTY_SCAN), ScanStep::Rest(DUTY_REST));
        assert_eq!(next_scan_step(true, Duration::from_secs(60)), ScanStep::Rest(DUTY_REST));
    }

    #[test]
    fn a_deaf_scan_is_restarted_once_then_reported_once() {
        let t = Instant::now();
        let mut deaf = DeafWatch::default();
        assert_eq!(deaf.check(true, 0, t), DeafStep::Fine);
        assert_eq!(deaf.check(true, 0, t + DEAF_RESTART), DeafStep::RestartScan);
        assert_eq!(deaf.check(true, 0, t + DEAF_RESTART + Duration::from_secs(5)), DeafStep::Fine);
        assert_eq!(deaf.check(true, 0, t + DEAF_WARN), DeafStep::Warn);
        assert_eq!(deaf.check(true, 0, t + DEAF_WARN * 3), DeafStep::Fine);
        assert_eq!(deaf.check(true, 12, t + DEAF_WARN * 4), DeafStep::Fine);
        assert_eq!(deaf.check(true, 0, t + DEAF_WARN * 5), DeafStep::Fine, "hearing again resets the clock");
        assert_eq!(deaf.check(false, 0, t + DEAF_WARN * 9), DeafStep::Fine, "not scanning is not deaf");
    }

    fn link(heard: Option<Duration>) -> Link {
        let (tx, _) = tokio::sync::mpsc::channel(1);
        let mut link = Link::new(tx, Arc::new(LinkLimit::unknown()));
        link.heard = heard.map(|quiet| {
            let start = Instant::now().checked_sub(quiet).expect("clock too young for the test");
            Arc::new(Heard { start, ..Heard::new() })
        });
        link
    }

    #[test]
    fn silent_links_are_dropped_in_either_direction() {
        let quiet = SILENT_LINK + Duration::from_secs(5);
        let mut links: HashMap<String, Link> = [
            ("AA:00:00:00:00:01".to_string(), link(Some(quiet))),
            ("in:AA:00:00:00:00:02".to_string(), link(Some(quiet))),
            ("in:AA:00:00:00:00:03".to_string(), link(Some(Duration::from_secs(10)))),
            ("shared".to_string(), link(None)),
        ]
        .into_iter()
        .collect();
        let mut dropped: Vec<String> = take_silent(&mut links).into_iter().map(|(id, _)| id).collect();
        dropped.sort();
        assert_eq!(dropped, ["AA:00:00:00:00:01", "in:AA:00:00:00:00:02"]);
        let mut left: Vec<&String> = links.keys().collect();
        left.sort();
        assert_eq!(left, ["in:AA:00:00:00:00:03", "shared"]);
    }

    #[tokio::test]
    async fn one_silent_removal_publishes_one_departure() {
        let (events, mut receiver) = broadcast::channel(64);
        let quiet = SILENT_LINK + Duration::from_secs(5);
        let mut links: HashMap<String, Link> = [
            ("AA:00:00:00:00:01".to_string(), link(Some(quiet))),
            ("in:AA:00:00:00:00:02".to_string(), link(Some(quiet))),
            ("live".to_string(), link(Some(Duration::from_secs(10)))),
        ]
        .into_iter()
        .collect();
        let mut history = AddressHistory::default();
        let removed = publish_silent_removals(&mut links, &mut history, &events);
        assert_eq!(removed.len(), 2);
        let mut departed = Vec::new();
        for _ in 0..2 {
            let event = tokio::time::timeout(Duration::from_millis(50), receiver.recv()).await.unwrap().unwrap();
            let BleEvent::Disconnected(id) = event else { panic!("expected departure") };
            departed.push(id);
        }
        departed.sort();
        assert_eq!(departed, ["AA:00:00:00:00:01", "in:AA:00:00:00:00:02"]);
        // Every removal went out under the lock; nothing else follows.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), receiver.recv()).await.is_err(),
            "a second departure was published for one removal"
        );
        assert!(history.blocks_attach("AA:00:00:00:00:01"));
        assert!(links.contains_key("live"));
    }

    #[test]
    fn a_write_resets_an_inbound_link_clock() {
        let link = link(Some(SILENT_LINK * 2));
        link.touch();
        assert!(link.heard.as_ref().unwrap().quiet_for() < Duration::from_secs(1));
    }
}

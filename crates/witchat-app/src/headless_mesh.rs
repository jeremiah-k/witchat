//! `witchat --headless-mesh`: the public mesh over the existing router and
//! outbound machinery, speaking versioned newline-delimited JSON on
//! stdin/stdout.
//!
//! Bluetooth only: this mode never builds a Nostr transport, a Tor proxy or
//! any other WAN link. It owns its own node identity (the `headless`
//! profile folder, like `--relay`) and exposes radio state, public messages
//! received, and send results. Public files require explicit opt-in. Every
//! stdout line is one JSON object; the operator console log goes to stderr
//! and the rotating file log, never to the protocol channel.
//!
//! The radio sits behind [`crate::outbound::FrameSink`] plus the lifecycle
//! calls of [`HeadlessRadio`], so the whole loop runs against a fake radio
//! in tests and against [`BleCentral`] in production. The wire contract is
//! documented in `docs/HEADLESS.md`.

use crate::app_dirs;
use crate::identity_store;
use crate::mesh_worker::Radio as RadioOptions;
use crate::outbound::{FrameSink, Outbound};
use anyhow::Result;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc};
use witchat_ble::{BleCentral, BleEvent};
use witchat_core::MeshRouter;
use witchat_crypto::Identity;
use witchat_protocol::{hexutil, Packet};

mod node;
mod process;
#[cfg(test)]
mod tests;

use process::{CommandLine, ProtocolOutput};

/// Profile folder for this mode's own identity. `main` installs it before
/// any path is read, so `identity_store::load_or_create` and the `hello`
/// identity path both resolve here — never to the chat identity of the
/// unprofiled data directory.
pub const PROFILE: &str = "headless";
/// Bumped when a line of this contract changes meaning; see docs/HEADLESS.md.
pub const PROTOCOL_VERSION: u32 = 1;

/// A stdin line longer than this is refused, never parsed.
const MAX_LINE_BYTES: usize = 256 * 1024;
/// A public text body larger than this is refused before queueing.
const MAX_TEXT_BYTES: usize = 32 * 1024;
/// Public sends offered to the radio at once; further requests are refused
/// with `overflow`, so the parent process owns the retry policy.
const MAX_INFLIGHT_SENDS: usize = 16;
const MAX_OUTBOUND_JOBS: usize = 128;
const MAX_SYNC_REPLIES: usize = 512;
const MAX_SYNC_REPLY_BYTES: usize = 4 * 1024 * 1024;
const SYNC_REPLY_EVERY: Duration = Duration::from_millis(100);
const SYNC_REPLY_LIFETIME: Duration = Duration::from_secs(60);
/// Give admitted sends time to report before starting radio release.
const SEND_DRAIN: Duration = Duration::from_millis(250);
/// Recent normalized message identities retained for local deduplication.
const MAX_MESSAGE_KEYS: usize = 4096;

const ANNOUNCE_EVERY: Duration = Duration::from_secs(15);
const PEER_LIFETIME: Duration = Duration::from_secs(90);
const RADIO_REPORT_EVERY: Duration = Duration::from_secs(30);
/// Poll within the router's five-second stall and thirty-second expiry limits.
const FRAGMENT_REPAIR_EVERY: Duration = Duration::from_secs(2);
/// The whole shutdown, including the radio release, fits in this budget.
const STOP_WAIT: Duration = Duration::from_secs(3);
/// Adapter discovery does not own a scan or peripheral registration yet.
const ADAPTER_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(5);

/// What the headless loop needs from a radio beyond the frame sink: the
/// lifecycle calls it makes directly. The real radio is [`BleCentral`];
/// tests drive a fake.
trait HeadlessRadio: FrameSink {
    /// Release the radio and report any links the OS still holds.
    fn release(&self) -> impl Future<Output = Vec<String>> + Send;
    /// Read authoritative link and scan state after losing events.
    fn snapshot(&self) -> impl Future<Output = RadioSnapshot> + Send;
    /// Drop an outbound link that duplicates a newer one to the same peer.
    fn retire(&self, old: &str) -> impl Future<Output = bool> + Send;
    /// Start the GATT server; errors carry whether a timed retry is useful.
    fn advertise(&self) -> impl Future<Output = Result<String, (bool, String)>> + Send;
}

#[derive(Default)]
struct RadioSnapshot {
    scan_status: Option<(bool, String)>,
    links: Vec<(String, Instant)>,
}

impl HeadlessRadio for BleCentral {
    async fn release(&self) -> Vec<String> {
        BleCentral::shutdown(self).await
    }

    async fn snapshot(&self) -> RadioSnapshot {
        RadioSnapshot { scan_status: self.scan_status(), links: self.link_snapshot().await }
    }

    async fn retire(&self, old: &str) -> bool {
        BleCentral::retire_duplicate(self, old).await
    }

    async fn advertise(&self) -> Result<String, (bool, String)> {
        match BleCentral::start_peripheral(self).await {
            Ok(status) => Ok(status),
            Err(err) => Err((err.is_transient(), err.to_string())),
        }
    }
}

/// One stable native message key, shared by every path a message can take:
/// direct frames, relay hops, reconnects and fragment reassembly. The body
/// text is the only part of the wire packet that survives all of those
/// unchanged (the payload bytes vary with fragmentation and legacy
/// envelopes, and a Rust hash is a process artifact), so the key hashes the
/// UTF-8 body.
pub fn message_key(sender_hex: &str, timestamp_ms: u64, content: &str) -> String {
    let digest = Sha256::digest(content.as_bytes());
    format!("bitchat.pub.v1:{sender_hex}:{timestamp_ms}:{}", hexutil::encode(&digest))
}

fn file_key(sender_hex: &str, timestamp_ms: u64, payload_digest: &[u8]) -> String {
    format!("bitchat.file.v1:{sender_hex}:{timestamp_ms}:{}", hexutil::encode(payload_digest))
}

#[derive(Debug, Default, Clone)]
struct HeadlessStats {
    frames_in: usize,
    messages_in: usize,
    files_in: usize,
    relay_scheduled: usize,
    relay_cancelled: usize,
    dedup_drops: usize,
    channel_lagged: u64,
    sends_admitted: usize,
    sends_sent: usize,
    sends_partial: usize,
    sends_uncertain: usize,
    sends_no_link: usize,
    sends_refused: usize,
    sync_reply_drops: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownReason {
    Eof,
    Requested,
    Interrupt,
    InputFailed,
    OutputFailed,
}

impl ShutdownReason {
    fn drains_commands(self) -> bool {
        matches!(self, Self::Eof | Self::Requested)
    }

    fn as_str(self) -> &'static str {
        match self {
            ShutdownReason::Eof => "eof",
            ShutdownReason::Requested => "requested",
            ShutdownReason::Interrupt => "interrupt",
            ShutdownReason::InputFailed => "input_failed",
            ShutdownReason::OutputFailed => "output_failed",
        }
    }
}

/// Radio facts known before the loop starts (adapter + pump setup).
#[derive(Debug, Default)]
pub(crate) struct RadioStartup {
    pub ready: bool,
    pub reason: Option<String>,
    pub advertise: bool,
    pump: Option<tokio::task::JoinHandle<Result<(), String>>>,
}

type AdvertiseResult = Result<String, (bool, String)>;

/// Mutable node state. The loop keeps the channels as locals so the
/// `select!` future expressions never hold a borrow of this across an
/// await.
struct Node<S: HeadlessRadio> {
    router: MeshRouter,
    public_files: bool,
    out: Outbound<S>,
    evt_tx: ProtocolOutput,
    results_tx: mpsc::UnboundedSender<(String, Option<crate::outbound::TrackedOutcome>)>,
    ready: bool,
    reason: Option<String>,
    advertise: crate::advertise::AdvertiseRetry,
    advertise_pending: bool,
    advertise_tx: mpsc::UnboundedSender<AdvertiseResult>,
    advertise_error: Option<String>,
    stats: HeadlessStats,
    pending_sends: HashMap<String, PendingSend>,
    sync_replies: VecDeque<(Packet, Instant)>,
    sync_reply_bytes: usize,
    sync_receipt: Option<tokio::sync::oneshot::Receiver<crate::outbound::TrackedOutcome>>,
    relays: crate::relay_schedule::RelaySchedule,
    seen_messages: HashSet<String>,
    message_order: VecDeque<String>,
    public_clock: PublicClock,
    shutdown: Option<ShutdownReason>,
}

struct PendingSend {
    key: String,
    packet: Packet,
    /// Frames the outbound worker sent, kept for sync repair on a confirmed send.
    fragments: crate::outbound::SentFrames,
}

/// One node run over any [`HeadlessRadio`]. Production passes the real
/// [`BleCentral`]; tests pass a fake and drive `cmd_rx` directly.
async fn run_node<S: HeadlessRadio>(
    identity: Identity,
    public_files: bool,
    startup: RadioStartup,
    central: Option<Arc<S>>,
    mut events: Option<broadcast::Receiver<BleEvent>>,
    mut cmd_rx: mpsc::Receiver<CommandLine>,
    evt_tx: ProtocolOutput,
) -> ShutdownReason {
    let (results_tx, mut results_rx) = mpsc::unbounded_channel();
    let (advertise_tx, mut advertise_rx) = mpsc::unbounded_channel();
    let (ui_tx, _ui_rx) = std::sync::mpsc::channel();
    let out = Outbound::with_sink(central.clone(), ui_tx, Some(MAX_OUTBOUND_JOBS));
    let mut startup = startup;
    let advertise = crate::advertise::AdvertiseRetry::new(startup.advertise);
    let mut node = Node {
        router: if public_files {
            MeshRouter::new_public_with_files(identity)
        } else {
            MeshRouter::new_public(identity)
        },
        public_files,
        out,
        evt_tx,
        results_tx,
        ready: startup.ready,
        reason: startup.reason.take(),
        advertise,
        advertise_pending: false,
        advertise_tx,
        advertise_error: None,
        stats: HeadlessStats::default(),
        pending_sends: HashMap::new(),
        sync_replies: VecDeque::new(),
        sync_reply_bytes: 0,
        sync_receipt: None,
        relays: crate::relay_schedule::RelaySchedule::default(),
        seen_messages: HashSet::new(),
        message_order: VecDeque::new(),
        public_clock: PublicClock::default(),
        shutdown: None,
    };
    let mut announce_tick = tokio::time::interval(ANNOUNCE_EVERY);
    let mut radio_tick = tokio::time::interval(RADIO_REPORT_EVERY);
    let mut fragment_tick = tokio::time::interval(FRAGMENT_REPAIR_EVERY);
    let mut sync_tick = tokio::time::interval(SYNC_REPLY_EVERY);
    sync_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    announce_tick.tick().await;
    radio_tick.tick().await;

    if node.evt_tx.stop.reason().is_none() {
        node.send_announce();
    }
    if node.advertise.wanted() {
        node.start_advertising();
    }
    node.emit(json!({
        "type": "hello",
        "protocol": PROTOCOL_VERSION,
        "app_version": env!("CARGO_PKG_VERSION"),
        "node": {
            "peer_id": node.router.local_peer_id().hex,
            "nickname": node.router.identity.nickname.clone(),
        },
        "identity": app_dirs::data_dir().map(|d| d.join("identity.json")),
        "advertise": node.advertise.up(),
        "public_file_max_bytes": public_files.then_some(witchat_core::PUBLIC_FILE_MAX_BYTES),
    }));
    node.radio_state();

    let mut reconciling = false;
    let report = loop {
        if let Some(reason) = node.evt_tx.stop.reason().filter(|reason| !reason.drains_commands()) {
            break reason;
        }
        tokio::select! {
            _ = announce_tick.tick() => {
                node.router.peers.expire(PEER_LIFETIME);
                node.send_announce();
                node.check_advertising();
            }
            _ = radio_tick.tick() => {
                node.radio_state();
                node.check_advertising();
            }
            result = async {
                match startup.pump.as_mut() {
                    Some(task) => task.await,
                    None => std::future::pending().await,
                }
            } => {
                // Without the pump no scan census runs, so a retained ready
                // state would outlive the thing that refreshes it.
                startup.pump = None;
                if node.evt_tx.stop.reason().is_none() {
                    let cause = match result {
                        Ok(Ok(())) => "BLE pump stopped".to_owned(),
                        Ok(Err(err)) => format!("BLE pump stopped: {err}"),
                        Err(err) => format!("BLE pump task failed: {err}"),
                    };
                    node.on_ble(BleEvent::Radio { ready: false, detail: cause }).await;
                }
            }
            _ = fragment_tick.tick() => {
                for packet in node.router.resync_fragments() {
                    node.out.send(&packet);
                }
            }
            _ = sync_tick.tick() => node.flush_sync_replies(),
            result = advertise_rx.recv() => {
                if let Some(result) = result {
                    node.on_advertise_result(result);
                }
            }
            event = async {
                match events.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => match event {
                Ok(event) => {
                    // Retained state notifications can predate the recovery
                    // snapshot. Reconcile against live state, but keep frames.
                    match event {
                        BleEvent::Connected { id, name, since } => {
                            // BlueZ's per-phone inbound rows are not in the
                            // writer snapshot; register the event link first,
                            // then sync the authoritative links around it.
                            node.on_ble(BleEvent::Connected { id, name, since }).await;
                            node.refresh_live_links().await;
                        }
                        BleEvent::Report(_) | BleEvent::Disconnected(_) => {
                            node.refresh_live_links().await;
                        }
                        other if reconciling && matches!(&other, BleEvent::Radio { .. }) => {
                            node.recover_lagged_state().await;
                        }
                        other => node.on_ble(other).await,
                    }
                    if events.as_ref().is_some_and(|rx| rx.is_empty()) {
                        reconciling = false;
                    }
                },
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    node.stats.channel_lagged += n;
                    reconciling = true;
                    node.recover_lagged_state().await;
                }
                Err(broadcast::error::RecvError::Closed) => {
                    events = None;
                    node.ready = false;
                    node.reason = Some("BLE observation stream closed".into());
                    node.clear_links();
                    node.radio_state();
                },
            },
            line = cmd_rx.recv() => match line {
                Some(CommandLine::Text(line)) => node.handle_line(&line),
                Some(CommandLine::TooLong) => node.error(None, "line too long"),
                Some(CommandLine::InvalidUtf8) => node.error(None, "invalid utf-8"),
                None => break node.evt_tx.stop.reason().unwrap_or(ShutdownReason::Eof),
            },
            result = results_rx.recv() => match result {
                Some((request_id, outcome)) => node.on_send_result(request_id, outcome),
                None => break ShutdownReason::Interrupt,
            },
            reason = node.evt_tx.stop.wait() => {
                if reason.drains_commands() {
                    // The input thread may announce shutdown before startup
                    // finishes. Drain the finite admitted backlog in FIFO order.
                    cmd_rx.close();
                    while let Ok(line) = cmd_rx.try_recv() {
                        match line {
                            CommandLine::Text(line) => node.handle_line(&line),
                            CommandLine::TooLong => node.error(None, "line too long"),
                            CommandLine::InvalidUtf8 => node.error(None, "invalid utf-8"),
                        }
                        if node.shutdown.is_some()
                            || node.evt_tx.stop.reason().is_some_and(|reason| !reason.drains_commands())
                        {
                            break;
                        }
                    }
                }
                let reason = node.evt_tx.stop.reason().unwrap_or(reason);
                break if reason.drains_commands() { node.shutdown.take().unwrap_or(reason) } else { reason };
            },
        }
        if let Some(reason) = node.shutdown.take() {
            break reason;
        }
    };
    node.evt_tx.stop.request(report);
    node.goodbye(report, &mut results_rx).await
}

/// Establish exclusive ownership before starting any headless radio work.
pub(crate) fn claim_radio(
    claim: io::Result<crate::instance::Claim>,
    mut output: impl Write,
) -> Result<crate::instance::InstanceLock> {
    use crate::instance::{describe, Claim};

    let error = match claim {
        Ok(Claim::Ours(lock)) => return Ok(lock),
        Ok(Claim::Taken { owner }) => anyhow::anyhow!("Bluetooth is in use by {}", describe(&owner)),
        Err(error) => anyhow::Error::new(error).context("could not acquire the Bluetooth instance lock"),
    };
    let record = json!({
        "v": PROTOCOL_VERSION,
        "type": "error",
        "request_id": null,
        "reason": error.to_string(),
    });
    writeln!(output, "{record}")?;
    output.flush()?;
    Err(error)
}

/// Startup inputs the supervised worker owns: the key gate, the verbose
/// setting and logging run inside it, so a blocked keyring prompt cannot
/// outlive a stdin shutdown or an interrupt.
pub struct NodeOptions {
    pub nickname: Option<String>,
    pub public_files: bool,
    pub passphrase_file: Option<PathBuf>,
    pub passphrase: bool,
}

/// The real process entry: stdin/stdout channels, SIGINT, and the real
/// radio. The parent owns this process; closing stdin or sending
/// `{"v":1,"type":"shutdown"}` stops it within [`STOP_WAIT`] plus slack.
pub fn run(radio: RadioOptions, options: NodeOptions) -> Result<()> {
    let result =
        process::run_with(std::io::BufReader::new(std::io::stdin()), std::io::stdout(), move |commands, output| {
            node_process(radio, options, commands, output)
        });
    if result.as_ref().is_err_and(|err| err.is::<process::ShutdownDeadline>()) {
        std::process::exit(3);
    }
    result
}

async fn discover_radio<T>(
    stop: &process::Stop,
    discover: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    tokio::select! {
        biased;
        reason = stop.wait() => Err(format!("adapter startup stopped: {reason:?}")),
        result = tokio::time::timeout(ADAPTER_DISCOVERY_TIMEOUT, discover) => {
            result.unwrap_or_else(|_| Err("BLE adapter discovery timed out".into()))
        }
    }
}

#[derive(Default)]
struct PublicClock {
    used: HashSet<u64>,
    order: VecDeque<u64>,
}

impl PublicClock {
    fn next(&self, now: u64) -> Option<u64> {
        let end = now.saturating_add(witchat_core::gossip::MAX_FUTURE_MS);
        let preferred = self.order.back().map_or(now, |last| now.max(last.saturating_add(1)));
        let start = if preferred < end { preferred } else { now };
        // After a clock rebase the fresh window can overlap an earlier run
        // of timestamps. Keep keys distinct even across that overlap.
        (start..end).chain(now..start).find(|timestamp| !self.used.contains(timestamp))
    }

    fn record(&mut self, timestamp: u64) {
        if self.order.len() == MAX_MESSAGE_KEYS {
            if let Some(oldest) = self.order.pop_front() {
                self.used.remove(&oldest);
            }
        }
        self.used.insert(timestamp);
        self.order.push_back(timestamp);
    }
}

async fn node_process(
    radio: RadioOptions,
    options: NodeOptions,
    cmd_rx: mpsc::Receiver<CommandLine>,
    evt_tx: ProtocolOutput,
) -> Result<()> {
    let stop = evt_tx.stop.clone();
    // Creating these platform signal streams registers the handler before
    // synchronous identity setup can block the worker.
    #[cfg(unix)]
    let mut interrupts = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    #[cfg(windows)]
    let mut interrupts = tokio::signal::windows::ctrl_c()?;
    #[cfg(any(unix, windows))]
    {
        let stop = stop.clone();
        tokio::spawn(async move {
            if interrupts.recv().await.is_some() {
                stop.request(ShutdownReason::Interrupt);
            }
        });
    }
    // The key gate, verbose setting and logging run here, inside the
    // supervised worker: EOF, a shutdown command or SIGINT can then end the
    // node on its deadline even while a keyring prompt blocks.
    crate::unlock_headless_keys(options.passphrase_file, options.passphrase)?;
    let verbose = crate::social::Social::default_path()
        .and_then(|path| crate::social::Social::load(&path).ok())
        .is_some_and(|social| social.verbose_logs);
    let log_dir = crate::logging::init_headless(verbose)?;
    tracing::info!(
        build = %crate::diag::report::build_line(),
        log_dir = %log_dir.display(),
        mode = "headless",
        testnet = radio.testnet,
        advertise = radio.advertise,
        key_protection = crate::key_protect::Protection::current().describe(),
        "witchat starting"
    );
    let nickname = options.nickname;
    let public_files = options.public_files;
    let identity = match identity_store::load_or_create(nickname) {
        Ok(identity) => identity,
        Err(_) => {
            evt_tx.send(
                json!({"v": PROTOCOL_VERSION, "type": "error", "request_id": null, "reason": "identity setup failed"})
                    .to_string(),
            );
            anyhow::bail!("headless identity setup failed");
        }
    };
    let discovered = discover_radio(&stop, BleCentral::connect_adapter()).await;
    let mut central = match discovered {
        Ok(central) => central,
        Err(reason) => {
            let _ = run_node(
                identity,
                public_files,
                RadioStartup { ready: false, reason: Some(reason), advertise: radio.advertise, pump: None },
                None::<Arc<BleCentral>>,
                None,
                cmd_rx,
                evt_tx,
            )
            .await;
            return Ok(());
        }
    };
    central.include_testnet(radio.testnet);
    central.set_low_power(radio.low_power);
    let scan = Arc::new(central);
    let events = scan.subscribe();
    let starting = stop.reason().is_none();
    if starting {
        let scan_c = scan.clone();
        tokio::spawn(async move { scan_c.maintain_scan().await });
    }
    let pump = starting.then(|| {
        let scan_c = scan.clone();
        tokio::spawn(async move { scan_c.pump().await })
    });
    let _ = run_node(
        identity,
        public_files,
        RadioStartup { ready: false, reason: Some("waiting for BLE scan".into()), advertise: radio.advertise, pump },
        Some(scan.clone()),
        Some(events),
        cmd_rx,
        evt_tx,
    )
    .await;
    Ok(())
}

//! Background BLE writer. GATT writes can take hundreds of milliseconds per
//! link, so the mesh loop only enqueues frames here and keeps reading.
//!
//! Two lanes: control traffic (handshakes, acks, DMs, announces, relays) and
//! bulk transfers (files). A file goes out one fragment at a time and any
//! control packet that arrives meanwhile is sent before the next fragment, so
//! a 1 MiB photo can never starve a handshake or a delivery ack.
//!
//! Packets are cut into frames only when they are about to go out, sized to
//! the links' negotiated write size so each frame is one radio packet.

use crate::fanout::{self, Plan};
use crate::link_bindings::LinkBindings;
use crate::mesh_worker::UiEvent;
use crate::relay_spool::RelaySpool;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::{oneshot, watch, Notify, OwnedSemaphorePermit, Semaphore};
use witchat_ble::BleCentral;
use witchat_core::frames_for_link;
use witchat_protocol::{MessageType, Packet};

/// Packets larger than this (about 16 default fragments) ride the bulk lane.
const BULK_BYTES: usize = 16 * 469;
/// Progress events per transfer (every 5 %).
const PROGRESS_STEPS: usize = 20;

/// How much of a packet reached the radio: each frame counts once some
/// link's queue took it. Queued is not delivered; nothing here says a
/// phone heard it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Queued {
    /// Every frame reached at least one link.
    All,
    /// Some frames reached no link, so no receiver can rebuild it.
    Partly,
    /// No frame reached any link.
    None,
}

impl Queued {
    fn of(frames: usize, missed: usize) -> Self {
        match missed {
            0 if frames > 0 => Queued::All,
            m if m >= frames => Queued::None,
            _ => Queued::Partly,
        }
    }
}

/// What a chat line says once its file is done going to the radio.
pub fn queued_label(queued: Queued) -> &'static str {
    match queued {
        Queued::All => "sent",
        Queued::Partly => "partly sent - a link dropped part-way, send it again",
        Queued::None => "not sent - no Bluetooth link took it",
    }
}

/// Where frames go: the live BLE links, or a test double.
pub(crate) trait FrameSink: Send + Sync + 'static {
    /// Send on every link not in `skip`; returns how many accepted.
    fn broadcast(&self, frame: &[u8], skip: &[String]) -> impl Future<Output = usize> + Send;
    /// Smallest single-write size across links, once negotiated.
    fn write_limit(&self) -> impl Future<Output = Option<usize>> + Send;
}

impl FrameSink for BleCentral {
    async fn broadcast(&self, frame: &[u8], skip: &[String]) -> usize {
        BleCentral::broadcast(self, frame, skip).await.unwrap_or(0)
    }

    async fn write_limit(&self) -> Option<usize> {
        BleCentral::write_limit(self).await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueError {
    NoRadio,
    Full,
    Closed,
}

/// Terminal facts for one tracked public send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrackedOutcome {
    pub queued: Queued,
    pub frames: usize,
    pub missed: usize,
}

/// The frames one tracked send handed to the radio, decoded back into packets
/// (the fragment pieces included), for the caller's sync repair store.
pub(crate) type SentFrames = Arc<Mutex<Vec<Packet>>>;

struct Job {
    packet: Packet,
    plan: Plan,
    /// Tell the user when no live link accepted the packet.
    report: bool,
    /// Chat line whose send progress the UI shows.
    progress: Option<String>,
    /// Headless send receipt, completed when the job reaches a terminal state.
    receipt: Option<oneshot::Sender<TrackedOutcome>>,
    /// Exact frames the worker sends for this job, when the caller asked.
    record: Option<SentFrames>,
    /// Keeps a bounded headless queue slot while the job is pending.
    _permit: Option<OwnedSemaphorePermit>,
}

impl Job {
    /// Keep the frames about to go out, decoded, when a caller asked for them.
    fn record_frames(&self, frames: &[Vec<u8>]) {
        let Some(record) = &self.record else { return };
        let mut held = record.lock().unwrap_or_else(|p| p.into_inner());
        held.extend(frames.iter().filter_map(|frame| Packet::decode(frame)));
    }

    fn skip(&self, frames: usize) -> Vec<String> {
        let mut skip = self.plan.skip.clone();
        if frames == 1 {
            skip.extend(self.plan.skip_single.iter().cloned());
        }
        skip
    }
}

/// What we queued for the radio since start, by packet type.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SendStats {
    pub queued: BTreeMap<&'static str, u64>,
    /// Packets that reached no link (none was up).
    pub no_link: u64,
    /// Directed packets held for a link (see `relay_spool`).
    pub spooled: u64,
    /// Held packets sent once a link came up.
    pub spool_sent: u64,
    /// Non-user jobs refused because the bounded headless queue was full.
    pub queue_dropped: u64,
}

pub struct Outbound<S = BleCentral> {
    lanes: Option<(UnboundedSender<Job>, UnboundedSender<Job>)>,
    evt_tx: Sender<UiEvent>,
    central: Option<Arc<S>>,
    stats: Arc<Mutex<SendStats>>,
    links: Arc<Mutex<LinkBindings>>,
    spool: Arc<Mutex<RelaySpool>>,
    limit: Option<Arc<Semaphore>>,
    /// Open admission. A job is sent into a lane while this is held, or refused
    /// with `Closed`; `shutdown` closes it before waking the worker, so the
    /// worker's drain sees every admitted job.
    admission: Arc<Mutex<bool>>,
    stop: Arc<Notify>,
    /// True once the worker task has exited (or when there is no worker).
    done: Arc<watch::Sender<bool>>,
}

impl<S> Clone for Outbound<S> {
    fn clone(&self) -> Self {
        Self {
            lanes: self.lanes.clone(),
            evt_tx: self.evt_tx.clone(),
            central: self.central.clone(),
            stats: self.stats.clone(),
            links: self.links.clone(),
            spool: self.spool.clone(),
            limit: self.limit.clone(),
            admission: self.admission.clone(),
            stop: self.stop.clone(),
            done: self.done.clone(),
        }
    }
}

impl Outbound<BleCentral> {
    pub fn spawn(central: Option<Arc<BleCentral>>, evt_tx: Sender<UiEvent>) -> Self {
        Self::with_sink(central, evt_tx, None)
    }
}

impl<S: FrameSink> Outbound<S> {
    pub fn with_sink(central: Option<Arc<S>>, evt_tx: Sender<UiEvent>, capacity: Option<usize>) -> Self {
        let stats = Arc::new(Mutex::new(SendStats::default()));
        let (links, spool) = (Arc::default(), Arc::default());
        let limit = capacity.map(|n| Arc::new(Semaphore::new(n)));
        let admission = Arc::new(Mutex::new(true));
        let stop = Arc::new(Notify::new());
        let done = Arc::new(watch::Sender::new(false));
        let lanes = central.clone().map(|radio| {
            let (urgent_tx, urgent_rx) = unbounded_channel();
            let (bulk_tx, bulk_rx) = unbounded_channel();
            let finished = done.clone();
            let (task_evt, task_stats, task_stop) = (evt_tx.clone(), stats.clone(), stop.clone());
            tokio::spawn(async move {
                // Set on every exit, a panic included, so a waiting shutdown
                // call always wakes.
                struct Finish(Arc<watch::Sender<bool>>);
                impl Drop for Finish {
                    fn drop(&mut self) {
                        self.0.send_replace(true);
                    }
                }
                let _finish = Finish(finished);
                run(radio, urgent_rx, bulk_rx, task_evt, task_stats, task_stop).await;
            });
            (urgent_tx, bulk_tx)
        });
        if lanes.is_none() {
            done.send_replace(true);
        }
        Self { lanes, evt_tx, central, stats, links, spool, limit, admission, stop, done }
    }

    pub fn central(&self) -> Option<&Arc<S>> {
        self.central.as_ref()
    }

    pub fn stats(&self) -> SendStats {
        self.stats.lock().map(|s| s.clone()).unwrap_or_default()
    }

    /// Which peer each live link reaches; the worker keeps it current.
    pub fn links(&self) -> MutexGuard<'_, LinkBindings> {
        self.links.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Queue a protocol packet (announce, handshake, sync).
    pub fn send(&self, packet: &Packet) {
        self.enqueue(packet, None, false, None);
    }

    /// Queue a packet to relay; it skips the link it arrived on and every
    /// other link to the same peer.
    pub fn relay(&self, packet: &Packet, ingress: &str) {
        self.enqueue(packet, Some(ingress), false, None);
    }

    /// Queue a packet the user sent; surfaces an error if nothing was linked.
    pub fn send_reported(&self, packet: &Packet) {
        self.enqueue(packet, None, true, None);
    }

    /// Queue a file; the UI shows progress on the chat line `line_id`.
    pub fn send_file(&self, packet: &Packet, line_id: &str) {
        self.enqueue(packet, None, true, Some(line_id.to_string()));
    }

    /// Admit a public send and return its terminal outcome receipt. An error
    /// means the job never entered the queue.
    pub fn send_tracked(&self, packet: &Packet) -> Result<oneshot::Receiver<TrackedOutcome>, QueueError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_inner(packet, None, false, None, Some(tx), None)?;
        Ok(rx)
    }

    /// Admit a public send and return both its terminal outcome receipt and the
    /// frames put on the wire, so the caller can keep what it sent.
    pub(crate) fn send_tracked_recorded(
        &self,
        packet: &Packet,
    ) -> Result<(oneshot::Receiver<TrackedOutcome>, SentFrames), QueueError> {
        let (tx, rx) = oneshot::channel();
        let record = SentFrames::default();
        self.enqueue_inner(packet, None, false, None, Some(tx), Some(record.clone()))?;
        Ok((rx, record))
    }

    /// Stop admission, drain already admitted work, and return once the worker
    /// has exited. Callers with a deadline should wrap this future in their own
    /// timeout; every call, including a repeat, returns only after the worker
    /// is done.
    pub async fn shutdown(&self) {
        *self.admission.lock().unwrap_or_else(|p| p.into_inner()) = false;
        self.stop.notify_one();
        let mut done = self.done.subscribe();
        let _ = done.wait_for(|finished| *finished).await;
    }

    /// A link came up: send what was held for one, if still fresh.
    pub fn flush_spool(&self) {
        let held = self.spool.lock().map(|mut s| s.drain(Instant::now())).unwrap_or_default();
        if !held.is_empty() {
            tracing::info!(packets = held.len(), "relay spool: sending held directed packets");
            if let Ok(mut stats) = self.stats.lock() {
                stats.spool_sent += held.len() as u64;
            }
        }
        for packet in &held {
            self.send(packet);
        }
    }

    pub fn prune_spool(&self) {
        if let Ok(mut spool) = self.spool.lock() {
            spool.prune(Instant::now());
        }
    }

    fn enqueue(&self, packet: &Packet, ingress: Option<&str>, report: bool, progress: Option<String>) {
        let type_name = MessageType::from_u8(packet.type_id).map_or("unknown", |t| t.as_str());
        match self.enqueue_inner(packet, ingress, report, progress.clone(), None, None) {
            Ok(()) => {}
            Err(QueueError::NoRadio) => {
                if let Ok(mut stats) = self.stats.lock() {
                    *stats.queued.entry(type_name).or_default() += 1;
                    stats.no_link += 1;
                }
                outcome(&self.evt_tx, progress.as_ref(), report, Queued::None);
            }
            Err(QueueError::Full | QueueError::Closed) => {
                if let Ok(mut stats) = self.stats.lock() {
                    stats.queue_dropped += 1;
                }
            }
        }
    }

    fn enqueue_inner(
        &self,
        packet: &Packet,
        ingress: Option<&str>,
        report: bool,
        progress: Option<String>,
        receipt: Option<oneshot::Sender<TrackedOutcome>>,
        record: Option<SentFrames>,
    ) -> Result<(), QueueError> {
        // Held through the lane send: `shutdown` closes admission under the
        // same lock before waking the worker, so a job is either in a lane when
        // the drain starts or refused with `Closed`.
        let open = self.admission.lock().unwrap_or_else(|p| p.into_inner());
        if !*open {
            return Err(QueueError::Closed);
        }
        let plan = fanout::plan(packet, &self.links().views(), ingress);
        if plan.spool {
            self.hold(packet);
        }
        let Some((urgent, bulk)) = &self.lanes else {
            return Err(QueueError::NoRadio);
        };
        let permit = match &self.limit {
            Some(limit) => Some(limit.clone().try_acquire_owned().map_err(|_| QueueError::Full)?),
            None => None,
        };
        let type_name = MessageType::from_u8(packet.type_id).map_or("unknown", |t| t.as_str());
        if let Ok(mut stats) = self.stats.lock() {
            *stats.queued.entry(type_name).or_default() += 1;
        }
        let large = packet.encode(false).is_some_and(|b| b.len() > BULK_BYTES);
        let lane = if progress.is_some() || large { bulk } else { urgent };
        lane.send(Job { packet: packet.clone(), plan, report, progress, receipt, record, _permit: permit })
            .map_err(|_| QueueError::Closed)
    }

    fn hold(&self, packet: &Packet) {
        let Some(recipient) = fanout::recipient(packet) else { return };
        let held = self
            .spool
            .lock()
            .is_ok_and(|mut s| s.hold(packet, recipient.clone(), fanout::message_id(packet), Instant::now()));
        if held {
            tracing::debug!(peer = %recipient, ty = packet.type_id, "relay spool: holding directed packet until a link comes up");
            if let Ok(mut stats) = self.stats.lock() {
                stats.spooled += 1;
            }
        }
    }
}

/// A file part-way out. Frames are cut when it reaches the front.
struct Transfer {
    job: Job,
    frames: Option<Vec<Vec<u8>>>,
    next: usize,
    /// Most links any one frame reached, for the log.
    delivered: usize,
    /// Frames no link took.
    missed: usize,
    reported_step: usize,
    started: Instant,
}

impl Transfer {
    fn new(job: Job) -> Self {
        Self { job, frames: None, next: 0, delivered: 0, missed: 0, reported_step: 0, started: Instant::now() }
    }
}

async fn run<S: FrameSink>(
    sink: Arc<S>,
    mut urgent: UnboundedReceiver<Job>,
    mut bulk_rx: UnboundedReceiver<Job>,
    evt_tx: Sender<UiEvent>,
    stats: Arc<Mutex<SendStats>>,
    stop: Arc<Notify>,
) {
    let mut bulk: VecDeque<Transfer> = VecDeque::new();
    loop {
        while let Ok(mut job) = urgent.try_recv() {
            send_all(&*sink, &mut job, &evt_tx, &stats).await;
        }
        while let Ok(job) = bulk_rx.try_recv() {
            bulk.push_back(Transfer::new(job));
        }
        if let Some(transfer) = bulk.front_mut() {
            if step(&*sink, transfer, &evt_tx).await {
                bulk.pop_front();
            }
            continue;
        }
        tokio::select! {
            biased;
            _ = stop.notified() => {
                while let Ok(mut job) = urgent.try_recv() {
                    send_all(&*sink, &mut job, &evt_tx, &stats).await;
                }
                while let Ok(job) = bulk_rx.try_recv() {
                    bulk.push_back(Transfer::new(job));
                }
                while let Some(mut transfer) = bulk.pop_front() {
                    while !step(&*sink, &mut transfer, &evt_tx).await {}
                }
                break;
            }
            job = urgent.recv() => match job {
                Some(mut job) => send_all(&*sink, &mut job, &evt_tx, &stats).await,
                None => break,
            },
            job = bulk_rx.recv() => match job {
                Some(job) => bulk.push_back(Transfer::new(job)),
                None => break,
            },
        }
    }
}

async fn send_all<S: FrameSink>(sink: &S, job: &mut Job, evt_tx: &Sender<UiEvent>, stats: &Mutex<SendStats>) {
    let frames = frames_for_link(&job.packet, sink.write_limit().await);
    job.record_frames(&frames);
    let skip = job.skip(frames.len());
    let mut missed = 0;
    for frame in &frames {
        if sink.broadcast(frame, &skip).await == 0 {
            missed += 1;
        }
    }
    let total = frames.len();
    let queued = Queued::of(total, missed);
    if queued == Queued::None {
        if let Ok(mut stats) = stats.lock() {
            stats.no_link += 1;
        }
    }
    finish(job, evt_tx, queued, total, missed);
}

/// Send one fragment of a transfer. Returns true when it is finished.
async fn step<S: FrameSink>(sink: &S, t: &mut Transfer, evt_tx: &Sender<UiEvent>) -> bool {
    if t.frames.is_none() {
        let limit = sink.write_limit().await;
        let frames = frames_for_link(&t.job.packet, limit);
        tracing::info!(frames = frames.len(), link_limit = limit, "file: transfer started");
        t.job.record_frames(&frames);
        t.frames = Some(frames);
    }
    let frames = t.frames.as_deref().unwrap_or_default();
    let total = frames.len();
    if let Some(frame) = frames.get(t.next) {
        let links = sink.broadcast(frame, &t.job.skip(total)).await;
        t.delivered = t.delivered.max(links);
        t.missed += usize::from(links == 0);
        t.next += 1;
    }
    let done = t.next >= total;
    if done {
        let queued = Queued::of(total, t.missed);
        let secs = t.started.elapsed().as_secs_f32();
        tracing::info!(
            frames = total,
            missed = t.missed,
            links = t.delivered,
            secs,
            ?queued,
            "file: transfer finished"
        );
        // The outcome replaces the last percent, so a file a link missed
        // never shows as sent, even for a moment (issue #11).
        finish(&mut t.job, evt_tx, queued, total, t.missed);
        return true;
    }
    let step_now = t.next * PROGRESS_STEPS / total;
    if let Some(id) = &t.job.progress {
        if step_now > t.reported_step {
            t.reported_step = step_now;
            let percent = (step_now * 100 / PROGRESS_STEPS) as u8;
            let _ = evt_tx.send(UiEvent::Progress { id: id.clone(), percent });
        }
    }
    false
}

pub(crate) const PARTLY_SENT: &str =
    "only partly sent over BLE - a link dropped part-way. Keep the phone in range and send it again.";
pub(crate) const NOT_SENT: &str =
    "not delivered over BLE - no live GATT link. Keep the phone in range; witchat will reconnect.";

fn finish(job: &mut Job, tx: &Sender<UiEvent>, queued: Queued, frames: usize, missed: usize) {
    if let Some(receipt) = job.receipt.take() {
        let _ = receipt.send(TrackedOutcome { queued, frames, missed });
    }
    outcome(tx, job.progress.as_ref(), job.report, queued);
}

/// A file's outcome goes on its chat line; another packet the user sent
/// that did not fully reach the radio raises an error.
fn outcome(tx: &Sender<UiEvent>, progress: Option<&String>, report: bool, queued: Queued) {
    if let Some(id) = progress {
        let _ = tx.send(UiEvent::FileQueued { id: id.clone(), queued });
        return;
    }
    if !report {
        return;
    }
    let text = match queued {
        Queued::All => return,
        Queued::Partly => PARTLY_SENT,
        Queued::None => NOT_SENT,
    };
    let _ = tx.send(UiEvent::Error(text.into()));
}

#[cfg(test)]
#[path = "outbound_tests.rs"]
mod tests;

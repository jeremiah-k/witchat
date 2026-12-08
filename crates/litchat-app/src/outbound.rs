//! Background BLE writer. GATT writes can take hundreds of milliseconds per
//! link, so the mesh loop only enqueues frames here and keeps reading.
//!
//! Two lanes: control traffic (handshakes, acks, DMs, announces, relays) and
//! bulk transfers (files). Both lanes advance at frame boundaries; up to
//! eight urgent frame attempts precede each pending bulk frame. This keeps
//! control traffic responsive without starving an admitted bulk transfer.
//!
//! Packets are cut into frames only when they are about to go out, sized to
//! the links' negotiated write size so each frame is one radio packet.

use crate::fanout::{self, Plan};
use crate::link_bindings::{LinkBindings, LinkView};
use crate::mesh_worker::{FileSendStatus, UiEvent};
use crate::relay_spool::RelaySpool;
use litchat_ble::{BleCentral, LinkHandoff, LinkKey, LinkTarget};
use litchat_core::frames_for_link;
use litchat_protocol::{MessageType, Packet};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};

/// Packets larger than this (about 16 default fragments) ride the bulk lane.
const BULK_BYTES: usize = 16 * 469;
/// Progress events per transfer (every 5 %).
const PROGRESS_STEPS: usize = 20;
/// Bound control traffic between bulk frames, even with continuously refilled lanes.
const URGENT_BURST: usize = 8;
const URGENT_WINDOW: Duration = Duration::from_secs(5);
/// Give the receiving BLE stack time to process a file fragment after local
/// handoff. Android uses the same inter-fragment delay on its sending path.
pub(crate) const FILE_FRAGMENT_GAP: Duration = Duration::from_millis(20);

/// Where frames go: the live BLE links, or a test double. The port for
/// deterministic tests of everything above it.
pub(crate) trait FrameSink: Send + Sync + 'static {
    /// Queue a frame on the live links for untracked traffic.
    fn broadcast(
        &self,
        frame: &[u8],
        skip: &[String],
        targets: Option<&[LinkKey]>,
    ) -> impl Future<Output = usize> + Send;
    /// Await the local result for every link whose writer took this frame.
    fn broadcast_tracked(
        &self,
        frame: &[u8],
        skip: &[String],
        targets: Option<&[LinkKey]>,
        file: bool,
    ) -> impl Future<Output = Vec<LinkHandoff>> + Send;
    /// None denotes a sink without native writer identities (test doubles).
    fn link_targets(&self) -> impl Future<Output = Option<Vec<LinkTarget>>> + Send {
        async { None }
    }
    /// Smallest single-write size across links, once negotiated.
    fn write_limit(&self) -> impl Future<Output = Option<usize>> + Send;
}

impl FrameSink for BleCentral {
    async fn broadcast(&self, frame: &[u8], skip: &[String], targets: Option<&[LinkKey]>) -> usize {
        BleCentral::broadcast_on(self, frame, skip, targets).await.unwrap_or(0)
    }

    async fn broadcast_tracked(
        &self,
        frame: &[u8],
        skip: &[String],
        targets: Option<&[LinkKey]>,
        file: bool,
    ) -> Vec<LinkHandoff> {
        if cfg!(windows) && file {
            self.broadcast_tracked_acknowledged_on(frame, skip, targets).await
        } else {
            self.broadcast_tracked_on(frame, skip, targets).await
        }
    }

    async fn link_targets(&self) -> Option<Vec<LinkTarget>> {
        Some(BleCentral::link_targets(self).await)
    }

    async fn write_limit(&self) -> Option<usize> {
        BleCentral::write_limit(self).await
    }
}

/// What one queued packet did on the radio. `links_per_frame` names, for
/// each frame in order, the links that accepted it; `consistent_links` is
/// the intersection: a link that carried every frame of the packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendOutcome {
    pub frames: usize,
    pub links_per_frame: Vec<Vec<String>>,
    pub consistent_links: Vec<String>,
    pub uncertain: bool,
    pub(crate) repair_frames: Vec<Vec<u8>>,
}

impl SendOutcome {
    /// Every frame crossed at least one common link's write boundary.
    pub fn handed_off(&self) -> bool {
        self.frames > 0 && !self.consistent_links.is_empty()
    }

    /// Some frames went out but no single link carried them all.
    pub fn partial(&self) -> bool {
        !self.handed_off() && (self.uncertain || self.links_per_frame.iter().any(|links| !links.is_empty()))
    }
}

#[derive(Debug)]
pub(crate) enum QueueError {
    NoRadio,
    Full,
    Closed,
}

#[derive(Default)]
struct Handoffs {
    links_per_frame: Vec<Vec<LinkKey>>,
    uncertain: bool,
}

impl Handoffs {
    fn observe(&mut self, results: Vec<LinkHandoff>) -> usize {
        let mut links = Vec::new();
        for result in results {
            if result.handed_off {
                links.push(result.link);
            } else {
                self.uncertain = true;
            }
        }
        let count = links.len();
        self.links_per_frame.push(links);
        count
    }

    fn finish(self) -> SendOutcome {
        let names = |mut links: Vec<LinkKey>| {
            links.sort();
            links.dedup_by(|a, b| a.id == b.id);
            links.into_iter().map(|link| link.id).collect()
        };
        let common = self.links_per_frame.first().map_or_else(Vec::new, |first| {
            first.iter().filter(|link| self.links_per_frame.iter().all(|frame| frame.contains(link))).cloned().collect()
        });
        SendOutcome {
            frames: self.links_per_frame.len(),
            links_per_frame: self.links_per_frame.into_iter().map(names).collect(),
            consistent_links: names(common),
            uncertain: self.uncertain,
            repair_frames: Vec::new(),
        }
    }
}

/// A flushed spool retry: the held-since timestamp freshens the spool
/// window, and the drained key rides as the in-flight claim for the
/// attempt.
struct SpoolRetry {
    since: Instant,
    claim: Option<(String, String)>,
}

struct Job {
    packet: Packet,
    plan: Plan,
    routing: Option<Routing>,
    spool: Option<(Arc<Mutex<RelaySpool>>, Instant)>,
    /// The drained key this job owns from a flush: it stays in flight until
    /// the job settles, and arrivals without it are duplicates.
    claim: Option<(String, String)>,
    retry_deadline: Option<Instant>,
    /// Tell the user when no live link accepted the packet.
    report: bool,
    /// Chat line whose send progress the UI shows.
    progress: Option<String>,
    /// A caller waiting for the radio evidence of this packet.
    result: Option<oneshot::Sender<SendOutcome>>,
    slot: Option<OwnedSemaphorePermit>,
}

struct Routing {
    links: Arc<Mutex<LinkBindings>>,
    ingress: Option<RelayIngress>,
}

#[derive(Clone)]
pub(crate) struct RelayIngress {
    link: String,
    generation: Option<u64>,
    peer: Option<String>,
}

impl RelayIngress {
    #[cfg(test)]
    pub(crate) fn for_test(link: &str) -> Self {
        Self { link: link.into(), generation: Some(1), peer: None }
    }

    #[cfg(test)]
    pub(crate) fn link(&self) -> &str {
        &self.link
    }
}

impl Routing {
    fn plan(&mut self, packet: &Packet, targets: Option<&[LinkTarget]>, excluded: &[String]) -> Plan {
        let links = self.links.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // Resolve and retain the original ingress peer under the same binding
        // snapshot used by the plan. A replacement generation cannot supply it.
        if let Some(ingress) = self.ingress.as_mut() {
            if ingress.peer.is_none()
                && links.key(&ingress.link).is_some_and(|key| Some(key.generation) == ingress.generation)
            {
                ingress.peer = links.peer_of(&ingress.link).map(str::to_owned);
            }
        }
        let observed = links.views();
        if let (Some(targets), Some(recipient)) = (targets, fanout::recipient(packet)) {
            let bound = observed.iter().filter(|view| view.peer == Some(recipient.as_str()));
            if bound.clone().next().is_some()
                && !bound
                    .clone()
                    .any(|view| targets.iter().any(|target| links.key(view.id).as_ref() == Some(&target.key)))
            {
                return Plan {
                    skip: targets.iter().map(|target| target.key.id.clone()).collect(),
                    skip_single: Vec::new(),
                    spool: fanout::can_hold_directed(packet),
                };
            }
        }
        let views = if let Some(targets) = targets {
            targets
                .iter()
                .map(|target| {
                    observed
                        .iter()
                        .find(|view| view.id == target.key.id && links.key(view.id).as_ref() == Some(&target.key))
                        .copied()
                        .unwrap_or(LinkView { id: &target.key.id, peer: None, up_at: Instant::now() })
                })
                .collect()
        } else {
            observed
        };
        let (ingress_link, ingress_peer) = self.ingress.as_ref().map_or((None, None), |ingress| {
            let observed = links.key(&ingress.link);
            let same_writer = targets.map_or_else(
                || {
                    ingress.generation.is_none()
                        || observed.as_ref().is_none_or(|key| Some(key.generation) == ingress.generation)
                },
                |targets| {
                    targets.iter().any(|target| {
                        target.key.id == ingress.link && Some(target.key.generation) == ingress.generation
                    })
                },
            );
            (same_writer.then_some(ingress.link.as_str()), ingress.peer.as_deref())
        });
        let mut plan = fanout::plan_from(packet, &views, ingress_link, ingress_peer, excluded);
        if let Some(id) = ingress_link {
            if !fanout::possibly_shared(id) && !plan.skip.iter().any(|skip| skip == id) {
                plan.skip.push(id.to_owned());
            }
        }
        plan
    }
}

impl Job {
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
    /// Held packets handed off in full by one or more writer generations.
    pub spool_sent: u64,
    /// Duplicate arrivals of a directed packet whose flushed retry is still
    /// under way: dropped instead of dispatched twice.
    pub spool_dropped: u64,
    /// Outbound queue admissions refused because the queue was full.
    pub queue_dropped: u64,
}

pub struct Outbound<S: FrameSink = BleCentral> {
    lanes: Option<(UnboundedSender<Job>, UnboundedSender<Job>)>,
    evt_tx: Sender<UiEvent>,
    central: Option<Arc<S>>,
    stats: Arc<Mutex<SendStats>>,
    links: Arc<Mutex<LinkBindings>>,
    spool: Arc<Mutex<RelaySpool>>,
    slots: Option<Arc<Semaphore>>,
    worker: Option<Arc<tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>>,
}

impl<S: FrameSink> Clone for Outbound<S> {
    fn clone(&self) -> Self {
        Self {
            lanes: self.lanes.clone(),
            evt_tx: self.evt_tx.clone(),
            central: self.central.clone(),
            stats: self.stats.clone(),
            links: self.links.clone(),
            spool: self.spool.clone(),
            slots: self.slots.clone(),
            worker: self.worker.clone(),
        }
    }
}

impl<S: FrameSink> Outbound<S> {
    pub fn spawn(central: Option<Arc<S>>, evt_tx: Sender<UiEvent>) -> Self {
        Self::with_capacity(central, evt_tx, None)
    }

    pub(crate) fn with_capacity(central: Option<Arc<S>>, evt_tx: Sender<UiEvent>, capacity: Option<usize>) -> Self {
        let slots = capacity.map(|capacity| Arc::new(Semaphore::new(capacity)));
        let stats = Arc::new(Mutex::new(SendStats::default()));
        let (links, spool) = (Arc::default(), Arc::default());
        let Some(radio) = central.clone() else {
            return Self { lanes: None, evt_tx, central, stats, links, spool, slots, worker: None };
        };
        let (urgent_tx, urgent_rx) = unbounded_channel();
        let (bulk_tx, bulk_rx) = unbounded_channel();
        let worker = Arc::new(tokio::sync::Mutex::new(Some(tokio::spawn(run(
            radio,
            urgent_rx,
            bulk_rx,
            evt_tx.clone(),
            stats.clone(),
        )))));
        Self { lanes: Some((urgent_tx, bulk_tx)), evt_tx, central, stats, links, spool, slots, worker: Some(worker) }
    }

    pub(crate) async fn stop(&self) {
        if let Some(worker) = &self.worker {
            if let Some(task) = worker.lock().await.take() {
                task.abort();
                let _ = task.await;
            }
        }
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
        let _ = self.enqueue(packet, None, false, None, None);
    }

    pub(crate) fn relay_ingress(&self, link: &str, generation: Option<u64>) -> RelayIngress {
        let links = self.links();
        let peer = links
            .key(link)
            .filter(|key| Some(key.generation) == generation)
            .and_then(|_| links.peer_of(link))
            .map(str::to_owned);
        RelayIngress { link: link.into(), generation, peer }
    }

    pub(crate) fn relay_from(&self, packet: &Packet, ingress: RelayIngress) {
        let _ = self.enqueue(packet, Some(ingress), false, None, None);
    }

    /// Queue a packet the user sent; surfaces an error if nothing was linked.
    pub fn send_reported(&self, packet: &Packet) {
        let _ = self.enqueue(packet, None, true, None, None);
    }

    /// Queue a packet and get a channel that delivers the radio evidence
    /// after bounded local receipt collection for every frame. A timeout
    /// leaves already-started native work uncertain, not settled.
    pub(crate) fn send_tracked(&self, packet: &Packet) -> Result<oneshot::Receiver<SendOutcome>, QueueError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_full(packet, None, false, None, Some(tx), None)?;
        Ok(rx)
    }

    /// Queue a file; the UI shows progress on the chat line `line_id`.
    pub fn send_file(&self, packet: &Packet, line_id: &str) {
        if self.enqueue(packet, None, false, Some(line_id.to_string()), None).is_err() {
            let _ = self.evt_tx.send(UiEvent::FileSend { id: line_id.into(), status: FileSendStatus::NoHandoff });
        }
    }

    /// A link came up: send what was held for one, if still fresh.
    pub fn flush_spool(&self) {
        let (held, expired) = self.spool.lock().map(|mut s| s.drain_reported(Instant::now())).unwrap_or_default();
        report_expired(&self.evt_tx, expired);
        for (packet, since, ingress, report) in held {
            let claim = fanout::recipient(&packet).map(|recipient| (recipient, fanout::message_id(&packet)));
            let retry = Some(SpoolRetry { since, claim });
            if matches!(self.enqueue_full(&packet, ingress.clone(), report, None, None, retry), Err(QueueError::Full)) {
                if let Some(recipient) = fanout::recipient(&packet) {
                    if let Ok(mut spool) = self.spool.lock() {
                        let message_id = fanout::message_id(&packet);
                        // No job owns the drained key when capacity admission fails.
                        spool.release(&recipient, &message_id);
                        let (_, evicted) =
                            spool.hold_reported(&packet, recipient.clone(), message_id.clone(), since, ingress, report);
                        report_expired(
                            &self.evt_tx,
                            evicted + usize::from(report && !spool.contains(&recipient, &message_id)),
                        );
                    }
                }
            }
        }
    }

    pub fn prune_spool(&self) {
        if let Ok(mut spool) = self.spool.lock() {
            report_expired(&self.evt_tx, spool.prune(Instant::now()));
        }
    }

    fn enqueue(
        &self,
        packet: &Packet,
        ingress: Option<RelayIngress>,
        report: bool,
        progress: Option<String>,
        retry: Option<SpoolRetry>,
    ) -> Result<(), QueueError> {
        let result = self.enqueue_full(packet, ingress, report, progress, None, retry);
        if matches!(result, Err(QueueError::Full)) {
            if report {
                report_undelivered(&self.evt_tx);
            }
            if let Ok(mut stats) = self.stats.lock() {
                stats.queue_dropped += 1;
            }
        }
        result
    }

    fn enqueue_full(
        &self,
        packet: &Packet,
        ingress: Option<RelayIngress>,
        report: bool,
        progress: Option<String>,
        result: Option<oneshot::Sender<SendOutcome>>,
        retry: Option<SpoolRetry>,
    ) -> Result<(), QueueError> {
        let type_name = MessageType::from_u8(packet.type_id).map_or("unknown", |t| t.as_str());
        let routing = Routing { links: self.links.clone(), ingress };
        // Tracked requests own their result. Desktop encrypted media has a
        // separate receipt-driven retry owner and must retain its file line.
        let spool = (result.is_none() && progress.is_none() && fanout::can_hold_directed(packet))
            .then(|| (self.spool.clone(), retry.as_ref().map_or_else(Instant::now, |r| r.since)));
        if let Ok(mut stats) = self.stats.lock() {
            *stats.queued.entry(type_name).or_default() += 1;
            if self.lanes.is_none() {
                stats.no_link += 1;
            }
        }
        let Some((urgent, bulk)) = &self.lanes else {
            if let Some((recipient, message_id)) = retry.as_ref().and_then(|retry| retry.claim.as_ref()) {
                if let Ok(mut spool) = self.spool.lock() {
                    spool.release(recipient, message_id);
                }
            }
            if report {
                report_undelivered(&self.evt_tx);
            }
            return Err(QueueError::NoRadio);
        };
        let slot = self
            .slots
            .as_ref()
            .map(|slots| slots.clone().try_acquire_owned())
            .transpose()
            .map_err(|_| QueueError::Full)?;
        let large = packet.encode(false).is_some_and(|b| b.len() > BULK_BYTES);
        let lane = if progress.is_some() || large || packet.type_id == MessageType::FileTransfer as u8 {
            bulk
        } else {
            urgent
        };
        lane.send(Job {
            packet: packet.clone(),
            plan: Plan::default(),
            routing: Some(routing),
            spool,
            claim: retry.as_ref().and_then(|r| r.claim.clone()),
            retry_deadline: retry.as_ref().map(|r| r.since + crate::relay_spool::WINDOW),
            report,
            progress,
            result,
            slot,
        })
        .map_err(|err| {
            // A job the lane refused never reaches `step`, so a drained
            // key would stay in flight until restart; end the claim here.
            release_claim(&err.0);
            if report {
                report_undelivered(&self.evt_tx);
            }
            QueueError::Closed
        })
    }
}

fn hold(job: &Job, stats: &Mutex<SendStats>, evt_tx: &Sender<UiEvent>) -> bool {
    let Some((spool, since)) = &job.spool else { return false };
    let Some(recipient) = fanout::recipient(&job.packet) else { return false };
    if since.elapsed() > crate::relay_spool::WINDOW {
        return false;
    }
    let Ok(mut spool) = spool.lock() else { return false };
    let message_id = fanout::message_id(&job.packet);
    let (new, evicted_reports) = spool.hold_reported(
        &job.packet,
        recipient.clone(),
        message_id.clone(),
        *since,
        job.routing.as_ref().and_then(|routing| routing.ingress.clone()),
        job.report,
    );
    report_expired(evt_tx, evicted_reports);
    if new {
        // Only a send's first admission counts. A re-hold after a fruitless
        // flush is the same packet requeued with its original admission, not
        // another packet held; only `flush_spool` re-enqueues with a deadline.
        if job.retry_deadline.is_none() {
            if let Ok(mut stats) = stats.lock() {
                stats.spooled += 1;
            }
        }
    }
    spool.contains(&recipient, &message_id)
}

/// A file part-way out. Frames are cut when it reaches the front.
struct Transfer {
    job: Job,
    frames: Option<Vec<Vec<u8>>>,
    targets: Option<Vec<LinkKey>>,
    next: usize,
    accepted_frames: usize,
    replanned: bool,
    reported_step: usize,
    started: Instant,
    handoffs: Handoffs,
    next_file_frame_at: Option<tokio::time::Instant>,
}

impl Transfer {
    fn new(job: Job) -> Self {
        Self {
            job,
            frames: None,
            targets: None,
            next: 0,
            accepted_frames: 0,
            replanned: false,
            reported_step: 0,
            started: Instant::now(),
            handoffs: Handoffs::default(),
            next_file_frame_at: None,
        }
    }
}

async fn run<S: FrameSink>(
    sink: Arc<S>,
    mut urgent: UnboundedReceiver<Job>,
    mut bulk_rx: UnboundedReceiver<Job>,
    evt_tx: Sender<UiEvent>,
    stats: Arc<Mutex<SendStats>>,
) {
    let mut active_bulk: Option<Transfer> = None;
    let mut active_urgent: Option<Transfer> = None;
    loop {
        let burst_started = tokio::time::Instant::now();
        for _ in 0..URGENT_BURST {
            if burst_started.elapsed() >= URGENT_WINDOW && (active_bulk.is_some() || !bulk_rx.is_empty()) {
                break;
            }
            if active_urgent.is_none() {
                let Ok(job) = urgent.try_recv() else { break };
                active_urgent = Some(Transfer::new(job));
            }
            if step(&*sink, active_urgent.as_mut().unwrap(), &evt_tx, &stats).await {
                active_urgent = None;
            }
        }
        if active_bulk.is_none() {
            active_bulk = bulk_rx.try_recv().ok().map(Transfer::new);
        }
        let next_file_frame_at = active_bulk.as_ref().and_then(|transfer| transfer.next_file_frame_at);
        let bulk_ready = next_file_frame_at.is_none_or(|at| at <= tokio::time::Instant::now());
        if let Some(transfer) = active_bulk.as_mut().filter(|_| bulk_ready) {
            if step(&*sink, transfer, &evt_tx, &stats).await {
                active_bulk = None;
            }
            continue;
        }
        if active_urgent.is_some() {
            continue;
        }
        // A pacing deadline suspends only the bulk lane. Urgent traffic
        // can use the gap, and the burst bound gives bulk its next turn.
        tokio::select! {
            biased;
            job = urgent.recv(), if active_bulk.is_none() || !urgent.is_closed() || !urgent.is_empty() => match job {
                Some(job) => active_urgent = Some(Transfer::new(job)),
                None if active_bulk.is_some() => {},
                None => break,
            },
            _ = async {
                if let Some(at) = next_file_frame_at {
                    tokio::time::sleep_until(at).await;
                }
            }, if next_file_frame_at.is_some() => {},
            job = bulk_rx.recv(), if active_bulk.is_none() => match job {
                Some(job) => active_bulk = Some(Transfer::new(job)),
                None => break,
            },
        }
    }
}

/// Choose a common complete frame sequence for the initial eligible writers.
/// A packet-only writer that cannot fit the sequence within the wire fragment
/// ceiling must not dictate framing for all the other writers.
fn plan_frames(
    packet: &Packet,
    targets: Vec<LinkTarget>,
    default: &Plan,
    mut routing: Option<&mut Routing>,
) -> (Vec<Vec<u8>>, Vec<LinkKey>, bool) {
    let mut excluded = Vec::new();
    loop {
        let plan = routing
            .as_deref_mut()
            .map_or_else(|| default.clone(), |routing| routing.plan(packet, Some(&targets), &excluded));
        let selected: Vec<_> = targets
            .iter()
            .filter(|target| !plan.skip.contains(&target.key.id) && !excluded.contains(&target.key.id))
            .collect();
        if selected.is_empty() {
            return (Vec::new(), Vec::new(), plan.spool);
        }
        let preferred = selected.iter().filter_map(|target| target.write_limit).min();
        let strict = selected.iter().filter_map(|target| target.packet_capacity).min();
        let mut frames = frames_for_link(packet, preferred);
        if let Some(capacity) = strict {
            // A stream writer's small preferred write size is not a hard
            // limit. Try the strict limit before excluding packet writers.
            if (frames.is_empty() || frames.iter().any(|frame| frame.len() > capacity)) && preferred != strict {
                frames = frames_for_link(packet, strict);
            }
            if frames.is_empty() || frames.iter().any(|frame| frame.len() > capacity) {
                // Eliminate only the smallest incapable class; a larger
                // writer may be viable with a different fragment sequence.
                // Keep the full binding inventory for directed routing. An
                // incapable direct writer cannot turn into an unknown peer.
                excluded.extend(
                    selected
                        .iter()
                        .filter(|target| target.packet_capacity == Some(capacity))
                        .map(|target| target.key.id.clone()),
                );
                continue;
            }
        }
        // A stream writer without a native long write cannot carry a frame
        // the raised chunk pushed past its limit: its writer refuses (or the
        // OS write fails) frame by frame. Eliminate the smallest incapable
        // class, as the packet-capacity path does, and recompute.
        if let Some(limit) = selected
            .iter()
            .filter(|target| !target.long_write)
            .filter_map(|target| target.write_limit)
            .filter(|limit| frames.iter().any(|frame| frame.len() > *limit))
            .min()
        {
            excluded.extend(
                selected
                    .iter()
                    .filter(|target| !target.long_write && target.write_limit == Some(limit))
                    .map(|target| target.key.id.clone()),
            );
            continue;
        }
        let one_frame = frames.len() == 1;
        let keys = selected
            .into_iter()
            .filter(|target| !one_frame || !plan.skip_single.contains(&target.key.id))
            .map(|target| target.key.clone())
            .collect();
        return (frames, keys, plan.spool);
    }
}

/// Send one fragment of a transfer. Returns true when it is finished.
async fn step<S: FrameSink>(sink: &S, t: &mut Transfer, evt_tx: &Sender<UiEvent>, stats: &Mutex<SendStats>) -> bool {
    // A fresh arrival of a key whose flushed retry has not settled yet is
    // dropped: the flushed job owns the packet, and running both would
    // dispatch it twice. The key is held in the spool's in-flight set until
    // its job settles, whichever way that goes.
    if t.job.claim.is_none() && is_in_flight(&t.job) {
        tracing::debug!(
            recipient = ?fanout::recipient(&t.job.packet),
            "directed packet already being retried from the spool; duplicate dropped"
        );
        if let Ok(mut stats) = stats.lock() {
            stats.spool_dropped += 1;
        }
        return true;
    }
    if t.job.retry_deadline.is_some_and(|at| Instant::now() > at) && t.next == 0 {
        release_claim(&t.job);
        tracing::debug!(
            type = MessageType::from_u8(t.job.packet.type_id).map_or("unknown", |t| t.as_str()),
            recipient = ?fanout::recipient(&t.job.packet),
            "directed retry expired; the spool window closed with no send attempt"
        );
        report_expired(evt_tx, usize::from(t.job.report));
        return true;
    }
    if t.frames.is_none() {
        let targets = sink.link_targets().await;
        let frames = if let Some(targets) = targets {
            let mut planned = plan_frames(&t.job.packet, targets, &t.job.plan, t.job.routing.as_mut());
            if planned.1.is_empty() && fanout::recipient(&t.job.packet).is_some() {
                if let Some(refreshed) = sink.link_targets().await {
                    planned = plan_frames(&t.job.packet, refreshed, &t.job.plan, t.job.routing.as_mut());
                }
            }
            let (frames, selected, spool) = planned;
            if spool && hold(&t.job, stats, evt_tx) {
                // A re-hold before any frame ends this job, so its claim on
                // the drained key ends with it.
                release_claim(&t.job);
                return true;
            }
            t.targets = Some(selected);
            frames
        } else {
            if let Some(routing) = t.job.routing.as_mut() {
                t.job.plan = routing.plan(&t.job.packet, None, &[]);
            }
            if t.job.plan.spool && hold(&t.job, stats, evt_tx) {
                release_claim(&t.job);
                return true;
            }
            frames_for_link(&t.job.packet, sink.write_limit().await)
        };
        if t.job.progress.is_some() {
            tracing::info!(frames = frames.len(), "file: transfer started");
        }
        t.frames = Some(frames);
    }
    if t.next == 0 && t.job.retry_deadline.is_some_and(|at| Instant::now() > at) {
        tracing::debug!(
            type = MessageType::from_u8(t.job.packet.type_id).map_or("unknown", |t| t.as_str()),
            recipient = ?fanout::recipient(&t.job.packet),
            "directed retry expired after planning; no frame was dispatched"
        );
        release_claim(&t.job);
        report_expired(evt_tx, usize::from(t.job.report));
        return true;
    }
    let frames = t.frames.as_deref().unwrap_or_default();
    let total = frames.len();
    // Every fragment stream needs a common exact writer, even when no UI
    // or directed-spool result is requested.
    let tracked = total > 1
        || t.job.packet.type_id == MessageType::FileTransfer as u8
        || t.job.result.is_some()
        || t.job.report
        || t.job.progress.is_some()
        || t.job.spool.is_some()
        || t.job.retry_deadline.is_some();
    let exhausted = |targets: &Option<Vec<LinkKey>>| targets.as_ref().is_some_and(Vec::is_empty);
    if let Some(frame) = frames.get(t.next).filter(|_| !exhausted(&t.targets)) {
        let skip = if t.targets.is_some() { Vec::new() } else { t.job.skip(total) };
        let file = t.job.progress.is_some() || t.job.packet.type_id == MessageType::FileTransfer as u8;
        let count = if tracked {
            let receipts = sink.broadcast_tracked(frame, &skip, t.targets.as_deref(), file).await;
            retain_successful_writers(&mut t.targets, &receipts);
            t.handoffs.observe(receipts)
        } else {
            sink.broadcast(frame, &skip, t.targets.as_deref()).await
        };
        // A file cannot enter the directed spool. If its very first frame
        // was definitely refused, a fresh capacity snapshot may yield a
        // compatible layout. Never replay after any accepted or uncertain
        // native submission, and allow only one such replan.
        if file && count == 0 && t.next == 0 && !t.handoffs.uncertain && !t.replanned {
            t.replanned = true;
            t.frames = None;
            t.targets = None;
            t.handoffs = Handoffs::default();
            return false;
        }
        t.accepted_frames += usize::from(count > 0);
        t.next += 1;
        t.next_file_frame_at =
            (file && count > 0 && t.next < total).then(|| tokio::time::Instant::now() + FILE_FRAGMENT_GAP);
    }
    let done = t.next >= total || exhausted(&t.targets);
    let step_now = (t.accepted_frames * PROGRESS_STEPS).checked_div(total).unwrap_or(0);
    if let Some(id) = &t.job.progress {
        if !done && step_now > t.reported_step {
            t.reported_step = step_now;
            let percent = (step_now * 100 / PROGRESS_STEPS) as u8;
            let _ = evt_tx.send(UiEvent::FileSend { id: id.clone(), status: FileSendStatus::Sending(percent) });
        }
    }
    if done {
        if t.job.progress.is_some() {
            tracing::info!(
                frames = total,
                frames_accepted = t.accepted_frames,
                secs = t.started.elapsed().as_secs_f32(),
                "file: transfer finished"
            );
        }
        let complete = total > 0 && t.next == total && t.accepted_frames == total;
        // The claim ends before any re-hold: an uncertain result releases
        // the key without one, a definite refusal releases it so the
        // re-hold below succeeds, and a complete send just clears it.
        release_claim(&t.job);
        if !complete && !t.handoffs.uncertain && hold(&t.job, stats, evt_tx) {
            return true;
        }
        if t.accepted_frames == 0 && !t.handoffs.uncertain {
            if let Ok(mut stats) = stats.lock() {
                stats.no_link += 1;
            }
        } else if t.job.retry_deadline.is_some() && complete {
            if let Ok(mut stats) = stats.lock() {
                stats.spool_sent += 1;
            }
        }
        if t.job.report && !complete {
            report_undelivered(evt_tx);
        }
        // A published completion means the slot is available to its caller.
        drop(t.job.slot.take());
        if tracked {
            let mut outcome = std::mem::take(&mut t.handoffs).finish();
            // Keep planned frame indexing while reporting no evidence for
            // frames skipped after all eligible writers were lost.
            outcome.frames = total;
            outcome.links_per_frame.resize_with(total, Vec::new);
            if t.next != total {
                outcome.consistent_links.clear();
            }
            if let Some(id) = &t.job.progress {
                let status = if outcome.handed_off() {
                    FileSendStatus::HandedOff
                } else if outcome.partial() {
                    FileSendStatus::Unconfirmed
                } else {
                    FileSendStatus::NoHandoff
                };
                tracing::info!(
                    frames = total,
                    frames_handed_off = t.accepted_frames,
                    links = outcome.consistent_links.len(),
                    secs = t.started.elapsed().as_secs_f32(),
                    %status,
                    "file: local BLE send ended"
                );
                let _ = evt_tx.send(UiEvent::FileSend { id: id.clone(), status });
            }
            if let Some(result) = t.job.result.take() {
                if outcome.handed_off() && total > 1 {
                    outcome.repair_frames = t.frames.take().unwrap_or_default();
                }
                let _ = result.send(outcome);
            }
        }
    }
    done
}

fn retain_successful_writers(targets: &mut Option<Vec<LinkKey>>, receipts: &[LinkHandoff]) {
    let successful = |key: &LinkKey| receipts.iter().any(|receipt| receipt.handed_off && receipt.link == *key);
    if let Some(keys) = targets {
        keys.retain(successful);
    } else {
        *targets =
            Some(receipts.iter().filter(|receipt| receipt.handed_off).map(|receipt| receipt.link.clone()).collect());
    }
}

/// Whether the spool still holds an unsettled claim on this job's drained
/// key. Only arrivals without a claim can be duplicates.
fn is_in_flight(job: &Job) -> bool {
    let (Some((spool, _)), Some(recipient)) = (&job.spool, fanout::recipient(&job.packet)) else { return false };
    let message_id = fanout::message_id(&job.packet);
    spool.lock().map(|spool| spool.in_flight(&recipient, &message_id)).unwrap_or(false)
}

/// End the flushed job's claim on its key (see `RelaySpool::release`).
fn release_claim(job: &Job) {
    let (Some((spool, _)), Some((recipient, message_id))) = (&job.spool, &job.claim) else { return };
    if let Ok(mut spool) = spool.lock() {
        spool.release(recipient, message_id);
    }
}

fn report_expired(tx: &Sender<UiEvent>, count: usize) {
    if count > 0 {
        let _ =
            tx.send(UiEvent::Error(format!("{count} held BLE transfer(s) expired or were evicted before delivery.")));
    }
}

fn report_undelivered(tx: &Sender<UiEvent>) {
    let _ = tx.send(UiEvent::Error("BLE transfer incomplete. Check the connection and link capacity.".into()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use litchat_protocol::{Fragment, MessageType};
    use std::time::Duration;

    /// Records frames in send order; each takes a millisecond, like a slow radio.
    #[derive(Default)]
    struct Recorder {
        frames: Mutex<Vec<Vec<u8>>>,
        skips: Mutex<Vec<Vec<String>>>,
        completed_at: Mutex<Vec<tokio::time::Instant>>,
        tracked_files: Mutex<Vec<bool>>,
    }

    impl FrameSink for Recorder {
        async fn broadcast(&self, frame: &[u8], skip: &[String], _targets: Option<&[LinkKey]>) -> usize {
            tokio::time::sleep(Duration::from_millis(1)).await;
            self.frames.lock().unwrap().push(frame.to_vec());
            self.skips.lock().unwrap().push(skip.to_vec());
            self.completed_at.lock().unwrap().push(tokio::time::Instant::now());
            1
        }

        async fn broadcast_tracked(
            &self,
            frame: &[u8],
            skip: &[String],
            targets: Option<&[LinkKey]>,
            file: bool,
        ) -> Vec<LinkHandoff> {
            self.tracked_files.lock().unwrap().push(file);
            self.broadcast(frame, skip, targets).await;
            vec![LinkHandoff { link: LinkKey { id: "test".into(), generation: 1 }, handed_off: true }]
        }

        async fn write_limit(&self) -> Option<usize> {
            Some(LINK_LIMIT)
        }
    }

    const LINK_LIMIT: usize = 244;

    fn packet(type_id: MessageType, len: usize) -> Packet {
        let payload = (0..len as u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8).collect();
        Packet::new(type_id as u8, [7; 8], payload)
    }

    #[derive(Default)]
    struct ShrinkingFileSink {
        attempts: Mutex<Vec<Vec<u8>>>,
        uncertain_first: bool,
        refuse_all: bool,
    }

    impl FrameSink for ShrinkingFileSink {
        async fn broadcast(&self, _: &[u8], _: &[String], _: Option<&[LinkKey]>) -> usize {
            unreachable!("files require native receipts")
        }

        async fn broadcast_tracked(
            &self,
            frame: &[u8],
            _: &[String],
            _: Option<&[LinkKey]>,
            _file: bool,
        ) -> Vec<LinkHandoff> {
            let mut attempts = self.attempts.lock().unwrap();
            attempts.push(frame.to_vec());
            let link = LinkKey { id: "peer".into(), generation: 1 };
            if attempts.len() == 1 {
                assert!(frame.len() > 64);
                if self.uncertain_first {
                    return vec![LinkHandoff { link, handed_off: false }];
                }
                return Vec::new();
            }
            assert!(frame.len() <= 64, "the fresh plan respects the smaller capacity");
            if self.refuse_all {
                Vec::new()
            } else {
                vec![LinkHandoff { link, handed_off: true }]
            }
        }

        async fn write_limit(&self) -> Option<usize> {
            unreachable!("snapshot supplies the limit")
        }

        async fn link_targets(&self) -> Option<Vec<LinkTarget>> {
            let limit = if self.attempts.lock().unwrap().is_empty() { 244 } else { 64 };
            Some(vec![LinkTarget {
                key: LinkKey { id: "peer".into(), generation: 1 },
                write_limit: Some(limit),
                packet_capacity: Some(limit),
                long_write: false,
            }])
        }
    }

    #[tokio::test]
    async fn file_replans_once_after_a_definite_first_frame_refusal() {
        for (uncertain_first, refuse_all) in [(false, false), (true, false), (false, true)] {
            let sink = ShrinkingFileSink { uncertain_first, refuse_all, ..Default::default() };
            use rand::{Rng, SeedableRng};
            let mut file = packet(MessageType::FileTransfer, 1_000);
            rand::rngs::StdRng::seed_from_u64(7).fill(file.payload.as_mut_slice());
            let expected = file.payload.clone();
            let mut transfer = Transfer::new(Job {
                packet: file,
                plan: Plan::default(),
                routing: None,
                spool: None,
                claim: None,
                retry_deadline: None,
                report: true,
                progress: Some("file".into()),
                result: None,
                slot: None,
            });
            let (tx, events) = std::sync::mpsc::channel();
            let stats = Mutex::default();
            // Cap the number of scheduler steps: a refusal loop is a failure.
            let mut finished = false;
            for _ in 0..256 {
                if step(&sink, &mut transfer, &tx, &stats).await {
                    finished = true;
                    break;
                }
            }
            assert!(finished);
            let attempts = sink.attempts.lock().unwrap();
            if uncertain_first {
                assert_eq!(attempts.len(), 1, "uncertain writes must not be replayed");
            } else if refuse_all {
                assert_eq!(attempts.len(), 2, "at most one replan is allowed");
            } else {
                assert!(attempts.len() > 2);
                assert_eq!(transfer.accepted_frames, attempts.len() - 1);
                let mut assembler = litchat_protocol::FragmentAssembler::new();
                let completed = attempts[1..].iter().find_map(|frame| {
                    let envelope = Packet::decode(frame).unwrap();
                    assembler.ingest(Fragment::decode(&envelope.payload).unwrap())
                });
                assert_eq!(completed.unwrap().payload, expected);
            }
            assert_eq!(
                events.try_iter().any(|event| matches!(event, UiEvent::Error(_))),
                uncertain_first || refuse_all
            );
        }
    }

    #[test]
    fn a_writer_without_a_handoff_entry_is_dropped_without_marking_uncertainty() {
        // A refused frame arrives as no handoff entry at all (the central
        // maps WriteResult::Refused to no entry), so a writer that closed
        // before dequeuing the frame stops being selected and — unlike an
        // uncertain handoff — leaves the transfer's uncertainty unset, which
        // is what lets the directed spool re-hold the packet for its retry.
        let key = LinkKey { id: "AA:BB".into(), generation: 1 };
        let mut refused = Some(vec![key.clone()]);
        retain_successful_writers(&mut refused, &[]);
        assert_eq!(refused, Some(Vec::new()));
        let mut uncertain = Some(vec![key.clone()]);
        retain_successful_writers(&mut uncertain, &[LinkHandoff { link: key.clone(), handed_off: false }]);
        assert_eq!(uncertain, Some(Vec::new()));
        let mut handed = Some(vec![key.clone()]);
        retain_successful_writers(&mut handed, &[LinkHandoff { link: key.clone(), handed_off: true }]);
        assert_eq!(handed, Some(vec![key]));
        let mut first_receipts = None;
        retain_successful_writers(&mut first_receipts, &[]);
        assert_eq!(first_receipts, Some(Vec::new()));
    }

    #[test]
    fn packet_planning_excludes_only_incapable_notification_writers() {
        let packet = packet(MessageType::Message, 2_000);
        let target = |id: &str, capacity| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: capacity,
            packet_capacity: capacity,
            long_write: false,
        };
        let (frames, selected, _) = plan_frames(
            &packet,
            vec![target("tiny", Some(22)), target("small", Some(64)), target("central", None)],
            &Plan::default(),
            None,
        );
        assert!(frames.len() > 1);
        assert!(frames.iter().all(|frame| frame.len() <= 64));
        assert_eq!(selected.iter().map(|key| key.id.as_str()).collect::<Vec<_>>(), ["small", "central"]);
        let mut assembler = litchat_protocol::FragmentAssembler::new();
        let completed = frames.iter().find_map(|frame| {
            let part = Packet::decode(frame).unwrap();
            assembler.ingest(Fragment::decode(&part.payload).unwrap())
        });
        assert_eq!(completed.unwrap().payload, packet.payload);
    }

    #[test]
    fn a_raised_chunk_excludes_stream_writers_without_a_long_write() {
        use rand::{Rng, SeedableRng};
        // 32 KiB at a 100-byte preference: chunk_for_link raises the chunk so
        // the piece count fits MAX_FRAGMENTS, and the frames it yields are
        // larger than the smaller writer's limit. Without a native long write
        // that writer would refuse (or fail at the OS) frame by frame.
        let mut packet = packet(MessageType::Message, 32 * 1024);
        rand::rngs::StdRng::seed_from_u64(17).fill(packet.payload.as_mut_slice());
        let target = |id: &str, limit| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: Some(limit),
            packet_capacity: None,
            long_write: false,
        };
        let (frames, selected, _) =
            plan_frames(&packet, vec![target("small", 100), target("central", 244)], &Plan::default(), None);
        assert_eq!(selected.iter().map(|key| key.id.as_str()).collect::<Vec<_>>(), ["central"]);
        assert!(frames.iter().all(|frame| frame.len() <= 244));
        let mut assembler = litchat_protocol::FragmentAssembler::new();
        let rebuilt = frames.iter().find_map(|frame| {
            let part = Packet::decode(frame).unwrap();
            assembler.ingest(Fragment::decode(&part.payload).unwrap())
        });
        assert_eq!(rebuilt.unwrap().payload, packet.payload);
    }

    #[test]
    fn a_raised_chunk_stays_plannable_for_long_write_stream_writers() {
        use rand::{Rng, SeedableRng};
        let mut packet = packet(MessageType::Message, 32 * 1024);
        rand::rngs::StdRng::seed_from_u64(17).fill(packet.payload.as_mut_slice());
        let target = |id: &str, limit| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: Some(limit),
            packet_capacity: None,
            long_write: true,
        };
        let (frames, selected, _) =
            plan_frames(&packet, vec![target("small", 100), target("central", 244)], &Plan::default(), None);
        assert_eq!(
            selected.iter().map(|key| key.id.as_str()).collect::<Vec<_>>(),
            ["small", "central"],
            "a writer that can long-write keeps a raised-chunk sequence"
        );
        assert!(frames.iter().any(|frame| frame.len() > 100), "the sequence genuinely needs the long write");
        let mut assembler = litchat_protocol::FragmentAssembler::new();
        let rebuilt = frames.iter().find_map(|frame| {
            let part = Packet::decode(frame).unwrap();
            assembler.ingest(Fragment::decode(&part.payload).unwrap())
        });
        assert_eq!(rebuilt.unwrap().payload, packet.payload);
    }

    #[test]
    fn a_packet_writer_mixed_with_incapable_stream_writers_keeps_capacity_planning() {
        use rand::{Rng, SeedableRng};
        let mut packet = packet(MessageType::Message, 32 * 1024);
        rand::rngs::StdRng::seed_from_u64(17).fill(packet.payload.as_mut_slice());
        let stream = |id: &str, limit| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: Some(limit),
            packet_capacity: None,
            long_write: false,
        };
        let (frames, selected, _) = plan_frames(
            &packet,
            vec![
                LinkTarget {
                    key: LinkKey { id: "in:tiny".into(), generation: 1 },
                    write_limit: Some(64),
                    packet_capacity: Some(64),
                    long_write: false,
                },
                stream("small", 100),
                stream("central", 244),
            ],
            &Plan::default(),
            None,
        );
        assert_eq!(selected.iter().map(|key| key.id.as_str()).collect::<Vec<_>>(), ["central"]);
        assert!(frames.iter().all(|frame| frame.len() <= 244));
    }

    #[test]
    fn only_stream_writers_without_a_long_write_yield_an_empty_plan() {
        use rand::{Rng, SeedableRng};
        let mut packet = packet(MessageType::Message, 32 * 1024);
        rand::rngs::StdRng::seed_from_u64(17).fill(packet.payload.as_mut_slice());
        let targets = vec![LinkTarget {
            key: LinkKey { id: "small".into(), generation: 1 },
            write_limit: Some(100),
            packet_capacity: None,
            long_write: false,
        }];
        let (frames, selected, _) = plan_frames(&packet, targets, &Plan::default(), None);
        assert!(frames.is_empty());
        assert!(selected.is_empty(), "an unusable writer is excluded, never handed an oversized frame");
    }

    #[test]
    fn a_large_public_transfer_falls_back_to_a_stream_writer() {
        use rand::{Rng, SeedableRng};
        let mut packet = packet(MessageType::Message, 32 * 1024);
        rand::rngs::StdRng::seed_from_u64(17).fill(packet.payload.as_mut_slice());
        let targets = vec![
            LinkTarget {
                key: LinkKey { id: "in:tiny".into(), generation: 1 },
                write_limit: Some(64),
                packet_capacity: Some(64),
                long_write: false,
            },
            LinkTarget {
                key: LinkKey { id: "central".into(), generation: 2 },
                write_limit: Some(244),
                packet_capacity: None,
                long_write: true,
            },
        ];
        let (frames, selected, _) = plan_frames(&packet, targets, &Plan::default(), None);
        assert_eq!(selected, [LinkKey { id: "central".into(), generation: 2 }]);
        assert!(frames.len() > 1);
        let mut assembler = litchat_protocol::FragmentAssembler::public_only();
        let rebuilt = frames.iter().find_map(|frame| {
            let part = Packet::decode(frame).unwrap();
            assembler.ingest(Fragment::decode(&part.payload).unwrap())
        });
        assert_eq!(rebuilt.unwrap().payload, packet.payload);
    }

    /// The frame bytes and piece count of a broadcast fragment sequence for
    /// `wire_len` encoded bytes on a link that fits `link` bytes per write,
    /// re-derived from the fragmenting rules: the chunk is the fit, raised
    /// to the count that stays within the 256-piece wire ceiling.
    fn expected_layout(link: usize, wire_len: usize) -> (usize, usize) {
        let overhead = 14 + 8 + 13; // v1 header, sender, fragment metadata
        let chunk = link.saturating_sub(overhead).min(469).max(wire_len.div_ceil(256));
        (overhead + chunk, wire_len.div_ceil(chunk))
    }

    #[test]
    fn a_sequence_built_at_the_smallest_stream_writer_is_carried_by_every_stream_writer() {
        use rand::{Rng, SeedableRng};
        let mut packet = packet(MessageType::Message, 32 * 1024);
        rand::rngs::StdRng::seed_from_u64(17).fill(packet.payload.as_mut_slice());
        let wire = packet.encode(false).unwrap().len();
        // At a 100-byte single-write preference the 256-piece ceiling raises
        // the chunk, so the frames exceed the preference; the central's
        // reliable long write carries them, so the smallest-preference
        // sequence is one both writers can carry.
        let (frame_at_100, count_at_100) = expected_layout(100, wire);
        let at_100 = frames_for_link(&packet, Some(100));
        assert_eq!(at_100.first().unwrap().len(), frame_at_100);
        assert_eq!(at_100.len(), count_at_100);
        assert!(at_100[0].len() > 100, "the raised chunk exceeds the smallest single-write size");
        let (frame_at_244, count_at_244) = expected_layout(244, wire);
        let at_244 = frames_for_link(&packet, Some(244));
        assert_eq!(at_244.first().unwrap().len(), frame_at_244);
        assert_eq!(at_244.len(), count_at_244);
        assert!(at_244.iter().all(|frame| frame.len() <= 244));
        for frames in [&at_100, &at_244] {
            let mut assembler = litchat_protocol::FragmentAssembler::public_only();
            let rebuilt = frames.iter().find_map(|frame| {
                let part = Packet::decode(frame).unwrap();
                assembler.ingest(Fragment::decode(&part.payload).unwrap())
            });
            assert_eq!(rebuilt.unwrap().payload, packet.payload);
        }
        let target = |id: &str, limit: usize| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: Some(limit),
            packet_capacity: None,
            long_write: true,
        };
        let (planned, keys, _) =
            plan_frames(&packet, vec![target("s100", 100), target("s244", 244)], &Plan::default(), None);
        // Stream ids are minted fresh per split, so compare the layout.
        assert_eq!(planned.len(), at_100.len(), "the plan is built at the smallest preference");
        assert!(planned.iter().zip(&at_100).all(|(a, b)| a.len() == b.len()));
        assert_eq!(keys.iter().map(|key| key.id.as_str()).collect::<Vec<_>>(), ["s100", "s244"]);
    }

    #[test]
    fn a_packet_writer_is_packed_by_capacity_alongside_stream_writers() {
        use rand::{Rng, SeedableRng};
        let mut packet = packet(MessageType::Message, 32 * 1024);
        rand::rngs::StdRng::seed_from_u64(17).fill(packet.payload.as_mut_slice());
        let stream = |id: &str, limit: usize| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: Some(limit),
            packet_capacity: None,
            long_write: true,
        };
        let packet_writer = |id: &str, capacity: usize| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: Some(capacity),
            packet_capacity: Some(capacity),
            long_write: false,
        };
        let (frames, keys, _) = plan_frames(
            &packet,
            vec![stream("s100", 100), stream("s244", 244), packet_writer("p244", 244)],
            &Plan::default(),
            None,
        );
        let reference = frames_for_link(&packet, Some(100));
        assert!(
            frames.len() == reference.len() && frames.iter().zip(&reference).all(|(a, b)| a.len() == b.len()),
            "the raised sequence fits the packet writer"
        );
        assert!(frames.iter().all(|frame| frame.len() <= 244));
        assert_eq!(keys.iter().map(|key| key.id.as_str()).collect::<Vec<_>>(), ["s100", "s244", "p244"]);
        let (frames, keys, _) = plan_frames(
            &packet,
            vec![stream("s100", 100), stream("s244", 244), packet_writer("p100", 100)],
            &Plan::default(),
            None,
        );
        assert!(
            frames.len() == reference.len() && frames.iter().zip(&reference).all(|(a, b)| a.len() == b.len()),
            "the stream writers keep their sequence"
        );
        assert_eq!(
            keys.iter().map(|key| key.id.as_str()).collect::<Vec<_>>(),
            ["s100", "s244"],
            "the smallest incapable class is excluded, not handed frames it cannot send"
        );
    }

    #[test]
    fn a_retry_under_a_different_layout_mints_a_stream_the_receiver_assembles() {
        use rand::{Rng, SeedableRng};
        let mut packet = packet(MessageType::Message, 32 * 1024);
        rand::rngs::StdRng::seed_from_u64(17).fill(packet.payload.as_mut_slice());
        let stream_target = |id: &str, generation: u64, limit: usize| LinkTarget {
            key: LinkKey { id: id.into(), generation },
            write_limit: Some(limit),
            packet_capacity: None,
            long_write: true,
        };
        let (first, _, _) = plan_frames(&packet, vec![stream_target("first", 1, 100)], &Plan::default(), None);
        assert!(first.len() > 1);
        let mut receiver = litchat_protocol::FragmentAssembler::public_only();
        for frame in &first[..first.len() / 2] {
            let part = Packet::decode(frame).unwrap();
            receiver.ingest(Fragment::decode(&part.payload).unwrap());
        }
        let (retry, _, _) = plan_frames(&packet, vec![stream_target("second", 2, 244)], &Plan::default(), None);
        let stream = |frames: &[Vec<u8>]| {
            let piece = Packet::decode(&frames[0]).unwrap();
            Fragment::decode(&piece.payload).unwrap().id
        };
        assert_ne!(stream(&first), stream(&retry), "a replanned send mints a fresh stream id");
        let rebuilt = retry.iter().find_map(|frame| {
            let part = Packet::decode(frame).unwrap();
            receiver.ingest(Fragment::decode(&part.payload).unwrap())
        });
        assert_eq!(
            rebuilt.unwrap().payload,
            packet.payload,
            "the stale prefix of the old stream never merges into the retry"
        );
    }

    #[test]
    fn plan_retries_same_peer_on_a_larger_notification_writer() {
        use rand::{Rng, SeedableRng};
        let mut packet = packet(MessageType::Message, 32 * 1024);
        rand::rngs::StdRng::seed_from_u64(17).fill(packet.payload.as_mut_slice());
        let target = |id: &str, generation, capacity| LinkTarget {
            key: LinkKey { id: id.into(), generation },
            write_limit: Some(capacity),
            packet_capacity: Some(capacity),
            long_write: false,
        };
        let targets = vec![target("in:small", 1, 64), target("in:large", 2, 244)];
        let mut bindings = LinkBindings::default();
        let now = Instant::now();
        bindings.observe(&targets[0].key, now);
        bindings.observe(&targets[1].key, now + std::time::Duration::from_millis(1));
        for target in &targets {
            bindings.bind(&target.key.id, "peer");
        }
        let expected = targets[1].key.clone();
        let mut routing = Routing { links: Arc::new(Mutex::new(bindings)), ingress: None };
        assert_eq!(routing.plan(&packet, Some(&targets), &[]).skip, ["in:large"]);
        let (frames, selected, _) = plan_frames(&packet, targets, &Plan::default(), Some(&mut routing));
        assert_eq!(selected, [expected]);
        assert!(frames.len() > 1);
        assert!(frames.iter().all(|frame| frame.len() <= 244));
    }

    #[test]
    fn a_directed_noise_packet_falls_back_to_the_recipients_larger_writer() {
        use rand::{Rng, SeedableRng};
        let mut packet = packet(MessageType::NoiseEncrypted, 32 * 1024);
        rand::rngs::StdRng::seed_from_u64(17).fill(packet.payload.as_mut_slice());
        packet.recipient_id = Some([2; 8]);
        let target = |id: &str, generation, capacity| LinkTarget {
            key: LinkKey { id: id.into(), generation },
            write_limit: Some(capacity),
            packet_capacity: Some(capacity),
            long_write: false,
        };
        let targets = vec![target("in:small", 1, 64), target("in:large", 2, 244), target("other", 3, 244)];
        let mut bindings = LinkBindings::default();
        let now = Instant::now();
        bindings.observe(&targets[0].key, now);
        bindings.observe(&targets[1].key, now + std::time::Duration::from_millis(1));
        bindings.observe(&targets[2].key, now + std::time::Duration::from_millis(2));
        bindings.bind("in:small", "0202020202020202");
        bindings.bind("in:large", "0202020202020202");
        bindings.bind("other", "0303030303030303");
        let expected = targets[1].key.clone();
        let mut routing = Routing { links: Arc::new(Mutex::new(bindings)), ingress: None };
        let (frames, selected, spool) = plan_frames(&packet, targets, &Plan::default(), Some(&mut routing));
        assert!(!spool, "the recipient's larger writer carries the packet; nothing is held");
        assert_eq!(selected, [expected], "only the recipient's larger writer is chosen");
        assert!(frames.iter().all(|frame| frame.len() <= 244));
        let mut assembler = litchat_protocol::FragmentAssembler::new();
        let rebuilt = frames.iter().find_map(|frame| {
            let part = Packet::decode(frame).unwrap();
            assembler.ingest(Fragment::decode(&part.payload).unwrap())
        });
        assert_eq!(rebuilt.unwrap().payload, packet.payload);
    }

    #[test]
    fn relay_ingress_is_excluded_only_for_its_original_unbound_generation() {
        let packet = packet(MessageType::Message, 32);
        let targets = |generation| {
            [LinkTarget {
                key: LinkKey { id: "in:peer".into(), generation },
                write_limit: None,
                packet_capacity: None,
                long_write: false,
            }]
        };
        let mut routing = Routing {
            links: Default::default(),
            ingress: Some(RelayIngress { link: "in:peer".into(), generation: Some(1), peer: None }),
        };
        assert_eq!(routing.plan(&packet, Some(&targets(1)), &[]).skip, ["in:peer"]);
        assert!(routing.plan(&packet, Some(&targets(2)), &[]).skip.is_empty());
    }

    #[test]
    fn routing_refresh_keeps_fallback_writer_and_excludes_the_original_peer() {
        let packet = packet(MessageType::Message, 32);
        let targets = [LinkTarget {
            key: LinkKey { id: "in:peer".into(), generation: 2 },
            write_limit: None,
            packet_capacity: None,
            long_write: true,
        }];
        let mut bindings = LinkBindings::default();
        bindings.observe(&LinkKey { id: "out:peer".into(), generation: 1 }, Instant::now());
        bindings.observe(&targets[0].key, Instant::now());
        bindings.bind("out:peer", "peer");
        bindings.bind("in:peer", "peer");
        let mut routing = Routing { links: Arc::new(Mutex::new(bindings)), ingress: None };
        assert_eq!(routing.plan(&packet, None, &[]).skip, ["in:peer"]);
        assert!(routing.plan(&packet, Some(&targets), &[]).skip.is_empty());
        routing.links.lock().unwrap().down("out:peer");
        routing.ingress =
            Some(RelayIngress { link: "out:peer".into(), generation: Some(1), peer: Some("peer".into()) });
        assert_eq!(routing.plan(&packet, Some(&targets), &[]).skip, ["in:peer"]);

        let replacement = [LinkTarget {
            key: LinkKey { id: "in:peer".into(), generation: 3 },
            write_limit: None,
            packet_capacity: None,
            long_write: true,
        }];
        assert!(routing.plan(&packet, Some(&replacement), &[]).skip.is_empty());
        // An unversioned observation cannot bind a native replacement.
        routing.links.lock().unwrap().up("in:peer", Instant::now());
        routing.links.lock().unwrap().bind("in:peer", "peer");
        assert!(routing.plan(&packet, Some(&replacement), &[]).skip.is_empty());
    }

    #[test]
    fn a_shared_notification_socket_is_not_the_write_ingress() {
        let packet = packet(MessageType::Message, 8);
        let targets = [LinkTarget {
            key: LinkKey { id: "in:bluez:AA".into(), generation: 1 },
            write_limit: Some(244),
            packet_capacity: Some(244),
            long_write: false,
        }];
        let mut routing = Routing {
            links: Arc::new(Mutex::new(LinkBindings::default())),
            ingress: Some(RelayIngress { link: "in:AA".into(), generation: None, peer: None }),
        };
        let (_, selected, _) = plan_frames(&packet, targets.to_vec(), &Plan::default(), Some(&mut routing));
        assert_eq!(selected, [targets[0].key.clone()]);
    }

    #[test]
    fn directed_fanout_excludes_unobserved_live_writers() {
        let mut packet = packet(MessageType::Message, 8);
        packet.recipient_id = Some([2; 8]);
        let targets = ["known", "new"].map(|id| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: Some(244),
            packet_capacity: None,
            long_write: true,
        });
        let mut bindings = LinkBindings::default();
        bindings.observe(&targets[0].key, Instant::now());
        bindings.bind("known", "0202020202020202");
        let mut routing = Routing { links: Arc::new(Mutex::new(bindings)), ingress: None };
        assert_eq!(routing.plan(&packet, Some(&targets), &[]).skip, ["new"]);
    }

    #[test]
    fn stale_snapshot_does_not_turn_a_known_recipient_into_an_unknown_one() {
        let mut packet = packet(MessageType::NoiseEncrypted, 80);
        packet.recipient_id = Some([2; 8]);
        let targets = ["known", "other"].map(|id| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: Some(244),
            packet_capacity: None,
            long_write: true,
        });
        let mut bindings = LinkBindings::default();
        let current = LinkKey { generation: 2, ..targets[0].key.clone() };
        bindings.observe(&current, Instant::now());
        bindings.bind_current(&current.id, current.generation, "0202020202020202");
        let mut routing = Routing { links: Arc::new(Mutex::new(bindings)), ingress: None };
        let (_, selected, spool) = plan_frames(&packet, targets.to_vec(), &Plan::default(), Some(&mut routing));
        assert!(selected.is_empty());
        assert!(spool);
    }

    #[test]
    fn incapable_direct_writer_does_not_fall_back_to_an_unbound_writer() {
        let mut packet = packet(MessageType::Message, 200);
        packet.recipient_id = Some([2; 8]);
        let targets = [("known", 32), ("unbound", 244)].map(|(id, capacity)| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: Some(capacity),
            packet_capacity: Some(capacity),
            long_write: false,
        });
        let mut bindings = LinkBindings::default();
        bindings.observe(&targets[0].key, Instant::now());
        bindings.bind("known", "0202020202020202");
        let mut routing = Routing { links: Arc::new(Mutex::new(bindings)), ingress: None };
        let (_, selected, _) = plan_frames(&packet, targets.to_vec(), &Plan::default(), Some(&mut routing));
        assert!(selected.is_empty());
    }

    #[derive(Default)]
    struct ChangingSink {
        targets: Mutex<Vec<LinkTarget>>,
        seen: Mutex<Vec<Vec<LinkKey>>>,
    }

    impl FrameSink for ChangingSink {
        async fn broadcast(&self, _: &[u8], _: &[String], targets: Option<&[LinkKey]>) -> usize {
            let targets = targets.expect("native generation plan");
            self.seen.lock().unwrap().push(targets.to_vec());
            self.targets.lock().unwrap().iter().filter(|target| targets.contains(&target.key)).count()
        }

        async fn broadcast_tracked(
            &self,
            _: &[u8],
            _: &[String],
            targets: Option<&[LinkKey]>,
            _: bool,
        ) -> Vec<LinkHandoff> {
            let targets = targets.expect("native generation plan");
            self.seen.lock().unwrap().push(targets.to_vec());
            self.targets
                .lock()
                .unwrap()
                .iter()
                .filter(|target| targets.contains(&target.key))
                .map(|target| LinkHandoff { link: target.key.clone(), handed_off: true })
                .collect()
        }

        async fn write_limit(&self) -> Option<usize> {
            unreachable!("snapshot supplies the limit")
        }

        async fn link_targets(&self) -> Option<Vec<LinkTarget>> {
            Some(self.targets.lock().unwrap().clone())
        }
    }

    #[tokio::test]
    async fn a_replacement_generation_does_not_receive_a_fragment_tail() {
        for (report, tracked) in [(false, false), (true, false), (false, true)] {
            check_replacement_generation(report, tracked).await;
        }
    }

    async fn check_replacement_generation(report: bool, tracked: bool) {
        let key = LinkKey { id: "peer".into(), generation: 1 };
        let sink = ChangingSink {
            targets: Mutex::new(vec![LinkTarget {
                key: key.clone(),
                write_limit: Some(64),
                packet_capacity: Some(64),
                long_write: false,
            }]),
            ..Default::default()
        };
        let (result, receipt) = oneshot::channel();
        let mut transfer = Transfer::new(Job {
            packet: packet(MessageType::Message, 2_000),
            plan: Plan::default(),
            routing: None,
            spool: None,
            claim: None,
            retry_deadline: None,
            report,
            progress: None,
            result: tracked.then_some(result),
            slot: None,
        });
        let (evt_tx, events) = std::sync::mpsc::channel();
        let stats = Mutex::default();
        assert!(!step(&sink, &mut transfer, &evt_tx, &stats).await);
        {
            let mut targets = sink.targets.lock().unwrap();
            targets[0].key.generation = 2;
            targets[0].write_limit = Some(44);
            targets[0].packet_capacity = Some(44);
        }
        while !step(&sink, &mut transfer, &evt_tx, &stats).await {}
        if tracked {
            let outcome = receipt.await.unwrap();
            assert!(outcome.partial());
            assert!(!outcome.handed_off());
        }
        let seen = sink.seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(events.try_iter().any(|event| matches!(event, UiEvent::Error(_))), report);
        assert!(seen.iter().all(|targets| targets == std::slice::from_ref(&key)));
    }

    #[test]
    fn a_taken_frame_without_a_positive_receipt_is_not_no_link() {
        let mut handoffs = Handoffs::default();
        handoffs.observe(vec![LinkHandoff { link: LinkKey { id: "peer".into(), generation: 1 }, handed_off: false }]);
        let outcome = handoffs.finish();
        assert!(outcome.partial());
        assert!(!outcome.handed_off());
        assert!(outcome.uncertain);
    }

    #[test]
    fn identical_addresses_on_different_generations_do_not_complete_a_packet() {
        let mut tracking = Handoffs::default();
        for generation in [1, 2] {
            tracking.observe(vec![LinkHandoff {
                link: LinkKey { id: "same-address".into(), generation },
                handed_off: true,
            }]);
        }
        let result = tracking.finish();
        assert!(!result.handed_off());
        assert!(result.partial());
    }

    #[test]
    fn complete_handoff_is_not_partial() {
        let mut tracking = Handoffs::default();
        tracking.observe(vec![LinkHandoff { link: LinkKey { id: "link".into(), generation: 1 }, handed_off: true }]);
        let outcome = tracking.finish();
        assert!(outcome.handed_off());
        assert!(!outcome.partial());
    }

    #[tokio::test]
    async fn terminal_result_releases_the_admission_slot() {
        let sink = Recorder::default();
        let slots = Arc::new(Semaphore::new(1));
        let (result, mut receipt) = oneshot::channel();
        let mut transfer = Transfer::new(Job {
            packet: packet(MessageType::Message, 40),
            plan: Plan::default(),
            routing: None,
            spool: None,
            claim: None,
            retry_deadline: None,
            report: false,
            progress: None,
            result: Some(result),
            slot: Some(slots.clone().try_acquire_owned().unwrap()),
        });
        let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
        assert!(step(&sink, &mut transfer, &evt_tx, &Mutex::default()).await);
        assert!(receipt.try_recv().unwrap().handed_off());
        assert!(slots.try_acquire_owned().is_ok());
    }

    #[tokio::test]
    async fn an_incapable_direct_writer_leaves_the_noise_packet_in_the_spool() {
        let key = LinkKey { id: "peer".into(), generation: 1 };
        let sink = ChangingSink {
            targets: Mutex::new(vec![LinkTarget {
                key: key.clone(),
                write_limit: Some(32),
                packet_capacity: Some(32),
                long_write: false,
            }]),
            ..Default::default()
        };
        let mut packet = packet(MessageType::NoiseEncrypted, 200);
        packet.recipient_id = Some([2; 8]);
        let mut links = LinkBindings::default();
        links.observe(&key, Instant::now());
        links.bind("peer", "0202020202020202");
        let routing = Routing { links: Arc::new(Mutex::new(links)), ingress: None };
        let spool = Arc::new(Mutex::new(RelaySpool::default()));
        let since = Instant::now();
        let mut transfer = Transfer::new(Job {
            packet,
            plan: Plan::default(),
            routing: Some(routing),
            spool: Some((spool.clone(), since)),
            claim: None,
            retry_deadline: None,
            report: false,
            progress: None,
            result: None,
            slot: None,
        });
        let (tx, _) = std::sync::mpsc::channel();
        assert!(step(&sink, &mut transfer, &tx, &Mutex::default()).await);
        assert!(sink.seen.lock().unwrap().is_empty());
        let held = spool.lock().unwrap().drain(Instant::now());
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].1, since);
    }

    /// A bound writer and the evidence its native writer reports.
    #[derive(Default)]
    struct ReceiptSink {
        targets: Mutex<Vec<LinkTarget>>,
        receipt: Mutex<Option<bool>>,
    }

    impl FrameSink for ReceiptSink {
        async fn broadcast(&self, _: &[u8], _: &[String], _: Option<&[LinkKey]>) -> usize {
            0
        }

        async fn broadcast_tracked(&self, _: &[u8], _: &[String], _: Option<&[LinkKey]>, _: bool) -> Vec<LinkHandoff> {
            let keys: Vec<LinkKey> = self.targets.lock().unwrap().iter().map(|target| target.key.clone()).collect();
            match *self.receipt.lock().unwrap() {
                // No receipt: central reports a refused frame as no handoff at all.
                None => Vec::new(),
                Some(handed_off) => keys.into_iter().map(|link| LinkHandoff { link, handed_off }).collect(),
            }
        }

        async fn write_limit(&self) -> Option<usize> {
            Some(244)
        }

        async fn link_targets(&self) -> Option<Vec<LinkTarget>> {
            Some(self.targets.lock().unwrap().clone())
        }
    }

    fn held_job(packet: Packet, spool: &Arc<Mutex<RelaySpool>>, since: Instant, retried: bool) -> Job {
        held_job_claimed(packet, spool, since, retried, false)
    }

    /// A spool-lane job; `claimed` marks the job a flush created from a
    /// drained key, which owns the retry until it settles.
    fn held_job_claimed(
        packet: Packet,
        spool: &Arc<Mutex<RelaySpool>>,
        since: Instant,
        retried: bool,
        claimed: bool,
    ) -> Job {
        let claim = if claimed {
            fanout::recipient(&packet).map(|recipient| (recipient, fanout::message_id(&packet)))
        } else {
            None
        };
        Job {
            packet,
            plan: Plan::default(),
            routing: None,
            spool: Some((spool.clone(), since)),
            claim,
            retry_deadline: retried.then(|| since + crate::relay_spool::WINDOW),
            report: false,
            progress: None,
            result: None,
            slot: None,
        }
    }

    /// Hold `packet` under its own key, then drain the spool the way a link
    /// event does: the drained key is in flight until the flushed job
    /// settles.
    fn flushed_job(packet: Packet, spool: &Arc<Mutex<RelaySpool>>, since: Instant) -> Job {
        let recipient = fanout::recipient(&packet).expect("directed packet");
        let message_id = fanout::message_id(&packet);
        spool.lock().unwrap().hold_reported(&packet, recipient.clone(), message_id.clone(), since, None, false);
        let (held, _) = spool.lock().unwrap().drain_reported(since + Duration::from_millis(1));
        assert_eq!(held.len(), 1);
        held_job_claimed(packet, spool, since, true, true)
    }

    #[tokio::test]
    async fn an_uncertain_handoff_never_reholds_the_packet() {
        let key = LinkKey { id: "peer".into(), generation: 1 };
        let sink = ReceiptSink {
            targets: Mutex::new(vec![LinkTarget {
                key: key.clone(),
                write_limit: Some(244),
                packet_capacity: None,
                long_write: false,
            }]),
            receipt: Mutex::new(Some(false)),
        };
        let mut packet = packet(MessageType::NoiseEncrypted, 200);
        packet.recipient_id = Some([2; 8]);
        let spool = Arc::new(Mutex::new(RelaySpool::default()));
        let mut transfer = Transfer::new(held_job(packet, &spool, Instant::now(), false));
        let (tx, _) = std::sync::mpsc::channel();
        let stats = Mutex::new(SendStats::default());
        assert!(step(&sink, &mut transfer, &tx, &stats).await, "one frame finishes the send");
        assert!(spool.lock().unwrap().drain(Instant::now()).is_empty(), "uncertain native work never replays");
    }

    #[tokio::test]
    async fn a_second_arrival_while_the_flushed_key_is_in_flight_is_dropped_and_counted() {
        let key = LinkKey { id: "peer".into(), generation: 1 };
        let sink = ChangingSink {
            targets: Mutex::new(vec![LinkTarget {
                key: key.clone(),
                write_limit: Some(244),
                packet_capacity: None,
                long_write: false,
            }]),
            ..Default::default()
        };
        let mut packet = packet(MessageType::NoiseEncrypted, 200);
        packet.recipient_id = Some([2; 8]);
        let spool = Arc::new(Mutex::new(RelaySpool::default()));
        let since = Instant::now();
        let mut flushed = Transfer::new(flushed_job(packet.clone(), &spool, since));
        // The duplicate arrives as a fresh spool-lane job before the flushed
        // job settles: dropped, counted, and never dispatched.
        let mut duplicate = Transfer::new(held_job_claimed(packet, &spool, since, false, false));
        let (tx, _) = std::sync::mpsc::channel();
        let stats = Mutex::new(SendStats::default());
        assert!(step(&sink, &mut duplicate, &tx, &stats).await, "the duplicate is dropped");
        assert_eq!(stats.lock().unwrap().spool_dropped, 1);
        assert!(sink.seen.lock().unwrap().is_empty(), "the duplicate dispatched nothing");
        // The flushed job still owns the retry and dispatches once.
        assert!(step(&sink, &mut flushed, &tx, &stats).await, "one frame finishes the send");
        assert_eq!(sink.seen.lock().unwrap().len(), 1, "exactly one dispatch");
    }

    #[tokio::test]
    async fn an_uncertain_settle_releases_the_key_without_a_rehold() {
        let key = LinkKey { id: "peer".into(), generation: 1 };
        let sink = ReceiptSink {
            targets: Mutex::new(vec![LinkTarget {
                key: key.clone(),
                write_limit: Some(244),
                packet_capacity: None,
                long_write: false,
            }]),
            receipt: Mutex::new(Some(false)),
        };
        let mut packet = packet(MessageType::NoiseEncrypted, 200);
        packet.recipient_id = Some([2; 8]);
        let spool = Arc::new(Mutex::new(RelaySpool::default()));
        let mut flushed = Transfer::new(flushed_job(packet.clone(), &spool, Instant::now()));
        let (tx, _) = std::sync::mpsc::channel();
        let stats = Mutex::new(SendStats::default());
        assert!(step(&sink, &mut flushed, &tx, &stats).await);
        let (recipient, message_id) = (fanout::recipient(&packet).unwrap(), fanout::message_id(&packet));
        assert!(!spool.lock().unwrap().in_flight(&recipient, &message_id), "the settled job releases its claim");
        assert!(spool.lock().unwrap().drain(Instant::now()).is_empty(), "the settled packet is not replayed");
    }

    #[tokio::test]
    async fn a_definite_refusal_releases_the_key_for_a_rehold() {
        let key = LinkKey { id: "peer".into(), generation: 1 };
        let sink = ReceiptSink {
            targets: Mutex::new(vec![LinkTarget {
                key: key.clone(),
                write_limit: Some(244),
                packet_capacity: None,
                long_write: false,
            }]),
            receipt: Mutex::new(None),
        };
        let mut packet = packet(MessageType::NoiseEncrypted, 200);
        packet.recipient_id = Some([2; 8]);
        let spool = Arc::new(Mutex::new(RelaySpool::default()));
        let since = Instant::now();
        let mut flushed = Transfer::new(flushed_job(packet, &spool, since));
        let (tx, _) = std::sync::mpsc::channel();
        let stats = Mutex::new(SendStats::default());
        assert!(step(&sink, &mut flushed, &tx, &stats).await);
        let drained = spool.lock().unwrap().drain_reported(Instant::now()).0;
        assert_eq!(drained.len(), 1, "the refusal re-holds the packet");
        assert_eq!(drained[0].1, since, "the original admission is kept");
    }

    #[tokio::test]
    async fn a_complete_settle_clears_the_guard() {
        let key = LinkKey { id: "peer".into(), generation: 1 };
        let sink = ReceiptSink {
            targets: Mutex::new(vec![LinkTarget {
                key: key.clone(),
                write_limit: Some(244),
                packet_capacity: None,
                long_write: false,
            }]),
            receipt: Mutex::new(Some(true)),
        };
        let mut packet = packet(MessageType::NoiseEncrypted, 200);
        packet.recipient_id = Some([2; 8]);
        let spool = Arc::new(Mutex::new(RelaySpool::default()));
        let mut flushed = Transfer::new(flushed_job(packet.clone(), &spool, Instant::now()));
        let (tx, _) = std::sync::mpsc::channel();
        let stats = Mutex::new(SendStats::default());
        assert!(step(&sink, &mut flushed, &tx, &stats).await);
        let (recipient, message_id) = (fanout::recipient(&packet).unwrap(), fanout::message_id(&packet));
        assert!(!spool.lock().unwrap().in_flight(&recipient, &message_id), "the guard cleared");
        assert!(spool.lock().unwrap().drain(Instant::now()).is_empty());
    }

    #[test]
    fn a_flush_whose_lane_is_gone_releases_the_key_it_claimed() {
        let mut packet = packet(MessageType::NoiseEncrypted, 200);
        packet.recipient_id = Some([2; 8]);
        let (recipient, message_id) = (fanout::recipient(&packet).unwrap(), fanout::message_id(&packet));
        let spool = Arc::new(Mutex::new(RelaySpool::default()));
        spool.lock().unwrap().hold_reported(
            &packet,
            recipient.clone(),
            message_id.clone(),
            Instant::now(),
            None,
            false,
        );
        // A worker that died between the drain and the settle: the lane
        // accepts nothing, so the drained key's fate is decided at enqueue.
        let (urgent_tx, urgent_rx) = unbounded_channel();
        let (bulk_tx, bulk_rx) = unbounded_channel();
        drop((urgent_rx, bulk_rx));
        let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
        let outbound = Outbound::<Recorder> {
            lanes: Some((urgent_tx, bulk_tx)),
            evt_tx,
            central: None,
            stats: Arc::new(Mutex::new(SendStats::default())),
            links: Arc::default(),
            spool: spool.clone(),
            slots: None,
            worker: None,
        };
        outbound.flush_spool();
        assert!(
            !spool.lock().unwrap().in_flight(&recipient, &message_id),
            "the refused enqueue releases its claim, or later arrivals of the key are dropped forever"
        );
    }

    #[tokio::test]
    async fn a_refused_writer_returns_the_packet_to_the_spool() {
        let key = LinkKey { id: "peer".into(), generation: 1 };
        // A refusal proves no native call started, and central reports it as no
        // handoff at all; the packet must stay eligible for the retry window.
        let sink = ReceiptSink {
            targets: Mutex::new(vec![LinkTarget {
                key: key.clone(),
                write_limit: Some(244),
                packet_capacity: None,
                long_write: false,
            }]),
            receipt: Mutex::new(None),
        };
        let mut packet = packet(MessageType::NoiseEncrypted, 200);
        packet.recipient_id = Some([2; 8]);
        let spool = Arc::new(Mutex::new(RelaySpool::default()));
        let since = Instant::now();
        let mut transfer = Transfer::new(held_job(packet, &spool, since, false));
        let (tx, _) = std::sync::mpsc::channel();
        let stats = Mutex::new(SendStats::default());
        assert!(step(&sink, &mut transfer, &tx, &stats).await, "one frame finishes the send");
        let held = spool.lock().unwrap().drain(Instant::now());
        assert_eq!(held.len(), 1, "the refused send is held again");
        assert_eq!(held[0].1, since, "the original admission is kept");
    }

    #[tokio::test]
    async fn a_partial_directed_send_with_definite_refusal_reholds_the_whole_packet() {
        let key = LinkKey { id: "peer".into(), generation: 1 };
        let sink = ReceiptSink {
            targets: Mutex::new(vec![LinkTarget {
                key,
                write_limit: Some(64),
                packet_capacity: Some(64),
                long_write: false,
            }]),
            receipt: Mutex::new(Some(true)),
        };
        let mut packet = packet(MessageType::NoiseEncrypted, 2_000);
        packet.recipient_id = Some([2; 8]);
        let spool = Arc::new(Mutex::new(RelaySpool::default()));
        let since = Instant::now();
        let mut transfer = Transfer::new(held_job(packet, &spool, since, false));
        let (tx, _) = std::sync::mpsc::channel();
        let stats = Mutex::new(SendStats::default());
        assert!(!step(&sink, &mut transfer, &tx, &stats).await);
        *sink.receipt.lock().unwrap() = None;
        assert!(step(&sink, &mut transfer, &tx, &stats).await);
        let held = spool.lock().unwrap().drain(Instant::now());
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].1, since);
    }

    #[tokio::test]
    async fn a_rehold_before_any_frame_ends_the_flushed_claim() {
        let spool = Arc::new(Mutex::new(RelaySpool::default()));
        let mut packet = packet(MessageType::NoiseEncrypted, 200);
        packet.recipient_id = Some([2; 8]);
        let since = Instant::now();
        let recipient = fanout::recipient(&packet).unwrap();
        let message_id = fanout::message_id(&packet);
        let stats = Mutex::new(SendStats::default());
        let (tx, _) = std::sync::mpsc::channel();

        assert!(hold(&held_job(packet.clone(), &spool, since, false), &stats, &tx));
        assert_eq!(spool.lock().unwrap().drain(since + Duration::from_secs(1)).len(), 1);
        assert!(spool.lock().unwrap().in_flight(&recipient, &message_id), "the flush claims the key");

        // No writer can carry the packet, so planning re-holds it and the job ends.
        let sink = ReceiptSink { targets: Mutex::new(Vec::new()), receipt: Mutex::new(None) };
        let mut job = held_job_claimed(packet, &spool, since, true, true);
        job.plan.spool = true;
        let mut transfer = Transfer::new(job);
        assert!(step(&sink, &mut transfer, &tx, &stats).await);
        assert!(
            !spool.lock().unwrap().in_flight(&recipient, &message_id),
            "the claim ends with the job, so the re-held packet can be flushed again"
        );
    }

    #[tokio::test]
    async fn a_fruitless_flush_rehold_does_not_count_another_packet() {
        let spool = Arc::new(Mutex::new(RelaySpool::default()));
        let stats = Mutex::new(SendStats::default());
        let mut packet = packet(MessageType::NoiseEncrypted, 200);
        packet.recipient_id = Some([2; 8]);
        let since = Instant::now();
        assert!(hold(&held_job(packet.clone(), &spool, since, false), &stats, &std::sync::mpsc::channel().0));
        assert_eq!(stats.lock().unwrap().spooled, 1);
        // A flush with no viable writer drains and re-enqueues the packet with
        // its original admission; it is not a second packet held.
        assert_eq!(spool.lock().unwrap().drain(since + Duration::from_secs(1)).len(), 1);
        assert!(hold(&held_job(packet, &spool, since, true), &stats, &std::sync::mpsc::channel().0));
        assert_eq!(stats.lock().unwrap().spooled, 1, "the re-hold is the same packet");
    }

    #[tokio::test]
    async fn a_held_packet_is_not_sent_if_its_only_remaining_writer_is_lost() {
        let target = |id: &str| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: Some(64),
            packet_capacity: Some(64),
            long_write: false,
        };
        let sink = ChangingSink { targets: Mutex::new(vec![target("first"), target("second")]), ..Default::default() };
        let mut transfer = Transfer::new(Job {
            packet: packet(MessageType::NoiseEncrypted, 200),
            plan: Plan::default(),
            routing: None,
            spool: None,
            claim: None,
            retry_deadline: Some(Instant::now() + Duration::from_secs(5)),
            report: false,
            progress: None,
            result: None,
            slot: None,
        });
        let (tx, _) = std::sync::mpsc::channel();
        let stats = Mutex::new(SendStats::default());
        assert!(!step(&sink, &mut transfer, &tx, &stats).await);
        sink.targets.lock().unwrap().retain(|link| link.key.id == "first");
        assert!(!step(&sink, &mut transfer, &tx, &stats).await);
        sink.targets.lock().unwrap().push(target("second"));
        sink.targets.lock().unwrap().retain(|link| link.key.id == "second");
        assert!(step(&sink, &mut transfer, &tx, &stats).await);

        assert_eq!(stats.lock().unwrap().spool_sent, 0);
        assert_eq!(sink.seen.lock().unwrap().last().unwrap(), &[target("first").key]);
    }

    #[tokio::test]
    async fn a_full_outbound_queue_preserves_held_relay_ownership() {
        let (tx, _) = std::sync::mpsc::channel();
        let out = Outbound::with_capacity(Some(Arc::new(ChangingSink::default())), tx, Some(1));
        let slot = out.slots.as_ref().unwrap().clone().try_acquire_owned().unwrap();
        let mut packet = packet(MessageType::NoiseEncrypted, 40);
        packet.recipient_id = Some([2; 8]);
        let since = Instant::now();
        assert!(out.spool.lock().unwrap().hold(
            &packet,
            fanout::recipient(&packet).unwrap(),
            fanout::message_id(&packet),
            since,
            None,
        ));
        out.flush_spool();
        assert!(!out
            .spool
            .lock()
            .unwrap()
            .in_flight(&fanout::recipient(&packet).unwrap(), &fanout::message_id(&packet)));
        let held = out.spool.lock().unwrap().drain(Instant::now());
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].1, since);
        assert_eq!(out.stats.lock().unwrap().spool_sent, 0);
        drop(slot);
        out.stop().await;
    }

    #[tokio::test]
    async fn a_directed_send_with_no_admitted_frames_keeps_its_spool_owner() {
        for retry_deadline in [None, Some(Instant::now() + crate::relay_spool::WINDOW)] {
            let mut packet = packet(MessageType::NoiseEncrypted, 40);
            packet.recipient_id = Some([2; 8]);
            let spool = Arc::new(Mutex::new(RelaySpool::default()));
            let since = Instant::now() - std::time::Duration::from_secs(1);
            let mut transfer = Transfer::new(Job {
                packet: packet.clone(),
                plan: Plan::default(),
                routing: None,
                spool: Some((spool.clone(), since)),
                claim: None,
                retry_deadline,
                report: false,
                progress: None,
                result: None,
                slot: None,
            });
            // The only planned writer disappeared before the first admission.
            transfer.frames = Some(vec![packet.encode(false).unwrap()]);
            transfer.targets = Some(vec![LinkKey { id: "retired".into(), generation: 1 }]);
            let sink = ChangingSink::default();
            let (tx, _) = std::sync::mpsc::channel();
            let stats = Mutex::default();
            assert!(step(&sink, &mut transfer, &tx, &stats).await);
            let held = spool.lock().unwrap().drain(Instant::now());
            assert_eq!(held.len(), 1);
            assert_eq!(held[0].1, since);
            assert_eq!(stats.lock().unwrap().spool_sent, 0);
        }
    }

    #[test]
    fn a_held_relay_remembers_the_peer_resolved_at_planning() {
        let mut packet = packet(MessageType::NoiseEncrypted, 40);
        packet.recipient_id = Some([2; 8]);
        let mut bindings = LinkBindings::default();
        let first = LinkKey { id: "first".into(), generation: 1 };
        bindings.observe(&first, Instant::now());
        let mut routing = Routing {
            links: Arc::new(Mutex::new(bindings)),
            ingress: Some(RelayIngress { link: first.id.clone(), generation: Some(1), peer: None }),
        };
        routing.links.lock().unwrap().bind(&first.id, "source");
        let target = |key| LinkTarget { key, write_limit: None, packet_capacity: None, long_write: false };
        assert!(routing.plan(&packet, Some(&[target(first.clone())]), &[]).spool);
        assert_eq!(routing.ingress.as_ref().unwrap().peer.as_deref(), Some("source"));
        let replacement = LinkKey { id: "replacement".into(), generation: 2 };
        {
            let mut links = routing.links.lock().unwrap();
            links.down(&first.id);
            links.observe(&replacement, Instant::now());
            links.bind(&replacement.id, "source");
        }
        assert!(routing.plan(&packet, Some(&[target(replacement)]), &[]).spool);
    }

    #[test]
    fn desktop_file_without_a_radio_reports_no_handoff() {
        let (tx, rx) = std::sync::mpsc::channel();
        let out = Outbound::<Recorder>::spawn(None, tx);

        out.send_file(&packet(MessageType::FileTransfer, 40), "file");

        assert!(matches!(
            rx.try_recv(),
            Ok(UiEvent::FileSend { id, status: FileSendStatus::NoHandoff }) if id == "file"
        ));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_tracked_file_retains_planned_counts_after_writer_loss() {
        let link = LinkKey { id: "phone".into(), generation: 1 };
        let sink = ChangingSink {
            targets: Mutex::new(vec![LinkTarget {
                key: link,
                write_limit: Some(244),
                packet_capacity: Some(244),
                long_write: false,
            }]),
            ..Default::default()
        };
        let (result, outcome) = oneshot::channel();
        let mut transfer = Transfer::new(Job {
            packet: packet(MessageType::FileTransfer, 2_000),
            plan: Plan::default(),
            routing: None,
            spool: None,
            claim: None,
            retry_deadline: None,
            report: false,
            progress: None,
            result: Some(result),
            slot: None,
        });
        let (tx, _) = std::sync::mpsc::channel();
        let stats = Mutex::default();
        assert!(!step(&sink, &mut transfer, &tx, &stats).await);
        let planned = transfer.frames.as_ref().unwrap().len();
        sink.targets.lock().unwrap().clear();
        assert!(step(&sink, &mut transfer, &tx, &stats).await);
        let outcome = outcome.await.unwrap();
        assert!(outcome.partial());
        assert_eq!(outcome.frames, planned);
        assert_eq!(outcome.links_per_frame.len(), planned);
        assert_eq!(outcome.links_per_frame[0], ["phone"]);
        assert!(outcome.links_per_frame[1..].iter().all(Vec::is_empty));
    }

    #[tokio::test]
    async fn file_progress_requires_one_writer_to_accept_every_frame() {
        let key = LinkKey { id: "peer".into(), generation: 1 };
        let sink = ChangingSink {
            targets: Mutex::new(vec![LinkTarget {
                key,
                write_limit: Some(64),
                packet_capacity: Some(64),
                long_write: false,
            }]),
            ..Default::default()
        };
        let mut transfer = Transfer::new(Job {
            packet: packet(MessageType::NoiseEncrypted, 2_000),
            plan: Plan::default(),
            routing: None,
            spool: None,
            claim: None,
            retry_deadline: None,
            report: false,
            progress: Some("file".into()),
            result: None,
            slot: None,
        });
        let (tx, events) = std::sync::mpsc::channel();
        let stats = Mutex::default();
        assert!(!step(&sink, &mut transfer, &tx, &stats).await);
        let planned = transfer.frames.as_ref().unwrap().len();
        assert!(planned > 2);
        sink.targets.lock().unwrap().clear();
        assert!(step(&sink, &mut transfer, &tx, &stats).await);
        assert_eq!(sink.seen.lock().unwrap().len(), 2, "skip the remaining frames");
        let events: Vec<_> = events.try_iter().collect();
        assert!(matches!(events.last(), Some(UiEvent::FileSend { status: FileSendStatus::Unconfirmed, .. })));
        assert!(!events
            .iter()
            .any(|event| matches!(event, UiEvent::FileSend { status: FileSendStatus::HandedOff, .. })));
        assert_eq!(stats.lock().unwrap().no_link, 0, "a confirmed prefix is not a no-link result");
    }

    #[tokio::test]
    async fn the_broadcast_subset_applies_only_to_one_frame_packets() {
        let sink = Recorder::default();
        let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
        let plan = Plan { skip: vec!["in:A".into()], skip_single: vec!["B".into()], spool: false };
        for len in [40, 2_000] {
            let job = Job {
                packet: packet(MessageType::Message, len),
                plan: plan.clone(),
                routing: None,
                spool: None,
                claim: None,
                retry_deadline: None,
                report: false,
                progress: None,
                result: None,
                slot: None,
            };
            let mut transfer = Transfer::new(job);
            let stats = Mutex::default();
            while !step(&sink, &mut transfer, &evt_tx, &stats).await {}
        }
        let skips = sink.skips.lock().unwrap().clone();
        assert!(skips.len() > 2, "the long one went out in fragments");
        assert_eq!(skips[0], ["in:A", "B"]);
        assert_eq!(skips[1], ["in:A"], "the initial fragment uses the complete eligible set");
        assert!(skips[2..].iter().all(Vec::is_empty), "later fragments use the confirmed exact writer set");
    }

    #[tokio::test]
    async fn admitted_bulk_gets_a_frame_with_a_replenishable_urgent_backlog() {
        let sink = Arc::new(Recorder::default());
        let (urgent_tx, urgent_rx) = unbounded_channel();
        let (bulk_tx, bulk_rx) = unbounded_channel();
        let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
        let job = |packet| Job {
            packet,
            plan: Plan::default(),
            routing: None,
            spool: None,
            claim: None,
            retry_deadline: None,
            report: false,
            progress: None,
            result: None,
            slot: None,
        };
        for _ in 0..URGENT_BURST * 3 {
            urgent_tx.send(job(packet(MessageType::NoiseEncrypted, 2_000))).unwrap();
        }
        bulk_tx.send(job(packet(MessageType::FileTransfer, 2_000))).unwrap();
        let worker = tokio::spawn(run(sink.clone(), urgent_rx, bulk_rx, evt_tx, Default::default()));
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if sink.frames.lock().unwrap().iter().any(|frame| {
                    Packet::decode(frame).is_some_and(|p| {
                        p.type_id == MessageType::Fragment as u8
                            && Fragment::decode(&p.payload)
                                .is_some_and(|f| f.original_type == MessageType::FileTransfer as u8)
                    })
                }) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let first_bulk = sink
            .frames
            .lock()
            .unwrap()
            .iter()
            .position(|frame| {
                Packet::decode(frame).is_some_and(|p| {
                    p.type_id == MessageType::Fragment as u8
                        && Fragment::decode(&p.payload)
                            .is_some_and(|f| f.original_type == MessageType::FileTransfer as u8)
                })
            })
            .unwrap();
        assert!(first_bulk <= URGENT_BURST);
        worker.abort();
        let _ = worker.await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_three_frame_tracked_file_only_waits_between_fragments() {
        use rand::{Rng, SeedableRng};

        let sink = Arc::new(Recorder::default());
        let (events, _) = std::sync::mpsc::channel();
        let out = Outbound::with_capacity(Some(sink.clone()), events, Some(1));
        let mut file = packet(MessageType::FileTransfer, 510);
        rand::rngs::StdRng::seed_from_u64(7).fill(file.payload.as_mut_slice());
        let began = tokio::time::Instant::now();
        let result = out.send_tracked(&file).unwrap();
        drop(out);
        let outcome = result.await.unwrap();

        assert_eq!(outcome.frames, 3);
        assert!(outcome.handed_off());
        assert_eq!(outcome.repair_frames.len(), 3);
        assert_eq!(*sink.tracked_files.lock().unwrap(), [true; 3]);
        let times = sink.completed_at.lock().unwrap();
        assert!(times.windows(2).all(|pair| pair[1] - pair[0] >= FILE_FRAGMENT_GAP));
        assert!(times[0] - began < FILE_FRAGMENT_GAP, "first fragment does not wait for a pacing gap");
        assert_eq!(tokio::time::Instant::now(), times[2], "terminal evidence does not wait for a trailing gap");
    }

    #[tokio::test(start_paused = true)]
    async fn control_packets_overtake_a_paced_file_in_flight() {
        let sink = Arc::new(Recorder::default());
        let (urgent_tx, urgent_rx) = unbounded_channel();
        let (bulk_tx, bulk_rx) = unbounded_channel();
        let (evt_tx, evt_rx) = std::sync::mpsc::channel();
        let task = tokio::spawn(run(sink.clone(), urgent_rx, bulk_rx, evt_tx, Default::default()));

        let file = packet(MessageType::FileTransfer, 40_000);
        bulk_tx
            .send(Job {
                packet: file,
                plan: Plan::default(),
                routing: None,
                spool: None,
                claim: None,
                retry_deadline: None,
                report: false,
                progress: Some("f".into()),
                result: None,
                slot: None,
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let ack = packet(MessageType::NoiseEncrypted, 40);
        urgent_tx
            .send(Job {
                packet: ack,
                plan: Plan::default(),
                routing: None,
                spool: None,
                claim: None,
                retry_deadline: None,
                report: false,
                progress: None,
                result: None,
                slot: None,
            })
            .unwrap();
        let task_done = async {
            loop {
                let sent = sink.frames.lock().unwrap().clone();
                let fragments =
                    sent.iter().filter_map(|f| Packet::decode(f)).filter(|p| p.type_id == MessageType::Fragment as u8);
                if fragments.filter_map(|p| Fragment::decode(&p.payload)).any(|f| f.index + 1 == f.total) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), task_done).await.unwrap();
        drop((urgent_tx, bulk_tx));
        task.await.unwrap();

        let sent: Vec<Packet> = sink.frames.lock().unwrap().iter().map(|f| Packet::decode(f).unwrap()).collect();
        assert!(sink.frames.lock().unwrap().iter().all(|f| f.len() <= LINK_LIMIT), "each frame fits one write");
        let ack_at = sent.iter().position(|p| p.type_id == MessageType::NoiseEncrypted as u8).unwrap();
        assert_eq!(ack_at, 1, "urgent traffic uses the gap after the first fragment");
        let times = sink.completed_at.lock().unwrap();
        let fragment_times: Vec<_> = sent
            .iter()
            .zip(times.iter())
            .filter_map(|(p, at)| (p.type_id == MessageType::Fragment as u8).then_some(*at))
            .collect();
        assert!(fragment_times.windows(2).all(|pair| pair[1] - pair[0] >= FILE_FRAGMENT_GAP));
        let order: Vec<u16> = sent
            .iter()
            .filter_map(|p| Fragment::decode(&p.payload).filter(|_| p.type_id == MessageType::Fragment as u8))
            .map(|f| f.index)
            .collect();
        assert!(order.len() > 150);
        assert!(order.windows(2).all(|w| w[1] == w[0] + 1), "fragments stay in order");

        let states: Vec<_> = evt_rx
            .try_iter()
            .filter_map(|e| match e {
                UiEvent::FileSend { status, .. } => Some(status),
                _ => None,
            })
            .collect();
        assert_eq!(states.last(), Some(&FileSendStatus::HandedOff));
        let progress: Vec<_> = states[..states.len() - 1]
            .iter()
            .map(|state| match state {
                FileSendStatus::Sending(percent) => *percent,
                _ => panic!("terminal status before sending finished"),
            })
            .collect();
        assert_eq!(progress.len(), PROGRESS_STEPS - 1);
        assert_eq!(progress.last(), Some(&95));
        assert!(progress.windows(2).all(|w| w[0] < w[1]));
    }
}

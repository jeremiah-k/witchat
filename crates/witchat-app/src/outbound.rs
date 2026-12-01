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
use crate::link_bindings::LinkBindings;
use crate::mesh_worker::UiEvent;
use crate::relay_spool::RelaySpool;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};
use witchat_ble::{BleCentral, LinkHandoff, LinkKey, LinkTarget};
use witchat_core::frames_for_link;
use witchat_protocol::{MessageType, Packet};

/// Packets larger than this (about 16 default fragments) ride the bulk lane.
const BULK_BYTES: usize = 16 * 469;
/// Progress events per transfer (every 5 %).
const PROGRESS_STEPS: usize = 20;
/// Bound control traffic between bulk frames, even with continuously refilled lanes.
const URGENT_BURST: usize = 8;
const URGENT_WINDOW: Duration = Duration::from_secs(5);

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

    async fn broadcast_tracked(&self, frame: &[u8], skip: &[String], targets: Option<&[LinkKey]>) -> Vec<LinkHandoff> {
        BleCentral::broadcast_tracked_on(self, frame, skip, targets).await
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

struct Job {
    packet: Packet,
    plan: Plan,
    routing: Option<Routing>,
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

impl Routing {
    fn plan(&self, packet: &Packet, targets: Option<&[LinkTarget]>) -> Plan {
        let links = self.links.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut views = links.views();
        if let Some(targets) = targets {
            views.retain(|view| {
                let observed = links.key(view.id);
                targets
                    .iter()
                    .any(|target| target.key.id == view.id && observed.as_ref().is_none_or(|key| *key == target.key))
            });
        }
        let (ingress_link, ingress_peer) = self.ingress.as_ref().map_or((None, None), |ingress| {
            let observed = links.key(&ingress.link);
            let same_binding = observed.as_ref().is_some_and(|key| Some(key.generation) == ingress.generation);
            let same_writer = ingress.generation.is_none()
                || targets.map_or_else(
                    || observed.as_ref().is_none_or(|key| Some(key.generation) == ingress.generation),
                    |targets| {
                        targets.iter().any(|target| {
                            target.key.id == ingress.link && Some(target.key.generation) == ingress.generation
                        })
                    },
                );
            (
                same_writer.then_some(ingress.link.as_str()),
                ingress.peer.as_deref().or_else(|| same_binding.then(|| links.peer_of(&ingress.link)).flatten()),
            )
        });
        let mut plan = fanout::plan_from(packet, &views, ingress_link, ingress_peer);
        if let Some(id) = ingress_link {
            if !plan.skip.iter().any(|skip| skip == id) {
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
    /// Held packets sent once a link came up.
    pub spool_sent: u64,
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
        self.enqueue(packet, None, false, None);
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
        self.enqueue(packet, Some(ingress), false, None);
    }

    /// Queue a packet the user sent; surfaces an error if nothing was linked.
    pub fn send_reported(&self, packet: &Packet) {
        self.enqueue(packet, None, true, None);
    }

    /// Queue a packet and get a channel that delivers the radio evidence
    /// after bounded local receipt collection for every frame. A timeout
    /// leaves already-started native work uncertain, not settled.
    pub(crate) fn send_tracked(&self, packet: &Packet) -> Result<oneshot::Receiver<SendOutcome>, QueueError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_full(packet, None, false, None, Some(tx))?;
        Ok(rx)
    }

    /// Queue a file; the UI shows progress on the chat line `line_id`.
    pub fn send_file(&self, packet: &Packet, line_id: &str) {
        self.enqueue(packet, None, true, Some(line_id.to_string()));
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

    fn enqueue(&self, packet: &Packet, ingress: Option<RelayIngress>, report: bool, progress: Option<String>) {
        if matches!(self.enqueue_full(packet, ingress, report, progress, None), Err(QueueError::Full)) {
            if let Ok(mut stats) = self.stats.lock() {
                stats.queue_dropped += 1;
            }
        }
    }

    fn enqueue_full(
        &self,
        packet: &Packet,
        ingress: Option<RelayIngress>,
        report: bool,
        progress: Option<String>,
        result: Option<oneshot::Sender<SendOutcome>>,
    ) -> Result<(), QueueError> {
        let type_name = MessageType::from_u8(packet.type_id).map_or("unknown", |t| t.as_str());
        let routing = Routing { links: self.links.clone(), ingress };
        let plan = routing.plan(packet, None);
        if plan.spool && result.is_none() {
            self.hold(packet);
        }
        if let Ok(mut stats) = self.stats.lock() {
            *stats.queued.entry(type_name).or_default() += 1;
            if self.lanes.is_none() {
                stats.no_link += 1;
            }
        }
        let Some((urgent, bulk)) = &self.lanes else {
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
        let lane = if progress.is_some() || large { bulk } else { urgent };
        lane.send(Job { packet: packet.clone(), plan, routing: Some(routing), report, progress, result, slot })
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
    targets: Option<Vec<LinkKey>>,
    next: usize,
    delivered: usize,
    reported_step: usize,
    started: Instant,
    handoffs: Handoffs,
}

impl Transfer {
    fn new(job: Job) -> Self {
        Self {
            job,
            frames: None,
            targets: None,
            next: 0,
            delivered: 0,
            reported_step: 0,
            started: Instant::now(),
            handoffs: Handoffs::default(),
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
    let mut bulk: VecDeque<Transfer> = VecDeque::new();
    let mut active_urgent: Option<Transfer> = None;
    loop {
        let burst_started = tokio::time::Instant::now();
        for _ in 0..URGENT_BURST {
            if burst_started.elapsed() >= URGENT_WINDOW && (!bulk.is_empty() || !bulk_rx.is_empty()) {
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
        // Only fetch the next transfer when it is needed: a producer that
        // continuously refills the bulk lane cannot monopolize this loop.
        if bulk.is_empty() {
            if let Ok(job) = bulk_rx.try_recv() {
                bulk.push_back(Transfer::new(job));
            }
        }
        if let Some(transfer) = bulk.front_mut() {
            if step(&*sink, transfer, &evt_tx, &stats).await {
                bulk.pop_front();
            }
            continue;
        }
        if active_urgent.is_some() {
            continue;
        }
        tokio::select! {
            biased;
            job = urgent.recv() => match job {
                Some(job) => active_urgent = Some(Transfer::new(job)),
                None => break,
            },
            job = bulk_rx.recv() => match job {
                Some(job) => bulk.push_back(Transfer::new(job)),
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
    mut targets: Vec<LinkTarget>,
    default: &Plan,
    routing: Option<&Routing>,
) -> (Vec<Vec<u8>>, Vec<LinkKey>) {
    loop {
        let plan = routing.map_or_else(|| default.clone(), |routing| routing.plan(packet, Some(&targets)));
        let selected: Vec<_> = targets.iter().filter(|target| !plan.skip.contains(&target.key.id)).collect();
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
                targets.retain(|target| target.packet_capacity != Some(capacity));
                continue;
            }
        }
        let one_frame = frames.len() == 1;
        let keys = selected
            .into_iter()
            .filter(|target| !one_frame || !plan.skip_single.contains(&target.key.id))
            .map(|target| target.key.clone())
            .collect();
        return (frames, keys);
    }
}

/// Send one fragment of a transfer. Returns true when it is finished.
async fn step<S: FrameSink>(sink: &S, t: &mut Transfer, evt_tx: &Sender<UiEvent>, stats: &Mutex<SendStats>) -> bool {
    if t.frames.is_none() {
        let targets = sink.link_targets().await;
        let frames = if let Some(targets) = targets {
            let (frames, selected) = plan_frames(&t.job.packet, targets, &t.job.plan, t.job.routing.as_ref());
            t.targets = Some(selected);
            frames
        } else {
            if let Some(routing) = &t.job.routing {
                t.job.plan = routing.plan(&t.job.packet, None);
            }
            frames_for_link(&t.job.packet, sink.write_limit().await)
        };
        if t.job.progress.is_some() {
            tracing::info!(frames = frames.len(), "file: transfer started");
        }
        t.frames = Some(frames);
    }
    let frames = t.frames.as_deref().unwrap_or_default();
    let total = frames.len();
    if let Some(frame) = frames.get(t.next) {
        let skip = if t.targets.is_some() { Vec::new() } else { t.job.skip(total) };
        let count = if t.job.result.is_some() {
            let receipts = sink.broadcast_tracked(frame, &skip, t.targets.as_deref()).await;
            if let Some(targets) = &mut t.targets {
                // A writer that missed a frame cannot establish complete
                // handoff of the transfer by taking only its tail.
                targets.retain(|key| receipts.iter().any(|receipt| receipt.handed_off && receipt.link == *key));
            }
            t.handoffs.observe(receipts)
        } else {
            sink.broadcast(frame, &skip, t.targets.as_deref()).await
        };
        t.delivered = t.delivered.max(count);
        t.next += 1;
    }
    let done = t.next >= total;
    let step_now = (t.next * PROGRESS_STEPS).checked_div(total).unwrap_or(PROGRESS_STEPS);
    if let Some(id) = &t.job.progress {
        if step_now > t.reported_step || done {
            t.reported_step = step_now;
            let percent = (step_now * 100 / PROGRESS_STEPS) as u8;
            let _ = evt_tx.send(UiEvent::Progress { id: id.clone(), percent });
        }
    }
    if done {
        if t.job.progress.is_some() {
            let secs = t.started.elapsed().as_secs_f32();
            tracing::info!(frames = total, links = t.delivered, secs, "file: transfer finished");
        }
        if t.delivered == 0 && !t.handoffs.uncertain {
            if let Ok(mut stats) = stats.lock() {
                stats.no_link += 1;
            }
            if t.job.report {
                report_undelivered(evt_tx);
            }
        }
        // A published completion means the slot is available to its caller.
        drop(t.job.slot.take());
        if let Some(result) = t.job.result.take() {
            let mut outcome = std::mem::take(&mut t.handoffs).finish();
            if outcome.handed_off() && total > 1 {
                outcome.repair_frames = t.frames.take().unwrap_or_default();
            }
            let _ = result.send(outcome);
        }
    }
    done
}

fn report_undelivered(tx: &Sender<UiEvent>) {
    let _ = tx.send(UiEvent::Error(
        "not delivered over BLE - no eligible GATT writer accepted a frame. Check the connection and link capacity."
            .into(),
    ));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use witchat_protocol::{Fragment, MessageType};

    /// Records frames in send order; each takes a millisecond, like a slow radio.
    #[derive(Default)]
    struct Recorder(Mutex<Vec<Vec<u8>>>, Mutex<Vec<Vec<String>>>);

    impl FrameSink for Recorder {
        async fn broadcast(&self, frame: &[u8], skip: &[String], _targets: Option<&[LinkKey]>) -> usize {
            tokio::time::sleep(Duration::from_millis(1)).await;
            self.0.lock().unwrap().push(frame.to_vec());
            self.1.lock().unwrap().push(skip.to_vec());
            1
        }

        async fn broadcast_tracked(
            &self,
            _frame: &[u8],
            _skip: &[String],
            _targets: Option<&[LinkKey]>,
        ) -> Vec<LinkHandoff> {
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

    #[test]
    fn packet_planning_excludes_only_incapable_notification_writers() {
        let packet = packet(MessageType::Message, 2_000);
        let target = |id: &str, capacity| LinkTarget {
            key: LinkKey { id: id.into(), generation: 1 },
            write_limit: capacity,
            packet_capacity: capacity,
        };
        let (frames, selected) = plan_frames(
            &packet,
            vec![target("tiny", Some(22)), target("small", Some(64)), target("central", None)],
            &Plan::default(),
            None,
        );
        assert!(frames.len() > 1);
        assert!(frames.iter().all(|frame| frame.len() <= 64));
        assert_eq!(selected.iter().map(|key| key.id.as_str()).collect::<Vec<_>>(), ["small", "central"]);
        let mut assembler = witchat_protocol::FragmentAssembler::new();
        let completed = frames.iter().find_map(|frame| {
            let part = Packet::decode(frame).unwrap();
            assembler.ingest(Fragment::decode(&part.payload).unwrap())
        });
        assert_eq!(completed.unwrap().payload, packet.payload);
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
            },
            LinkTarget {
                key: LinkKey { id: "central".into(), generation: 2 },
                write_limit: Some(244),
                packet_capacity: None,
            },
        ];
        let (frames, selected) = plan_frames(&packet, targets, &Plan::default(), None);
        assert_eq!(selected, [LinkKey { id: "central".into(), generation: 2 }]);
        assert!(frames.len() > 1);
        let mut assembler = witchat_protocol::FragmentAssembler::public_only();
        let rebuilt = frames.iter().find_map(|frame| {
            let part = Packet::decode(frame).unwrap();
            assembler.ingest(Fragment::decode(&part.payload).unwrap())
        });
        assert_eq!(rebuilt.unwrap().payload, packet.payload);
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
        let routing = Routing { links: Arc::new(Mutex::new(bindings)), ingress: None };
        assert_eq!(routing.plan(&packet, Some(&targets)).skip, ["in:large"]);
        let (frames, selected) = plan_frames(&packet, targets, &Plan::default(), Some(&routing));
        assert_eq!(selected, [expected]);
        assert!(frames.len() > 1);
        assert!(frames.iter().all(|frame| frame.len() <= 244));
    }

    #[test]
    fn relay_ingress_is_excluded_only_for_its_original_unbound_generation() {
        let packet = packet(MessageType::Message, 32);
        let targets = |generation| {
            [LinkTarget { key: LinkKey { id: "in:peer".into(), generation }, write_limit: None, packet_capacity: None }]
        };
        let routing = Routing {
            links: Default::default(),
            ingress: Some(RelayIngress { link: "in:peer".into(), generation: Some(1), peer: None }),
        };
        assert_eq!(routing.plan(&packet, Some(&targets(1))).skip, ["in:peer"]);
        assert!(routing.plan(&packet, Some(&targets(2))).skip.is_empty());
    }

    #[test]
    fn routing_refresh_keeps_fallback_writer_and_excludes_the_original_peer() {
        let packet = packet(MessageType::Message, 32);
        let targets = [LinkTarget {
            key: LinkKey { id: "in:peer".into(), generation: 2 },
            write_limit: None,
            packet_capacity: None,
        }];
        let mut bindings = LinkBindings::default();
        bindings.observe(&LinkKey { id: "out:peer".into(), generation: 1 }, Instant::now());
        bindings.observe(&targets[0].key, Instant::now());
        bindings.bind("out:peer", "peer");
        bindings.bind("in:peer", "peer");
        let mut routing = Routing { links: Arc::new(Mutex::new(bindings)), ingress: None };
        assert_eq!(routing.plan(&packet, None).skip, ["in:peer"]);
        assert!(routing.plan(&packet, Some(&targets)).skip.is_empty());
        routing.links.lock().unwrap().down("out:peer");
        routing.ingress =
            Some(RelayIngress { link: "out:peer".into(), generation: Some(1), peer: Some("peer".into()) });
        assert_eq!(routing.plan(&packet, Some(&targets)).skip, ["in:peer"]);

        let replacement = [LinkTarget {
            key: LinkKey { id: "in:peer".into(), generation: 3 },
            write_limit: None,
            packet_capacity: None,
        }];
        assert!(routing.plan(&packet, Some(&replacement)).skip.is_empty());
        // Bindings without a generation can still express a known peer.
        routing.links.lock().unwrap().up("in:peer", Instant::now());
        routing.links.lock().unwrap().bind("in:peer", "peer");
        assert_eq!(routing.plan(&packet, Some(&replacement)).skip, ["in:peer"]);
    }

    #[derive(Default)]
    struct ChangingSink {
        targets: Mutex<Vec<LinkTarget>>,
        seen: Mutex<Vec<Vec<LinkKey>>>,
    }

    impl FrameSink for ChangingSink {
        async fn broadcast(&self, _: &[u8], _: &[String], _: Option<&[LinkKey]>) -> usize {
            unreachable!("the regression uses tracked sends")
        }

        async fn broadcast_tracked(&self, _: &[u8], _: &[String], targets: Option<&[LinkKey]>) -> Vec<LinkHandoff> {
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
        let key = LinkKey { id: "peer".into(), generation: 1 };
        let sink = ChangingSink {
            targets: Mutex::new(vec![LinkTarget {
                key: key.clone(),
                write_limit: Some(64),
                packet_capacity: Some(64),
            }]),
            ..Default::default()
        };
        let (result, receipt) = oneshot::channel();
        let mut transfer = Transfer::new(Job {
            packet: packet(MessageType::Message, 2_000),
            plan: Plan::default(),
            routing: None,
            report: false,
            progress: None,
            result: Some(result),
            slot: None,
        });
        let (evt_tx, _) = std::sync::mpsc::channel();
        let stats = Mutex::default();
        assert!(!step(&sink, &mut transfer, &evt_tx, &stats).await);
        {
            let mut targets = sink.targets.lock().unwrap();
            targets[0].key.generation = 2;
            targets[0].write_limit = Some(44);
            targets[0].packet_capacity = Some(44);
        }
        while !step(&sink, &mut transfer, &evt_tx, &stats).await {}
        let outcome = receipt.await.unwrap();
        assert!(outcome.partial());
        assert!(!outcome.handed_off());
        let seen = sink.seen.lock().unwrap();
        assert_eq!(seen[0].as_slice(), std::slice::from_ref(&key));
        assert_eq!(seen[1], [key]);
        assert!(seen[2..].iter().all(Vec::is_empty));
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
    async fn the_broadcast_subset_applies_only_to_one_frame_packets() {
        let sink = Recorder::default();
        let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
        let plan = Plan { skip: vec!["in:A".into()], skip_single: vec!["B".into()], spool: false };
        for len in [40, 2_000] {
            let job = Job {
                packet: packet(MessageType::Message, len),
                plan: plan.clone(),
                routing: None,
                report: false,
                progress: None,
                result: None,
                slot: None,
            };
            let mut transfer = Transfer::new(job);
            let stats = Mutex::default();
            while !step(&sink, &mut transfer, &evt_tx, &stats).await {}
        }
        let skips = sink.1.lock().unwrap().clone();
        assert!(skips.len() > 2, "the long one went out in fragments");
        assert_eq!(skips[0], ["in:A", "B"]);
        assert!(skips[1..].iter().all(|s| s == &["in:A"]), "every fragment reaches every chosen link");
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
                if sink.0.lock().unwrap().iter().any(|frame| {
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
            .0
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

    #[tokio::test]
    async fn control_packets_overtake_a_file_in_flight() {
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
                report: true,
                progress: Some("f".into()),
                result: None,
                slot: None,
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let ack = packet(MessageType::NoiseEncrypted, 40);
        urgent_tx
            .send(Job {
                packet: ack,
                plan: Plan::default(),
                routing: None,
                report: false,
                progress: None,
                result: None,
                slot: None,
            })
            .unwrap();
        let task_done = async {
            loop {
                let sent = sink.0.lock().unwrap().clone();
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

        let sent: Vec<Packet> = sink.0.lock().unwrap().iter().map(|f| Packet::decode(f).unwrap()).collect();
        assert!(sink.0.lock().unwrap().iter().all(|f| f.len() <= LINK_LIMIT), "each frame fits one write");
        let ack_at = sent.iter().position(|p| p.type_id == MessageType::NoiseEncrypted as u8).unwrap();
        assert!(ack_at < 100, "ack waited behind {ack_at} file fragments");
        let order: Vec<u16> = sent
            .iter()
            .filter_map(|p| Fragment::decode(&p.payload).filter(|_| p.type_id == MessageType::Fragment as u8))
            .map(|f| f.index)
            .collect();
        assert!(order.len() > 150);
        assert!(order.windows(2).all(|w| w[1] == w[0] + 1), "fragments stay in order");

        let progress: Vec<u8> = evt_rx
            .try_iter()
            .filter_map(|e| match e {
                UiEvent::Progress { percent, .. } => Some(percent),
                _ => None,
            })
            .collect();
        assert_eq!(progress.len(), PROGRESS_STEPS);
        assert_eq!(progress.last(), Some(&100));
        assert!(progress.windows(2).all(|w| w[0] < w[1]));
    }
}

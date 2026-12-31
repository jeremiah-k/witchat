use super::*;
use std::time::Duration;
use witchat_protocol::{Fragment, MessageType};

/// Records frames in send order; each takes a millisecond, like a slow radio.
#[derive(Default)]
struct Recorder(Mutex<Vec<Vec<u8>>>, Mutex<Vec<Vec<String>>>);

impl FrameSink for Recorder {
    async fn broadcast(&self, frame: &[u8], skip: &[String]) -> usize {
        tokio::time::sleep(Duration::from_millis(1)).await;
        self.0.lock().unwrap().push(frame.to_vec());
        self.1.lock().unwrap().push(skip.to_vec());
        1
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

#[tokio::test]
async fn the_broadcast_subset_applies_only_to_one_frame_packets() {
    let sink = Recorder::default();
    let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
    let plan = Plan { skip: vec!["in:A".into()], skip_single: vec!["B".into()], spool: false };
    for len in [40, 2_000] {
        let mut job = Job {
            packet: packet(MessageType::Message, len),
            plan: plan.clone(),
            report: false,
            progress: None,
            receipt: None,
            record: None,
            _permit: None,
        };
        send_all(&sink, &mut job, &evt_tx, &Mutex::default()).await;
    }
    let skips = sink.1.lock().unwrap().clone();
    assert!(skips.len() > 2, "the long one went out in fragments");
    assert_eq!(skips[0], ["in:A", "B"]);
    assert!(skips[1..].iter().all(|s| s == &["in:A"]), "every fragment reaches every chosen link");
}

#[tokio::test]
async fn control_packets_overtake_a_file_in_flight() {
    let sink = Arc::new(Recorder::default());
    let (urgent_tx, urgent_rx) = unbounded_channel();
    let (bulk_tx, bulk_rx) = unbounded_channel();
    let (evt_tx, evt_rx) = std::sync::mpsc::channel();
    let task = tokio::spawn(run(sink.clone(), urgent_rx, bulk_rx, evt_tx, Default::default(), Arc::new(Notify::new())));

    let file = packet(MessageType::FileTransfer, 40_000);
    bulk_tx
        .send(Job {
            packet: file,
            plan: Plan::default(),
            report: true,
            progress: Some("f".into()),
            receipt: None,
            record: None,
            _permit: None,
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let ack = packet(MessageType::NoiseEncrypted, 40);
    urgent_tx
        .send(Job {
            packet: ack,
            plan: Plan::default(),
            report: false,
            progress: None,
            receipt: None,
            record: None,
            _permit: None,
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

    let events: Vec<UiEvent> = evt_rx.try_iter().collect();
    let progress: Vec<u8> = events
        .iter()
        .filter_map(|e| match e {
            UiEvent::Progress { percent, .. } => Some(*percent),
            _ => None,
        })
        .collect();
    assert_eq!(progress.len(), PROGRESS_STEPS - 1, "the outcome stands in for 100%");
    assert_eq!(progress.last(), Some(&95));
    assert!(progress.windows(2).all(|w| w[0] < w[1]));
    assert!(matches!(events.last(), Some(UiEvent::FileQueued { queued: Queued::All, .. })));
}

/// Each frame is taken by the next count of links in the script.
struct Scripted(Mutex<VecDeque<usize>>);

impl Scripted {
    fn new(links: &[usize]) -> Self {
        Self(Mutex::new(links.iter().copied().collect()))
    }
}

impl FrameSink for Scripted {
    async fn broadcast(&self, _frame: &[u8], _skip: &[String]) -> usize {
        self.0.lock().unwrap().pop_front().expect("one count per frame")
    }

    async fn write_limit(&self) -> Option<usize> {
        Some(LINK_LIMIT)
    }
}

/// What the UI hears, in order, as "50", "100", "all", "partly",
/// "none" or "error".
fn heard(evt_rx: &std::sync::mpsc::Receiver<UiEvent>) -> Vec<String> {
    evt_rx
        .try_iter()
        .map(|e| match e {
            UiEvent::Progress { percent, .. } => percent.to_string(),
            UiEvent::FileQueued { queued, .. } => format!("{queued:?}").to_lowercase(),
            UiEvent::Error(_) => "error".into(),
            _ => "other".into(),
        })
        .collect()
}

/// Issue #11: two frames, the second taken by no link, used to
/// end at 100% (shown as "sent") with no error, the same as both taken.
#[tokio::test]
async fn a_file_ends_with_how_much_of_it_reached_a_link() {
    for (links, expected) in [([1, 1], ["50", "all"]), ([0, 0], ["50", "none"]), ([1, 0], ["50", "partly"])] {
        let (evt_tx, evt_rx) = std::sync::mpsc::channel();
        let job = Job {
            packet: packet(MessageType::FileTransfer, 8),
            plan: Plan::default(),
            report: true,
            progress: Some("f".into()),
            receipt: None,
            record: None,
            _permit: None,
        };
        let mut transfer = Transfer::new(job);
        transfer.frames = Some(vec![vec![1], vec![2]]);
        let sink = Scripted::new(&links);
        assert!(!step(&sink, &mut transfer, &evt_tx).await);
        assert!(step(&sink, &mut transfer, &evt_tx).await);
        assert_eq!(heard(&evt_rx), expected, "links {links:?}");
    }
}

#[tokio::test]
async fn a_message_any_link_missed_part_of_is_reported() {
    let long = packet(MessageType::Message, 2_000);
    let frames = frames_for_link(&long, Some(LINK_LIMIT)).len();
    assert!(frames > 2);
    let all_but_last: Vec<usize> = (0..frames).map(|i| usize::from(i + 1 < frames)).collect();
    for (links, expected, no_link) in
        [(vec![1; frames], vec![], 0), (all_but_last, vec!["error"], 0), (vec![0; frames], vec!["error"], 1)]
    {
        let (evt_tx, evt_rx) = std::sync::mpsc::channel();
        let stats = Mutex::default();
        let mut job = Job {
            packet: long.clone(),
            plan: Plan::default(),
            report: true,
            progress: None,
            receipt: None,
            record: None,
            _permit: None,
        };
        send_all(&Scripted::new(&links), &mut job, &evt_tx, &stats).await;
        assert_eq!(heard(&evt_rx), expected, "links {links:?}");
        assert_eq!(stats.lock().unwrap().no_link, no_link, "only a packet no link took counts as unlinked");
    }
}

#[test]
fn queued_counts_frames_no_link_took() {
    assert_eq!(Queued::of(3, 0), Queued::All);
    assert_eq!(Queued::of(3, 1), Queued::Partly);
    assert_eq!(Queued::of(3, 2), Queued::Partly);
    assert_eq!(Queued::of(3, 3), Queued::None);
    assert_eq!(Queued::of(0, 0), Queued::None, "nothing to send reached nothing");
}

fn outbound(lanes: Option<(UnboundedSender<Job>, UnboundedSender<Job>)>, evt_tx: Sender<UiEvent>) -> Outbound {
    let done = lanes.is_none();
    Outbound {
        lanes,
        evt_tx,
        central: None,
        stats: Arc::default(),
        links: Arc::default(),
        spool: Arc::default(),
        limit: None,
        admission: Arc::new(Mutex::new(true)),
        stop: Arc::new(Notify::new()),
        done: Arc::new(watch::Sender::new(done)),
    }
}

#[test]
fn files_and_large_packets_take_the_bulk_lane() {
    let (urgent_tx, mut urgent_rx) = unbounded_channel();
    let (bulk_tx, mut bulk_rx) = unbounded_channel();
    let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
    let out = outbound(Some((urgent_tx, bulk_tx)), evt_tx);
    let overhead = packet(MessageType::Message, 0).encode(false).unwrap().len();
    let at_limit = packet(MessageType::Message, BULK_BYTES - overhead);
    assert_eq!(at_limit.encode(false).unwrap().len(), BULK_BYTES);
    out.send(&at_limit);
    out.send(&packet(MessageType::Message, BULK_BYTES - overhead + 1));
    out.send_file(&packet(MessageType::FileTransfer, 40), "f");
    let lane = |rx: &mut UnboundedReceiver<Job>| -> Vec<usize> {
        std::iter::from_fn(|| rx.try_recv().ok()).map(|j| j.packet.payload.len()).collect()
    };
    assert_eq!(lane(&mut urgent_rx), [BULK_BYTES - overhead]);
    assert_eq!(lane(&mut bulk_rx), [BULK_BYTES - overhead + 1, 40]);
    let stats = out.stats();
    assert_eq!((stats.queued.get("message").copied(), stats.no_link), (Some(2), 0));
}

#[test]
fn with_no_radio_a_file_line_says_not_sent_and_a_message_errors() {
    let (evt_tx, evt_rx) = std::sync::mpsc::channel();
    let out = outbound(None, evt_tx);
    out.send_file(&packet(MessageType::FileTransfer, 40), "f");
    out.send_reported(&packet(MessageType::Message, 40));
    out.send(&packet(MessageType::Announce, 40));
    assert_eq!(heard(&evt_rx), ["none", "error"]);
    assert_eq!(out.stats().no_link, 3);
}

#[test]
fn only_a_file_every_frame_of_which_was_queued_reads_as_sent() {
    assert_eq!(queued_label(Queued::All), "sent");
    assert!(queued_label(Queued::Partly).starts_with("partly sent"));
    assert!(queued_label(Queued::None).starts_with("not sent"));
}

#[test]
fn a_bounded_queue_refuses_tracked_sends_and_counts_other_drops() {
    let (urgent_tx, _urgent_rx) = unbounded_channel();
    let (bulk_tx, _bulk_rx) = unbounded_channel();
    let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
    let out: Outbound = Outbound {
        lanes: Some((urgent_tx, bulk_tx)),
        evt_tx,
        central: None,
        stats: Arc::default(),
        links: Arc::default(),
        spool: Arc::default(),
        limit: Some(Arc::new(Semaphore::new(1))),
        admission: Arc::new(Mutex::new(true)),
        stop: Arc::new(Notify::new()),
        done: Arc::new(watch::Sender::new(false)),
    };
    assert!(out.send_tracked(&packet(MessageType::Message, 40)).is_ok());
    assert_eq!(out.send_tracked(&packet(MessageType::Message, 40)).err(), Some(QueueError::Full));
    out.send(&packet(MessageType::Message, 40));
    assert_eq!(out.stats().queue_dropped, 1);
}

#[test]
fn tracked_sends_refuse_no_radio_and_closed_without_emitting_ui_events() {
    let (evt_tx, evt_rx) = std::sync::mpsc::channel();
    let no_radio = outbound(None, evt_tx);
    assert_eq!(no_radio.send_tracked(&packet(MessageType::Message, 40)).err(), Some(QueueError::NoRadio));
    assert!(evt_rx.try_iter().next().is_none());

    let (urgent_tx, _urgent_rx) = unbounded_channel();
    let (bulk_tx, _bulk_rx) = unbounded_channel();
    let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
    let closed = Outbound { admission: Arc::new(Mutex::new(false)), ..outbound(Some((urgent_tx, bulk_tx)), evt_tx) };
    assert_eq!(closed.send_tracked(&packet(MessageType::Message, 40)).err(), Some(QueueError::Closed));
}

#[tokio::test]
async fn a_tracked_send_receives_its_terminal_frames_and_outcome() {
    let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
    let packet = packet(MessageType::Message, 600);
    let frames = frames_for_link(&packet, Some(LINK_LIMIT)).len();
    assert!(frames > 1);
    let out = Outbound::with_sink(Some(Arc::new(Scripted::new(&vec![1; frames]))), evt_tx, Some(8));
    let rx = out.send_tracked(&packet).unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
    assert_eq!(outcome, TrackedOutcome { queued: Queued::All, frames, missed: 0 });
    out.shutdown().await;
}

#[tokio::test]
async fn shutdown_finishes_admitted_jobs_before_returning() {
    let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
    let out = Outbound::with_sink(Some(Arc::new(Recorder::default())), evt_tx, Some(8));
    let rx = out.send_tracked(&packet(MessageType::Message, 40)).unwrap();
    out.shutdown().await;
    let outcome = tokio::time::timeout(Duration::from_secs(1), rx).await.unwrap().unwrap();
    assert_eq!(outcome.queued, Queued::All);
    assert!(out.send_tracked(&packet(MessageType::Message, 40)).is_err(), "no admission after close");
}

struct SlowSink;

impl FrameSink for SlowSink {
    async fn broadcast(&self, _frame: &[u8], _skip: &[String]) -> usize {
        tokio::time::sleep(Duration::from_millis(2500)).await;
        1
    }

    async fn write_limit(&self) -> Option<usize> {
        Some(LINK_LIMIT)
    }
}

#[tokio::test]
async fn shutdown_waits_for_a_slow_worker_beyond_the_old_two_second_cutoff() {
    let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
    let out = Outbound::with_sink(Some(Arc::new(SlowSink)), evt_tx, Some(8));
    let mut rx = out.send_tracked(&packet(MessageType::Message, 40)).unwrap();
    out.shutdown().await;
    assert!(rx.try_recv().is_ok(), "shutdown returned before the slow send delivered its outcome");
}

#[tokio::test]
async fn a_repeated_shutdown_waits_for_the_worker_too() {
    let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
    let out = Outbound::with_sink(Some(Arc::new(SlowSink)), evt_tx, Some(8));
    let mut rx = out.send_tracked(&packet(MessageType::Message, 40)).unwrap();
    {
        let first = out.shutdown();
        tokio::pin!(first);
        // Let the first call start the drain, then abandon it mid-wait.
        tokio::select! {
            _ = &mut first => panic!("the slow send finished before the cutoff"),
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
    out.shutdown().await;
    assert!(rx.try_recv().is_ok(), "the repeated shutdown returned while the worker was still sending");
}

#[tokio::test]
async fn shutdown_without_a_radio_returns_at_once() {
    let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
    let out = outbound(None, evt_tx);
    tokio::time::timeout(Duration::from_secs(1), out.shutdown()).await.expect("no worker to wait for");
}

#[tokio::test]
async fn a_tracked_send_records_the_exact_frames_it_sent() {
    let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
    let sink = Arc::new(Recorder::default());
    let packet = packet(MessageType::Message, 600);
    let out = Outbound::with_sink(Some(sink.clone()), evt_tx, Some(8));
    let (rx, sent) = out.send_tracked_recorded(&packet).unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
    assert_eq!(outcome.queued, Queued::All);
    let recorded = sent.lock().unwrap().clone();
    assert_eq!(recorded.len(), outcome.frames, "one recorded packet per frame");
    assert!(recorded.len() > 1, "the fixture is fragmented");
    let recorded: Vec<Vec<u8>> = recorded.iter().filter_map(|p| p.encode(false)).collect();
    assert_eq!(recorded, *sink.0.lock().unwrap(), "the recorded packets are the frames on the wire");
    out.shutdown().await;
}

#[tokio::test]
async fn a_tracked_bulk_send_receives_its_receipt_and_frames_and_frees_its_slot() {
    let (evt_tx, _evt_rx) = std::sync::mpsc::channel();
    let big = packet(MessageType::Message, BULK_BYTES + 1);
    assert!(big.encode(false).unwrap().len() > BULK_BYTES, "the fixture rides the bulk lane");
    let frames = frames_for_link(&big, Some(LINK_LIMIT)).len();
    assert!(frames > 1);
    let sink = Arc::new(Recorder::default());
    let out = Outbound::with_sink(Some(sink.clone()), evt_tx, Some(1));
    let (rx, sent) = out.send_tracked_recorded(&big).unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), rx).await.unwrap().unwrap();
    assert_eq!(outcome, TrackedOutcome { queued: Queued::All, frames, missed: 0 });
    let recorded = sent.lock().unwrap().clone();
    assert_eq!(recorded.len(), frames, "every bulk frame is recorded");
    let recorded: Vec<Vec<u8>> = recorded.iter().filter_map(|p| p.encode(false)).collect();
    assert_eq!(recorded, *sink.0.lock().unwrap(), "the recorded packets are the frames on the wire");

    // The capacity-1 queue admits another bulk send once the first releases its permit.
    let next_packet = packet(MessageType::Message, BULK_BYTES + 1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let next = loop {
        match out.send_tracked(&next_packet) {
            Ok(rx) => break rx,
            Err(QueueError::Full) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(error) => panic!("the bulk slot was never released: {error:?}"),
        }
    };
    let outcome = tokio::time::timeout(Duration::from_secs(5), next).await.unwrap().unwrap();
    assert_eq!(outcome.queued, Queued::All);
    out.shutdown().await;
}

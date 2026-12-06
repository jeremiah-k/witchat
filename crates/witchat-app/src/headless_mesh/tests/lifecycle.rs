use super::*;

#[test]
fn radio_lock_failure_emits_one_fatal_protocol_record() {
    use crate::instance::Claim;

    for (claim, reason) in [
        (
            Ok(Claim::Taken { owner: "gui".into() }),
            "Bluetooth is in use by the witchat window (it may be hidden in the notification area)",
        ),
        (
            Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
            "could not acquire the Bluetooth instance lock",
        ),
    ] {
        let mut output = Vec::new();
        let error = match claim_radio(claim, &mut output) {
            Ok(_) => panic!("radio ownership must be established before startup"),
            Err(error) => error,
        };
        assert_eq!(error.to_string(), reason);
        let output = String::from_utf8(output).unwrap();
        assert_eq!(output.lines().count(), 1);
        assert!(output.ends_with('\n'));
        assert_eq!(
            serde_json::from_str::<Value>(&output).unwrap(),
            json!({"v": PROTOCOL_VERSION, "type": "error", "request_id": null, "reason": reason})
        );
    }
}

#[tokio::test]
async fn announce_binding_updates_neighbor_count_immediately() {
    let mut h = harness(&[LINK_OUT, LINK_IN]).await;
    h.wait_for("radio_state").await;
    for link in [LINK_OUT, LINK_IN] {
        h.radio.send_event(BleEvent::Connected { id: link.into(), name: "peer".into(), generation: 1 });
    }
    h.wait_for_matching("radio_state", |v| v["links"] == 2 && v["neighbors"] == 2).await;
    for link in [LINK_OUT, LINK_IN] {
        h.radio.send_event(BleEvent::Frame { from: link.into(), generation: None, data: h.node.announce_frame() });
    }
    h.wait_for_matching("radio_state", |v| v["links"] == 2 && v["neighbors"] == 1).await;
    h.stop().await;
}

#[tokio::test]
async fn lag_discards_stale_links_when_no_snapshot_is_available() {
    let mut h = harness(&[LINK_OUT]).await;
    h.wait_for("radio_state").await;
    h.radio.send_event(BleEvent::Connected { id: LINK_OUT.into(), name: "peer".into(), generation: 1 });
    h.wait_for_matching("radio_state", |v| v["links"] == 1).await;
    h.radio.send_event(BleEvent::Disconnected(LINK_OUT.into()));
    for _ in 0..128 {
        h.radio.send_event(BleEvent::PeerFound { id: "peer".into(), name: "peer".into() });
    }
    // A stale link-up notification is retained, although the live snapshot
    // says no writable links exist. The following error is a FIFO checkpoint.
    let _ = h.radio.events_tx.send(BleEvent::Connected { id: LINK_OUT.into(), name: "stale".into(), generation: 1 });
    h.radio.send_event(BleEvent::Error("retained checkpoint".into()));
    let state = h.wait_for_matching("radio_state", |v| v["stats"]["channel_lagged"].as_u64().unwrap() > 0).await;
    assert_eq!(state["links"], 0);
    assert_eq!(state["ready"], false);
    assert_eq!(state["reason"], "BLE state unavailable");
    let checkpoint = h.wait_for_matching("radio_state", |v| v["reason"] == "retained checkpoint").await;
    assert_eq!(checkpoint["links"], 0);
    h.stop().await;
}

#[tokio::test]
async fn a_down_radio_reports_honest_reasons_and_send_states() {
    let mut h = harness(&[LINK_OUT]).await;
    h.wait_for("radio_state").await;
    h.radio.send_event(BleEvent::Radio { ready: false, detail: "adapter off".into() });
    h.radio.set_default_links(&[]);
    let state = h.wait_for_matching("radio_state", |v| v["ready"] == false).await;
    assert_eq!(state["reason"], "adapter off");
    h.line(r#"{"v":1,"type":"send_public","request_id":"down","text":"still tried"}"#).await;
    let done = h.wait_for_matching("send_result", |v| v["state"] != "queued").await;
    assert_eq!(done["state"], "no_link", "the send is honestly not delivered");
    h.stop().await;
}

#[cfg(unix)]
#[test]
fn process_with_stdin_open_outlives_the_shutdown_budget() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixStream;

    let (mut client, input) = UnixStream::pair().unwrap();
    let (output, events) = UnixStream::pair().unwrap();
    events.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut events = BufReader::new(events);
    let (finished, completion) = std::sync::mpsc::channel();
    let process = std::thread::spawn(move || {
        let result = process::run_with(BufReader::new(input), output, |commands, events| async move {
            let radio = Arc::new(FakeRadio::new(&[LINK_OUT]));
            run_node(
                Identity::generate("headless-test"),
                false,
                RadioStartup {
                    ready: true,
                    advertising: false,
                    reason: None,
                    advertising_error: None,
                    ..RadioStartup::default()
                },
                Some(radio.clone()),
                Some(radio.events()),
                commands,
                events,
            )
            .await;
            Ok(())
        });
        let _ = finished.send(result);
    });
    let mut line = String::new();
    events.read_line(&mut line).unwrap();
    assert_eq!(serde_json::from_str::<Value>(&line).unwrap()["type"], "hello");
    std::thread::sleep(Duration::from_millis(13_100));
    let exited_early = process.is_finished();
    assert!(!exited_early, "process stopped while stdin and radio were healthy");
    writeln!(client, r#"{{"v":1,"type":"shutdown"}}"#).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "goodbye deadline exceeded");
        events.get_ref().set_read_timeout(Some(remaining)).unwrap();
        line.clear();
        assert_ne!(events.read_line(&mut line).unwrap(), 0, "expected goodbye");
        if serde_json::from_str::<Value>(&line).unwrap()["type"] == "goodbye" {
            break;
        }
    }
    completion.recv_timeout(Duration::from_secs(5)).expect("process exits with stdin still open").unwrap();
    process.join().unwrap();
    drop(client);
}

#[tokio::test]
async fn goodbye_keeps_census_uncertainty_separate_from_radio_release() {
    for (released, known) in [(true, false), (false, true)] {
        let mut h = harness(&[LINK_OUT]).await;
        h.wait_for("radio_state").await;
        h.radio.state.lock().unwrap().release_report = Some(ShutdownReport {
            radio_released: released,
            os_held_links: vec!["AA:BB:CC:DD:EE:FF".into()],
            os_held_links_known: known,
            os_disconnected_links: Vec::new(),
            os_unknown_links: vec!["11:22:33:44:55:66".into()],
        });
        h.line(r#"{"v":1,"type":"shutdown"}"#).await;
        let goodbye = h.wait_for("goodbye").await;
        assert_eq!(goodbye["radio_released"], released);
        assert_eq!(goodbye["os_held_links_known"], known);
        assert_eq!(goodbye["os_held_links"], json!(["AA:BB:CC:DD:EE:FF"]));
        assert_eq!(goodbye["os_unknown_links"], json!(["11:22:33:44:55:66"]));
        h.finish().await;
    }
}

#[test]
fn finite_input_is_processed_before_eof_goodbye() {
    use std::io::{Cursor, Write};
    #[derive(Clone, Default)]
    struct Output(Arc<std::sync::Mutex<Vec<u8>>>);
    impl Write for Output {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let output = Output::default();
    process::run_with(
        Cursor::new(b"{\"v\":0,\"type\":\"radio_state\"}\n"),
        output.clone(),
        |commands, events| async move {
            run_node(
                Identity::generate("headless-test"),
                false,
                RadioStartup {
                    ready: false,
                    advertising: false,
                    reason: None,
                    advertising_error: None,
                    ..RadioStartup::default()
                },
                None::<Arc<FakeRadio>>,
                None,
                commands,
                events,
            )
            .await;
            Ok(())
        },
    )
    .unwrap();
    let data = output.0.lock().unwrap();
    let events: Vec<Value> =
        std::str::from_utf8(&data).unwrap().lines().map(|line| serde_json::from_str(line).unwrap()).collect();
    let error = events.iter().position(|v| v["type"] == "error").expect("queued input error");
    let goodbye = events.iter().position(|v| v["type"] == "goodbye").expect("EOF goodbye");
    assert!(error < goodbye);
}

#[tokio::test]
async fn eof_does_not_admit_buffered_public_sends_after_stdout_fails() {
    let radio = Arc::new(FakeRadio::new(&[LINK_OUT]));
    let (commands, input) = mpsc::channel(1);
    commands
        .try_send(CommandLine::Text(
            r#"{"v":1,"type":"send_public","request_id":"unsendable","text":"buffered"}"#.into(),
        ))
        .unwrap();
    drop(commands);
    let (output, mut events) = ProtocolOutput::for_test();
    output.stop.request(ShutdownReason::Eof);
    output.stop.request(ShutdownReason::OutputFailed);
    let reason = run_node(
        Identity::generate("headless-test"),
        false,
        RadioStartup {
            ready: true,
            advertising: false,
            reason: None,
            advertising_error: None,
            ..RadioStartup::default()
        },
        Some(radio.clone()),
        None,
        input,
        output,
    )
    .await;
    assert_eq!(reason, ShutdownReason::OutputFailed);
    assert_eq!(radio.message_frames(), 0);
    assert!(radio.state.lock().unwrap().released);
    while let Some(line) = events.recv().await {
        let event = serde_json::from_str::<Value>(&line).unwrap();
        assert_ne!(event["type"], "send_result");
        if event["type"] == "goodbye" {
            assert_eq!(event["reason"], "output_failed");
        }
    }
}

#[tokio::test]
async fn interrupt_during_release_changes_goodbye_without_extending_the_deadline() {
    let radio = Arc::new(FakeRadio::new(&[]));
    let (started, release_pending) = tokio::sync::oneshot::channel();
    let (allow_release, finish) = tokio::sync::oneshot::channel();
    radio.state.lock().unwrap().release_gate = Some((started, finish));
    let (_commands, input) = mpsc::channel(1);
    let (output, mut events) = ProtocolOutput::for_test();
    let stop = output.stop.clone();
    let task = tokio::spawn(run_node(
        Identity::generate("headless-test"),
        false,
        RadioStartup::default(),
        Some(radio),
        None,
        input,
        output,
    ));
    stop.request(ShutdownReason::Eof);
    let deadline = stop.started_at();
    tokio::time::timeout(Duration::from_secs(2), release_pending).await.unwrap().unwrap();
    stop.request(ShutdownReason::Interrupt);
    assert_eq!(stop.started_at(), deadline);
    allow_release.send(()).unwrap();
    assert_eq!(task.await.unwrap(), ShutdownReason::Interrupt);
    let goodbye = std::iter::from_fn(|| events.try_recv().ok())
        .map(|line| serde_json::from_str::<Value>(&line).unwrap())
        .find(|event| event["type"] == "goodbye")
        .unwrap();
    assert_eq!(goodbye["reason"], "interrupt");
    assert_eq!(goodbye["radio_released"], true);
}

#[tokio::test]
async fn a_pump_that_ends_without_a_shutdown_reports_the_radio_down() {
    let radio = Arc::new(FakeRadio::new(&[]));
    let (commands, input) = mpsc::channel(1);
    let (output, mut events) = ProtocolOutput::for_test();
    let pump = tokio::spawn(async { Err("adapter list failed".to_owned()) });
    let task = tokio::spawn(run_node(
        Identity::generate("headless-test"),
        false,
        RadioStartup { ready: true, pump: Some(pump), ..RadioStartup::default() },
        Some(radio),
        None,
        input,
        output,
    ));
    let state = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let line = events.recv().await.unwrap();
            let value: Value = serde_json::from_str(&line).unwrap();
            if value["type"] == "radio_state" && value["ready"] == false {
                return value;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(state["ready"], false, "no pump is running, so the radio is not ready");
    assert_eq!(state["reason"], "BLE pump stopped: adapter list failed");
    drop(commands);
    assert_eq!(task.await.unwrap(), ShutdownReason::Eof, "the node keeps serving commands");
}

#[tokio::test]
async fn peripheral_registration_does_not_gate_hello() {
    let (commands, input) = mpsc::channel(1);
    let (output, mut events) = ProtocolOutput::for_test();
    let (finish, wait) = tokio::sync::oneshot::channel();
    let registration = tokio::spawn(async move {
        wait.await.unwrap();
        Err(witchat_ble::PeripheralError::Unsupported("test controller denied advertising"))
    });
    let task = tokio::spawn(run_node(
        Identity::generate("headless-test"),
        false,
        RadioStartup { registration: Some(registration), ..RadioStartup::default() },
        Some(Arc::new(FakeRadio::new(&[]))),
        None,
        input,
        output,
    ));
    tokio::time::timeout(Duration::from_secs(2), async {
        let hello: Value = serde_json::from_str(&events.recv().await.unwrap()).unwrap();
        assert_eq!(hello["type"], "hello");
        assert_eq!(hello["advertise"], false);
        finish.send(()).unwrap();
        loop {
            let state: Value = serde_json::from_str(&events.recv().await.unwrap()).unwrap();
            if state["advertising_error"].is_string() {
                assert_eq!(state["advertising"], false);
                break;
            }
        }
    })
    .await
    .unwrap();
    drop(commands);
    assert_eq!(task.await.unwrap(), ShutdownReason::Eof);
}

#[tokio::test]
async fn an_unsettled_release_reports_the_radio_as_not_released() {
    // A release that never settles — native startup holding the
    // registration gate, for one — must fall to radio_released:false at
    // the shutdown deadline, never to a success the OS never confirmed.
    let mut h = harness(&[LINK_OUT]).await;
    h.wait_for("radio_state").await;
    let (_started, start_pending) = tokio::sync::oneshot::channel::<()>();
    let (allow, finish) = tokio::sync::oneshot::channel::<()>();
    h.radio.state.lock().unwrap().release_gate = Some((_started, finish));
    let _release_hold = (start_pending, allow);
    h.line(r#"{"v":1,"type":"shutdown"}"#).await;
    let goodbye = h.wait_for("goodbye").await;
    assert_eq!(goodbye["radio_released"], false, "an unsettled release is not a release");
    assert_eq!(goodbye["os_held_links_known"], false);
    drop(_release_hold);
    assert_eq!(h.finish().await, ShutdownReason::Requested);
}

#[tokio::test]
async fn shutdown_command_releases_the_radio_within_bounds() {
    let mut h = harness(&[LINK_OUT]).await;
    h.wait_for("radio_state").await;
    h.line(r#"{"v":1,"type":"shutdown"}"#).await;
    let goodbye = h.wait_for("goodbye").await;
    assert_eq!(goodbye["reason"], "requested");
    assert_eq!(goodbye["radio_released"], true);
    assert_eq!(goodbye["os_held_links_known"], true);
    assert!(h.radio.released());
    let report = h.finish().await;
    assert_eq!(report, ShutdownReason::Requested);
}

#[tokio::test]
async fn stdin_eof_shuts_down_cleanly() {
    let mut h = harness(&[LINK_OUT]).await;
    h.wait_for("radio_state").await;
    let report = h.stop().await;
    assert_eq!(report, ShutdownReason::Eof);
}

#[tokio::test]
async fn interrupt_shuts_down_cleanly() {
    let radio = Arc::new(FakeRadio::new(&[LINK_OUT]));
    let (cmd_tx, cmd_rx) = mpsc::channel(32);
    let (evt_tx, mut evt_rx) = ProtocolOutput::for_test();
    let stop = evt_tx.stop.clone();
    let events = radio.events();
    let task: tokio::task::JoinHandle<ShutdownReason> = tokio::spawn(run_node(
        Identity::generate("headless-node"),
        false,
        RadioStartup {
            ready: true,
            advertising: false,
            reason: None,
            advertising_error: None,
            ..RadioStartup::default()
        },
        Some(radio.clone()),
        Some(events),
        cmd_rx,
        evt_tx,
    ));
    let _ = cmd_tx;
    // hello and the first radio_state arrive before the interrupt.
    tokio::time::timeout(Duration::from_secs(5), async {
        for _ in 0..2 {
            let line = evt_rx.recv().await.unwrap();
            let _: Value = serde_json::from_str(&line).unwrap();
        }
    })
    .await
    .expect("startup events timed out");
    stop.request(ShutdownReason::Interrupt);
    let report = tokio::time::timeout(STOP_WAIT + Duration::from_secs(2), task)
        .await
        .expect("interrupt shutdown timed out")
        .unwrap();
    assert_eq!(report, ShutdownReason::Interrupt);
    let mut drain = evt_rx;
    loop {
        let line = drain.recv().await.unwrap();
        let value: Value = serde_json::from_str(&line).unwrap();
        if value["type"] == "goodbye" {
            assert_eq!(value["reason"], "interrupt");
            assert_eq!(value["radio_released"], true);
            break;
        }
    }
}

#[tokio::test]
async fn orderly_shutdown_cancels_pending_adapter_discovery() {
    for reason in [ShutdownReason::Requested, ShutdownReason::Eof] {
        let (output, _events) = ProtocolOutput::for_test();
        let stop = output.stop.clone();
        let (started, ready) = tokio::sync::oneshot::channel();
        let discovery = discover_radio(&stop, async {
            started.send(()).unwrap();
            std::future::pending::<Result<(), String>>().await
        });
        let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(discovery, async {
                ready.await.unwrap();
                stop.request(reason);
            })
        })
        .await
        .expect("discovery should stop before the shutdown deadline");
        assert!(result.unwrap_err().contains("startup stopped"));
    }
}

#[test]
fn a_clock_rebase_does_not_reissue_recent_timestamps() {
    let mut clock = PublicClock::default();
    let start = 1_700_000_000_000;
    for timestamp in [start, start + 1, start + witchat_core::gossip::MAX_FUTURE_MS] {
        assert_eq!(clock.next(timestamp), Some(timestamp));
        clock.record(timestamp);
    }
    assert_eq!(clock.next(start), Some(start + 2));
}

#[tokio::test]
async fn scan_failure_keeps_a_live_peripheral_writer() {
    let mut h = harness(&[LINK_IN]).await;
    h.radio.send_event(BleEvent::Connected { id: LINK_IN.into(), name: "phone".into(), generation: 1 });
    h.wait_for_matching("radio_state", |state| state["links"] == 1).await;
    h.radio.send_event(BleEvent::Radio { ready: false, detail: "scan failed".into() });
    let state = h.wait_for_matching("radio_state", |state| state["ready"] == false).await;
    assert_eq!(state["links"], 1);
    assert_eq!(state["link_ids"], json!([LINK_IN]));
    h.stop().await;
}

#[tokio::test]
async fn fake_writer_keeps_its_generation_across_a_gated_write() {
    let radio = FakeRadio::new(&[LINK_OUT]);
    radio.send_event(BleEvent::Connected { id: LINK_OUT.into(), name: "phone".into(), generation: 1 });
    radio.gated();
    let target = LinkKey { id: LINK_OUT.into(), generation: 1 };
    let writes = radio.broadcast_tracked(b"frame", &[], Some(std::slice::from_ref(&target)), false);
    let (receipts, ()) = tokio::join!(biased; writes, async {
        assert_eq!(radio.state.lock().unwrap().frames.len(), 1);
        radio.send_event(BleEvent::Connected { id: LINK_OUT.into(), name: "phone".into(), generation: 2 });
        radio.release_broadcasts(1);
    });
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].link, target);
}

#[tokio::test]
async fn a_buffered_announce_binds_without_reingesting_the_frame() {
    let mut h = harness(&[LINK_IN, LINK_OUT]).await;
    h.wait_for("radio_state").await;
    let announce = h.node.announce_frame();
    h.radio.send_event(BleEvent::Connected { id: LINK_OUT.into(), name: "phone".into(), generation: 1 });
    h.radio.send_event(BleEvent::Frame { from: LINK_OUT.into(), generation: Some(1), data: announce.clone() });
    h.radio.send_event(BleEvent::Connected { id: LINK_IN.into(), name: "phone".into(), generation: 2 });
    h.radio.send_event(BleEvent::Error("before buffered bind".into()));
    let before = h.wait_for_matching("radio_state", |state| state["reason"] == "before buffered bind").await;
    assert_eq!(before["neighbors"], 2);
    h.radio.send_event(BleEvent::BindAnnounce { link: LinkKey { id: LINK_IN.into(), generation: 2 }, data: announce });
    h.radio.send_event(BleEvent::Error("snapshot checkpoint".into()));
    let result = h.wait_for_matching("radio_state", |state| state["reason"] == "snapshot checkpoint").await;
    assert_eq!(result["links"], 2);
    assert_eq!(result["neighbors"], 1);
    assert_eq!(result["stats"]["dedup_drops"], 0);
    h.stop().await;
}

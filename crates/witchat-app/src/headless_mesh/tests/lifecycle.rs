use super::*;

#[tokio::test]
async fn announce_binding_updates_neighbor_count_immediately() {
    let mut h = harness(&[LINK_OUT, LINK_IN]).await;
    h.wait_for("radio_state").await;
    for link in [LINK_OUT, LINK_IN] {
        h.radio.send_event(BleEvent::Connected { id: link.into(), name: "peer".into() });
    }
    h.wait_for_matching("radio_state", |v| v["links"] == 2 && v["neighbors"] == 2).await;
    for link in [LINK_OUT, LINK_IN] {
        h.radio.send_event(BleEvent::Frame { from: link.into(), data: h.node.announce_frame() });
    }
    h.wait_for_matching("radio_state", |v| v["links"] == 2 && v["neighbors"] == 1).await;
    h.stop().await;
}

#[tokio::test]
async fn lag_discards_stale_links_when_no_snapshot_is_available() {
    let mut h = harness(&[LINK_OUT]).await;
    h.wait_for("radio_state").await;
    h.radio.send_event(BleEvent::Connected { id: LINK_OUT.into(), name: "peer".into() });
    h.wait_for_matching("radio_state", |v| v["links"] == 1).await;
    h.radio.send_event(BleEvent::Disconnected(LINK_OUT.into()));
    for _ in 0..128 {
        h.radio.send_event(BleEvent::PeerFound { id: "peer".into(), name: "peer".into() });
    }
    // A stale link-up notification is retained, although the live snapshot
    // says no writable links exist. The following error is a FIFO checkpoint.
    h.radio.send_event(BleEvent::Connected { id: LINK_OUT.into(), name: "stale".into() });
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
fn process_stays_alive_past_the_former_shutdown_budget() {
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
                RadioStartup { ready: true, advertising: false, reason: None, advertising_error: None },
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
    loop {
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
async fn shutdown_command_releases_the_radio_within_bounds() {
    let mut h = harness(&[LINK_OUT]).await;
    h.wait_for("radio_state").await;
    h.line(r#"{"v":1,"type":"shutdown"}"#).await;
    let goodbye = h.wait_for("goodbye").await;
    assert_eq!(goodbye["reason"], "requested");
    assert_eq!(goodbye["radio_released"], true);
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
        RadioStartup { ready: true, advertising: false, reason: None, advertising_error: None },
        Some(radio.clone()),
        Some(events),
        cmd_rx,
        evt_tx,
    ));
    let _ = cmd_tx;
    // hello and the first radio_state arrive before the interrupt.
    for _ in 0..2 {
        let line = evt_rx.recv().await.unwrap();
        let _: Value = serde_json::from_str(&line).unwrap();
    }
    stop.request(ShutdownReason::Interrupt);
    let report = task.await.unwrap();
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

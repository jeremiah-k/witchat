use super::{ShutdownReason, MAX_LINE_BYTES, STOP_WAIT};
use anyhow::{Context, Result};
use std::future::Future;
use std::io::{self, BufRead, Write};
use std::sync::{mpsc as sync, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

const COMMAND_BACKLOG: usize = 32;
const COMMAND_ADMISSION_WAIT: Duration = Duration::from_secs(2);
const OUTPUT_BACKLOG: usize = 128;
const SHUTDOWN_SLACK: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub(super) struct ShutdownDeadline;

impl std::fmt::Display for ShutdownDeadline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("headless shutdown deadline exceeded")
    }
}

impl std::error::Error for ShutdownDeadline {}

enum Lifecycle {
    Stopping(Instant),
    Worker(Result<()>),
    Printer(io::Result<()>),
}

#[derive(Clone)]
pub(super) struct Stop {
    reason: watch::Sender<Option<(ShutdownReason, Instant)>>,
    notices: sync::Sender<Lifecycle>,
    output_failed: Arc<Mutex<bool>>,
}

impl Stop {
    pub(super) fn request(&self, reason: ShutdownReason) {
        self.request_at(reason, Instant::now());
    }

    fn request_at(&self, reason: ShutdownReason, began: Instant) {
        let mut failed = self.output_failed.lock().unwrap_or_else(|p| p.into_inner());
        if reason == ShutdownReason::OutputFailed {
            *failed = true;
        }
        let mut first = false;
        self.reason.send_if_modified(|current| match *current {
            None => {
                *current = Some((reason, began));
                first = true;
                true
            }
            Some((previous, started)) if previous.drains_commands() && !reason.drains_commands() => {
                *current = Some((reason, started));
                true
            }
            Some(_) => false,
        });
        if first {
            let _ = self.notices.send(Lifecycle::Stopping(began));
        }
    }

    pub(super) fn reason(&self) -> Option<ShutdownReason> {
        self.reason.borrow().map(|(reason, _)| reason)
    }

    pub(super) fn started_at(&self) -> Option<Instant> {
        self.reason.borrow().map(|(_, began)| began)
    }

    pub(super) fn output_failed(&self) -> bool {
        *self.output_failed.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(super) async fn wait(&self) -> ShutdownReason {
        let mut changes = self.reason.subscribe();
        loop {
            if let Some((reason, _)) = *changes.borrow_and_update() {
                return reason;
            }
            let _ = changes.changed().await;
        }
    }
}

#[derive(Clone)]
pub(super) struct ProtocolOutput {
    lines: mpsc::Sender<String>,
    pub(super) stop: Stop,
}

impl ProtocolOutput {
    pub(super) fn send(&self, line: String) {
        if self.lines.try_send(line).is_err() {
            self.stop.request(ShutdownReason::OutputFailed);
        }
    }

    /// Reserve a protocol record before accepting work, serialized with output failure.
    pub(super) fn admit<T>(&self, accept: impl FnOnce() -> (String, T)) -> Option<T> {
        let mut failed = self.stop.output_failed.lock().unwrap_or_else(|p| p.into_inner());
        if *failed || self.stop.reason().is_some_and(|reason| !reason.drains_commands()) {
            return None;
        }
        let Ok(slot) = self.lines.try_reserve() else {
            *failed = true;
            drop(failed);
            self.stop.request(ShutdownReason::OutputFailed);
            return None;
        };
        let (line, value) = accept();
        slot.send(line);
        Some(value)
    }

    #[cfg(test)]
    pub(super) fn for_test() -> (Self, mpsc::Receiver<String>) {
        let (lines, rx) = mpsc::channel(OUTPUT_BACKLOG);
        let stop =
            Stop { reason: watch::channel(None).0, notices: sync::channel().0, output_failed: Default::default() };
        (Self { lines, stop }, rx)
    }
}

pub(super) enum CommandLine {
    Text(String),
    TooLong,
    InvalidUtf8,
}

/// The one classifier for shutdown records: a JSON object of the current
/// protocol version whose `type` is `shutdown`. The reader keeps such
/// records out of the bounded command queue so a stalled worker cannot
/// hide them, and the node treats the same records as its stop request.
pub(super) fn is_shutdown_command(raw: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(raw)
        .map(|value| {
            value.get("v").and_then(|v| v.as_u64()) == Some(super::PROTOCOL_VERSION as u64)
                && value.get("type").and_then(|v| v.as_str()) == Some("shutdown")
        })
        .unwrap_or(false)
}

fn read_command(input: &mut impl BufRead) -> io::Result<Option<CommandLine>> {
    let mut line = Vec::new();
    let mut too_long = false;
    loop {
        let bytes = match input.fill_buf() {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        };
        if bytes.is_empty() {
            if line.is_empty() && !too_long {
                return Ok(None);
            }
            break;
        }
        let newline = bytes.iter().position(|&byte| byte == b'\n');
        let data = newline.unwrap_or(bytes.len());
        if !too_long && line.len() + data <= MAX_LINE_BYTES {
            line.extend_from_slice(&bytes[..data]);
        } else {
            too_long = true;
        }
        input.consume(data + usize::from(newline.is_some()));
        if newline.is_some() {
            break;
        }
    }

    if too_long {
        return Ok(Some(CommandLine::TooLong));
    }
    Ok(Some(match String::from_utf8(line) {
        Ok(line) => CommandLine::Text(line),
        Err(_) => CommandLine::InvalidUtf8,
    }))
}

pub(super) fn run_with<F: Future<Output = Result<()>>>(
    mut input: impl BufRead + Send + 'static,
    mut output: impl Write + Send + 'static,
    worker: impl FnOnce(mpsc::Receiver<CommandLine>, ProtocolOutput) -> F + Send + 'static,
) -> Result<()> {
    let (lines, mut printer_rx) = mpsc::channel::<String>(OUTPUT_BACKLOG);
    let (cmd_tx, cmd_rx) = mpsc::channel(COMMAND_BACKLOG);
    let (notices, lifecycle) = sync::channel();
    let stop = Stop { reason: watch::channel(None).0, notices: notices.clone(), output_failed: Default::default() };
    let protocol = ProtocolOutput { lines, stop: stop.clone() };

    let printer_stop = stop.clone();
    let printer = thread::Builder::new().name("headless-out".into()).spawn(move || {
        let result = (|| {
            while let Some(line) = printer_rx.blocking_recv() {
                writeln!(output, "{line}")?;
                output.flush()?;
            }
            Ok(())
        })();
        if result.is_err() {
            printer_stop.request(ShutdownReason::OutputFailed);
        }
        let _ = printer_stop.notices.send(Lifecycle::Printer(result));
    })?;

    let input_stop = stop.clone();
    // An OS pipe read cannot be cancelled portably. The reader owns only
    // stdin and a bounded channel, and exits with the process.
    thread::Builder::new().name("headless-in".into()).spawn(move || loop {
        match read_command(&mut input) {
            Ok(Some(line)) if !cmd_tx.is_closed() => {
                // Start the process-wide deadline even if native startup is
                // stalled. Only a valid versioned shutdown command owns it.
                if let CommandLine::Text(raw) = &line {
                    if is_shutdown_command(raw) {
                        input_stop.request(ShutdownReason::Requested);
                        return;
                    }
                }
                // Preserve FIFO backpressure, but do not let a stalled worker
                // hide EOF or shutdown forever behind a full queue.
                let began = Instant::now();
                let deadline = began + COMMAND_ADMISSION_WAIT;
                let mut pending = line;
                let mut retrying = false;
                loop {
                    if retrying {
                        if input_stop.reason().is_some() {
                            return;
                        }
                        if Instant::now() >= deadline {
                            input_stop.request_at(ShutdownReason::InputFailed, began);
                            return;
                        }
                    }
                    match cmd_tx.try_send(pending) {
                        Ok(()) => break,
                        Err(mpsc::error::TrySendError::Closed(_)) => return,
                        Err(mpsc::error::TrySendError::Full(line)) => {
                            retrying = true;
                            pending = line;
                            thread::sleep(Duration::from_millis(5));
                        }
                    }
                }
            }
            Ok(Some(_)) => return,
            Ok(None) => {
                input_stop.request(ShutdownReason::Eof);
                return;
            }
            Err(_) => {
                input_stop.request(ShutdownReason::InputFailed);
                return;
            }
        }
    })?;

    let node = thread::Builder::new().name("witchat-headless".into()).spawn(move || {
        let result = (|| {
            let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.block_on(worker(cmd_rx, protocol))))
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("headless worker panicked")));
            runtime.shutdown_timeout(SHUTDOWN_SLACK);
            result
        })();
        let _ = notices.send(Lifecycle::Worker(result));
    })?;

    let mut deadline: Option<Instant> = None;
    let mut worker_result = None;
    let mut printer_result = None;
    while worker_result.is_none() || printer_result.is_none() {
        let notice = match deadline {
            None => lifecycle.recv().context("headless supervision disconnected")?,
            Some(at) => {
                lifecycle.recv_timeout(at.saturating_duration_since(Instant::now())).map_err(|err| match err {
                    sync::RecvTimeoutError::Timeout => anyhow::Error::new(ShutdownDeadline),
                    sync::RecvTimeoutError::Disconnected => anyhow::anyhow!("headless supervision disconnected"),
                })?
            }
        };
        match notice {
            Lifecycle::Stopping(started) => {
                deadline = Some(started + STOP_WAIT + SHUTDOWN_SLACK);
            }
            Lifecycle::Worker(result) => {
                worker_result = Some(result);
                deadline.get_or_insert_with(|| {
                    stop.started_at()
                        .map_or_else(|| Instant::now() + SHUTDOWN_SLACK, |started| started + STOP_WAIT + SHUTDOWN_SLACK)
                });
            }
            Lifecycle::Printer(result) => printer_result = Some(result),
        }
    }
    node.join().map_err(|_| anyhow::anyhow!("headless worker panicked"))?;
    printer.join().map_err(|_| anyhow::anyhow!("headless output panicked"))?;
    worker_result.expect("worker reported completion")?;
    printer_result.expect("printer reported completion").context("headless output failed")?;
    anyhow::ensure!(!stop.output_failed(), "headless output unavailable");
    anyhow::ensure!(stop.reason() != Some(ShutdownReason::InputFailed), "headless input failed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_valid_versioned_shutdown_classifies_as_one() {
        assert!(is_shutdown_command("{\"v\":1,\"type\":\"shutdown\"}"));
        assert!(is_shutdown_command(r#"{"type":"shutdown","v":1,"request_id":"late"}"#));
        for raw in [
            "{\"v\":2,\"type\":\"shutdown\"}",
            "{\"type\":\"shutdown\"}",
            "{\"v\":0,\"type\":\"shutdown\"}",
            "{\"v\":1,\"type\":\"dance\"}",
            "{\"v\":1,\"type\":\"SHUTDOWN\"}",
            "not json at all",
            "[]",
            "null",
        ] {
            assert!(!is_shutdown_command(raw), "{raw} is not a shutdown command");
        }
    }

    #[test]
    fn failed_or_full_stdout_refuses_admission_before_starting_work() {
        let (output, mut lines) = ProtocolOutput::for_test();
        assert_eq!(output.admit(|| ("queued".into(), 7)), Some(7));
        assert_eq!(lines.try_recv().unwrap(), "queued");
        for _ in 0..OUTPUT_BACKLOG {
            output.send("event".into());
        }
        assert_eq!(output.admit(|| -> (String, ()) { panic!("unreportable admission") }), None);
        assert!(output.stop.output_failed());
        assert_eq!(output.stop.reason(), Some(ShutdownReason::OutputFailed));
        assert_eq!(lines.try_recv().unwrap(), "event");
        assert_eq!(output.admit(|| -> (String, ()) { panic!("admission after stdout failure") }), None);
    }

    #[test]
    fn oversized_and_invalid_lines_leave_the_next_command_intact() {
        let mut bytes = vec![b'x'; MAX_LINE_BYTES * 4];
        bytes.extend_from_slice(b"\n\xff\n{}\n");
        let mut input = io::BufReader::with_capacity(17, bytes.as_slice());
        assert!(matches!(read_command(&mut input).unwrap(), Some(CommandLine::TooLong)));
        assert!(matches!(read_command(&mut input).unwrap(), Some(CommandLine::InvalidUtf8)));
        assert!(matches!(read_command(&mut input).unwrap(), Some(CommandLine::Text(line)) if line == "{}"));
        assert!(read_command(&mut input).unwrap().is_none());
    }

    #[test]
    fn interrupted_read_preserves_the_command_prefix() {
        struct InterruptedReader(u8);
        impl io::Read for InterruptedReader {
            fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                self.0 += 1;
                match self.0 {
                    1 => {
                        out[0] = b'{';
                        Ok(1)
                    }
                    2 => Err(io::ErrorKind::Interrupted.into()),
                    3 => {
                        out[..2].copy_from_slice(b"}\n");
                        Ok(2)
                    }
                    _ => Ok(0),
                }
            }
        }
        let mut input = io::BufReader::with_capacity(2, InterruptedReader(0));
        assert!(matches!(read_command(&mut input).unwrap(), Some(CommandLine::Text(line)) if line == "{}"));
        assert!(read_command(&mut input).unwrap().is_none());
    }

    #[test]
    fn fatal_stop_refuses_output_admission_but_orderly_stop_can_drain() {
        for reason in [ShutdownReason::Interrupt, ShutdownReason::InputFailed, ShutdownReason::OutputFailed] {
            let (output, _lines) = ProtocolOutput::for_test();
            output.stop.request(reason);
            assert!(output.admit(|| ("queued".into(), 1)).is_none());
        }
        for reason in [ShutdownReason::Eof, ShutdownReason::Requested] {
            let (output, _lines) = ProtocolOutput::for_test();
            output.stop.request(reason);
            assert_eq!(output.admit(|| ("queued".into(), 1)), Some(1));
        }
    }

    #[test]
    fn interrupt_fences_orderly_drain_without_extending_its_deadline() {
        for orderly in [ShutdownReason::Eof, ShutdownReason::Requested] {
            let (output, _lines) = ProtocolOutput::for_test();
            let began = Instant::now() - Duration::from_secs(1);
            output.stop.request_at(orderly, began);
            assert_eq!(output.admit(|| ("queued".into(), 1)), Some(1));
            output.stop.request(ShutdownReason::Interrupt);
            assert_eq!(output.stop.reason(), Some(ShutdownReason::Interrupt));
            assert_eq!(output.stop.started_at(), Some(began));
            assert!(output.admit::<()>(|| panic!("interrupted command admitted")).is_none());
        }
    }

    #[test]
    fn full_command_queue_cannot_hide_shutdown_or_eof() {
        for (extra, suffix, reason) in [
            (0, "", ShutdownReason::Eof),
            (0, "{\"v\":1,\"type\":\"shutdown\"}\n", ShutdownReason::Requested),
            (1, "", ShutdownReason::InputFailed),
        ] {
            let mut input = "{}\n".repeat(COMMAND_BACKLOG + extra);
            input.push_str(suffix);
            let (finished, result) = sync::channel();
            let supervisor = thread::spawn(move || {
                let outcome =
                    run_with(io::Cursor::new(input.into_bytes()), io::sink(), move |commands, output| async move {
                        assert_eq!(output.stop.wait().await, reason);
                        assert_eq!(commands.len(), COMMAND_BACKLOG);
                        Ok(())
                    });
                let _ = finished.send(outcome);
            });
            let outcome =
                result.recv_timeout(COMMAND_ADMISSION_WAIT + STOP_WAIT + SHUTDOWN_SLACK + Duration::from_secs(2));
            let outcome = outcome.expect("full command queue hid shutdown");
            if reason == ShutdownReason::InputFailed {
                assert_eq!(outcome.unwrap_err().to_string(), "headless input failed");
            } else {
                outcome.unwrap();
            }
            supervisor.join().unwrap();
        }
    }

    #[test]
    fn stalled_stdout_cannot_hold_the_supervisor_past_shutdown() {
        struct StalledOutput {
            release: sync::Receiver<()>,
            exited: sync::Sender<()>,
        }

        impl Write for StalledOutput {
            fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
                let _ = self.release.recv();
                Err(io::ErrorKind::BrokenPipe.into())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        impl Drop for StalledOutput {
            fn drop(&mut self) {
                let _ = self.exited.send(());
            }
        }

        let (release, wait) = sync::channel();
        let (exited, done) = sync::channel();
        let (finished, result) = sync::channel();
        let supervisor = thread::spawn(move || {
            let outcome = run_with(
                io::Cursor::new(Vec::new()),
                StalledOutput { release: wait, exited },
                |_commands, output| async move {
                    output.send("hello".into());
                    assert_eq!(output.stop.wait().await, ShutdownReason::Eof);
                    Ok(())
                },
            );
            let _ = finished.send(outcome);
        });
        let outcome = result.recv_timeout(STOP_WAIT + SHUTDOWN_SLACK + Duration::from_secs(2));
        let _ = release.send(());
        done.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(outcome.expect("supervisor blocked on stdout").unwrap_err().is::<ShutdownDeadline>());
        supervisor.join().unwrap();
    }

    #[test]
    fn a_worker_blocked_before_start_still_meets_the_shutdown_deadline() {
        let (release, blocked) = sync::channel::<()>();
        let (finished, outcomes) = sync::channel();
        let supervisor = thread::spawn(move || {
            let outcome = run_with(
                io::Cursor::new(b"{\"v\":1,\"type\":\"shutdown\"}\n".to_vec()),
                io::sink(),
                move |_commands, _output| async move {
                    // A blocking startup step such as a keyring prompt: it never
                    // yields, so only the supervisor deadline can end the node.
                    let _ = blocked.recv();
                    Ok(())
                },
            );
            let _ = finished.send(outcome);
        });
        let outcome = outcomes.recv_timeout(STOP_WAIT + SHUTDOWN_SLACK + Duration::from_secs(2));
        let _ = release.send(());
        assert!(outcome.expect("supervisor waited for a stuck worker").unwrap_err().is::<ShutdownDeadline>());
        supervisor.join().unwrap();
    }
}

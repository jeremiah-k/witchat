//! Per-link GATT writer. Each link owns one task so a slow or dying phone
//! only delays its own frames.
//!
//! A frame that fits the negotiated ATT MTU goes as write-without-response:
//! one radio packet, no round trip, like iOS centrals. Larger frames (or an
//! MTU not yet known) use write-with-response, which Windows turns into a
//! multi-round-trip long write - correct, but around 200 ms per frame.

use crate::backoff::AttachBackoff;
use crate::central::{BleEvent, Link};
use crate::link_limit::LinkLimit;
use crate::scan_error::{explain_write_error, is_closed_link_error, is_transient_write_error};
use crate::write_frame::{WriteFence, WriteFrame};
use btleplug::api::{CharPropFlags, Characteristic, Peripheral as _, WriteType};
use btleplug::platform::Peripheral;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, Mutex};
use tracing::{debug, info, warn};

/// Frames waiting for one phone. Shallow, so an ack queued behind a file
/// transfer waits about a second; broadcasts wait for room instead.
pub(crate) const LINK_QUEUE: usize = 24;
/// Gap after each unacknowledged write. iOS spaces fragments 25-30 ms so the
/// receiver's buffers keep up; Windows already awaits the controller, so a
/// shorter gap suffices.
const FAST_WRITE_GAP: Duration = Duration::from_millis(8);

pub(crate) struct WriterCtx {
    pub links: Arc<Mutex<HashMap<String, Link>>>,
    pub backoff: Arc<Mutex<AttachBackoff>>,
    pub events: broadcast::Sender<BleEvent>,
    pub write_fence: Arc<WriteFence>,
    pub writers: Arc<Mutex<HashSet<String>>>,
    pub shutdown_cleanup_failed: Arc<Mutex<HashSet<String>>>,
}

pub(crate) fn spawn(
    id: String,
    peripheral: Peripheral,
    characteristic: Characteristic,
    limit: Arc<LinkLimit>,
    ctx: WriterCtx,
) -> mpsc::Sender<WriteFrame> {
    let (tx, mut rx) = mpsc::channel::<WriteFrame>(LINK_QUEUE);
    let current = tx.downgrade();
    let reliable = reliable_write_type(&characteristic);
    let fast_ok = characteristic.properties.contains(CharPropFlags::WRITE_WITHOUT_RESPONSE);
    tokio::spawn(async move {
        let mut logged_limit = None;
        let mut peer_closed = false;
        while let Some(frame) = rx.recv().await {
            if frame.abandoned() {
                continue;
            }
            let Some(_permit) = ctx.write_fence.enter() else {
                frame.complete(false);
                break;
            };
            if !ctx.links.lock().await.get(&id).is_some_and(|link| link.is_writer(&current)) {
                frame.complete(false);
                break;
            }
            let max_write = limit.max_write();
            if max_write.is_some() && max_write != logged_limit {
                info!(%id, max_write, fast_ok, "BLE link write size");
                logged_limit = max_write;
            }
            let kind = pick_write_type(frame.data.len(), fast_ok, max_write, reliable);
            if frame.abandoned() {
                continue;
            }
            let mut result = write_frame(&peripheral, &characteristic, kind, &frame, &ctx.write_fence).await;
            if matches!(&result, Err(msg) if is_transient_write_error(msg)) {
                debug!(%id, "transient GATT write error; retrying once");
                tokio::time::sleep(Duration::from_millis(150)).await;
                if frame.abandoned() || ctx.write_fence.is_closed() {
                    frame.complete(false);
                    continue;
                }
                if !ctx.links.lock().await.get(&id).is_some_and(|link| link.is_writer(&current)) {
                    frame.complete(false);
                    break;
                }
                if frame.abandoned() || ctx.write_fence.is_closed() {
                    frame.complete(false);
                    continue;
                }
                result = write_frame(&peripheral, &characteristic, kind, &frame, &ctx.write_fence).await;
            }
            let Err(msg) = result else {
                frame.complete(true);
                if kind == WriteType::WithoutResponse {
                    tokio::time::sleep(FAST_WRITE_GAP).await;
                }
                continue;
            };
            let size = frame.data.len();
            frame.complete(false);
            if is_closed_link_error(&msg) {
                // Expected when a phone walks away; the scan loop reattaches.
                info!(%id, "BLE link closed by the peer; dropping it");
                let mut links = ctx.links.lock().await;
                if links.get(&id).is_some_and(|link| link.is_writer(&current)) {
                    links.remove(&id);
                    ctx.backoff.lock().await.dropped(&id, Instant::now());
                    let _ = ctx.events.send(BleEvent::Disconnected(id.clone()));
                }
                peer_closed = true;
                break;
            }
            warn!(%id, bytes = size, error = %msg, "GATT write failed");
            // Mesh traffic is retried at the protocol layer; only
            // surface errors that need the user to do something.
            if !is_transient_write_error(&msg) {
                let _ = ctx.events.send(BleEvent::Error(explain_write_error(&id, &msg)));
            }
        }
        let needs_disconnect = if peer_closed {
            false
        } else {
            let mut links = ctx.links.lock().await;
            if links.get(&id).is_some_and(|link| link.is_writer(&current)) {
                links.remove(&id);
                let _ = ctx.events.send(BleEvent::Disconnected(id.clone()));
            }
            !links.contains_key(&id)
        };
        if needs_disconnect {
            // Keep ownership until the native connection has been released.
            let result = tokio::time::timeout(crate::central::SHUTDOWN_DISCONNECT, peripheral.disconnect()).await;
            let mut failed = ctx.shutdown_cleanup_failed.lock().await;
            match result {
                Ok(Ok(())) => {
                    failed.remove(&id);
                }
                result => {
                    failed.insert(id.clone());
                    warn!(%id, ?result, "could not confirm writer disconnect");
                }
            }
        } else if peer_closed {
            ctx.shutdown_cleanup_failed.lock().await.remove(&id);
        }
        ctx.writers.lock().await.remove(&id);
        debug!(%id, "link writer stopped");
    });
    tx
}

/// Unacknowledged when the frame fits one ATT packet, else the reliable type.
fn pick_write_type(len: usize, fast_ok: bool, max_write: Option<usize>, reliable: WriteType) -> WriteType {
    match max_write {
        Some(max) if fast_ok && len <= max => WriteType::WithoutResponse,
        _ => reliable,
    }
}

async fn write_frame(
    peripheral: &Peripheral,
    characteristic: &Characteristic,
    preferred: WriteType,
    frame: &WriteFrame,
    fence: &WriteFence,
) -> Result<(), String> {
    match peripheral.write(characteristic, &frame.data, preferred).await {
        Ok(()) => Ok(()),
        Err(err) => {
            if frame.abandoned() || fence.is_closed() {
                return Err(err.to_string());
            }
            let other = match preferred {
                WriteType::WithResponse => WriteType::WithoutResponse,
                WriteType::WithoutResponse => WriteType::WithResponse,
            };
            match peripheral.write(characteristic, &frame.data, other).await {
                Ok(()) => Ok(()),
                Err(_) => Err(err.to_string()),
            }
        }
    }
}

/// The write type for frames that may exceed the MTU. On Windows only
/// write-with-response can do long (prepared) writes.
fn reliable_write_type(ch: &Characteristic) -> WriteType {
    let props = ch.properties;
    #[cfg(windows)]
    {
        if props.contains(CharPropFlags::WRITE) {
            WriteType::WithResponse
        } else {
            WriteType::WithoutResponse
        }
    }
    #[cfg(not(windows))]
    {
        if props.contains(CharPropFlags::WRITE_WITHOUT_RESPONSE) {
            WriteType::WithoutResponse
        } else {
            WriteType::WithResponse
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_that_fit_skip_the_round_trip() {
        let slow = WriteType::WithResponse;
        assert_eq!(pick_write_type(500, true, Some(512), slow), WriteType::WithoutResponse);
        assert_eq!(pick_write_type(513, true, Some(512), slow), slow, "too big: long write");
        assert_eq!(pick_write_type(100, true, None, slow), slow, "MTU unknown");
        assert_eq!(pick_write_type(100, false, Some(512), slow), slow, "not supported");
    }
}

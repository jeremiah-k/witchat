//! Preparing an outbound attach against the native GATT surface: connect,
//! discovery with late retries, and the notification subscription.
//!
//! Windows can close the WinRT objects behind those calls (`0x80000013`
//! E_OBJECT_CLOSED) and keep doing so for every rebuilt device until the
//! radio is reset - a connection the OS kept from an earlier run leaves the
//! phone's GATT objects closed on this PC. Retrying the subscribe on the
//! same closed objects fails the same way forever, so the attach disposes
//! the device and rebuilds it a bounded number of times before giving the
//! attempt up; a link is only published once its notifications actually
//! work, or the phone's first frame would drop it again and the attach
//! would churn link-up/link-closed every cooldown.

use crate::gatt_probe::{self, Probe};
use crate::native::{supports_duplex, NativeGatt, Notifications};
use crate::scan_error::is_object_closed_error;
use btleplug::api::Characteristic;
use litchat_protocol::constants::{CHARACTERISTIC_UUID, SERVICE_UUID_MAINNET, SERVICE_UUID_TESTNET};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tracing::info;
use uuid::Uuid;

/// A fresh connect that does not answer within this long will not carry traffic.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(12);
/// iOS/Android often need a beat after connect before the GATT database is visible.
const DISCOVER_SETTLE: Duration = Duration::from_millis(250);
/// Gap between discovery attempts while the phone finishes coming up.
const DISCOVER_RETRY: Duration = Duration::from_millis(350);
const DISCOVER_TIMEOUT: Duration = Duration::from_secs(10);
/// iOS gives up on a connect after 8 s; a subscribe that takes longer is a
/// link that will not carry traffic.
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(8);
/// Extra wait before the last discovery when the phone was only busy.
const LATE_DISCOVERY: Duration = Duration::from_millis(1500);
/// Device rebuilds one attach may spend on an object-closed subscribe. Two
/// fresh devices failing the same way is the OS holding the phone closed,
/// which no local rebuild fixes.
const SUBSCRIBE_RECREATES: u32 = 2;

/// Connect, discover the bitchat characteristic, and subscribe to it. The
/// returned characteristic is current: a device rebuilt mid-attach replaces
/// the earlier objects.
pub(crate) async fn prepare_attach(
    link: &dyn NativeGatt,
    id: &str,
    name: &str,
    native: &AtomicBool,
) -> Result<(Characteristic, Notifications), String> {
    let mut recreates = 0;
    loop {
        info!(%id, %name, "GATT connect");
        match attach_operation(native, tokio::time::timeout(CONNECT_TIMEOUT, link.connect())).await {
            Ok(Ok(())) => info!(%id, "connected"),
            Ok(Err(err)) => return Err(format!("connect {name}: {err}")),
            Err(_) => return Err(format!("connect {name}: timed out")),
        }
        tokio::time::sleep(DISCOVER_SETTLE).await;
        let mut seen = Vec::new();
        let mut characteristic = None;
        let mut capability_error = None;
        for attempt in 0..3 {
            match discover_once(link, native).await {
                Err(err) => {
                    if attempt == 2 || native.load(Ordering::SeqCst) {
                        return Err(format!("discover {name}: {err}"));
                    }
                }
                Ok(chars) => {
                    seen = chars;
                    match select_characteristic(&seen, name) {
                        Ok(Some(found)) => {
                            characteristic = Some(found);
                            break;
                        }
                        Ok(None) => capability_error = None,
                        Err(err) => capability_error = Some(err),
                    }
                }
            }
            tokio::time::sleep(DISCOVER_RETRY).await;
        }
        let characteristic = match characteristic {
            Some(found) => found,
            None => {
                if let Some(err) = capability_error {
                    return Err(err);
                }
                recheck_characteristic(link, id, name, native, &seen).await?
            }
        };
        // Capture the receive stream before the peer can send its first value.
        // Each object rebuild drops this attempt's stream with the subscription.
        let subscribe = async {
            let notifications = link.notifications().await?;
            link.subscribe(&characteristic).await?;
            Ok::<_, String>(notifications)
        };
        match attach_operation(native, tokio::time::timeout(SUBSCRIBE_TIMEOUT, subscribe)).await {
            Ok(Ok(notifications)) => {
                info!(%name, "subscribed to notifications");
                return Ok((characteristic, notifications));
            }
            // The objects behind this device are closed; the same call on
            // the same objects fails the same way, so rebuild the device
            // instead of tolerating a dead subscribe.
            Ok(Err(err)) if is_object_closed_error(&err) => {
                if recreates >= SUBSCRIBE_RECREATES {
                    return Err(format!("subscribe {name}: {err}"));
                }
                recreates += 1;
                info!(%name, recreation = recreates, "the GATT objects closed under the subscribe; rebuilding the device");
                match attach_operation(
                    native,
                    tokio::time::timeout(crate::central::SHUTDOWN_DISCONNECT, link.disconnect()),
                )
                .await
                {
                    Err(_) => return Err(format!("rebuild {name}: disconnect timed out")),
                    Ok(Err(err)) if !disconnect_tore_down(&Err(err.clone())) => {
                        return Err(format!("rebuild {name}: {err}"))
                    }
                    // A successful disconnect, and an object-closed one (see
                    // `disconnect_tore_down`), both leave the device torn
                    // down for the rebuild.
                    Ok(_) => {}
                }
                continue;
            }
            Ok(Err(err)) => return Err(format!("subscribe {name}: {err}")),
            Err(_) => return Err(format!("subscribe {name}: timed out")),
        }
    }
}

/// Whether a failed disconnect still left the device torn down: an
/// object-closed error is the OS reporting the device object gone, which
/// is exactly the teardown a rebuild needs, so the rebuild proceeds. Any
/// other failure aborts. The pinned winrtble backend answers `Ok` for an
/// already closed device, since its disconnect only clears local state;
/// the object-closed verdict covers backends that surface it.
fn disconnect_tore_down(result: &Result<(), String>) -> bool {
    match result {
        Ok(()) => true,
        Err(err) => is_object_closed_error(err),
    }
}

/// Select a complete mesh characteristic, ignoring UUID matches outside
/// either mesh service. Both services carry the same mesh protocol —
/// `--testnet` only adds the testnet service to the scan set and to our
/// own advertisement — so a peer exposing both works through either; the
/// mainnet characteristic is preferred so the link does not depend on the
/// phone's discovery order.
fn select_characteristic(chars: &[Characteristic], name: &str) -> Result<Option<Characteristic>, String> {
    let duplex = |service: Uuid| {
        chars.iter().find(|characteristic| {
            characteristic.uuid == CHARACTERISTIC_UUID
                && characteristic.service_uuid == service
                && supports_duplex(characteristic)
        })
    };
    for service in [SERVICE_UUID_MAINNET, SERVICE_UUID_TESTNET] {
        if let Some(found) = duplex(service) {
            return Ok(Some(found.clone()));
        }
    }
    let mesh_present = chars.iter().any(|characteristic| {
        characteristic.uuid == CHARACTERISTIC_UUID
            && [SERVICE_UUID_MAINNET, SERVICE_UUID_TESTNET].contains(&characteristic.service_uuid)
    });
    if mesh_present {
        Err(format!("{name}: mesh characteristic requires write and notify or indicate support"))
    } else {
        Ok(None)
    }
}

/// Whether a rebuilt device can still expose the characteristic the
/// discovery could not see: the phone answered (busy, or the
/// characteristic is there), or it found the bitchat service present
/// without a usable characteristic. btleplug caches a service whose
/// characteristic enumeration came back empty and never re-enumerates a
/// cached service, so a service without its characteristic recovers only
/// through a fresh device object for the address; a service the probe
/// cannot see at all is not a caching problem.
fn rebuild_can_expose(probe: &Probe) -> bool {
    match probe {
        Probe::Ready | Probe::Unreachable(_) => true,
        Probe::Missing(detail) => detail == gatt_probe::NO_CHARACTERISTIC,
        Probe::Unknown => false,
    }
}

/// Discovery came back without our characteristic. Ask the phone why (see
/// `gatt_probe`); if it was only busy, give it one more chance before the
/// attach backs off. `seen` is what the last discovery exposed.
async fn recheck_characteristic(
    link: &dyn NativeGatt,
    id: &str,
    name: &str,
    native: &AtomicBool,
    seen: &[Characteristic],
) -> Result<Characteristic, String> {
    let mut exposed: Vec<(Uuid, usize)> = Vec::new();
    for c in seen {
        match exposed.iter_mut().find(|(service, _)| *service == c.service_uuid) {
            Some((_, count)) => *count += 1,
            None => exposed.push((c.service_uuid, 1)),
        }
    }
    let exposed: Vec<String> = exposed.iter().map(|(service, count)| format!("{service}({count})")).collect();
    let mut probe = probe_within(id, SERVICE_UUID_MAINNET, native).await;
    if native.load(Ordering::SeqCst) {
        // Keep the deadline outcome in the error: the attach pump classifies
        // a stalled phone by a "timed out" error, and the probe's own
        // evidence says which query did not answer.
        return Err(format!("{name}: native probe did not settle ({})", probe.detail()));
    }
    if !matches!(probe, Probe::Ready | Probe::Unreachable(_)) {
        let testnet = probe_within(id, SERVICE_UUID_TESTNET, native).await;
        // Keep the mainnet diagnostic unless testnet supplies better evidence.
        if native.load(Ordering::SeqCst) {
            return Err(format!("{name}: native probe did not settle ({})", testnet.detail()));
        }
        if matches!(testnet, Probe::Ready | Probe::Unreachable(_))
            || matches!(&testnet, Probe::Missing(d) if d.contains(gatt_probe::ACCESS_DENIED))
            || (matches!(&testnet, Probe::Missing(d) if d != gatt_probe::NO_SERVICE)
                && (matches!(&probe, Probe::Unknown)
                    || matches!(&probe, Probe::Missing(d) if d == gatt_probe::NO_SERVICE)))
        {
            probe = testnet;
        }
    }
    info!(%id, ?exposed, probe = probe.detail(), "bitchat characteristic not found; GATT probe");
    if rebuild_can_expose(&probe) {
        tokio::time::sleep(LATE_DISCOVERY).await;
        match rediscover_after_rebuild(link, id, native).await {
            Ok(chars) => {
                if let Some(found) = select_characteristic(&chars, name)? {
                    info!(%id, "bitchat characteristic found on late retry");
                    return Ok(found);
                }
            }
            Err(err) => return Err(format!("discover {name}: {err}")),
        }
    }
    Err(format!("{name} missing bitchat characteristic ({})", probe.detail()))
}

/// One bounded device rebuild plus discovery. btleplug caches each service
/// with its first characteristic snapshot and never re-enumerates a cached
/// service, so a service captured before the phone finished coming up stays
/// empty even after the uncached probe sees the characteristic. The
/// reconnect drops the cached service objects and the fresh discovery sees
/// what the probe reports.
async fn rediscover_after_rebuild(
    link: &dyn NativeGatt,
    id: &str,
    native: &AtomicBool,
) -> Result<Vec<Characteristic>, String> {
    match attach_operation(native, tokio::time::timeout(crate::central::SHUTDOWN_DISCONNECT, link.disconnect())).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => return Err(format!("rebuild {id}: {err}")),
        Err(_) => return Err(format!("rebuild {id}: disconnect timed out")),
    }
    match attach_operation(native, tokio::time::timeout(CONNECT_TIMEOUT, link.connect())).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => return Err(format!("rebuild {id}: connect {err}")),
        Err(_) => return Err(format!("rebuild {id}: connect timed out")),
    }
    tokio::time::sleep(DISCOVER_SETTLE).await;
    discover_once(link, native).await
}

/// One GATT discovery, bounded: a query against a phone that stopped
/// answering runs ~30 s on Windows, and attaches are serial, so one such
/// phone would stall every other.
async fn discover_once(link: &dyn NativeGatt, native: &AtomicBool) -> Result<Vec<Characteristic>, String> {
    match attach_operation(native, tokio::time::timeout(DISCOVER_TIMEOUT, link.discover())).await {
        Ok(result) => result,
        Err(_) => Err("service discovery timed out".into()),
    }
}

async fn probe_within(id: &str, service: Uuid, native: &AtomicBool) -> Probe {
    attach_operation(
        native,
        tokio::time::timeout(DISCOVER_TIMEOUT, gatt_probe::probe(id, service, CHARACTERISTIC_UUID)),
    )
    .await
    .unwrap_or_else(|_| Probe::Unreachable("service query: timed out".into()))
}

async fn attach_operation<T>(
    active: &AtomicBool,
    work: impl Future<Output = Result<T, tokio::time::error::Elapsed>>,
) -> Result<T, tokio::time::error::Elapsed> {
    // A timed-out or dropped native future may still be running. A later
    // successful operation cannot establish settlement of the earlier one.
    let unsettled = active.swap(true, Ordering::SeqCst);
    let result = work.await;
    if result.is_ok() && !unsettled {
        active.store(false, Ordering::SeqCst);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use btleplug::api::{CharPropFlags, WriteType};
    use litchat_protocol::constants::{CHARACTERISTIC_UUID, SERVICE_UUID_MAINNET};
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicU32, Ordering as AtomicOrdering};
    use std::sync::{Arc, Mutex};

    const OBJECT_CLOSED: &str = r#"Error { code: HRESULT(0x80000013), message: "The object has been closed." }"#;
    const LINK_UNREACHABLE: &str = "Windows UWP threw error on subscribe: GattCommunicationStatus(1)";

    type Script = Arc<Mutex<VecDeque<Result<(), String>>>>;

    fn pop(script: &Script) -> Result<(), String> {
        script.lock().unwrap().pop_front().unwrap_or_else(|| panic!("script ran dry"))
    }

    /// A native link whose connects, discoveries, and disconnects always
    /// succeed and whose subscribe follows the script. The counters say how
    /// many times the attach rebuilt the device.
    #[derive(Clone)]
    struct FakeAttach {
        subscribe_results: Script,
        connect_calls: Arc<AtomicU32>,
        discover_calls: Arc<AtomicU32>,
        subscribe_calls: Arc<AtomicU32>,
        notification_streams: Arc<AtomicU32>,
        disconnect_calls: Arc<AtomicU32>,
        properties: CharPropFlags,
        disconnect_result: Result<(), String>,
        fresh_discovery_only: bool,
    }

    impl FakeAttach {
        fn new(subscribe_results: Vec<Result<(), String>>) -> Self {
            Self {
                subscribe_results: Arc::new(Mutex::new(subscribe_results.into())),
                connect_calls: Arc::new(AtomicU32::new(0)),
                discover_calls: Arc::new(AtomicU32::new(0)),
                subscribe_calls: Arc::new(AtomicU32::new(0)),
                notification_streams: Arc::new(AtomicU32::new(0)),
                disconnect_calls: Arc::new(AtomicU32::new(0)),
                properties: characteristic().properties,
                disconnect_result: Ok(()),
                fresh_discovery_only: false,
            }
        }

        fn calls(&self) -> (u32, u32, u32, u32) {
            (
                self.connect_calls.load(AtomicOrdering::SeqCst),
                self.discover_calls.load(AtomicOrdering::SeqCst),
                self.subscribe_calls.load(AtomicOrdering::SeqCst),
                self.disconnect_calls.load(AtomicOrdering::SeqCst),
            )
        }
    }

    fn characteristic() -> Characteristic {
        Characteristic {
            uuid: CHARACTERISTIC_UUID,
            service_uuid: SERVICE_UUID_MAINNET,
            properties: CharPropFlags::NOTIFY | CharPropFlags::WRITE_WITHOUT_RESPONSE,
            descriptors: Default::default(),
        }
    }

    #[async_trait::async_trait]
    impl NativeGatt for FakeAttach {
        async fn connect(&self) -> Result<(), String> {
            self.connect_calls.fetch_add(1, AtomicOrdering::SeqCst);
            Ok(())
        }

        async fn discover(&self) -> Result<Vec<Characteristic>, String> {
            self.discover_calls.fetch_add(1, AtomicOrdering::SeqCst);
            if self.fresh_discovery_only
                && (self.disconnect_calls.load(AtomicOrdering::SeqCst) == 0
                    || self.connect_calls.load(AtomicOrdering::SeqCst) == 0)
            {
                return Ok(Vec::new());
            }
            let mut found = characteristic();
            found.properties = self.properties;
            Ok(vec![found])
        }

        async fn notifications(&self) -> Result<Notifications, String> {
            self.notification_streams.fetch_add(1, AtomicOrdering::SeqCst);
            Ok(Box::pin(futures::stream::empty()))
        }

        async fn subscribe(&self, _characteristic: &Characteristic) -> Result<(), String> {
            let prior = self.subscribe_calls.fetch_add(1, AtomicOrdering::SeqCst);
            assert_eq!(self.notification_streams.load(AtomicOrdering::SeqCst), prior + 1);
            pop(&self.subscribe_results)
        }

        async fn write(&self, _characteristic: &Characteristic, _data: &[u8], _kind: WriteType) -> Result<(), String> {
            unreachable!("the attach flow never writes")
        }

        async fn disconnect(&self) -> Result<(), String> {
            self.disconnect_calls.fetch_add(1, AtomicOrdering::SeqCst);
            self.disconnect_result.clone()
        }
    }

    #[tokio::test]
    async fn an_object_closed_subscribe_is_retried_on_a_rebuilt_device_a_bounded_number_of_times() {
        let link =
            FakeAttach::new(vec![Err(OBJECT_CLOSED.into()), Err(OBJECT_CLOSED.into()), Err(OBJECT_CLOSED.into())]);
        let native = AtomicBool::new(false);
        let result = prepare_attach(&link, "AA:BB", "TCL", &native).await;
        // Still closed after the rebuilds: the attach fails with the surfaced
        // error instead of publishing a link that cannot carry traffic.
        assert!(result.err().expect("attach should fail").contains("subscribe TCL"));
        assert_eq!(link.calls(), (3, 3, 3, 2), "two rebuilds between the three subscribes");
    }

    #[tokio::test]
    async fn one_rebuild_recovers_a_subscribe_whose_objects_came_back_closed() {
        let link = FakeAttach::new(vec![Err(OBJECT_CLOSED.into()), Ok(())]);
        let native = AtomicBool::new(false);
        let found = prepare_attach(&link, "AA:BB", "TCL", &native).await.unwrap();
        assert_eq!(found.0.uuid, CHARACTERISTIC_UUID);
        assert_eq!(link.calls(), (2, 2, 2, 1), "one rebuild, then the subscribe succeeds");
    }

    #[test]
    fn an_object_closed_disconnect_leaves_the_device_torn_down_but_other_errors_do_not() {
        assert!(disconnect_tore_down(&Ok(())));
        assert!(disconnect_tore_down(&Err(OBJECT_CLOSED.into())));
        assert!(!disconnect_tore_down(&Err("disconnect failed".into())));
    }

    #[test]
    fn a_rebuild_recovers_a_service_without_usable_characteristic_but_not_a_missing_service() {
        assert!(rebuild_can_expose(&Probe::Ready));
        assert!(rebuild_can_expose(&Probe::Unreachable("service query: unreachable".into())));
        assert!(rebuild_can_expose(&Probe::Missing(gatt_probe::NO_CHARACTERISTIC.into())));
        assert!(!rebuild_can_expose(&Probe::Missing(gatt_probe::NO_SERVICE.into())));
        assert!(!rebuild_can_expose(&Probe::Missing(gatt_probe::ACCESS_DENIED.into())));
        assert!(!rebuild_can_expose(&Probe::Unknown));
    }

    #[tokio::test]
    async fn an_object_closed_disconnect_does_not_abort_the_rebuild() {
        let mut link = FakeAttach::new(vec![Err(OBJECT_CLOSED.into()), Ok(())]);
        link.disconnect_result = Err(OBJECT_CLOSED.into());
        let native = AtomicBool::new(false);
        let found = prepare_attach(&link, "AA:BB", "TCL", &native).await.unwrap();
        assert_eq!(found.0.uuid, CHARACTERISTIC_UUID);
        assert_eq!(link.calls(), (2, 2, 2, 1), "the closed device counted as torn down; the rebuild proceeded");
    }

    #[tokio::test]
    async fn failed_rebuild_does_not_reuse_unsettled_objects() {
        let mut link = FakeAttach::new(vec![Err(OBJECT_CLOSED.into())]);
        link.disconnect_result = Err("disconnect failed".into());
        let native = AtomicBool::new(false);
        let err = prepare_attach(&link, "AA:BB", "TCL", &native).await.err().expect("attach should fail");
        assert!(err.contains("disconnect failed"));
        assert_eq!(link.calls(), (1, 1, 1, 1));
    }

    #[tokio::test]
    async fn attach_requires_a_duplex_characteristic() {
        for (properties, duplex) in [
            (CharPropFlags::WRITE, false),
            (CharPropFlags::NOTIFY, false),
            (CharPropFlags::WRITE | CharPropFlags::INDICATE, true),
        ] {
            let mut link = FakeAttach::new(vec![Ok(())]);
            link.properties = properties;
            let native = AtomicBool::new(false);
            let result = prepare_attach(&link, "AA:BB", "TCL", &native).await;
            assert_eq!(result.is_ok(), duplex);
            assert_eq!(link.calls().2, u32::from(result.is_ok()));
        }
    }

    #[test]
    fn selection_ignores_unrelated_services_and_incomplete_characteristics() {
        let mut unrelated = characteristic();
        unrelated.service_uuid = Uuid::nil();
        let mut receive_only = characteristic();
        receive_only.properties = CharPropFlags::NOTIFY;
        let mut usable = characteristic();
        usable.service_uuid = SERVICE_UUID_TESTNET;
        assert_eq!(select_characteristic(&[unrelated, receive_only, usable.clone()], "test").unwrap(), Some(usable));
    }

    #[test]
    fn mainnet_is_preferred_when_a_peer_exposes_both_services_in_either_order() {
        let mut mainnet = characteristic();
        mainnet.service_uuid = SERVICE_UUID_MAINNET;
        let mut testnet = characteristic();
        testnet.service_uuid = SERVICE_UUID_TESTNET;
        assert_eq!(select_characteristic(&[testnet.clone(), mainnet.clone()], "test").unwrap(), Some(mainnet.clone()));
        assert_eq!(
            select_characteristic(&[mainnet, testnet], "test").unwrap().map(|found| found.service_uuid),
            Some(SERVICE_UUID_MAINNET)
        );
    }

    #[tokio::test]
    async fn subscribe_failures_that_are_not_object_closed_refuse_the_attach() {
        let link = FakeAttach::new(vec![Err(LINK_UNREACHABLE.into())]);
        let native = AtomicBool::new(false);
        let err = prepare_attach(&link, "AA:BB", "TCL", &native).await.err().expect("attach should fail");
        assert!(err.contains(LINK_UNREACHABLE));
        assert_eq!(link.calls(), (1, 1, 1, 0), "no rebuild and no dispose for a non-closed failure");
    }

    #[tokio::test]
    async fn late_rediscovery_rebuilds_the_device_to_refresh_cached_services() {
        // A cached service never re-enumerates in btleplug, so the late
        // retry drops the device and discovers on a fresh connection.
        let mut link = FakeAttach::new(Vec::new());
        link.fresh_discovery_only = true;
        assert!(link.discover().await.unwrap().is_empty());
        let native = AtomicBool::new(false);
        let chars = rediscover_after_rebuild(&link, "AA:BB", &native).await.unwrap();
        assert_eq!(chars.len(), 1);
        assert_eq!(chars[0].uuid, CHARACTERISTIC_UUID);
        assert_eq!(link.calls(), (1, 2, 0, 1), "one rebuild: disconnect, connect, discover");
    }

    #[tokio::test]
    async fn a_failed_late_rebuild_aborts_the_rediscovery() {
        let mut link = FakeAttach::new(Vec::new());
        link.disconnect_result = Err("disconnect failed".into());
        let native = AtomicBool::new(false);
        let err = rediscover_after_rebuild(&link, "AA:BB", &native).await.expect_err("should fail");
        assert!(err.contains("rebuild AA:BB"));
        assert!(err.contains("disconnect failed"));
        assert_eq!(link.calls(), (0, 0, 0, 1), "no reconnect after the dispose failed");
    }
}

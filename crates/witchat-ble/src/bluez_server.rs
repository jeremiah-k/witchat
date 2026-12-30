//! Linux peripheral role: the bitchat GATT service published through
//! BlueZ (`GattManager1`) and advertised with `LEAdvertisingManager1`.
//!
//! BlueZ sends a notification to every subscribed phone at once, so all
//! phones that connected in share one link, `in:bluez`, alive while anyone
//! is subscribed. Writes still name their sender and are reassembled per
//! phone. Notifications are cut to the smallest payload any of them has
//! negotiated; phones reassemble the notification stream.

use std::collections::HashMap;
use std::time::{Duration, Instant};

/// A phone that stopped writing this long ago no longer limits chunk size.
const MTU_STALE: Duration = Duration::from_secs(120);
/// ATT default MTU (23) minus the 3-byte notification header.
const DEFAULT_PAYLOAD: usize = 20;

/// Per-phone negotiated ATT MTU, as reported with each write.
#[derive(Default)]
pub(crate) struct MtuTable {
    seen: HashMap<String, PhoneMtu>,
}

struct PhoneMtu {
    mtu: u16,
    /// When this phone first wrote in the current session. Stable across its
    /// writes, so link reconciliation sees one unchanged link.
    first: Instant,
    last: Instant,
}

impl MtuTable {
    /// Records a write; true when this phone was not known yet.
    pub(crate) fn record(&mut self, phone: &str, mtu: u16, now: Instant) -> bool {
        self.seen.retain(|_, p| now.saturating_duration_since(p.last) < MTU_STALE);
        match self.seen.get_mut(phone) {
            Some(held) => {
                held.mtu = mtu;
                held.last = now;
                false
            }
            None => {
                self.seen.insert(phone.to_string(), PhoneMtu { mtu, first: now, last: now });
                true
            }
        }
    }

    /// Phones that wrote recently, each with when it first wrote in this
    /// session. BlueZ reports them only through `BleEvent::Connected` (no
    /// writer of their own), so recovery needs this to restore their rows.
    pub(crate) fn phones(&self, now: Instant) -> Vec<(String, Instant)> {
        let mut phones: Vec<(String, Instant)> = self
            .seen
            .iter()
            .filter(|(_, p)| now.saturating_duration_since(p.last) < MTU_STALE)
            .map(|(phone, p)| (phone.clone(), p.first))
            .collect();
        phones.sort_by(|a, b| a.0.cmp(&b.0));
        phones
    }

    /// Largest notification payload every recent phone can take.
    pub(crate) fn payload(&self) -> usize {
        self.seen
            .values()
            .map(|p| usize::from(p.mtu).saturating_sub(3))
            .min()
            .unwrap_or(DEFAULT_PAYLOAD)
            .max(DEFAULT_PAYLOAD)
    }

    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) fn clear(&mut self) {
        self.seen.clear();
    }
}

#[cfg(target_os = "linux")]
pub(crate) use server::{start, Ctx, Server};

#[cfg(target_os = "linux")]
mod server {
    use super::MtuTable;
    use crate::central::{BleEvent, Link};
    use crate::link_limit::LinkLimit;
    use crate::peripheral::PeripheralError;
    use crate::writer::LINK_QUEUE;
    use bluer::adv::{Advertisement, AdvertisementHandle, Type};
    use bluer::gatt::local::{
        Application, ApplicationHandle, Characteristic, CharacteristicNotifier, CharacteristicNotify,
        CharacteristicNotifyMethod, CharacteristicRead, CharacteristicWrite, CharacteristicWriteMethod,
        CharacteristicWriteRequest, Service,
    };
    use bluer::{ErrorKind, Session};
    use futures::FutureExt;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::Instant;
    use tokio::sync::{broadcast, mpsc, Mutex};
    use tracing::{debug, info, warn};
    use uuid::Uuid;
    use witchat_protocol::constants::CHARACTERISTIC_UUID;
    use witchat_protocol::NotificationStreamAssembler;

    const SHARED_LINK: &str = "in:bluez";

    pub(crate) struct Ctx {
        pub links: Arc<Mutex<HashMap<String, Link>>>,
        pub events: broadcast::Sender<BleEvent>,
    }

    /// Dropping it unpublishes the service and stops advertising.
    pub(crate) struct Server {
        _advertisement: AdvertisementHandle,
        _application: ApplicationHandle,
        _session: Session,
        /// The live table the write handler keeps, so a recovery snapshot can
        /// report the per-phone inbound rows that never get a writer.
        phones: Arc<StdMutex<MtuTable>>,
    }

    impl Server {
        pub(crate) fn status(&self) -> String {
            "advertising bitchat service via BlueZ: phones can connect to this PC".into()
        }

        /// Per-phone inbound rows (`in:<ADDRESS>`, first write in this
        /// session), separate from the shared `in:bluez` notification writer.
        pub(crate) fn phone_links(&self, now: Instant) -> Vec<(String, Instant)> {
            self.phones.lock().unwrap_or_else(|p| p.into_inner()).phones(now)
        }
    }

    struct Shared {
        ctx: Ctx,
        assemblers: StdMutex<HashMap<String, NotificationStreamAssembler>>,
        mtus: Arc<StdMutex<MtuTable>>,
        payload: Arc<AtomicUsize>,
    }

    fn bluez(what: &'static str) -> impl Fn(bluer::Error) -> PeripheralError {
        move |err| match err.kind {
            ErrorKind::NotSupported => PeripheralError::Unsupported("this Bluetooth adapter cannot advertise (BlueZ)"),
            ErrorKind::NotPermitted | ErrorKind::NotAuthorized => {
                PeripheralError::Unsupported("BlueZ refused to let witchat advertise (D-Bus policy)")
            }
            ErrorKind::NotReady => PeripheralError::Unsupported("Bluetooth adapter is not ready"),
            _ => PeripheralError::Other(format!("{what}: {err}")),
        }
    }

    pub(crate) async fn start(service: Uuid, ctx: Ctx) -> Result<Server, PeripheralError> {
        let session = Session::new().await.map_err(bluez("BlueZ session"))?;
        let adapter = session.default_adapter().await.map_err(bluez("Bluetooth adapter"))?;
        if !adapter.is_powered().await.unwrap_or(false) {
            return Err(PeripheralError::Unsupported("Bluetooth adapter is off"));
        }
        let shared = Arc::new(Shared {
            ctx,
            assemblers: StdMutex::new(HashMap::new()),
            mtus: Arc::new(StdMutex::new(MtuTable::default())),
            payload: Arc::new(AtomicUsize::new(super::DEFAULT_PAYLOAD)),
        });
        let phones = shared.mtus.clone();
        let application = Application {
            services: vec![Service {
                uuid: service,
                primary: true,
                characteristics: vec![characteristic(shared)],
                ..Default::default()
            }],
            ..Default::default()
        };
        let application = adapter.serve_gatt_application(application).await.map_err(bluez("publish GATT service"))?;
        let advertisement = Advertisement {
            advertisement_type: Type::Peripheral,
            service_uuids: [service].into_iter().collect(),
            discoverable: Some(true),
            ..Default::default()
        };
        let advertisement = adapter.advertise(advertisement).await.map_err(bluez("advertise"))?;
        info!(%service, adapter = adapter.name(), "BlueZ GATT server advertising");
        Ok(Server { _advertisement: advertisement, _application: application, _session: session, phones })
    }

    /// Read, write, write-without-response and notify, as iOS
    /// `BLEService+LinkLayerPeripheralRole`.
    fn characteristic(shared: Arc<Shared>) -> Characteristic {
        let on_write = shared.clone();
        let on_notify = shared;
        Characteristic {
            uuid: CHARACTERISTIC_UUID,
            read: Some(CharacteristicRead {
                read: true,
                fun: Box::new(|_| async { Ok(Vec::new()) }.boxed()),
                ..Default::default()
            }),
            write: Some(CharacteristicWrite {
                write: true,
                write_without_response: true,
                method: CharacteristicWriteMethod::Fun(Box::new(move |value, request| {
                    on_write.on_write(value, &request);
                    async { Ok(()) }.boxed()
                })),
                ..Default::default()
            }),
            notify: Some(CharacteristicNotify {
                notify: true,
                method: CharacteristicNotifyMethod::Fun(Box::new(move |notifier| {
                    let shared = on_notify.clone();
                    async move { shared.serve(notifier).await }.boxed()
                })),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    impl Shared {
        fn on_write(&self, value: Vec<u8>, request: &CharacteristicWriteRequest) {
            let from = format!("in:{}", request.device_address.to_string().to_ascii_uppercase());
            let new_phone = {
                let mut mtus = self.mtus.lock().unwrap_or_else(|p| p.into_inner());
                let new_phone = mtus.record(&from, request.mtu, Instant::now());
                self.payload.store(mtus.payload(), Ordering::Relaxed);
                new_phone
            };
            if new_phone {
                info!(%from, mtu = request.mtu, "phone writing to our GATT server");
                // A write names the phone. It is a link we can answer on only
                // while the shared notify session is up.
                let shared_up = self.ctx.links.try_lock().ok().is_some_and(|links| links.contains_key(SHARED_LINK));
                if shared_up {
                    let _ = self.ctx.events.send(BleEvent::Connected {
                        name: from.clone(),
                        id: from.clone(),
                        since: Instant::now(),
                    });
                }
            }
            let frames = {
                let mut map = self.assemblers.lock().unwrap_or_else(|p| p.into_inner());
                map.entry(from.clone()).or_default().append(&value).frames
            };
            for data in frames {
                debug!(%from, bytes = data.len(), "frame from inbound link");
                let _ = self.ctx.events.send(BleEvent::Frame { from: from.clone(), data });
            }
        }

        /// BlueZ starts one notify session when the first phone subscribes
        /// and stops it when the last one leaves.
        async fn serve(&self, mut notifier: CharacteristicNotifier) {
            let (tx, mut rx) = mpsc::channel::<Vec<u8>>(LINK_QUEUE);
            let limit = Arc::new(LinkLimit::shared(self.payload.clone()));
            let since = {
                let mut links = self.ctx.links.lock().await;
                links.insert(SHARED_LINK.into(), Link::new(tx.clone(), limit));
                links.get(SHARED_LINK).map(|l| l.since()).unwrap_or_else(Instant::now)
            };
            info!("phone subscribed to our GATT server");
            let _ =
                self.ctx.events.send(BleEvent::Connected { name: SHARED_LINK.into(), id: SHARED_LINK.into(), since });
            let stopped = notifier.stopped();
            tokio::pin!(stopped);
            'session: loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    frame = rx.recv() => {
                        let Some(frame) = frame else { break };
                        let max = self.payload.load(Ordering::Relaxed);
                        for chunk in frame.chunks(max) {
                            if let Err(err) = notifier.notify(chunk.to_vec()).await {
                                warn!(%err, "notification failed; closing inbound link");
                                break 'session;
                            }
                        }
                    }
                }
            }
            // A newer subscribe replaces this sender. Only the session that
            // still owns it may tear the link down.
            let still_ours = self.ctx.links.lock().await.get(SHARED_LINK).is_some_and(|link| link.same_sender(&tx));
            if !still_ours {
                return;
            }
            self.ctx.links.lock().await.remove(SHARED_LINK);
            self.mtus.lock().unwrap_or_else(|p| p.into_inner()).clear();
            self.assemblers.lock().unwrap_or_else(|p| p.into_inner()).clear();
            info!("last phone unsubscribed from our GATT server");
            let _ = self.ctx.events.send(BleEvent::Disconnected(SHARED_LINK.into()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_fit_the_smallest_recent_phone() {
        let now = Instant::now();
        let mut table = MtuTable::default();
        assert_eq!(table.payload(), DEFAULT_PAYLOAD);
        assert!(table.record("in:A", 517, now));
        assert!(!table.record("in:A", 517, now));
        assert_eq!(table.payload(), 514);
        assert!(table.record("in:B", 185, now));
        assert_eq!(table.payload(), 182);
        table.record("in:A", 517, now + MTU_STALE);
        assert_eq!(table.payload(), 514, "a phone gone quiet stops limiting");
        table.record("in:C", 10, now + MTU_STALE);
        assert_eq!(table.payload(), DEFAULT_PAYLOAD, "never below the ATT default");
    }

    #[test]
    fn phones_report_their_first_write_in_the_session_and_drop_when_quiet() {
        let now = Instant::now();
        let mut table = MtuTable::default();
        assert!(table.record("in:B", 185, now));
        assert!(table.record("in:A", 517, now + Duration::from_secs(1)));
        assert!(!table.record("in:B", 185, now + Duration::from_secs(2)), "a second write is the same phone");
        assert_eq!(
            table.phones(now + Duration::from_secs(2)),
            [("in:A".to_owned(), now + Duration::from_secs(1)), ("in:B".to_owned(), now)],
            "first write is stable across writes so reconciliation sees one unchanged link"
        );
        let quiet = now + Duration::from_secs(2) + MTU_STALE;
        assert_eq!(table.phones(quiet), Vec::new(), "a phone quiet past the stale window is gone");
        assert!(table.record("in:B", 185, quiet), "a phone writing again after the window is new");
        assert_eq!(table.phones(quiet), [("in:B".to_owned(), quiet)]);
        table.clear();
        assert_eq!(table.phones(quiet), Vec::new(), "a new shared session starts with no phones");
    }
}

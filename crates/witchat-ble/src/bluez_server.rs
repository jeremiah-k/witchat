//! BlueZ presents one notification session for all subscribers. Incoming
//! writes name the device, but subscribing clients and their MTUs are not
//! individually visible to this notification API.

#[cfg(target_os = "linux")]
pub(crate) use server::{start, Ctx, Server};

#[cfg(target_os = "linux")]
mod server {
    use crate::central::{BleEvent, Link};
    use crate::link_limit::LinkLimit;
    use crate::peripheral::PeripheralError;
    use crate::write_frame::WriteFrame;
    use crate::writer::LINK_QUEUE;
    use bluer::adv::{Advertisement, AdvertisementHandle, Type};
    use bluer::gatt::local::{
        Application, ApplicationHandle, Characteristic, CharacteristicNotifier, CharacteristicNotify,
        CharacteristicNotifyMethod, CharacteristicRead, CharacteristicWrite, CharacteristicWriteMethod,
        CharacteristicWriteRequest, Service,
    };
    use bluer::{Adapter, Address, DeviceEvent, DeviceProperty, ErrorKind, Session};
    use futures::{FutureExt, StreamExt};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::{Duration, Instant};
    use tokio::sync::{broadcast, mpsc, Mutex};
    use tokio::task::AbortHandle;
    use tracing::{debug, info, warn};
    use uuid::Uuid;
    use witchat_protocol::constants::CHARACTERISTIC_UUID;
    use witchat_protocol::NotificationStreamAssembler;

    const SHARED_LINK: &str = "in:bluez";
    /// ATT default MTU (23) minus the three-byte notification header. A
    /// subscriber that has never written can still be using this minimum.
    const NOTIFICATION_PAYLOAD: usize = 20;
    const MAX_INCOMING_STREAMS: usize = 16;

    struct PeerStream {
        generation: u64,
        seen: Instant,
        stream: NotificationStreamAssembler,
        disconnect_watch: AbortHandle,
    }

    impl Drop for PeerStream {
        fn drop(&mut self) {
            self.disconnect_watch.abort();
        }
    }

    pub(crate) struct Ctx {
        pub links: Arc<Mutex<HashMap<String, Link>>>,
        pub events: broadcast::Sender<BleEvent>,
        pub write_fence: Arc<crate::write_frame::WriteFence>,
    }

    /// Dropping it unpublishes the service and stops advertising.
    pub(crate) struct Server {
        _advertisement: AdvertisementHandle,
        _application: ApplicationHandle,
        _session: Session,
    }

    impl Server {
        pub(crate) fn status(&self) -> String {
            "advertising bitchat service via BlueZ: phones can connect to this PC".into()
        }
    }

    struct Shared {
        ctx: Ctx,
        adapter: Adapter,
        assemblers: StdMutex<HashMap<Address, PeerStream>>,
        next_generation: AtomicU64,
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
            adapter: adapter.clone(),
            assemblers: StdMutex::new(HashMap::new()),
            next_generation: AtomicU64::new(0),
        });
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
        Ok(Server { _advertisement: advertisement, _application: application, _session: session })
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
        fn on_write(self: &Arc<Self>, value: Vec<u8>, request: &CharacteristicWriteRequest) {
            let address = request.device_address;
            let from = format!("in:{}", address.to_string().to_ascii_uppercase());
            let frames = {
                let mut map = self.assemblers.lock().unwrap_or_else(|p| p.into_inner());
                let now = Instant::now();
                map.retain(|_, stream| now.duration_since(stream.seen) < Duration::from_secs(30));
                if !map.contains_key(&address) && map.len() >= MAX_INCOMING_STREAMS {
                    let _ = self.ctx.events.send(BleEvent::Error("incoming BLE stream capacity exhausted".into()));
                    return;
                }
                let stream = match map.entry(address) {
                    std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let Some(stream) = self.watch_device(address) else { return };
                        info!(%from, mtu = request.mtu, "phone writing to our GATT server");
                        entry.insert(stream)
                    }
                };
                stream.seen = now;
                let frames = stream.stream.append(&value).frames;
                if !stream.stream.is_pending() {
                    map.remove(&address);
                }
                frames
            };
            self.emit_frames(&from, frames);
        }

        fn emit_frames(&self, from: &str, frames: Vec<Vec<u8>>) {
            for data in frames {
                debug!(%from, bytes = data.len(), "frame from inbound link");
                let _ = self.ctx.events.send(BleEvent::Frame { from: from.to_string(), generation: None, data });
            }
        }

        fn watch_device(self: &Arc<Self>, address: Address) -> Option<PeerStream> {
            let device = self.adapter.device(address).ok()?;
            let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
            let weak = Arc::downgrade(self);
            let watch = tokio::spawn(async move {
                loop {
                    // Monitoring errors are not evidence of disconnection.
                    // Retry while the bounded partial stream still exists.
                    if let Ok(events) = device.events().await {
                        match device.is_connected().await {
                            Ok(false) => break,
                            Ok(true) => {
                                futures::pin_mut!(events);
                                let mut disconnected = false;
                                while let Some(event) = events.next().await {
                                    if matches!(event, DeviceEvent::PropertyChanged(DeviceProperty::Connected(false))) {
                                        disconnected = true;
                                        break;
                                    }
                                }
                                if disconnected {
                                    break;
                                }
                            }
                            Err(_) => {}
                        }
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                if let Some(shared) = weak.upgrade() {
                    let mut streams = shared.assemblers.lock().unwrap_or_else(|p| p.into_inner());
                    if streams.get(&address).is_some_and(|s| s.generation == generation) {
                        streams.remove(&address);
                    }
                }
            });
            Some(PeerStream {
                generation,
                seen: Instant::now(),
                stream: NotificationStreamAssembler::default(),
                disconnect_watch: watch.abort_handle(),
            })
        }

        /// BlueZ starts one notify session when the first phone subscribes
        /// and stops it when the last one leaves.
        async fn serve(&self, mut notifier: CharacteristicNotifier) {
            let (tx, mut rx) = mpsc::channel::<WriteFrame>(LINK_QUEUE);
            let current = tx.downgrade();
            let limit = Arc::new(LinkLimit::unknown());
            {
                let mut links = self.ctx.links.lock().await;
                if self.ctx.write_fence.is_closed() || links.contains_key(SHARED_LINK) {
                    return;
                }
                links.insert(SHARED_LINK.into(), Link::new(tx, limit));
            }
            info!("phone subscribed to our GATT server");
            let _ = self.ctx.events.send(BleEvent::Connected { name: SHARED_LINK.into(), id: SHARED_LINK.into() });
            let stopped = notifier.stopped();
            tokio::pin!(stopped);
            'session: loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    frame = rx.recv() => {
                        let Some(frame) = frame else { break };
                        let Some(_permit) = self.ctx.write_fence.enter() else {
                            frame.complete(false);
                            break;
                        };
                        if !self.ctx.links.lock().await.get(SHARED_LINK).is_some_and(|link| link.is_writer(&current)) {
                            frame.complete(false);
                            break;
                        }
                        for chunk in frame.data.chunks(NOTIFICATION_PAYLOAD) {
                            if let Err(err) = notifier.notify(chunk.to_vec()).await {
                                warn!(%err, "notification failed; closing inbound link");
                                break 'session;
                            }
                        }
                        frame.complete(true);
                    }
                }
            }
            let mut links = self.ctx.links.lock().await;
            if links.get(SHARED_LINK).is_some_and(|link| link.is_writer(&current)) {
                links.remove(SHARED_LINK);
                info!("last phone unsubscribed from our GATT server");
                let _ = self.ctx.events.send(BleEvent::Disconnected(SHARED_LINK.into()));
            }
        }
    }
}

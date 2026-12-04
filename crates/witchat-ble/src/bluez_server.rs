//! BlueZ GATT peripheral with packet-oriented notification sockets.

#[cfg(target_os = "linux")]
pub(crate) use server::{connected_subscribers, start, Ctx, Server};

#[cfg(target_os = "linux")]
mod server {
    use crate::central::{summarize_held, BleEvent, Link};
    use crate::link_limit::LinkLimit;
    use crate::peripheral::PeripheralError;
    use crate::write_frame::WriteFrame;
    use crate::writer::LINK_QUEUE;
    use bluer::adv::{Advertisement, AdvertisementHandle, Type};
    use bluer::gatt::local::{
        characteristic_control, Application, ApplicationHandle, Characteristic, CharacteristicControl,
        CharacteristicControlEvent, CharacteristicControlHandle, CharacteristicNotify, CharacteristicNotifyMethod,
        CharacteristicRead, CharacteristicWrite, CharacteristicWriteMethod, CharacteristicWriteRequest, ReqError,
        Service,
    };
    use bluer::gatt::CharacteristicWriter;
    use bluer::{Adapter, Address, DeviceEvent, DeviceProperty, ErrorKind, Session};
    use futures::{FutureExt, StreamExt};
    use std::collections::{HashMap, HashSet};
    use std::future::Future;
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::{Duration, Instant};
    use tokio::sync::{broadcast, mpsc, watch, Mutex};
    use tokio::task::{AbortHandle, JoinSet};
    use tracing::{debug, info, warn};
    use uuid::Uuid;
    use witchat_protocol::constants::{CHARACTERISTIC_UUID, SENDER_ID_SIZE, V1_HEADER_SIZE};
    use witchat_protocol::NotificationStreamAssembler;

    const MIN_PACKET_BYTES: usize = V1_HEADER_SIZE + SENDER_ID_SIZE;
    const MAX_NOTIFICATION_LINKS: usize = 16;
    const MAX_CENSUS_PEERS: usize = 64;
    const NOTIFY_TIMEOUT: Duration = Duration::from_secs(2);
    const HELD_QUERY_TIMEOUT: Duration = Duration::from_millis(200);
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
        notifications: JoinSet<()>,
        stop_notifications: watch::Sender<bool>,
        advertisement: AdvertisementHandle,
        application: ApplicationHandle,
        _session: Session,
        adapter: Adapter,
        census: Arc<StdMutex<PeerCensus>>,
    }

    #[derive(Default)]
    struct PeerCensus {
        addresses: HashSet<Address>,
    }

    impl PeerCensus {
        fn observe(&mut self, address: Address) {
            if self.addresses.len() < MAX_CENSUS_PEERS {
                self.addresses.insert(address);
            }
        }
    }

    impl Server {
        pub(crate) fn status(&self) -> String {
            "advertising bitchat service via BlueZ: phones can connect to this PC".into()
        }

        pub(crate) fn adapter(&self) -> Adapter {
            self.adapter.clone()
        }

        /// Wait for the notification owner and its socket tasks to exit
        /// before dropping the published application and advertisement.
        pub(crate) async fn shutdown(mut self) -> Vec<String> {
            stop_notification_tasks(&self.stop_notifications, &mut self.notifications).await;
            // BlueR queues unregister on drop and discards the daemon's replies.
            // Neither a joined socket task nor a connection query proves unregister.
            drop(self.advertisement);
            drop(self.application);
            let census = self.census.lock().unwrap_or_else(|p| p.into_inner());
            census.addresses.iter().copied().map(inbound_id).collect()
        }
    }

    async fn stop_notification_tasks(stop: &watch::Sender<bool>, tasks: &mut JoinSet<()>) -> bool {
        stop.send_replace(true);
        let mut clean = true;
        while let Some(result) = tasks.join_next().await {
            if let Err(err) = result {
                warn!(%err, "BlueZ notification supervisor did not stop cleanly");
                clean = false;
            }
        }
        clean
    }

    struct Shared {
        ctx: Ctx,
        adapter: Adapter,
        assemblers: StdMutex<HashMap<Address, PeerStream>>,
        next_generation: AtomicU64,
        census: Arc<StdMutex<PeerCensus>>,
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
        let census = Arc::new(StdMutex::new(PeerCensus::default()));
        let shared = Arc::new(Shared {
            ctx,
            adapter: adapter.clone(),
            assemblers: StdMutex::new(HashMap::new()),
            next_generation: AtomicU64::new(0),
            census: census.clone(),
        });
        let (control, handle) = characteristic_control();
        let application = Application {
            services: vec![Service {
                uuid: service,
                primary: true,
                characteristics: vec![characteristic(shared.clone(), handle)],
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
        let (stop_notifications, stopping) = watch::channel(false);
        let mut notifications = JoinSet::new();
        notifications.spawn(shared.notifications(control, stopping));
        info!(%service, adapter = adapter.name(), "BlueZ GATT server advertising");
        Ok(Server { advertisement, application, _session: session, notifications, stop_notifications, adapter, census })
    }

    /// Report known inbound devices whose connection still exists after the
    /// application drops its sockets. BlueZ owns the underlying connection.
    pub(crate) async fn connected_subscribers(adapter: &Adapter, ids: &[String]) -> (Vec<String>, bool) {
        let mut addresses: Vec<_> =
            ids.iter().filter_map(|id| id.strip_prefix("in:bluez:").or_else(|| id.strip_prefix("in:"))).collect();
        addresses.sort_unstable();
        addresses.dedup();
        let observations = futures::future::join_all(addresses.into_iter().map(|id| async move {
            let connected = bounded_held_query(async {
                let address = id.parse::<Address>().ok()?;
                let device = adapter.device(address).ok()?;
                device.is_connected().await.ok()
            })
            .await;
            (id.to_string(), connected)
        }))
        .await;
        summarize_held(observations)
    }

    async fn bounded_held_query(query: impl Future<Output = Option<bool>>) -> Option<bool> {
        tokio::time::timeout(HELD_QUERY_TIMEOUT, query).await.ok().flatten()
    }

    /// Read, write, write-without-response and notify, as iOS
    /// `BLEService+LinkLayerPeripheralRole`.
    fn characteristic(shared: Arc<Shared>, control_handle: CharacteristicControlHandle) -> Characteristic {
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
                    let shared = shared.clone();
                    async move { shared.on_write(value, &request).await }.boxed()
                })),
                ..Default::default()
            }),
            notify: Some(CharacteristicNotify {
                notify: true,
                method: CharacteristicNotifyMethod::Io,
                ..Default::default()
            }),
            control_handle,
            ..Default::default()
        }
    }

    impl Shared {
        async fn on_write(
            self: &Arc<Self>,
            value: Vec<u8>,
            request: &CharacteristicWriteRequest,
        ) -> Result<(), ReqError> {
            if value.is_empty() {
                return Ok(());
            }
            let Some(_permit) = self.ctx.write_fence.enter() else { return Err(ReqError::NotPermitted) };
            let address = request.device_address;
            let from = inbound_id(address);
            // Serialize write admission with link shutdown.
            let _links = self.ctx.links.lock().await;
            if self.ctx.write_fence.is_closed() {
                return Err(ReqError::NotPermitted);
            }
            self.census.lock().unwrap_or_else(|p| p.into_inner()).observe(address);
            let frames = {
                let mut map = self.assemblers.lock().unwrap_or_else(|p| p.into_inner());
                let now = Instant::now();
                map.retain(|_, stream| now.duration_since(stream.seen) < Duration::from_secs(30));
                // Notification acquisition is independent of the write
                // connection. The device watcher and idle bound own expiry.
                if let Some(stream) = map.get_mut(&address) {
                    stream.seen = now;
                    let frames = stream.stream.append(&value).frames;
                    if !stream.stream.is_pending() {
                        map.remove(&address);
                    }
                    (frames, true)
                } else {
                    let mut assembler = NotificationStreamAssembler::new();
                    let frames = assembler.append(&value).frames;
                    let retained = if !assembler.is_pending() {
                        true
                    } else if map.len() >= MAX_INCOMING_STREAMS {
                        false
                    } else if let Some(mut stream) = self.watch_device(address) {
                        stream.stream = assembler;
                        stream.seen = now;
                        map.insert(address, stream);
                        true
                    } else {
                        false
                    };
                    (frames, retained)
                }
            };
            let (frames, retained) = frames;
            if !retained {
                let _ = self.ctx.events.send(BleEvent::Error("incoming BLE stream capacity exhausted".into()));
                return Err(ReqError::Failed);
            }
            debug!(%from, bytes = value.len(), mtu = request.mtu, "accepted GATT write");
            // A phone whose announce can only ever arrive as a bare write
            // still needs its notification link bound for directed traffic.
            // Attribute the frames to that link while it is live, without
            // claiming an exclusive subscriber: BlueZ may fan a shared
            // socket out to every phone it acquired the socket for.
            let link_id = notification_id(address);
            let bound = _links.get(&link_id).map(Link::generation);
            for data in frames {
                let (from, generation) = match bound {
                    Some(generation) => (link_id.clone(), Some(generation)),
                    None => (from.clone(), None),
                };
                let _ = self.ctx.events.send(BleEvent::Frame { from, generation, data });
            }
            Ok(())
        }

        fn watch_device(self: &Arc<Self>, address: Address) -> Option<PeerStream> {
            let device = self.adapter.device(address).ok()?;
            let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
            let weak = Arc::downgrade(self);
            let watch = tokio::spawn(async move {
                let monitor = async {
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
                                        if matches!(
                                            event,
                                            DeviceEvent::PropertyChanged(DeviceProperty::Connected(false))
                                        ) {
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
                };
                let expiry = async {
                    loop {
                        let until = {
                            let Some(shared) = weak.upgrade() else { return };
                            let mut streams = shared.assemblers.lock().unwrap_or_else(|p| p.into_inner());
                            let Some(stream) = streams.get(&address).filter(|s| s.generation == generation) else {
                                return;
                            };
                            let until = stream.seen + Duration::from_secs(30);
                            if until <= Instant::now() {
                                streams.remove(&address);
                                return;
                            }
                            until
                        };
                        tokio::time::sleep_until(until.into()).await;
                    }
                };
                tokio::select! {
                    _ = monitor => {}
                    _ = expiry => {}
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

        async fn notifications(
            self: Arc<Self>,
            mut control: CharacteristicControl,
            mut stopping: watch::Receiver<bool>,
        ) {
            let mut serving = JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = stopping.changed() => {
                        // The control stream can already hold sockets we will
                        // discard without starting a writer for them. Drain
                        // every pending event so the census records each
                        // subscriber before the receiver is dropped. BlueR can
                        // still acknowledge an acquisition after receiver closure.
                        for _ in 0..MAX_CENSUS_PEERS {
                            match control.next().now_or_never() {
                                Some(Some(CharacteristicControlEvent::Notify(writer))) => {
                                    self.census.lock().unwrap_or_else(|p| p.into_inner()).observe(writer.device_address());
                                }
                                Some(Some(CharacteristicControlEvent::Write(request))) => {
                                    request.reject(ReqError::NotPermitted);
                                }
                                _ => break,
                            }
                        }
                        break;
                    }
                    _ = serving.join_next(), if !serving.is_empty() => {}
                    event = control.next() => match event {
                        Some(CharacteristicControlEvent::Notify(writer)) => {
                            // Closing the notification socket does not necessarily close the ACL.
                            self.census.lock().unwrap_or_else(|p| p.into_inner()).observe(writer.device_address());
                            if serving.len() < MAX_NOTIFICATION_LINKS {
                                self.start_writer(writer, &mut serving).await;
                            } else {
                                warn!("BlueZ notification link capacity exhausted");
                            }
                        }
                        Some(CharacteristicControlEvent::Write(request)) => request.reject(bluer::gatt::local::ReqError::NotSupported),
                        None => break,
                    },
                }
            }
            drop(control);
            // The headless caller has already settled accepted native
            // writes. Join cancelled idle socket tasks instead of merely
            // dropping the JoinSet and racing their asynchronous destruction.
            serving.shutdown().await;
            // An aborted socket task cannot remove its published writer.
            self.ctx.links.lock().await.retain(|id, _| {
                if id.starts_with("in:bluez:") {
                    let _ = self.ctx.events.send(BleEvent::Disconnected(id.clone()));
                    false
                } else {
                    true
                }
            });
        }

        async fn start_writer(self: &Arc<Self>, writer: CharacteristicWriter, serving: &mut JoinSet<()>) {
            let id = notification_id(writer.device_address());
            // BlueR supplies the effective payload capacity for this socket.
            let capacity = writer.mtu();
            if capacity < MIN_PACKET_BYTES {
                debug!(%id, capacity, "notification cannot hold a mesh packet");
                return;
            }
            let (tx, rx) = mpsc::channel::<WriteFrame>(LINK_QUEUE);
            let current = tx.downgrade();
            {
                let mut links = self.ctx.links.lock().await;
                if self.ctx.write_fence.is_closed() {
                    return;
                }
                // A fresh subscription owns a fresh generation, including
                // when an earlier socket for this address is still closing.
                let link = Link::new(tx, Arc::new(LinkLimit::for_notification(capacity)));
                let generation = link.generation();
                links.insert(id.clone(), link);
                let _ = self.ctx.events.send(BleEvent::Connected { name: id.clone(), id: id.clone(), generation });
            }
            info!(%id, capacity, "phone subscribed to our GATT server");
            serving.spawn(self.clone().serve(id, writer, current, rx));
        }

        async fn serve(
            self: Arc<Self>,
            id: String,
            writer: CharacteristicWriter,
            current: mpsc::WeakSender<WriteFrame>,
            mut rx: mpsc::Receiver<WriteFrame>,
        ) {
            let capacity = writer.mtu();
            let closed = writer.closed();
            tokio::pin!(closed);
            loop {
                let frame = tokio::select! {
                    biased;
                    _ = &mut closed => break,
                    frame = rx.recv() => match frame {
                        Some(frame) => frame,
                        None => break,
                    },
                };
                if frame.abandoned() {
                    continue;
                }
                let Some(_permit) = self.ctx.write_fence.enter() else {
                    frame.refuse();
                    break;
                };
                if !self.ctx.links.lock().await.get(&id).is_some_and(|link| link.is_writer(&current)) {
                    frame.refuse();
                    break;
                }
                if frame.abandoned() {
                    continue;
                }
                match send_notification(frame, capacity, async |data| writer.send(data).await).await {
                    Ok(()) => {}
                    Err(err) if err.kind() == io::ErrorKind::TimedOut => {
                        warn!(%id, "notification timed out; keeping the subscribed socket");
                    }
                    Err(err) => {
                        warn!(%id, %err, "notification failed; closing inbound link");
                        break;
                    }
                }
            }
            let mut links = self.ctx.links.lock().await;
            if links.get(&id).is_some_and(|link| link.is_writer(&current)) {
                links.remove(&id);
                let _ = self.ctx.events.send(BleEvent::Disconnected(id));
            }
        }
    }

    fn notification_id(address: Address) -> String {
        format!("in:bluez:{}", address.to_string().to_ascii_uppercase())
    }

    fn inbound_id(address: Address) -> String {
        format!("in:{}", address.to_string().to_ascii_uppercase())
    }

    /// Each notification must be one complete frame. A refusal leaves
    /// the socket usable for a later packet that fits.
    async fn send_notification(
        frame: WriteFrame,
        capacity: usize,
        send: impl AsyncFnOnce(&[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        if frame.data.len() > capacity {
            frame.refuse();
            return Ok(());
        }
        let sent = match tokio::time::timeout(NOTIFY_TIMEOUT, send(&frame.data)).await {
            Ok(result) => result,
            Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "notification timed out")),
        };
        frame.complete(sent.is_ok());
        sent
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn census_caps_distinct_peers_and_retains_earlier_addresses() {
            let address = |suffix| Address::new([0, 0, 0, 0, 0, suffix]);
            let mut census = PeerCensus::default();
            for suffix in 0..MAX_CENSUS_PEERS as u8 {
                census.observe(address(suffix));
            }
            census.observe(address(0));
            census.observe(address(MAX_CENSUS_PEERS as u8));
            assert!(!census.addresses.contains(&address(MAX_CENSUS_PEERS as u8)));
            assert!(census.addresses.contains(&address(0)));
            assert_eq!(census.addresses.len(), MAX_CENSUS_PEERS);
        }

        #[tokio::test]
        async fn held_census_keeps_positive_results_when_another_query_times_out() {
            let (connected, unknown) = tokio::join!(
                bounded_held_query(async { Some(true) }),
                bounded_held_query(std::future::pending::<Option<bool>>()),
            );
            assert_eq!(
                summarize_held([("AA".into(), connected), ("BB".into(), unknown)]),
                (vec!["AA".to_string()], false)
            );
        }

        #[tokio::test]
        async fn notification_shutdown_waits_for_supervisor_cleanup() {
            let (stop, mut stopping) = watch::channel(false);
            let (entered, started) = tokio::sync::oneshot::channel();
            let (finished, completed) = tokio::sync::oneshot::channel();
            struct SocketDrop(Option<tokio::sync::oneshot::Sender<()>>);
            impl Drop for SocketDrop {
                fn drop(&mut self) {
                    if let Some(finished) = self.0.take() {
                        let _ = finished.send(());
                    }
                }
            }
            let mut tasks = JoinSet::new();
            tasks.spawn(async move {
                let mut sockets = JoinSet::new();
                sockets.spawn(async move {
                    let _socket = SocketDrop(Some(finished));
                    let _ = entered.send(());
                    std::future::pending::<()>().await;
                });
                let _ = stopping.changed().await;
                sockets.shutdown().await;
            });
            tokio::time::timeout(Duration::from_secs(1), started).await.unwrap().unwrap();
            assert!(tokio::time::timeout(Duration::from_secs(1), stop_notification_tasks(&stop, &mut tasks))
                .await
                .unwrap());
            assert!(tasks.is_empty());
            tokio::time::timeout(Duration::from_secs(1), completed).await.unwrap().unwrap();
        }

        #[tokio::test]
        async fn frames_fit_one_notification_or_are_refused_without_writing() {
            let mut writes = Vec::new();
            for size in [45, 44] {
                let (frame, result) = WriteFrame::tracked(vec![1; size]);
                send_notification(frame, 44, async |data| {
                    writes.push(data.to_vec());
                    Ok(())
                })
                .await
                .unwrap();
                assert_eq!(
                    result.await.unwrap(),
                    if size == 44 {
                        crate::write_frame::WriteResult::HandedOff
                    } else {
                        crate::write_frame::WriteResult::Refused
                    }
                );
            }
            assert_eq!(writes, vec![vec![1; 44]]);
        }

        #[tokio::test]
        async fn a_native_notification_failure_cannot_confirm_handoff() {
            let (frame, result) = WriteFrame::tracked(vec![1; 44]);
            let send = async |_: &[u8]| Err(io::Error::from(io::ErrorKind::BrokenPipe));
            assert_eq!(send_notification(frame, 44, send).await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
            assert_eq!(result.await.unwrap(), crate::write_frame::WriteResult::Uncertain);
        }
    }
}

//! BlueZ GATT peripheral with packet-oriented notification sockets.

#[cfg(target_os = "linux")]
pub(crate) use server::{connected_subscribers, start, Ctx, Server, ServerShutdown};

#[cfg(target_os = "linux")]
mod server {
    use crate::central::{BleEvent, Link};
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
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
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
    /// How often a pinned shared socket re-checks its contributors against
    /// BlueZ, to stop counting phones the daemon reports disconnected.
    const SOCKET_PRUNE_EVERY: Duration = Duration::from_secs(30);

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
        /// A distinct address was dropped because the set is full: the
        /// shutdown census cannot know whether that peer is still held.
        overflow: bool,
    }

    impl PeerCensus {
        fn observe(&mut self, address: Address) {
            if self.addresses.len() < MAX_CENSUS_PEERS || self.addresses.contains(&address) {
                self.addresses.insert(address);
            } else {
                self.overflow = true;
            }
        }
    }

    /// Local peripheral teardown evidence from one advertised run.
    #[derive(Clone)]
    pub(crate) struct ServerShutdown {
        /// The notification supervisor and its socket tasks joined without a
        /// task error. Dropping the advertisement and application only queues
        /// the daemon unregistration: BlueR discards the daemon's replies,
        /// so this is a receipt for settled local ownership, not for an
        /// acknowledged unregistration.
        pub tasks_settled: bool,
        /// The address history hit its capacity bound, so the shutdown census
        /// omitted peers it observed and cannot know whether they are held.
        pub census_overflow: bool,
        /// Every inbound address the server observed.
        pub addresses: Vec<String>,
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
        pub(crate) async fn shutdown(mut self) -> ServerShutdown {
            let tasks_settled = stop_notification_tasks(&self.stop_notifications, &mut self.notifications).await;
            // BlueR queues unregister on drop and discards the daemon's replies.
            // Neither a joined socket task nor a connection query proves unregister.
            drop(self.advertisement);
            drop(self.application);
            let census = self.census.lock().unwrap_or_else(|p| p.into_inner());
            ServerShutdown {
                tasks_settled,
                census_overflow: census.overflow,
                addresses: census.addresses.iter().copied().map(inbound_id).collect(),
            }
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
        /// Socket datagram capacity contributed by each phone we observed:
        /// every acquisition and every subscriber's negotiated write MTU.
        socket_capacities: Arc<StdMutex<HashMap<Address, usize>>>,
        /// [`Shared::socket_capacities`] aggregated: the smallest capacity
        /// any subscriber of the shared notification socket negotiated.
        /// BlueZ can fan the acquiring phone's socket out to every
        /// subscriber, so a frame sent on the socket must fit this bound.
        socket_bound: Arc<AtomicUsize>,
        /// The largest capacity any acquisition reported. While the bound
        /// sits below it, some contributor pins the socket and healing is
        /// worth a BlueZ query.
        best_acquired: AtomicUsize,
        /// When the last contributor prune attempt ran, so writes trigger
        /// one at most every [`SOCKET_PRUNE_EVERY`].
        last_socket_prune: StdMutex<Option<Instant>>,
        /// The full-capacity-table warning is logged once per server.
        contributor_overflow_warned: AtomicBool,
    }

    /// The payload capacity one phone contributes to the shared socket,
    /// derived from its negotiated ATT write MTU the same way BlueR sizes
    /// an acquired socket (it reserves headroom for the ATT header).
    fn write_capacity(negotiated_mtu: u16) -> usize {
        usize::from(negotiated_mtu).saturating_sub(5)
    }

    /// The frame limit the shared socket currently enforces: the smallest
    /// capacity any contributing phone negotiated, never below the minimum
    /// mesh packet. No known contributor means nothing bounds the socket.
    fn socket_bound(capacities: &HashMap<Address, usize>) -> usize {
        capacities.values().copied().min().unwrap_or(usize::MAX).max(MIN_PACKET_BYTES)
    }

    /// Record one phone's contribution. A new address past the cap evicts
    /// the largest entry: the bound is the smallest entry, so an eviction
    /// can never raise it, while the arriving subscriber stays observed
    /// instead of writing past the limit uncounted. Updating an already
    /// known phone never evicts. Returns true when an eviction admitted
    /// the address.
    fn admit_capacity(capacities: &mut HashMap<Address, usize>, address: Address, capacity: usize, cap: usize) -> bool {
        let mut evicted = false;
        if let Some(known) = capacities.get_mut(&address) {
            *known = capacity;
        } else {
            if capacities.len() >= cap {
                if let Some((&largest, _)) = capacities.iter().max_by_key(|(_, &c)| c) {
                    capacities.remove(&largest);
                    evicted = true;
                }
            }
            capacities.insert(address, capacity);
        }
        evicted
    }

    /// A prune attempt is due when some contributor pins the bound below
    /// the best socket Witchat acquired and at least
    /// [`SOCKET_PRUNE_EVERY`] passed since the last attempt.
    fn prune_due(last_prune: Option<Instant>, now: Instant, bound: usize, best_acquired: usize) -> bool {
        bound < best_acquired && last_prune.is_none_or(|at| now.duration_since(at) >= SOCKET_PRUNE_EVERY)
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
        let socket_bound = Arc::new(AtomicUsize::new(usize::MAX));
        let shared = Arc::new(Shared {
            ctx,
            adapter: adapter.clone(),
            assemblers: StdMutex::new(HashMap::new()),
            next_generation: AtomicU64::new(0),
            census: census.clone(),
            socket_capacities: Arc::new(StdMutex::new(HashMap::new())),
            socket_bound,
            best_acquired: AtomicUsize::new(0),
            last_socket_prune: StdMutex::new(None),
            contributor_overflow_warned: AtomicBool::new(false),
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

    /// Query every inbound address the advertising adapter could hold after
    /// the application drops its sockets. BlueZ owns the underlying
    /// connection. Returns one raw observation per address; the caller
    /// merges them with the central-adapter observations.
    pub(crate) async fn connected_subscribers(adapter: &Adapter, ids: &[String]) -> Vec<(String, Option<bool>)> {
        let mut addresses: Vec<_> =
            ids.iter().filter_map(|id| id.strip_prefix("in:bluez:").or_else(|| id.strip_prefix("in:"))).collect();
        addresses.sort_unstable();
        addresses.dedup();
        futures::future::join_all(addresses.into_iter().map(|id| async move {
            let connected = bounded_held_query(async {
                let address = id.parse::<Address>().ok()?;
                let device = adapter.device(address).ok()?;
                device.is_connected().await.ok()
            })
            .await;
            (id.to_string(), connected)
        }))
        .await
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
        /// BlueZ reporting a device disconnected is the one safe healing
        /// signal for a pinned shared socket: a disconnected phone cannot
        /// be a subscriber, so its contributed capacity stops bounding the
        /// frame limit. Queries that fail or time out keep every entry;
        /// the bound never rises on missing evidence.
        async fn heal_socket_bound(self: &Arc<Self>) {
            *self.last_socket_prune.lock().unwrap_or_else(|p| p.into_inner()) = Some(Instant::now());
            let addresses: Vec<Address> = {
                let capacities = self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner());
                capacities.keys().cloned().collect()
            };
            if addresses.is_empty() {
                return;
            }
            let adapter = self.adapter.clone();
            let adapter = &adapter;
            let observations = futures::future::join_all(addresses.into_iter().map(|address| async move {
                let connected = bounded_held_query(async move {
                    let device = adapter.device(address).ok()?;
                    device.is_connected().await.ok()
                })
                .await;
                (address, connected)
            }))
            .await;
            let mut capacities = self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner());
            let mut healed = false;
            for (address, connected) in observations {
                if connected == Some(false) && capacities.remove(&address).is_some() {
                    healed = true;
                }
            }
            if healed {
                let bound = socket_bound(&capacities);
                self.socket_bound.store(bound, Ordering::Relaxed);
                debug!(bound, contributors = capacities.len(), "shared socket bound healed past disconnected phones");
            }
        }

        fn warn_contributor_overflow(&self, overflowed: bool) {
            if overflowed && !self.contributor_overflow_warned.swap(true, Ordering::Relaxed) {
                warn!("shared socket capacity table is full; a new phone replaced the largest entry, so the smallest observed capacity still bounds the socket");
            }
        }

        /// Attempt the rate-limited contributor prune when the socket is
        /// pinned below the best acquired capacity.
        async fn heal_socket_bound_if_due(self: &Arc<Self>) {
            let due = prune_due(
                *self.last_socket_prune.lock().unwrap_or_else(|p| p.into_inner()),
                Instant::now(),
                self.socket_bound.load(Ordering::Relaxed),
                self.best_acquired.load(Ordering::Relaxed),
            );
            if due {
                self.heal_socket_bound().await;
            }
        }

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
            // A phone writing while a subscription is live can be a
            // subscriber of the shared notification socket BlueZ acquired
            // for the first phone: its negotiated MTU must then bound the
            // frames that socket carries, even though it acquired no socket
            // of its own. The bound rises only when healing proves a
            // contributor disconnected.
            if _links.keys().any(|id| id.starts_with("in:bluez:")) {
                {
                    let mut capacities = self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner());
                    let overflowed =
                        admit_capacity(&mut capacities, address, write_capacity(request.mtu), MAX_CENSUS_PEERS);
                    let bound = socket_bound(&capacities);
                    self.socket_bound.store(bound, Ordering::Relaxed);
                    self.warn_contributor_overflow(overflowed);
                }
                self.heal_socket_bound_if_due().await;
            }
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
            // The acquisition contributes to the shared socket bound before
            // the link exists, so the link never publishes an unbounded
            // capacity. A lower capacity is never raised while the
            // contributor's phone can still be a subscriber: a datagram
            // already sent at the smaller bound cannot be unsent, and
            // healing removes only phones BlueZ reports disconnected.
            {
                let mut capacities = self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner());
                let overflowed = admit_capacity(&mut capacities, writer.device_address(), capacity, MAX_CENSUS_PEERS);
                let bound = socket_bound(&capacities);
                drop(capacities);
                self.socket_bound.store(bound, Ordering::Relaxed);
                self.best_acquired.fetch_max(capacity, Ordering::Relaxed);
                self.warn_contributor_overflow(overflowed);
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
                let link = Link::new(tx, Arc::new(LinkLimit::for_notification(Arc::clone(&self.socket_bound))));
                let generation = link.generation();
                links.insert(id.clone(), link);
                let _ = self.ctx.events.send(BleEvent::Connected { name: id.clone(), id: id.clone(), generation });
            }
            info!(%id, capacity, "phone subscribed to our GATT server");
            // A fresh acquisition is also a chance to heal a socket a
            // departed phone pinned, before its first frame is planned.
            self.heal_socket_bound_if_due().await;
            serving.spawn(self.clone().serve(id, writer, current, rx));
        }

        async fn serve(
            self: Arc<Self>,
            id: String,
            writer: CharacteristicWriter,
            current: mpsc::WeakSender<WriteFrame>,
            mut rx: mpsc::Receiver<WriteFrame>,
        ) {
            let acquired_by = writer.device_address();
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
                // Re-read the shared bound per frame: a subscriber that
                // negotiated less than the acquiring phone after this link
                // was planned must not receive a frame it cannot reassemble.
                let capacity = self.socket_bound.load(Ordering::Relaxed);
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
            // The closed socket no longer receives anything, so its own
            // contribution stops bounding the remaining sockets. The last
            // subscription also ends the socket session: the next session
            // sizes its bound from its own subscribers.
            {
                let mut capacities = self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner());
                capacities.remove(&acquired_by);
                self.socket_bound.store(socket_bound(&capacities), Ordering::Relaxed);
            }
            if !links.keys().any(|id| id.starts_with("in:bluez:")) {
                drop(links);
                self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner()).clear();
                self.socket_bound.store(usize::MAX, Ordering::Relaxed);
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
        use crate::central::summarize_held;

        #[test]
        fn census_caps_distinct_peers_and_retains_earlier_addresses() {
            let address = |suffix| Address::new([0, 0, 0, 0, 0, suffix]);
            let mut census = PeerCensus::default();
            for suffix in 0..MAX_CENSUS_PEERS as u8 {
                census.observe(address(suffix));
            }
            census.observe(address(0));
            assert!(!census.overflow, "re-observing a stored address is not overflow");
            census.observe(address(MAX_CENSUS_PEERS as u8));
            assert!(!census.addresses.contains(&address(MAX_CENSUS_PEERS as u8)));
            assert!(census.addresses.contains(&address(0)));
            assert_eq!(census.addresses.len(), MAX_CENSUS_PEERS);
            assert!(census.overflow, "a dropped distinct address must mark the census overflowed");
        }

        #[test]
        fn the_shared_socket_bound_is_the_smallest_contributor_and_floors_at_one_packet() {
            let address = |suffix| Address::new([0, 0, 0, 0, 0, suffix]);
            let mut capacities = HashMap::new();
            assert_eq!(socket_bound(&capacities), usize::MAX, "no known subscriber leaves the socket unbounded");
            capacities.insert(address(1), 512);
            assert_eq!(socket_bound(&capacities), 512);
            capacities.insert(address(2), write_capacity(185));
            assert_eq!(socket_bound(&capacities), 180);
            capacities.insert(address(3), write_capacity(23));
            assert_eq!(
                socket_bound(&capacities),
                MIN_PACKET_BYTES,
                "a below-minimum contributor still bounds the socket at the minimum mesh packet"
            );
        }

        #[test]
        fn write_capacity_matches_the_acquired_socket_derivation() {
            assert_eq!(write_capacity(517), 512);
            assert_eq!(write_capacity(23), 18);
            assert_eq!(write_capacity(0), 0);
        }

        #[test]
        fn a_new_contributor_past_the_cap_evicts_the_largest_and_never_raises_the_bound() {
            let address = |suffix| Address::new([0, 0, 0, 0, 0, suffix]);
            let mut capacities = HashMap::new();
            assert!(!admit_capacity(&mut capacities, address(1), 512, 2));
            assert!(!admit_capacity(&mut capacities, address(2), 180, 2));
            assert_eq!(socket_bound(&capacities), 180);
            // The table is at cap: a new subscriber is admitted in place of
            // the largest entry, and the bound cannot rise.
            assert!(admit_capacity(&mut capacities, address(3), 100, 2));
            assert!(!capacities.contains_key(&address(1)));
            assert_eq!(socket_bound(&capacities), 100);
            // Even an eviction of a tied largest leaves the bound alone.
            let mut capacities = HashMap::from([(address(1), 180), (address(2), 180)]);
            assert!(admit_capacity(&mut capacities, address(3), 180, 2));
            assert_eq!(capacities.len(), 2);
            assert_eq!(socket_bound(&capacities), 180);
        }

        #[test]
        fn a_known_contributor_updates_in_place_without_evicting() {
            let address = |suffix| Address::new([0, 0, 0, 0, 0, suffix]);
            let mut capacities = HashMap::from([(address(1), 512), (address(2), 180)]);
            assert!(!admit_capacity(&mut capacities, address(2), 100, 2));
            assert_eq!(capacities, HashMap::from([(address(1), 512), (address(2), 100)]));
            assert_eq!(socket_bound(&capacities), 100);
        }

        #[test]
        fn a_pinned_socket_prunes_at_most_once_per_interval() {
            let now = Instant::now();
            let pinned = (100, 512);
            assert!(prune_due(None, now, pinned.0, pinned.1), "the first attempt is due immediately");
            assert!(
                prune_due(Some(now - SOCKET_PRUNE_EVERY), now, pinned.0, pinned.1),
                "an expired interval is due again"
            );
            assert!(!prune_due(Some(now), now, pinned.0, pinned.1), "a fresh attempt rate-limits the next one");
            assert!(!prune_due(None, now, 512, 512), "an unpinned socket is not worth a query");
            assert!(!prune_due(None, now, 512, 0), "no acquired capacity means nothing to heal");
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
                    result.await.unwrap().result,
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
            assert_eq!(result.await.unwrap().result, crate::write_frame::WriteResult::Uncertain);
        }
    }
}

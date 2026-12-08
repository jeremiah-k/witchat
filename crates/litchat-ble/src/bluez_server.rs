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
    use litchat_protocol::constants::{CHARACTERISTIC_UUID, SENDER_ID_SIZE, V1_HEADER_SIZE};
    use litchat_protocol::{NotificationStreamAssembler, Packet};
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

    const MIN_PACKET_BYTES: usize = V1_HEADER_SIZE + SENDER_ID_SIZE;
    const MAX_NOTIFICATION_LINKS: usize = 16;
    const MAX_CENSUS_PEERS: usize = 64;
    const NOTIFY_TIMEOUT: Duration = Duration::from_secs(2);
    const HELD_QUERY_TIMEOUT: Duration = Duration::from_millis(200);
    const MAX_INCOMING_STREAMS: usize = 16;
    /// How often a pinned or nearly full ledger re-checks its contributors against
    /// BlueZ, to stop counting phones the daemon reports disconnected.
    const SOCKET_PRUNE_EVERY: Duration = Duration::from_secs(30);
    // Full-table admission may accelerate a prune, but never issue one native
    // census per incoming write when the table really is full of live peers.
    const FULL_PRUNE_EVERY: Duration = Duration::from_secs(1);
    /// How often a publication deferred by an outbound teardown re-reads
    /// the verdict. The poll only bounds how long a settled teardown goes
    /// unnoticed: the predicate is re-read under the links lock on every
    /// wake, so a publication decision never ages past its lock hold.
    const PUBLICATION_POLL: Duration = Duration::from_millis(100);

    struct PeerStream {
        generation: u64,
        seen: Instant,
        stream: NotificationStreamAssembler,
        pending_announce: Option<(Instant, Vec<u8>)>,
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
        /// The central's outbound writer-id reservations, so a fresh
        /// subscription can see an outbound teardown of its device in
        /// progress before it publishes.
        pub writers: Arc<Mutex<HashSet<String>>>,
    }

    /// Dropping it unpublishes the service and stops advertising.
    pub(crate) struct Server {
        notifications: JoinSet<bool>,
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
        pub census_incomplete: bool,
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
            if census.overflow {
                warn!("BlueZ subscriber history exceeded its address budget");
            }
            ServerShutdown {
                tasks_settled,
                // BlueR may acknowledge an acquisition after the control
                // receiver closes but before unregistration completes. The
                // observed addresses are useful, not an exhaustive census.
                census_incomplete: true,
                addresses: census.addresses.iter().copied().map(inbound_id).collect(),
            }
        }
    }

    async fn stop_notification_tasks(stop: &watch::Sender<bool>, tasks: &mut JoinSet<bool>) -> bool {
        stop.send_replace(true);
        let mut clean = true;
        while let Some(result) = tasks.join_next().await {
            match result {
                Ok(settled) => clean &= settled,
                Err(err) => {
                    warn!(%err, "BlueZ notification supervisor did not stop cleanly");
                    clean = false;
                }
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
        socket_capacities: StdMutex<crate::capacity::CapacityLedger<Address>>,
        /// [`Shared::socket_capacities`] aggregated: the smallest capacity
        /// any subscriber of the shared notification socket negotiated.
        /// BlueZ can fan the acquiring phone's socket out to every
        /// subscriber, so a frame sent on the socket must fit this bound.
        socket_bound: Arc<AtomicUsize>,
        /// The largest capacity any acquisition reported. While the bound
        /// sits below it, some contributor pins the socket and healing is
        /// worth a BlueZ query.
        best_acquired: AtomicUsize,
        /// Last contributor prune attempt; normal healing and full-table
        /// admission use separate rate limits.
        last_socket_prune: Mutex<Option<Instant>>,
        /// The full-capacity-table warning is logged once per server.
        contributor_overflow_warned: AtomicBool,
    }

    /// The payload capacity one phone contributes to the shared socket,
    /// derived from its negotiated ATT write MTU the same way BlueR sizes
    /// an acquired socket (it reserves headroom for the ATT header).
    fn write_capacity(negotiated_mtu: u16) -> usize {
        usize::from(negotiated_mtu).saturating_sub(5)
    }

    /// Heal a pinned bound or a nearly full ledger. Full-table admission
    /// uses a shorter interval to give a new address a chance to fit.
    fn prune_due(
        last_prune: Option<Instant>,
        now: Instant,
        bound: usize,
        best_acquired: usize,
        near_full: bool,
        needs_room: bool,
    ) -> bool {
        let interval = if needs_room { FULL_PRUNE_EVERY } else { SOCKET_PRUNE_EVERY };
        (bound < best_acquired || near_full || needs_room)
            && last_prune.is_none_or(|at| now.saturating_duration_since(at) >= interval)
    }

    fn bluez(what: &'static str) -> impl Fn(bluer::Error) -> PeripheralError {
        move |err| match err.kind {
            ErrorKind::NotSupported => PeripheralError::Unsupported("this Bluetooth adapter cannot advertise (BlueZ)"),
            ErrorKind::NotPermitted | ErrorKind::NotAuthorized => {
                PeripheralError::Unsupported("BlueZ refused to let litchat advertise (D-Bus policy)")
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
            socket_capacities: StdMutex::new(crate::capacity::CapacityLedger::new(MAX_CENSUS_PEERS)),
            socket_bound,
            best_acquired: AtomicUsize::new(0),
            last_socket_prune: Mutex::new(None),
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
    pub(crate) async fn connected_subscribers(
        adapter: &Adapter,
        ids: &[String],
        progress: &StdMutex<Vec<String>>,
    ) -> Vec<(String, Option<bool>)> {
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
            if connected == Some(true) {
                progress.lock().unwrap_or_else(|p| p.into_inner()).push(id.to_string());
            }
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
            let addresses = {
                let capacities = self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner());
                capacities.snapshot()
            };
            if addresses.is_empty() {
                return;
            }
            let adapter = self.adapter.clone();
            let adapter = &adapter;
            let observations = futures::future::join_all(addresses.into_iter().map(|(address, revision)| async move {
                let connected = bounded_held_query(async move {
                    let device = adapter.device(address).ok()?;
                    device.is_connected().await.ok()
                })
                .await;
                (address, revision, connected)
            }))
            .await;
            let mut capacities = self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner());
            let mut healed = false;
            for (address, revision, connected) in observations {
                if connected == Some(false) && capacities.remove_if_current(address, revision) {
                    healed = true;
                }
            }
            if healed {
                let bound = capacities.bound();
                self.socket_bound.store(bound, Ordering::Relaxed);
                debug!(bound, "shared socket bound healed past disconnected phones");
            }
        }

        fn warn_contributor_overflow(&self, overflowed: bool) {
            if overflowed && !self.contributor_overflow_warned.swap(true, Ordering::Relaxed) {
                warn!("shared socket capacity history is full; untracked capacity evidence pins the bound until server restart");
            }
        }

        /// Serialize bounded census attempts. Admission callers wait for an
        /// in-flight prune before recording a new contributor; no link or
        /// capacity lock is held during the native queries.
        async fn heal_socket_bound_if_due(self: &Arc<Self>, incoming: Option<Address>) {
            let mut last = self.last_socket_prune.lock().await;
            let now = Instant::now();
            let (near_full, needs_room) = {
                let capacities = self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner());
                (capacities.near_full(), incoming.is_some_and(|address| capacities.full_for(address)))
            };
            if prune_due(
                *last,
                now,
                self.socket_bound.load(Ordering::Relaxed),
                self.best_acquired.load(Ordering::Relaxed),
                near_full,
                needs_room,
            ) {
                *last = Some(now);
                self.heal_socket_bound().await;
            }
        }

        fn observe_capacity(&self, address: Address, capacity: usize) {
            let mut capacities = self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner());
            let overflowed = capacities.observe(address, capacity);
            self.socket_bound.store(capacities.bound(), Ordering::Relaxed);
            self.warn_contributor_overflow(overflowed);
        }

        async fn on_write(
            self: &Arc<Self>,
            value: Vec<u8>,
            request: &CharacteristicWriteRequest,
        ) -> Result<(), ReqError> {
            if value.is_empty() {
                return Ok(());
            }
            // Shutdown ordering: the fence is closed under `links` and the
            // lock is released before shutdown waits for permits, so this
            // permit cannot deadlock it. Nothing awaits a permit while
            // holding `links`.
            let Some(_permit) = self.ctx.write_fence.enter() else { return Err(ReqError::NotPermitted) };
            let address = request.device_address;
            let from = inbound_id(address);
            // A full ledger must have a chance to forget confirmed departures
            // before admitting another address. Never wait under `links`.
            self.heal_socket_bound_if_due(Some(address)).await;
            // Serialize write admission with link shutdown.
            let _links = self.ctx.links.lock().await;
            if self.ctx.write_fence.is_closed() {
                return Err(ReqError::NotPermitted);
            }
            self.census.lock().unwrap_or_else(|p| p.into_inner()).observe(address);
            // A write can precede notification acquisition. Record its limit
            // even before a socket exists, since it may later share that socket.
            self.observe_capacity(address, write_capacity(request.mtu));
            let frames = {
                let mut map = self.assemblers.lock().unwrap_or_else(|p| p.into_inner());
                let now = Instant::now();
                map.retain(|_, stream| now.duration_since(stream.seen) < Duration::from_secs(30));
                // Notification acquisition is independent of the write
                // connection. The device watcher and idle bound own expiry.
                if let Some(stream) = map.get_mut(&address) {
                    stream.seen = now;
                    let frames = stream.stream.append(&value).frames;
                    if !_links.contains_key(&notification_id(address)) {
                        if let Some(announce) = frames.iter().rev().find(|data| {
                            Packet::decode(data).is_some_and(|p| p.is_direct_announce() && p.signature.is_some())
                        }) {
                            stream.pending_announce = Some((now, announce.clone()));
                        }
                    }
                    if !stream.stream.is_pending() && stream.pending_announce.is_none() {
                        map.remove(&address);
                    }
                    (frames, true)
                } else {
                    let mut assembler = NotificationStreamAssembler::new();
                    let frames = assembler.append(&value).frames;
                    let announce = if _links.contains_key(&notification_id(address)) {
                        None
                    } else {
                        frames
                            .iter()
                            .rev()
                            .find(|data| {
                                Packet::decode(data).is_some_and(|p| p.is_direct_announce() && p.signature.is_some())
                            })
                            .cloned()
                    };
                    let incomplete = assembler.is_pending();
                    let retained = if !incomplete && announce.is_none() {
                        true
                    } else if map.len() >= MAX_INCOMING_STREAMS {
                        false
                    } else if let Some(mut stream) = self.watch_device(address) {
                        stream.stream = assembler;
                        stream.pending_announce = announce.map(|data| (now, data));
                        stream.seen = now;
                        map.insert(address, stream);
                        true
                    } else {
                        false
                    };
                    (frames, retained || !incomplete)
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
            drop(_links);
            self.heal_socket_bound_if_due(None).await;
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
                pending_announce: None,
                disconnect_watch: watch.abort_handle(),
            })
        }

        async fn notifications(
            self: Arc<Self>,
            mut control: CharacteristicControl,
            mut stopping: watch::Receiver<bool>,
        ) -> bool {
            let mut serving = JoinSet::new();
            let mut prune = tokio::time::interval(SOCKET_PRUNE_EVERY);
            prune.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut clean = true;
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
                    result = serving.join_next(), if !serving.is_empty() => {
                        if let Some(Err(err)) = result {
                            warn!(%err, "BlueZ notification task failed");
                            clean = false;
                        }
                    }
                    _ = prune.tick(), if !serving.is_empty() => {
                        self.heal_socket_bound_if_due(None).await;
                    }
                    event = control.next() => match event {
                        Some(CharacteristicControlEvent::Notify(writer)) => {
                            // Closing the notification socket does not necessarily close the ACL.
                            self.census.lock().unwrap_or_else(|p| p.into_inner()).observe(writer.device_address());
                            self.heal_socket_bound_if_due(Some(writer.device_address())).await;
                            let overflowed = {
                                let mut capacities = self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner());
                                let overflowed = capacities.acquire(writer.device_address(), writer.mtu());
                                self.socket_bound.store(capacities.bound(), Ordering::Relaxed);
                                overflowed
                            };
                            self.warn_contributor_overflow(overflowed);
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
            serving.abort_all();
            while let Some(result) = serving.join_next().await {
                if let Err(err) = result {
                    if !err.is_cancelled() {
                        warn!(%err, "BlueZ notification task failed during teardown");
                        clean = false;
                    }
                }
            }
            // An aborted socket task cannot remove its published writer.
            self.ctx.links.lock().await.retain(|id, _| {
                if id.starts_with("in:bluez:") {
                    let _ = self.ctx.events.send(BleEvent::Disconnected(id.clone()));
                    false
                } else {
                    true
                }
            });
            clean
        }

        async fn start_writer(self: &Arc<Self>, writer: CharacteristicWriter, serving: &mut JoinSet<()>) {
            let id = notification_id(writer.device_address());
            // BlueR supplies the effective payload capacity for this socket.
            let capacity = writer.mtu();
            if capacity < MIN_PACKET_BYTES {
                debug!(%id, capacity, "notification cannot hold a mesh packet");
                return;
            }
            // Acquisition was observed before admission, including sockets
            // too small to publish. Never treat socket retirement as proof
            // that the associated device left a shared notification session.
            self.best_acquired.fetch_max(capacity, Ordering::Relaxed);
            // An outbound writer for this device may still be tearing its
            // connection down: publishing now would join a connection the
            // writer's native disconnect is about to close. The verdict and
            // the publication share one hold of the locks, so an outbound
            // attach that inserts its reservation between a verdict and the
            // insert cannot publish this subscription into a teardown it is
            // about to start; the locks are released before the poll
            // sleep, and the verdict is re-read on every wake, the same
            // lock the writer's exit uses, so the bounded poll cannot act
            // on a stale verdict. Both tables are taken in the crate's
            // lock order (links, then writers) through the shared
            // both-tables lock, the same pair the attach insert takes, so
            // neither side waits on the other in the opposite order.
            let adapter = writer.adapter_name().to_owned();
            let deadline = Instant::now() + crate::writer::INBOUND_PUBLICATION_PATIENCE;
            let (tx, rx) = mpsc::channel::<WriteFrame>(LINK_QUEUE);
            let current = tx.downgrade();
            loop {
                let pending = {
                    let (mut links, writers) =
                        crate::writer::lock_links_and_writers(&self.ctx.links, &self.ctx.writers).await;
                    if self.ctx.write_fence.is_closed() {
                        return;
                    }
                    if crate::writer::outbound_teardown_pending(&writers, &links, &id, Some(&adapter)) {
                        true
                    } else {
                        // A fresh subscription owns a fresh generation,
                        // including when an earlier socket for this address
                        // is still closing.
                        let mut link = Link::new(
                            tx.clone(),
                            Arc::new(LinkLimit::for_notification(Arc::clone(&self.socket_bound), capacity)),
                        );
                        link.inbound_adapter = Some(writer.adapter_name().to_owned());
                        let generation = link.generation();
                        links.insert(id.clone(), link);
                        let _ =
                            self.ctx.events.send(BleEvent::Connected { name: id.clone(), id: id.clone(), generation });
                        let mut streams = self.assemblers.lock().unwrap_or_else(|p| p.into_inner());
                        if let Some(stream) = streams.get_mut(&writer.device_address()) {
                            if let Some((_, data)) = stream
                                .pending_announce
                                .take()
                                .filter(|(seen, _)| seen.elapsed() < Duration::from_secs(30))
                            {
                                let link = crate::LinkKey { id: id.clone(), generation };
                                let _ = self.ctx.events.send(BleEvent::BindAnnounce { link, data });
                            }
                            if !stream.stream.is_pending() {
                                streams.remove(&writer.device_address());
                            }
                        }
                        false
                    }
                };
                if !pending {
                    break;
                }
                if Instant::now() >= deadline {
                    info!(%id, "outbound teardown of this device never settled; leaving the subscription unpublished");
                    return;
                }
                tokio::time::sleep(PUBLICATION_POLL).await;
            }
            info!(%id, capacity, "phone subscribed to our GATT server");
            // A fresh acquisition is also a chance to heal a socket a
            // departed phone pinned, before its first frame is planned.
            self.heal_socket_bound_if_due(None).await;
            serving.spawn(self.clone().serve(id, writer, current, rx));
        }

        async fn serve(
            self: Arc<Self>,
            id: String,
            writer: CharacteristicWriter,
            current: mpsc::WeakSender<WriteFrame>,
            mut rx: mpsc::Receiver<WriteFrame>,
        ) {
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
                    frame.refuse();
                    continue;
                }
                // Shutdown ordering: the fence is closed under `links` and
                // the lock is released before shutdown waits for permits,
                // so this permit cannot deadlock it. Nothing awaits a
                // permit while holding `links`.
                let Some(_permit) = self.ctx.write_fence.enter() else {
                    frame.refuse();
                    break;
                };
                if !self.ctx.links.lock().await.get(&id).is_some_and(|link| link.is_writer(&current)) {
                    frame.refuse();
                    break;
                }
                if frame.abandoned() {
                    frame.refuse();
                    continue;
                }
                match self.send_socket_frame(&id, &current, &writer, frame).await {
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

        async fn send_socket_frame(
            &self,
            id: &str,
            current: &mpsc::WeakSender<WriteFrame>,
            writer: &CharacteristicWriter,
            frame: WriteFrame,
        ) -> io::Result<()> {
            // No await between capacity validation and the nonblocking send.
            // A WouldBlock result retries readiness and validation together.
            let deadline = tokio::time::Instant::now() + NOTIFY_TIMEOUT;
            let result = tokio::time::timeout_at(deadline, async {
                loop {
                    writer.sendable().await?;
                    let links = self.ctx.links.lock().await;
                    if tokio::time::Instant::now() >= deadline
                        || !links.get(id).is_some_and(|link| link.is_writer(current))
                    {
                        return Ok(None);
                    }
                    let capacities = self.socket_capacities.lock().unwrap_or_else(|p| p.into_inner());
                    match try_notification(
                        &self.ctx.write_fence,
                        &frame,
                        capacities.bound().min(writer.mtu()),
                        |data| writer.try_send(data),
                    ) {
                        Err(err) if err.kind() == io::ErrorKind::WouldBlock => continue,
                        result => return result,
                    }
                }
            })
            .await;
            settle_socket_frame(frame, result)
        }
    }

    fn notification_id(address: Address) -> String {
        format!("in:bluez:{}", address.to_string().to_ascii_uppercase())
    }

    fn inbound_id(address: Address) -> String {
        format!("in:{}", address.to_string().to_ascii_uppercase())
    }

    /// Validate at the nonblocking datagram submission boundary.
    fn try_notification(
        fence: &crate::write_frame::WriteFence,
        frame: &WriteFrame,
        capacity: usize,
        send: impl FnOnce(&[u8]) -> io::Result<()>,
    ) -> io::Result<Option<()>> {
        if frame.data.len() > capacity {
            return Ok(None);
        }
        fence.try_datagram(frame, || send(&frame.data))
    }

    /// The receipt decision for one socket attempt. The timeout arm can only
    /// fire before `try_send`, so nothing was submitted and `fail` settles
    /// the receipt as refused; a native failure stays uncertain because the
    /// datagram may have reached the daemon.
    fn settle_socket_frame(
        frame: WriteFrame,
        result: Result<io::Result<Option<()>>, tokio::time::error::Elapsed>,
    ) -> io::Result<()> {
        match result {
            Ok(Ok(Some(()))) => {
                frame.complete(true);
                Ok(())
            }
            Ok(Ok(None)) => {
                frame.refuse();
                Ok(())
            }
            Ok(Err(err)) => {
                frame.fail();
                Err(err)
            }
            Err(_) => {
                frame.fail();
                Err(io::Error::new(io::ErrorKind::TimedOut, "notification timed out"))
            }
        }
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
        fn write_capacity_matches_the_acquired_socket_derivation() {
            assert_eq!(write_capacity(517), 512);
            assert_eq!(write_capacity(23), crate::capacity::PRE_EXCHANGE_WRITE_CAPACITY);
            assert_eq!(write_capacity(0), 0);
        }

        #[test]
        fn a_pinned_socket_prunes_at_most_once_per_interval() {
            let now = Instant::now();
            let pinned = (100, 512);
            assert!(prune_due(None, now, pinned.0, pinned.1, false, false), "the first attempt is due immediately");
            assert!(
                prune_due(Some(now - SOCKET_PRUNE_EVERY), now, pinned.0, pinned.1, false, false),
                "an expired interval is due again"
            );
            assert!(
                !prune_due(Some(now), now, pinned.0, pinned.1, false, false),
                "a fresh attempt rate-limits the next one"
            );
            assert!(!prune_due(None, now, 512, 512, false, false), "an unpinned socket is not worth a query");
            assert!(!prune_due(None, now, 512, 0, false, false), "no acquired capacity means nothing to heal");
            assert!(prune_due(None, now, 512, 512, true, false), "equal capacity churn still needs a prune");
            assert!(prune_due(Some(now - FULL_PRUNE_EVERY), now, 512, 512, true, true));
            assert!(!prune_due(Some(now), now, 512, 512, true, true));
        }

        #[tokio::test]
        async fn held_census_keeps_positive_results_when_another_query_times_out() {
            let (connected, unknown) = tokio::join!(
                bounded_held_query(async { Some(true) }),
                bounded_held_query(std::future::pending::<Option<bool>>()),
            );
            assert_eq!(
                summarize_held([("AA".into(), connected), ("BB".into(), unknown)]),
                (vec!["AA".to_string()], false, Vec::<String>::new(), vec!["BB".to_owned()])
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
                true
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
                let sent = try_notification(&crate::write_frame::WriteFence::default(), &frame, 44, |data| {
                    writes.push(data.to_vec());
                    Ok(())
                })
                .unwrap();
                if sent.is_some() {
                    frame.complete(true);
                } else {
                    frame.refuse();
                }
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
        async fn a_would_block_notification_can_retry_before_its_deadline() {
            let fence = crate::write_frame::WriteFence::default();
            let (frame, result) = WriteFrame::tracked(vec![1; 44]);
            let first = try_notification(&fence, &frame, 44, |_| Err(io::ErrorKind::WouldBlock.into()));
            assert_eq!(first.unwrap_err().kind(), io::ErrorKind::WouldBlock);
            assert_eq!(try_notification(&fence, &frame, 44, |_| Ok(())).unwrap(), Some(()));
            frame.complete(true);
            assert_eq!(result.await.unwrap().result, crate::write_frame::WriteResult::HandedOff);
        }

        #[tokio::test]
        async fn a_native_notification_failure_cannot_confirm_handoff() {
            let (frame, result) = WriteFrame::tracked(vec![1; 44]);
            let send = |_: &[u8]| Err(io::Error::from(io::ErrorKind::BrokenPipe));
            assert_eq!(
                try_notification(&crate::write_frame::WriteFence::default(), &frame, 44, send).unwrap_err().kind(),
                io::ErrorKind::BrokenPipe
            );
            frame.fail();
            assert_eq!(result.await.unwrap().result, crate::write_frame::WriteResult::Uncertain);
        }

        #[tokio::test]
        async fn a_socket_that_never_becomes_sendable_settles_its_receipt_as_refused() {
            // The timeout can only fire on the readiness and lock awaits,
            // both before the datagram is submitted, so the receipt is
            // evidence the frame was never offered to the socket.
            let (frame, result) = WriteFrame::tracked(vec![1; 44]);
            let attempt: Result<io::Result<Option<()>>, _> =
                tokio::time::timeout(Duration::ZERO, std::future::pending()).await;
            assert!(attempt.is_err());
            let err = settle_socket_frame(frame, attempt).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::TimedOut);
            assert_eq!(result.await.unwrap().result, crate::write_frame::WriteResult::Refused);
        }

        #[tokio::test]
        async fn an_attempt_that_ends_without_a_submission_refuses_its_frame() {
            let fence = crate::write_frame::WriteFence::default();
            let (frame, result, _admission) = WriteFrame::tracked_until(vec![1; 44], tokio::time::Instant::now());
            let submitted = try_notification(&fence, &frame, 44, |_| panic!("an expired frame must not submit"));
            assert_eq!(submitted.unwrap(), None);
            assert!(settle_socket_frame(frame, Ok(Ok(None))).is_ok());
            assert_eq!(result.await.unwrap().result, crate::write_frame::WriteResult::Refused);
        }
    }
}

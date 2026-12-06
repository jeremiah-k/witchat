//! How many bytes one radio packet can carry on a link.
//!
//! Links we opened (central role): btleplug does not expose the negotiated
//! MTU, so on Windows we open the link's `GattSession` and read `MaxPduSize`
//! live (ATT MTU - 3 per write). Links a phone opened to our GATT server
//! (peripheral role): `GattSubscribedClient.MaxNotificationSize`. Windows
//! negotiates both shortly after connecting and may change them later.

/// Below this the MTU exchange has not happened yet (the ATT default is 23).
#[cfg(any(windows, target_os = "linux"))]
const NEGOTIATED_MIN: usize = 100;

/// What one write command carries before an MTU exchange: the ATT default
/// MTU (23) minus its three-byte write header. An absent measurement is not
/// evidence that a write command can be larger, so every command-size
/// fallback uses this rather than an unbounded write.
pub(crate) const DEFAULT_COMMAND_PAYLOAD: usize = 20;

pub(crate) struct LinkLimit {
    /// BlueZ notification socket: the live shared frame limit of the socket
    /// (the smallest capacity any subscriber of it negotiated).
    #[cfg(target_os = "linux")]
    notification_capacity: Option<(std::sync::Arc<std::sync::atomic::AtomicUsize>, usize)>,
    #[cfg(target_os = "linux")]
    command_capacity: Option<usize>,
    #[cfg(target_os = "linux")]
    fast_only: bool,
    #[cfg(windows)]
    source: Option<platform::Source>,
    #[cfg(windows)]
    fast_only: bool,
}

impl LinkLimit {
    /// `id` is the btleplug peripheral id, `AA:BB:CC:DD:EE:FF` on Windows.
    pub(crate) async fn open(id: &str, fast_only: bool, service_uuid: uuid::Uuid) -> Result<Self, String> {
        #[cfg(windows)]
        {
            let _ = service_uuid;
            let session = match parse_address(id) {
                Some(addr) => tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    tokio::task::spawn_blocking(move || platform::Source::open(addr)),
                )
                .await
                .map_err(|_| "native GATT session query timed out".to_owned())?
                .map_err(|err| format!("native GATT session query failed: {err}"))?,
                None => None,
            };
            Ok(Self { source: session, fast_only })
        }
        #[cfg(target_os = "linux")]
        {
            let command_capacity =
                tokio::time::timeout(std::time::Duration::from_secs(2), bluez_command_capacity(id, service_uuid))
                    .await
                    .ok()
                    .flatten();
            Ok(Self { command_capacity, fast_only, ..Self::unknown() })
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            let _ = (id, fast_only, service_uuid);
            Ok(Self::unknown())
        }
    }

    #[cfg_attr(windows, allow(dead_code))]
    pub(crate) fn unknown() -> Self {
        #[cfg(windows)]
        return Self { source: None, fast_only: false };
        #[cfg(target_os = "linux")]
        return Self { notification_capacity: None, command_capacity: None, fast_only: false };
        #[cfg(not(any(windows, target_os = "linux")))]
        return Self {};
    }

    /// A phone subscribed to our characteristic; size by its notifications.
    #[cfg(windows)]
    pub(crate) fn for_client(
        client: windows::Devices::Bluetooth::GenericAttributeProfile::GattSubscribedClient,
    ) -> Self {
        Self { source: Some(platform::Source::Client(client)), fast_only: false }
    }

    /// A BlueZ notification socket whose frame limit is the smallest
    /// capacity any subscriber of the socket negotiated. The bound is
    /// shared state: a subscriber that subscribes or writes after the link
    /// was planned lowers it live, because BlueZ can fan the socket out to
    /// every subscriber.
    #[cfg(target_os = "linux")]
    pub(crate) fn for_notification(bound: std::sync::Arc<std::sync::atomic::AtomicUsize>, ceiling: usize) -> Self {
        Self { notification_capacity: Some((bound, ceiling)), command_capacity: None, fast_only: false }
    }

    pub(crate) fn packet_capacity(&self) -> Option<usize> {
        #[cfg(target_os = "linux")]
        return self
            .notification_capacity
            .as_ref()
            .map(|(bound, ceiling)| bound.load(std::sync::atomic::Ordering::Relaxed).min(*ceiling))
            .or_else(|| self.fast_only.then_some(self.command_capacity.unwrap_or(DEFAULT_COMMAND_PAYLOAD)));
        #[cfg(windows)]
        return match self.source.as_ref() {
            Some(platform::Source::Client(client)) => Some(client.MaxNotificationSize().map(usize::from).unwrap_or(20)),
            _ if self.fast_only => Some(self.source.as_ref().and_then(|s| s.max_payload()).unwrap_or(20)),
            _ => None,
        };
        #[cfg(not(any(windows, target_os = "linux")))]
        None
    }

    /// Byte-stream writers can use long writes; packet-oriented
    /// notification sockets must fit the entire frame in one operation.
    pub(crate) fn accepts_frame(&self, size: usize) -> bool {
        self.packet_capacity().is_none_or(|capacity| size <= capacity)
    }

    /// A packet writer must be able to fragment a supported announce before
    /// it can substitute for an outbound attachment.
    pub(crate) fn accepts_announce(&self) -> bool {
        let size = witchat_protocol::payload_limits::max_frame_bytes(witchat_protocol::MessageType::Announce as u8);
        self.accepts_frame(witchat_protocol::fragment::packet_capacity_for_fragments(size))
    }

    /// Largest payload one unacknowledged write or notification can carry,
    /// once negotiated.
    pub(crate) fn max_write(&self) -> Option<usize> {
        self.packet_capacity().or_else(|| self.stream_limit())
    }

    /// Actual single-command limit, including small negotiated payloads. An
    /// absent measurement is not evidence that a write command can be large.
    pub(crate) fn single_write_capacity(&self) -> Option<usize> {
        #[cfg(windows)]
        return self
            .packet_capacity()
            .or_else(|| self.source.as_ref().and_then(|s| s.max_payload()))
            .or(Some(DEFAULT_COMMAND_PAYLOAD));
        #[cfg(target_os = "linux")]
        return self.packet_capacity().or(self.command_capacity).or(Some(DEFAULT_COMMAND_PAYLOAD));
        #[cfg(not(any(windows, target_os = "linux")))]
        self.packet_capacity()
    }

    /// Preferred stream write size, without another notification-size query.
    pub(crate) fn stream_limit(&self) -> Option<usize> {
        #[cfg(windows)]
        return self.source.as_ref().and_then(|s| s.max_payload()).filter(|n| *n >= NEGOTIATED_MIN);
        #[cfg(target_os = "linux")]
        return self.command_capacity.filter(|n| *n >= NEGOTIATED_MIN);
        #[cfg(not(any(windows, target_os = "linux")))]
        None
    }
}

#[cfg(target_os = "linux")]
async fn bluez_command_capacity(id: &str, service_uuid: uuid::Uuid) -> Option<usize> {
    let (adapter_path, device) = id.rsplit_once('/')?;
    let adapter_name = adapter_path.rsplit('/').next()?;
    let address = device.strip_prefix("dev_")?.replace('_', ":").parse().ok()?;
    let session = bluer::Session::new().await.ok()?;
    let device = session.adapter(adapter_name).ok()?.device(address).ok()?;
    for service in device.services().await.ok()? {
        if service.uuid().await.ok()? != service_uuid {
            continue;
        }
        for characteristic in service.characteristics().await.ok()? {
            if characteristic.uuid().await.ok()? == witchat_protocol::constants::CHARACTERISTIC_UUID {
                return characteristic.mtu().await.ok();
            }
        }
    }
    None
}

pub(crate) fn parse_address(id: &str) -> Option<u64> {
    let hex: String = id.split(':').collect();
    (hex.len() == 12).then(|| u64::from_str_radix(&hex, 16).ok()).flatten()
}

#[cfg(windows)]
mod platform {
    use windows::Devices::Bluetooth::BluetoothLEDevice;
    use windows::Devices::Bluetooth::GenericAttributeProfile::{GattSession, GattSubscribedClient};

    pub(super) enum Source {
        Session { _device: BluetoothLEDevice, session: GattSession },
        Client(GattSubscribedClient),
    }

    impl Source {
        pub(super) fn open(address: u64) -> Option<Self> {
            let device = BluetoothLEDevice::FromBluetoothAddressAsync(address).ok()?.get().ok()?;
            let device_id = device.BluetoothDeviceId().ok()?;
            let session = GattSession::FromDeviceIdAsync(&device_id).ok()?.get().ok()?;
            Some(Self::Session { _device: device, session })
        }

        pub(super) fn max_payload(&self) -> Option<usize> {
            match self {
                Self::Session { session, .. } => session.MaxPduSize().ok().map(|p| usize::from(p).saturating_sub(3)),
                Self::Client(_) => None,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "linux")]
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[cfg(target_os = "linux")]
    use std::sync::Arc;

    #[cfg(target_os = "linux")]
    #[test]
    fn notification_limits_are_strict_even_below_the_stream_threshold() {
        let bound = Arc::new(AtomicUsize::new(64));
        let notification = LinkLimit::for_notification(Arc::clone(&bound), 512);
        assert_eq!(notification.max_write(), Some(64));
        assert!(notification.accepts_frame(64));
        assert!(!notification.accepts_frame(65));
        assert!(LinkLimit::unknown().accepts_frame(65));
        assert!(!LinkLimit::for_notification(Arc::new(AtomicUsize::new(32)), 32).accepts_announce());
        assert!(LinkLimit::for_notification(Arc::new(AtomicUsize::new(100)), 100).accepts_announce());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_subscriber_negotiating_less_lowers_the_notification_bound_live() {
        let bound = Arc::new(AtomicUsize::new(512));
        let notification = LinkLimit::for_notification(Arc::clone(&bound), 512);
        assert!(notification.accepts_frame(300));
        bound.store(180, Ordering::Relaxed);
        assert!(!notification.accepts_frame(300), "a frame above the smallest subscriber must not be sent");
        assert!(notification.accepts_frame(180));
        assert_eq!(notification.max_write(), Some(180));
    }

    #[test]
    fn parses_windows_peripheral_ids() {
        assert_eq!(parse_address("AA:BB:CC:DD:EE:FF"), Some(0xAABB_CCDD_EEFF));
        assert_eq!(parse_address("not-a-mac"), None);
    }
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn healing_cannot_raise_an_existing_socket_above_its_ceiling() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    let bound = Arc::new(AtomicUsize::new(18));
    let limit = LinkLimit::for_notification(bound.clone(), 180);
    bound.store(512, Ordering::Relaxed);
    assert_eq!(limit.packet_capacity(), Some(180));
    assert!(!limit.accepts_frame(200));
}

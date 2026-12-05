//! The native GATT surface behind one link. The OS can retire the objects
//! under these calls at any moment - BlueZ rebuilds the GATT tree when a
//! phone reconnects (a MAC rotation moves it to a new device object) and
//! drops the device object when a link dies; Windows closes WinRT objects
//! whose session went away. The link logic drives these calls through the
//! trait so a simulated OS object lifecycle can exercise recovery paths.

use btleplug::api::{CharPropFlags, Characteristic, Peripheral as _, ValueNotification, WriteType};
use btleplug::platform::Peripheral;
use futures::Stream;
use std::pin::Pin;

pub(crate) type Notifications = Pin<Box<dyn Stream<Item = ValueNotification> + Send>>;

/// A central mesh link needs both a write mode and a receive subscription.
pub(crate) fn supports_duplex(characteristic: &Characteristic) -> bool {
    let properties = characteristic.properties;
    properties.intersects(CharPropFlags::WRITE | CharPropFlags::WRITE_WITHOUT_RESPONSE)
        && properties.intersects(CharPropFlags::NOTIFY | CharPropFlags::INDICATE)
}

/// One link's native operations. Error strings carry the platform error
/// text, since the classifiers in `scan_error` match on it.
#[async_trait::async_trait]
pub(crate) trait NativeGatt: Send + Sync {
    async fn connect(&self) -> Result<(), String>;
    /// One full GATT discovery; returns every characteristic now visible.
    async fn discover(&self) -> Result<Vec<Characteristic>, String>;
    async fn notifications(&self) -> Result<Notifications, String>;
    async fn subscribe(&self, characteristic: &Characteristic) -> Result<(), String>;
    async fn write(&self, characteristic: &Characteristic, data: &[u8], kind: WriteType) -> Result<(), String>;
    async fn disconnect(&self) -> Result<(), String>;
}

/// The real link: a btleplug peripheral whose internal object map
/// `discover` rebuilds.
pub(crate) struct BtleplugGatt {
    peripheral: Peripheral,
}

impl BtleplugGatt {
    pub(crate) fn new(peripheral: Peripheral) -> Self {
        Self { peripheral }
    }
}

#[async_trait::async_trait]
impl NativeGatt for BtleplugGatt {
    async fn connect(&self) -> Result<(), String> {
        self.peripheral.connect().await.map_err(|e| e.to_string())
    }

    async fn discover(&self) -> Result<Vec<Characteristic>, String> {
        self.peripheral.discover_services().await.map_err(|e| e.to_string())?;
        Ok(self.peripheral.characteristics().into_iter().collect())
    }

    async fn notifications(&self) -> Result<Notifications, String> {
        self.peripheral.notifications().await.map_err(|e| e.to_string())
    }

    async fn subscribe(&self, characteristic: &Characteristic) -> Result<(), String> {
        self.peripheral.subscribe(characteristic).await.map_err(|e| e.to_string())
    }

    async fn write(&self, characteristic: &Characteristic, data: &[u8], kind: WriteType) -> Result<(), String> {
        self.peripheral.write(characteristic, data, kind).await.map_err(|e| e.to_string())
    }

    async fn disconnect(&self) -> Result<(), String> {
        self.peripheral.disconnect().await.map_err(|e| e.to_string())
    }
}

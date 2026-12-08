//! BLE transport.
//!
//! Central role uses `btleplug` (Windows / Linux / macOS). The peripheral
//! role (GATT server + advertising) runs on Windows and on Linux through
//! BlueZ, where the adapter supports it; see `peripheral`.

mod admission;
mod attach;
mod backoff;
#[cfg(any(target_os = "linux", test))]
mod bluez_server;
#[cfg(target_os = "linux")]
mod capacity;
pub mod central;
mod denials;
mod gatt_probe;
mod link_limit;
mod native;
mod native_tasks;
pub mod peripheral;
pub mod radio;
pub mod report;
mod scan_error;
mod write_frame;
mod writer;

pub use central::{probe_adapter, BleCentral, BleEvent, LinkHandoff, LinkKey, LinkTarget, ShutdownReport};
pub use peripheral::PeripheralError;
pub use report::{LinkEntry, RadioReport, ScanEntry};

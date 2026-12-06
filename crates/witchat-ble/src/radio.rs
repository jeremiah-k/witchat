//! The Bluetooth radio itself. Windows can keep a phone's connection open
//! after witchat exits, jammed so nothing on it is ever answered; phones
//! then never reappear until the radio is turned off and on. This module
//! does that reset, and reports whether Windows still holds a phone.

use std::time::Duration;

/// Long enough for every connection to drop, as with the settings switch.
const OFF_FOR: Duration = Duration::from_secs(3);

/// Turn Bluetooth off, wait, and turn it back on. Every connection on the
/// PC drops, headphones included; they reconnect on their own.
pub async fn cycle() -> Result<(), String> {
    #[cfg(windows)]
    return tokio::task::spawn_blocking(platform::cycle).await.map_err(|e| e.to_string())?;
    #[cfg(target_os = "linux")]
    return platform::cycle().await;
    #[cfg(not(any(windows, target_os = "linux")))]
    Err("turning Bluetooth off and on is not supported here".into())
}

/// Whether Windows reports a live connection to this device (`AA:BB:..`
/// or `in:AA:BB:..`). None when it cannot tell, or off Windows.
pub fn os_connected(id: &str) -> Option<bool> {
    #[cfg(windows)]
    return platform::os_connected(crate::link_limit::parse_address(id.trim_start_matches("in:"))?);
    #[cfg(not(windows))]
    {
        let _ = id;
        None
    }
}

#[cfg(windows)]
mod platform {
    use super::OFF_FOR;
    use std::time::Duration;
    use windows::Devices::Bluetooth::{BluetoothConnectionStatus, BluetoothLEDevice};
    use windows::Devices::Radios::{Radio, RadioAccessStatus, RadioKind, RadioState};

    const SETTLE: Duration = Duration::from_secs(5);
    const POLL: Duration = Duration::from_millis(100);

    pub(super) fn cycle() -> Result<(), String> {
        let radio = bluetooth_radio()?;
        set(&radio, RadioState::Off)?;
        std::thread::sleep(OFF_FOR);
        set(&radio, RadioState::On)
    }

    fn bluetooth_radio() -> Result<Radio, String> {
        let access = Radio::RequestAccessAsync().and_then(|op| op.get()).map_err(|e| format!("radio access: {e}"))?;
        if access != RadioAccessStatus::Allowed {
            return Err(format!("Windows does not let witchat switch Bluetooth ({access:?})"));
        }
        let radios = Radio::GetRadiosAsync().and_then(|op| op.get()).map_err(|e| format!("list radios: {e}"))?;
        radios
            .into_iter()
            .find(|r| r.Kind().is_ok_and(|k| k == RadioKind::Bluetooth))
            .ok_or_else(|| "no Bluetooth radio".to_string())
    }

    fn set(radio: &Radio, state: RadioState) -> Result<(), String> {
        let access =
            radio.SetStateAsync(state).and_then(|op| op.get()).map_err(|e| format!("switch Bluetooth: {e}"))?;
        if access != RadioAccessStatus::Allowed {
            return Err(format!("Windows refused to switch Bluetooth ({access:?})"));
        }
        let mut waited = Duration::ZERO;
        while waited < SETTLE {
            if radio.State().is_ok_and(|s| s == state) {
                return Ok(());
            }
            std::thread::sleep(POLL);
            waited += POLL;
        }
        Err(format!("Bluetooth did not turn {}", if state == RadioState::On { "on" } else { "off" }))
    }

    pub(super) fn os_connected(address: u64) -> Option<bool> {
        let device = BluetoothLEDevice::FromBluetoothAddressAsync(address).ok()?.get().ok()?;
        let status = device.ConnectionStatus().ok();
        let _ = device.Close();
        status.map(|s| s == BluetoothConnectionStatus::Connected)
    }
}

#[cfg(target_os = "linux")]
mod platform {
    use super::cycle_adapters;
    use super::OFF_FOR;

    pub(super) async fn cycle() -> Result<(), String> {
        let session = bluer::Session::new().await.map_err(|e| format!("BlueZ: {e}"))?;
        let names = session.adapter_names().await.map_err(|e| format!("adapters: {e}"))?;
        let adapters: Vec<bluer::Adapter> = names.iter().filter_map(|name| session.adapter(name).ok()).collect();
        cycle_adapters(&adapters, OFF_FOR, |adapter, on| {
            let adapter = adapter.clone();
            async move { adapter.set_powered(on).await }
        })
        .await
    }
}

/// Power every adapter off, wait, and power it back on. A failure at any
/// step powers every adapter left off back on before the error is
/// returned, so `Ok(())` is evidence for the whole radio and the desktop's
/// recovery record is cleared only then.
#[cfg(any(target_os = "linux", test))]
async fn cycle_adapters<T, E, F, Fut>(adapters: &[T], off_for: Duration, set_powered: F) -> Result<(), String>
where
    F: Fn(&T, bool) -> Fut,
    Fut: std::future::Future<Output = Result<(), E>>,
    E: std::fmt::Display,
{
    async fn power_back_on<T, E, F, Fut>(off: &[&T], set_powered: &F)
    where
        F: Fn(&T, bool) -> Fut,
        Fut: std::future::Future<Output = Result<(), E>>,
    {
        for adapter in off {
            let _ = set_powered(adapter, true).await;
        }
    }

    let mut off: Vec<&T> = Vec::new();
    for adapter in adapters {
        if let Err(err) = set_powered(adapter, false).await {
            power_back_on(&off, &set_powered).await;
            return Err(format!("power off: {err}"));
        }
        off.push(adapter);
    }
    tokio::time::sleep(off_for).await;
    for (index, adapter) in off.iter().enumerate() {
        if let Err(err) = set_powered(adapter, true).await {
            power_back_on(&off[index..], &set_powered).await;
            return Err(format!("power on: {err}"));
        }
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod cycle_tests {
    use super::*;

    /// One fake radio: `(name, the power state it refuses)`.
    fn switched(
        log: &std::rc::Rc<std::cell::RefCell<Vec<(char, bool)>>>,
    ) -> impl Fn(&(char, Option<bool>), bool) -> std::future::Ready<Result<(), String>> {
        let log = std::rc::Rc::clone(log);
        move |radio, on| {
            let (name, refuses) = *radio;
            log.borrow_mut().push((name, on));
            if refuses == Some(on) {
                std::future::ready(Err(format!("{name} refused to turn {}", if on { "on" } else { "off" })))
            } else {
                std::future::ready(Ok(()))
            }
        }
    }

    #[tokio::test]
    async fn every_adapter_cycles_off_then_on() {
        let radios = vec![('a', None), ('b', None)];
        let log = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let result = cycle_adapters(&radios, Duration::ZERO, switched(&log)).await;
        assert!(result.is_ok(), "Ok is evidence for the whole radio");
        assert_eq!(*log.borrow(), [('a', false), ('b', false), ('a', true), ('b', true)]);
    }

    #[tokio::test]
    async fn a_failed_power_off_restores_the_adapters_still_on_and_fails() {
        let radios = vec![('a', None), ('b', Some(false))];
        let log = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let result = cycle_adapters(&radios, Duration::ZERO, switched(&log)).await;
        assert_eq!(result.err().as_deref(), Some("power off: b refused to turn off"));
        assert_eq!(*log.borrow(), [('a', false), ('b', false), ('a', true)], "a goes back on before the error returns");
    }

    #[tokio::test]
    async fn a_failed_power_on_restores_every_adapter_left_off_and_fails() {
        let radios = vec![('a', None), ('b', Some(true))];
        let log = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let result = cycle_adapters(&radios, Duration::ZERO, switched(&log)).await;
        assert_eq!(result.err().as_deref(), Some("power on: b refused to turn on"));
        // The best-effort restore retries the adapter that refused.
        assert_eq!(*log.borrow(), [('a', false), ('b', false), ('a', true), ('b', true), ('b', true)]);
    }
}

//! Map platform BLE errors into retryable radio-down vs hard failure.

pub fn is_retryable_scan_error(err: &str) -> bool {
    let e = err.to_ascii_lowercase();
    e.contains("0x800710df")
        || e.contains("0x8007048f")
        || e.contains("0x80070015")
        || e.contains("not ready")
        || e.contains("not available")
        || e.contains("powered off")
        || e.contains("radio not")
        || e.contains("device is not ready")
}

pub fn is_already_scanning(err: &str) -> bool {
    let e = err.to_ascii_lowercase();
    e.contains("already") && (e.contains("scan") || e.contains("watch"))
}

/// A scan start the backend answered with an error: it processed the request
/// and registered no discovery owner, so nothing of ours needs stopping. A
/// start whose reply never arrived may still have started discovery (the
/// D-Bus reply is the only record of it), and a start rejected because
/// discovery is already running may be our own earlier call, so both stay
/// ambiguous. `dbus-rs` answers a missed reply with "Timeout waiting for
/// reply" and the daemon itself with `org.freedesktop.DBus.Error.NoReply`
/// ("no reply"), which carries neither word; btleplug surfaces backend
/// messages verbatim.
pub fn is_definitive_scan_rejection(err: &str) -> bool {
    let e = err.to_ascii_lowercase();
    !(is_already_scanning(err)
        || e.contains("timeout")
        || e.contains("timed out")
        || e.contains("in progress")
        || e.contains("noreply")
        || e.contains("no reply"))
}

/// BlueZ removed this client's discovery session (for example on power loss).
#[cfg(target_os = "linux")]
pub(crate) fn is_scan_already_stopped(err: &str) -> bool {
    err.to_ascii_lowercase().contains("no discovery started")
}

pub fn explain_scan_error(err: &str) -> String {
    if is_retryable_scan_error(err) {
        format!("{} LitChat will keep retrying.", radio_off_hint())
    } else {
        format!("BLE scan failed: {err}")
    }
}

/// WinRT disposed the object behind an operation (`0x80000013`
/// E_OBJECT_CLOSED, "The object has been closed"): the proxies we hold are
/// dead until the device is rebuilt from the radio, which is different from
/// the phone being gone.
pub fn is_object_closed_error(err: &str) -> bool {
    let e = err.to_ascii_lowercase();
    e.contains("0x80000013") || e.contains("has been closed") || e.contains("object is closed")
}

pub fn is_closed_link_error(err: &str) -> bool {
    let e = err.to_ascii_lowercase();
    is_object_closed_error(err) || e.contains("gattcommunicationstatus(1)") || e.contains("unreachable")
}

/// WinRT cancels in-flight GATT operations when the link renegotiates or the
/// phone briefly drops it (`0x800704C7` "operation was canceled by the user").
pub fn is_transient_write_error(err: &str) -> bool {
    let e = err.to_ascii_lowercase();
    e.contains("0x800704c7") || e.contains("canceled") || e.contains("cancelled")
}

/// BlueZ retired the object behind a cached proxy: a reconnect (a MAC
/// rotation moves the phone to a new device object) or a dropped link removes
/// the GATT subtree, and the call answers `Method "WriteValue" ... on
/// interface "org.bluez.GattCharacteristic1" doesn't exist` or
/// `org.freedesktop.DBus.Error.UnknownObject`. The proxy is dead; the phone
/// may be fine on a new object.
///
/// A stale characteristic or service cannot establish connection release.
/// Retire its writer and let attachment own the next subscription.
pub fn is_stale_object_error(err: &str) -> bool {
    let e = err.to_ascii_lowercase();
    if e.contains("unknownobject") || (e.contains("org.bluez") && e.contains("doesn't exist")) {
        return true;
    }
    if e.contains("characteristic") && e.contains("missing after rediscovery") {
        return true;
    }
    if (e.contains("service with uuid") || e.contains("characteristic with uuid")) && e.contains("not found") {
        return true;
    }
    // btleplug answers a write whose service or characteristic it no longer
    // holds after the OS tore down the GATT subtree with `The operation is
    // not supported: Service not found for write` — no UUID in the message.
    if e.contains("not found for write") {
        return true;
    }
    e.contains("the os retired the gatt objects behind this link")
}

pub fn is_expected_attach_error(err: &str) -> bool {
    let e = err.to_ascii_lowercase();
    e.contains("missing bitchat characteristic") || e.contains("timed out") || e.contains("not connected")
}

pub fn explain_write_error(id: &str, err: &str) -> String {
    if err.to_ascii_lowercase().contains("gattcommunicationstatus(1)") {
        format!("link {id} unreachable (Windows GATT) — reconnecting")
    } else if is_closed_link_error(err) {
        format!("link {id} dropped (GATT session closed) — reconnecting")
    } else {
        format!("write {id}: {err}")
    }
}

pub fn radio_off_hint() -> &'static str {
    #[cfg(windows)]
    {
        "Bluetooth is off or not ready. Turn it on in Settings or the system-tray quick settings."
    }
    #[cfg(not(windows))]
    {
        "Bluetooth is off or not ready. Enable the adapter."
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn winrt_cancel_is_transient_but_unreachable_is_not() {
        assert!(is_transient_write_error(
            "Error { code: HRESULT(0x800704C7), message: \"The operation was canceled by the user.\" }"
        ));
        assert!(!is_transient_write_error("Error { code: HRESULT(0x80650003) }"));
    }

    #[test]
    fn retired_bluez_objects_are_stale_in_both_reported_shapes() {
        // btleplug's Display of the D-Bus write error keeps only the message.
        let write = r#"Method "WriteValue" with signature "aya{sv}" on interface "org.bluez.GattCharacteristic1" doesn't exist"#;
        assert!(is_stale_object_error(write));
        // The writer logs the disconnect result with Debug, which carries the
        // D-Bus error name.
        let disconnect = "D-Bus error: Method \"Disconnect\" with signature \"\" on interface \"org.bluez.Device1\" doesn't exist\n(org.freedesktop.DBus.Error.UnknownObject)";
        assert!(is_stale_object_error(disconnect));
        assert!(is_stale_object_error("org.freedesktop.DBus.Error.UnknownObject"));
    }

    #[test]
    fn rediscovery_and_torn_down_service_verdicts_are_stale_for_any_uuid() {
        // resolve_and_retry could not find the characteristic in the rebuilt
        // GATT tree; the UUID is whatever the link negotiated.
        assert!(is_stale_object_error("characteristic a1b2c3d4-e5f6-4a5b-8c9d-0e1f2a3b4c5d missing after rediscovery"));
        // btleplug answering a write on a service the OS already tore down.
        assert!(is_stale_object_error("Service with UUID f47b5e2d-4a9e-4c5a-9b3f-8e1d2c3a4b5c not found."));
        assert!(is_stale_object_error("Characteristic with UUID f47b5e2d-4a9e-4c5a-9b3f-8e1d2c3a4b5c not found."));
        // resolve_and_retry's terminal verdict after the recovery budget.
        assert!(is_stale_object_error("the OS retired the GATT objects behind this link"));
    }

    #[test]
    fn a_btleplug_write_on_a_torn_down_service_is_stale_without_a_uuid() {
        // btleplug answers a write whose service or characteristic it no
        // longer holds after the OS tore down the GATT subtree; the message
        // carries no UUID.
        assert!(is_stale_object_error("The operation is not supported: Service not found for write"));
        assert!(is_stale_object_error("The operation is not supported: Characteristic not found for write"));
        assert!(!is_stale_object_error("The operation is not supported: Can not subscribe to attribute"));
    }

    #[test]
    fn ordinary_bluez_and_other_errors_are_not_stale_objects() {
        assert!(!is_stale_object_error("org.bluez.Error.NotConnected: Not Connected"));
        assert!(!is_stale_object_error("permission denied"));
        assert!(!is_stale_object_error(
            "Error { code: HRESULT(0x80000013), message: \"The object has been closed.\" }"
        ));
    }

    #[test]
    fn winrt_disposed_objects_are_closed_but_unreachability_is_not() {
        let closed = r#"Error { code: HRESULT(0x80000013), message: "The object has been closed." }"#;
        assert!(is_object_closed_error(closed));
        assert!(is_object_closed_error("GATT session: the object is closed"));
        assert!(!is_object_closed_error("Windows UWP threw error on write: GattCommunicationStatus(1)"));
        assert!(!is_object_closed_error("link unreachable"));
    }

    #[test]
    fn maps_windows_device_not_ready() {
        let raw = r#"Error { code: HRESULT(0x800710DF), message: "The device is not ready for use." }"#;
        assert!(is_retryable_scan_error(raw));
        let msg = explain_scan_error(raw);
        assert!(msg.contains("Bluetooth"));
        assert!(msg.contains("retry"));
        assert!(!msg.contains("HRESULT"));
    }

    #[test]
    fn leaves_unknown_errors_intact() {
        let raw = "permission denied";
        assert!(!is_retryable_scan_error(raw));
        assert!(explain_scan_error(raw).contains("permission denied"));
    }

    #[test]
    fn treats_already_scanning_as_success() {
        assert!(is_already_scanning("Already scanning"));
        assert!(!is_already_scanning("The device is not ready for use."));
    }

    #[test]
    fn a_replied_start_error_is_definitive_but_a_lost_reply_is_not() {
        // BlueZ refusing a powered-off adapter: the daemon processed the
        // call and registered no discovery owner.
        assert!(is_definitive_scan_rejection("Resource temporarily unavailable"));
        assert!(is_definitive_scan_rejection(
            r#"Error { code: HRESULT(0x800710DF), message: "The device is not ready for use." }"#
        ));
        // No verdict: the call may still have started discovery.
        assert!(!is_definitive_scan_rejection("Timeout waiting for reply"));
        assert!(!is_definitive_scan_rejection("start discovery timed out"));
        // A lost D-Bus reply carries neither "timeout" nor "timed out".
        assert!(!is_definitive_scan_rejection("org.freedesktop.DBus.Error.NoReply"));
        assert!(!is_definitive_scan_rejection("StartDiscovery: got no reply"));
        // Someone's discovery is already running, possibly our own earlier
        // attempt.
        assert!(!is_definitive_scan_rejection("Operation already in progress"));
    }

    #[test]
    fn maps_windows_object_closed() {
        let raw = r#"Error { code: HRESULT(0x80000013), message: "The object has been closed." }"#;
        assert!(is_closed_link_error(raw));
        let msg = explain_write_error("aa:bb", raw);
        assert!(msg.contains("reconnect"));
        assert!(!msg.contains("HRESULT"));
    }

    #[test]
    fn maps_gatt_unreachable() {
        let raw = "Windows UWP threw error on write: GattCommunicationStatus(1)";
        assert!(is_closed_link_error(raw));
        assert!(explain_write_error("50:c3", raw).contains("unreachable"));
        assert!(is_expected_attach_error("48:C1 missing bitchat characteristic"));
    }
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn definitive_stop_evidence_is_not_a_generic_radio_error() {
    assert!(is_scan_already_stopped("org.bluez.Error.Failed: No discovery started"));
    assert!(!is_scan_already_stopped("org.bluez.Error.NotReady"));
    assert!(!is_scan_already_stopped("Timeout waiting for reply"));
    assert!(!is_definitive_scan_rejection("Already scanning"));
}

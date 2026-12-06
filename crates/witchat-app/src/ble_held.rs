//! Phones Windows still held connected when witchat last quit. Those
//! leftover connections keep phones from reconnecting properly, so the next
//! start checks them before advertising and offers "reset Bluetooth" at once
//! instead of after attach timeouts.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

const FILE: &str = "ble-held.txt";

pub const HINT: &str = "Bluetooth on this PC still holds a connection from the last witchat, so phones may not \
                        reconnect properly. Press \"reset Bluetooth\" to turn it off and on and restart witchat.";

fn path() -> Option<PathBuf> {
    crate::app_dirs::data_local_dir().map(|d| d.join(FILE))
}

/// The archived bytes of a replaced damaged record, under a fixed sibling
/// name so later censuses can find them. A record replaced while damaged
/// keeps this archive: the line the damage hid was never queried, so every
/// later census stays incomplete until a radio cycle — which drops every
/// connection — clears it with the record.
fn damaged_archive_path(path: &Path) -> PathBuf {
    path.with_extension("damaged")
}

/// Remember the phones still held at exit; an empty list clears the file.
/// An empty list also clears the damaged-record archive: it is only written
/// with an empty list by the radio-cycle reset, whose adapter off/on drops
/// every connection the archive's hidden line could still hold.
pub fn save(phones: &[String]) {
    let Some(path) = path() else { return };
    save_at(&path, phones);
}

fn save_at(path: &Path, phones: &[String]) {
    if let Err(err) = save_to(path, phones) {
        tracing::warn!(%err, "could not record Bluetooth connections held at exit");
    }
    if phones.is_empty() {
        // Nothing else clears the archive: a complete census of the readable
        // record says nothing about the line the damage hid.
        if let Err(err) = fs::remove_file(damaged_archive_path(path)) {
            if err.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(%err, "could not clear the archived damaged record");
            }
        }
    }
}

fn save_to(path: &Path, phones: &[String]) -> std::io::Result<()> {
    if phones.is_empty() {
        return match fs::remove_file(path) {
            Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(err),
            _ => Ok(()),
        };
    }
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension(format!("{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| {
        let mut file = fs::OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        file.write_all(phones.join("\n").as_bytes())?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

/// Include persisted peers in the same scoped census used for this run.
pub async fn shutdown(central: &witchat_ble::BleCentral) -> witchat_ble::ShutdownReport {
    let Some(path) = path() else { return central.shutdown(Vec::new()).await };
    match load_candidates(&path) {
        Ok((phones, damaged)) => {
            let mut report = central.shutdown(phones).await;
            // A damaged record hid some of its lines from this census, so
            // the OS state is not fully known and the record stays.
            if damaged {
                report.os_held_links_known = false;
            }
            report
        }
        Err(err) => {
            tracing::warn!(%err, "could not load saved Bluetooth peers for the shutdown census");
            let mut report = central.shutdown(Vec::new()).await;
            report.os_held_links_known = false;
            report
        }
    }
}

/// A partial census updates only addresses with conclusive observations.
pub fn save_report(report: &witchat_ble::ShutdownReport) {
    let Some(path) = path() else { return };
    if let Err(err) = save_report_to(&path, report) {
        tracing::warn!(%err, "could not record Bluetooth connections held at exit");
    }
}

fn save_report_to(path: &Path, report: &witchat_ble::ShutdownReport) -> std::io::Result<()> {
    // Unknown observations are neither held nor confirmed disconnected:
    // they stay recorded so the next census re-queries them.
    if report.os_held_links_known {
        let mut phones = report.os_held_links.clone();
        phones.extend(report.os_unknown_links.iter().cloned());
        phones.sort_unstable();
        phones.dedup();
        return save_to(path, &phones);
    }
    let conclusive = !report.os_held_links.is_empty()
        || !report.os_disconnected_links.is_empty()
        || !report.os_unknown_links.is_empty();
    let mut phones = match load_from(path) {
        Ok(phones) => phones,
        Err(err) if err.kind() == std::io::ErrorKind::InvalidData => {
            // Preserve the damaged evidence before replacing the active
            // record. The fixed-name archive doubles as an incompleteness
            // marker later censuses read: the hidden line was never queried.
            if !conclusive {
                return Ok(());
            }
            let damaged = fs::read(path)?;
            let archive = damaged_archive_path(path);
            let mut file = match fs::OpenOptions::new().write(true).create_new(true).open(&archive) {
                Ok(file) => file,
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(path.with_extension(format!("damaged-{}", uuid::Uuid::new_v4())))?,
                Err(err) => return Err(err),
            };
            file.write_all(&damaged)?;
            file.sync_all()?;
            readable_addresses(&damaged)
        }
        Err(err) => return Err(err),
    };
    phones.retain(|phone| !report.os_disconnected_links.iter().any(|id| phone.eq_ignore_ascii_case(id)));
    phones.extend(report.os_held_links.iter().cloned());
    phones.extend(report.os_unknown_links.iter().cloned());
    phones.sort_unstable();
    phones.dedup();
    save_to(path, &phones)
}

/// An address the OS census can query: six colon-separated two-digit hex octets.
fn is_readable_address(line: &str) -> bool {
    let mut octets = line.split(':');
    (0..6)
        .all(|_| octets.next().is_some_and(|part| part.len() == 2 && part.bytes().all(|byte| byte.is_ascii_hexdigit())))
        && octets.next().is_none()
}

fn readable_addresses(bytes: &[u8]) -> Vec<String> {
    bytes
        .split(|byte| *byte == b'\n')
        .filter_map(|line| std::str::from_utf8(line).ok())
        .map(str::trim)
        .filter(|line| is_readable_address(line))
        .map(str::to_string)
        .collect()
}

/// The peers a record offers the census: well-formed addresses only. Any
/// other text is not a peer — the OS would answer unknown for it on every
/// census, so admitting it would keep the held-link evidence incomplete
/// forever while the record keeps reseeding it.
fn parse_addresses(text: &str) -> Vec<String> {
    text.lines().map(str::trim).filter(|l| !l.is_empty() && is_readable_address(l)).map(str::to_string).collect()
}

fn load_from(path: &Path) -> std::io::Result<Vec<String>> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(parse_addresses(&text)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

/// The saved peers worth an OS query, plus whether any record hid lines from
/// the census: a damaged record contributes its readable addresses, and a
/// replaced damaged record keeps its fixed-name archive, so its hidden line
/// keeps every later census incomplete until a radio cycle clears it.
fn load_candidates(path: &Path) -> std::io::Result<(Vec<String>, bool)> {
    let archived = damaged_archive_path(path).try_exists().unwrap_or(true);
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), archived)),
        Err(err) => return Err(err),
    };
    match String::from_utf8(bytes) {
        Ok(text) => Ok((parse_addresses(&text), archived)),
        Err(err) => Ok((readable_addresses(err.as_bytes()), true)),
    }
}

/// The recorded phones Windows still reports connected right now. Unknown
/// observations stay recorded until a later census or successful radio cycle.
pub async fn still_held() -> Vec<String> {
    let Some(path) = path() else { return Vec::new() };
    let (phones, damaged) = match load_candidates(&path) {
        Ok(candidates) => candidates,
        Err(err) => {
            tracing::warn!(%err, "could not read recorded Bluetooth connections");
            return Vec::new();
        }
    };
    if phones.is_empty() {
        return phones;
    }
    tokio::task::spawn_blocking(move || {
        let mut held = Vec::new();
        let mut retained = Vec::new();
        let original_count = phones.len();
        for phone in phones {
            match witchat_ble::radio::os_connected(&phone) {
                Some(true) => {
                    held.push(phone.clone());
                    retained.push(phone);
                }
                Some(false) => {}
                None => retained.push(phone),
            }
        }
        // A damaged record keeps its bytes: the readable subset was probed,
        // but the damaged line is still unconfirmed evidence.
        if !damaged && retained.len() != original_count {
            if let Err(err) = save_to(&path, &retained) {
                tracing::warn!(%err, "could not update recorded Bluetooth connections");
            }
        }
        held
    })
    .await
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_damaged_record_offers_its_readable_addresses_to_the_os_census() {
        let dir = std::env::temp_dir().join(format!("witchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        fs::write(&path, b"11:22:33:44:55:66\n\xff\nAA:BB:CC:DD:EE:FF").unwrap();
        let (phones, damaged) = load_candidates(&path).unwrap();
        assert!(damaged);
        assert_eq!(phones, ["11:22:33:44:55:66", "AA:BB:CC:DD:EE:FF"]);
        let (phones, damaged) = load_candidates(&dir.join("absent")).unwrap();
        assert!(!damaged);
        assert!(phones.is_empty());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn invalid_address_text_stays_out_of_the_os_census() {
        let dir = std::env::temp_dir().join(format!("witchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        fs::write(&path, b"not-a-mac\n11:22:33:44:55:66\nAA:BB:CC:DD:EE:FF").unwrap();
        let (phones, damaged) = load_candidates(&path).unwrap();
        assert!(!damaged);
        assert_eq!(phones, ["11:22:33:44:55:66", "AA:BB:CC:DD:EE:FF"]);
        let report = witchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: vec!["22:33:44:55:66:77".into()],
            os_disconnected_links: Vec::new(),
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_from(&path).unwrap(), ["11:22:33:44:55:66", "22:33:44:55:66:77", "AA:BB:CC:DD:EE:FF"]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn incomplete_census_removes_only_confirmed_disconnections() {
        let dir = std::env::temp_dir().join(format!("witchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        save_to(&path, &["11:22:33:44:55:66".into(), "AA:BB:CC:DD:EE:FF".into()]).unwrap();
        let report = witchat_ble::ShutdownReport {
            radio_released: true,
            os_held_links: Vec::new(),
            os_disconnected_links: vec!["11:22:33:44:55:66".into()],
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_from(&path).unwrap(), ["AA:BB:CC:DD:EE:FF"]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn malformed_record_is_preserved_when_new_held_phones_are_confirmed() {
        let dir = std::env::temp_dir().join(format!("witchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        let original = b"11:22:33:44:55:66\n\xff\n";
        fs::write(&path, original).unwrap();
        let mut report = witchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: Vec::new(),
            os_disconnected_links: Vec::new(),
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(fs::read(&path).unwrap(), original);
        report.os_held_links.push("AA:BB:CC:DD:EE:FF".into());
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_from(&path).unwrap(), ["11:22:33:44:55:66", "AA:BB:CC:DD:EE:FF"]);
        let damaged = fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .find(|entry| entry.path().extension().is_some_and(|ext| ext == "damaged"))
            .unwrap();
        assert_eq!(fs::read(damaged.path()).unwrap(), original);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_replaced_damaged_record_keeps_later_censuses_incomplete_until_a_radio_cycle() {
        let dir = std::env::temp_dir().join(format!("witchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        fs::write(&path, b"11:22:33:44:55:66\n\xff\n").unwrap();
        let report = witchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: vec!["AA:BB:CC:DD:EE:FF".into()],
            os_disconnected_links: Vec::new(),
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_from(&path).unwrap(), ["11:22:33:44:55:66", "AA:BB:CC:DD:EE:FF"]);
        // The replacement keeps the damaged bytes under the fixed archive
        // name, and the hidden line keeps later censuses incomplete even
        // though the active record itself is readable.
        assert!(damaged_archive_path(&path).exists());
        let (phones, damaged) = load_candidates(&path).unwrap();
        assert!(damaged, "the hidden line keeps the census incomplete");
        assert_eq!(phones, ["11:22:33:44:55:66", "AA:BB:CC:DD:EE:FF"]);
        // A complete census of the readable record is not evidence about the
        // hidden line: it clears the active record but not the archive.
        save_report_to(
            &path,
            &witchat_ble::ShutdownReport {
                radio_released: true,
                os_held_links: Vec::new(),
                os_disconnected_links: Vec::new(),
                os_unknown_links: Vec::new(),
                os_held_links_known: true,
            },
        )
        .unwrap();
        assert!(!path.exists());
        assert!(damaged_archive_path(&path).exists(), "a complete census is not evidence about the hidden line");
        // The radio-cycle reset drops every connection, so it clears both.
        save_at(&path, &[]);
        assert!(!path.exists());
        assert!(!damaged_archive_path(&path).exists(), "a radio cycle clears the archive");
        let (phones, damaged) = load_candidates(&path).unwrap();
        assert!(!damaged && phones.is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn incomplete_census_preserves_held_phones_until_confirmed_clear() {
        let dir = std::env::temp_dir().join(format!("witchat-ble-held-{}", std::process::id()));
        let path = dir.join(FILE);
        save_to(&path, &["AA:BB:CC:DD:EE:FF".into(), "11:22:33:44:55:66".into()]).unwrap();
        let report = witchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: vec!["22:33:44:55:66:77".into()],
            os_disconnected_links: Vec::new(),
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_from(&path).unwrap(), ["11:22:33:44:55:66", "22:33:44:55:66:77", "AA:BB:CC:DD:EE:FF"]);
        save_report_to(
            &path,
            &witchat_ble::ShutdownReport {
                radio_released: true,
                os_held_links: Vec::new(),
                os_disconnected_links: Vec::new(),
                os_unknown_links: Vec::new(),
                os_held_links_known: true,
            },
        )
        .unwrap();
        assert!(!path.exists());
        save_to(&path, &[]).unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn unknown_observations_stay_recorded_and_out_of_the_held_set() {
        let dir = std::env::temp_dir().join(format!("witchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        save_to(&path, &["11:22:33:44:55:66".into()]).unwrap();
        let report = witchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: vec!["AA:BB:CC:DD:EE:FF".into()],
            os_disconnected_links: Vec::new(),
            os_unknown_links: vec!["11:22:33:44:55:66".into()],
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_from(&path).unwrap(), ["11:22:33:44:55:66", "AA:BB:CC:DD:EE:FF"]);
        fs::remove_dir_all(&dir).unwrap();
    }
}

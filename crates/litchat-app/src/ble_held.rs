//! Bluetooth recovery evidence from the last desktop run. Recorded phones
//! are queried before advertising; an incomplete address census also offers
//! a reset, even when no phone address could be recorded.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

const FILE: &str = "ble-held.txt";

pub const HINT: &str =
    "Bluetooth on this PC still holds a connection from the last LitChat session, so phones may not \
                        reconnect properly. Press \"reset Bluetooth\" to turn it off and on and restart litchat.";

pub const INCOMPLETE_HINT: &str = "The last LitChat Bluetooth census was incomplete. Connections may still be held. \
                                   Press \"reset Bluetooth\" to clear that uncertainty and restart litchat.";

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

/// An incomplete census leaves evidence even without a named candidate.
fn incomplete_path(path: &Path) -> PathBuf {
    path.with_extension("incomplete")
}

fn mark_incomplete(path: &Path) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    match fs::OpenOptions::new().write(true).create_new(true).open(incomplete_path(path)) {
        Ok(mut file) => {
            file.write_all(b"Bluetooth address census incomplete\n")?;
            file.sync_all()
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(err) => Err(err),
    }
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
        for marker in [damaged_archive_path(path), incomplete_path(path)] {
            if let Err(err) = fs::remove_file(marker) {
                if err.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(%err, "could not clear Bluetooth census evidence");
                }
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
pub async fn shutdown(central: &litchat_ble::BleCentral) -> litchat_ble::ShutdownReport {
    let Some(path) = path() else { return central.shutdown(Vec::new()).await };
    match load_candidates(&path) {
        Ok((phones, incomplete)) => {
            let mut report = central.shutdown(phones).await;
            // An older census hid addresses from this one, so even a
            // successful query of every named peer cannot establish completeness.
            if incomplete {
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
pub fn save_report(report: &litchat_ble::ShutdownReport) {
    let Some(path) = path() else { return };
    if let Err(err) = save_report_to(&path, report) {
        tracing::warn!(%err, "could not record Bluetooth connections held at exit");
    }
}

fn save_report_to(path: &Path, report: &litchat_ble::ShutdownReport) -> std::io::Result<()> {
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
    // The global completeness flag also covers peers that could not be
    // named. A later query of the recorded addresses cannot resolve them.
    // Only a confirmed radio cycle clears this evidence.
    mark_incomplete(path)?;
    let mut phones = match load_record(path) {
        Ok((phones, truncated)) => {
            if truncated {
                // A legacy direct write stopped mid-address: the readable
                // subset hides that line, so archive the record before
                // replacing it. Without conclusive observations this run
                // cannot say anything about the record, so it stays.
                if !conclusive {
                    return Ok(());
                }
                archive_damaged(path, &fs::read(path)?)?;
            }
            phones
        }
        Err(err) if err.kind() == std::io::ErrorKind::InvalidData => {
            // Preserve the damaged evidence before replacing the active
            // record. The fixed-name archive doubles as an incompleteness
            // marker later censuses read: the hidden line was never queried.
            if !conclusive {
                return Ok(());
            }
            let damaged = fs::read(path)?;
            archive_damaged(path, &damaged)?;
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

/// Archive the damaged record before the active file is replaced, under the
/// fixed sibling name so later censuses can find them. Only the archive
/// this attempt created is dropped when writing or syncing fails: it was
/// opened with `create_new`, so removing it cannot touch an older archive.
fn archive_damaged(path: &Path, damaged: &[u8]) -> std::io::Result<()> {
    let mut archive_path = damaged_archive_path(path);
    let opened = fs::OpenOptions::new().write(true).create_new(true).open(&archive_path);
    let mut file = match opened {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            archive_path = path.with_extension(format!("damaged-{}", uuid::Uuid::new_v4()));
            fs::OpenOptions::new().write(true).create_new(true).open(&archive_path)?
        }
        Err(err) => return Err(err),
    };
    let written = file.write_all(damaged).and_then(|_| file.sync_all());
    if let Err(err) = written {
        let _ = fs::remove_file(&archive_path);
        return Err(err);
    }
    Ok(())
}

/// An address the OS census can query: six colon-separated two-digit hex octets.
fn is_readable_address(line: &str) -> bool {
    let mut octets = line.split(':');
    (0..6)
        .all(|_| octets.next().is_some_and(|part| part.len() == 2 && part.bytes().all(|byte| byte.is_ascii_hexdigit())))
        && octets.next().is_none()
}

/// A legacy direct write that stopped mid-address: colon-separated hex
/// octet prefixes, fewer than six octets or a partial last octet. A stop
/// at a colon separator leaves an empty last part behind one to five
/// complete octets, which is the same damage. That tail is evidence the
/// census must not silently drop, while unrelated text (no hex-octet
/// shape at all) keeps today's behavior.
fn is_truncated_address(line: &str) -> bool {
    let parts: Vec<&str> = line.split(':').collect();
    let complete = |part: &str| part.len() == 2 && part.bytes().all(|byte| byte.is_ascii_hexdigit());
    if let Some((last, prefix)) = parts.split_last() {
        if last.is_empty() {
            return (1..=5).contains(&prefix.len()) && prefix.iter().all(|part| complete(part));
        }
    }
    let shaped = !parts.is_empty()
        && parts.iter().all(|part| (1..=2).contains(&part.len()) && part.bytes().all(|byte| byte.is_ascii_hexdigit()));
    shaped && (parts.len() < 6 || parts.last().is_some_and(|last| last.len() < 2))
}

/// The readable addresses in a record, plus whether the record holds a
/// truncated address-shaped tail.
fn parse_record(text: &str) -> (Vec<String>, bool) {
    let mut phones = Vec::new();
    let mut truncated = false;
    for line in text.lines().map(str::trim).filter(|line| !line.is_empty()) {
        if is_readable_address(line) {
            phones.push(line.to_string());
        } else if is_truncated_address(line) {
            truncated = true;
        }
    }
    (phones, truncated)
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

/// The readable addresses in the record at `path`, plus whether the record
/// carries damage its readable subset hides (a truncated address tail).
fn load_record(path: &Path) -> std::io::Result<(Vec<String>, bool)> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(parse_record(&text)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok((Vec::new(), false)),
        Err(err) => Err(err),
    }
}

/// The saved peers worth an OS query, plus whether any record hid lines from
/// the census. A damaged record contributes its readable addresses; its
/// archive or an unnamed-census marker keeps later censuses incomplete
/// until a radio cycle clears the evidence.
fn load_candidates(path: &Path) -> std::io::Result<(Vec<String>, bool)> {
    let archived =
        damaged_archive_path(path).try_exists().unwrap_or(true) || incomplete_path(path).try_exists().unwrap_or(true);
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), archived)),
        Err(err) => return Err(err),
    };
    match String::from_utf8(bytes) {
        Ok(text) => {
            let (phones, truncated) = parse_record(&text);
            Ok((phones, truncated || archived))
        }
        Err(err) => Ok((readable_addresses(err.as_bytes()), true)),
    }
}

/// Confirmed held phones, and whether the previous census or a new query
/// left uncertainty. Unknown observations remain recorded until resolved.
pub async fn still_held() -> (Vec<String>, bool) {
    let Some(path) = path() else { return (Vec::new(), false) };
    let (phones, incomplete) = match load_candidates(&path) {
        Ok(candidates) => candidates,
        Err(err) => {
            tracing::warn!(%err, "could not read recorded Bluetooth connections");
            return (Vec::new(), true);
        }
    };
    if phones.is_empty() {
        return (phones, incomplete);
    }
    tokio::task::spawn_blocking(move || {
        let mut held = Vec::new();
        let preserve_record = load_record(&path).map_or(true, |(_, truncated)| truncated);
        let mut incomplete = incomplete;
        let mut retained = Vec::new();
        let original_count = phones.len();
        for phone in phones {
            match litchat_ble::radio::os_connected(&phone) {
                Some(true) => {
                    held.push(phone.clone());
                    retained.push(phone);
                }
                Some(false) => {}
                None => {
                    incomplete = true;
                    retained.push(phone);
                }
            }
        }
        // A damaged record keeps its bytes: the readable subset was probed,
        // but the damaged line is still unconfirmed evidence.
        if !preserve_record && retained.len() != original_count {
            if let Err(err) = save_to(&path, &retained) {
                tracing::warn!(%err, "could not update recorded Bluetooth connections");
            }
        }
        (held, incomplete)
    })
    .await
    .unwrap_or_else(|_| (Vec::new(), true))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unnamed_incomplete_census_survives_until_radio_reset() {
        let dir = std::env::temp_dir().join(format!("litchat-ble-held-{}", uuid::Uuid::new_v4()));
        let path = dir.join(FILE);
        let mut report = litchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: Vec::new(),
            os_disconnected_links: Vec::new(),
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert!(incomplete_path(&path).exists());
        assert_eq!(load_candidates(&path).unwrap(), (Vec::new(), true));
        report.os_held_links_known = true;
        report.radio_released = true;
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_candidates(&path).unwrap(), (Vec::new(), true));
        save_at(&path, &[]);
        assert_eq!(load_candidates(&path).unwrap(), (Vec::new(), false));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_damaged_record_offers_its_readable_addresses_to_the_os_census() {
        let dir = std::env::temp_dir().join(format!("litchat-ble-held-{}", uuid::Uuid::new_v4()));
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
        let dir = std::env::temp_dir().join(format!("litchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        fs::write(&path, b"not-a-mac\n11:22:33:44:55:66\nAA:BB:CC:DD:EE:FF").unwrap();
        let (phones, damaged) = load_candidates(&path).unwrap();
        assert!(!damaged);
        assert_eq!(phones, ["11:22:33:44:55:66", "AA:BB:CC:DD:EE:FF"]);
        let report = litchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: vec!["22:33:44:55:66:77".into()],
            os_disconnected_links: Vec::new(),
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_record(&path).unwrap().0, ["11:22:33:44:55:66", "22:33:44:55:66:77", "AA:BB:CC:DD:EE:FF"]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn incomplete_census_removes_only_confirmed_disconnections() {
        let dir = std::env::temp_dir().join(format!("litchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        save_to(&path, &["11:22:33:44:55:66".into(), "AA:BB:CC:DD:EE:FF".into()]).unwrap();
        let report = litchat_ble::ShutdownReport {
            radio_released: true,
            os_held_links: Vec::new(),
            os_disconnected_links: vec!["11:22:33:44:55:66".into()],
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_candidates(&path).unwrap(), (vec!["AA:BB:CC:DD:EE:FF".into()], true));
        let mut report = report;
        report.os_disconnected_links.push("AA:BB:CC:DD:EE:FF".into());
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_candidates(&path).unwrap(), (Vec::new(), true));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn malformed_record_is_preserved_when_new_held_phones_are_confirmed() {
        let dir = std::env::temp_dir().join(format!("litchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        let original = b"11:22:33:44:55:66\n\xff\n";
        fs::write(&path, original).unwrap();
        let mut report = litchat_ble::ShutdownReport {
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
        assert_eq!(load_record(&path).unwrap().0, ["11:22:33:44:55:66", "AA:BB:CC:DD:EE:FF"]);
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
        let dir = std::env::temp_dir().join(format!("litchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        fs::write(&path, b"11:22:33:44:55:66\n\xff\n").unwrap();
        let report = litchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: vec!["AA:BB:CC:DD:EE:FF".into()],
            os_disconnected_links: Vec::new(),
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_record(&path).unwrap().0, ["11:22:33:44:55:66", "AA:BB:CC:DD:EE:FF"]);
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
            &litchat_ble::ShutdownReport {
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
        let dir = std::env::temp_dir().join(format!("litchat-ble-held-{}", std::process::id()));
        let path = dir.join(FILE);
        save_to(&path, &["AA:BB:CC:DD:EE:FF".into(), "11:22:33:44:55:66".into()]).unwrap();
        let report = litchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: vec!["22:33:44:55:66:77".into()],
            os_disconnected_links: Vec::new(),
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_record(&path).unwrap().0, ["11:22:33:44:55:66", "22:33:44:55:66:77", "AA:BB:CC:DD:EE:FF"]);
        save_report_to(
            &path,
            &litchat_ble::ShutdownReport {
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
    fn a_truncated_address_tail_is_damage_the_record_keeps() {
        let dir = std::env::temp_dir().join(format!("litchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        let original = b"11:22:33:44:55:66\n11:22:33:44:55:6";
        fs::write(&path, original).unwrap();
        let (phones, damaged) = load_candidates(&path).unwrap();
        assert!(damaged, "a legacy write that stopped mid-address is damage");
        assert_eq!(phones, ["11:22:33:44:55:66"], "the truncated tail stays out of the OS query");
        // Replacing the record archives the tail instead of deleting it.
        let report = litchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: vec!["AA:BB:CC:DD:EE:FF".into()],
            os_disconnected_links: Vec::new(),
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(fs::read(damaged_archive_path(&path)).unwrap(), original);
        assert_eq!(load_record(&path).unwrap().0, ["11:22:33:44:55:66", "AA:BB:CC:DD:EE:FF"]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn unrelated_text_is_not_record_damage() {
        let dir = std::env::temp_dir().join(format!("litchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        fs::write(&path, b"not-a-mac\n11:22:33:44:55:66:77:88\n11:22:33:44:55:66").unwrap();
        let (phones, damaged) = load_candidates(&path).unwrap();
        assert!(!damaged, "text without an address shape is not truncation damage");
        assert_eq!(phones, ["11:22:33:44:55:66"]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_trailing_colon_after_complete_octets_is_damage_the_record_keeps() {
        // A legacy direct write can stop at a colon separator, leaving an
        // empty last part: every complete-octet prefix up to five octets is
        // a truncated address, while an empty part anywhere else, unrelated
        // text and overlong shapes keep today's behaviour.
        for line in ["AA:", "AA:BB:", "11:22:33:44:55:"] {
            assert!(is_truncated_address(line), "{line}");
        }
        for line in ["AA::BB", "not-a-mac", "11:22:33:44:55:66:77:88", "11:22:33:44:55:66:", "A:"] {
            assert!(!is_truncated_address(line), "{line}");
        }
        let dir = std::env::temp_dir().join(format!("litchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        let original = b"11:22:33:44:55:66\nAA:BB:";
        fs::write(&path, original).unwrap();
        let (phones, damaged) = load_candidates(&path).unwrap();
        assert!(damaged, "the trailing-colon tail keeps the census incomplete");
        assert_eq!(phones, ["11:22:33:44:55:66"], "the tail stays out of the OS query list");
        // Replacing the record archives the tail instead of deleting it.
        let report = litchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: vec!["AA:BB:CC:DD:EE:FF".into()],
            os_disconnected_links: Vec::new(),
            os_unknown_links: Vec::new(),
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(fs::read(damaged_archive_path(&path)).unwrap(), original);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn unknown_observations_stay_recorded_and_out_of_the_held_set() {
        let dir = std::env::temp_dir().join(format!("litchat-ble-held-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE);
        save_to(&path, &["11:22:33:44:55:66".into()]).unwrap();
        let report = litchat_ble::ShutdownReport {
            radio_released: false,
            os_held_links: vec!["AA:BB:CC:DD:EE:FF".into()],
            os_disconnected_links: Vec::new(),
            os_unknown_links: vec!["11:22:33:44:55:66".into()],
            os_held_links_known: false,
        };
        save_report_to(&path, &report).unwrap();
        assert_eq!(load_record(&path).unwrap().0, ["11:22:33:44:55:66", "AA:BB:CC:DD:EE:FF"]);
        fs::remove_dir_all(&dir).unwrap();
    }
}

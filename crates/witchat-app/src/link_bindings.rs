//! Which mesh peer each Bluetooth link reaches (iOS `BLELinkBindings`). A
//! link is bound when the peer's own signed announce arrives on it. Phones
//! rotate their Bluetooth address and Windows treats each address as a new
//! device, so one phone can collect several outbound links that all carry
//! the same traffic; the newest is kept and older ones are retired. A phone
//! connected in to us is left alone: we cannot drop it, and iOS also keeps
//! one link per role.

use std::collections::HashMap;
use std::time::Instant;

struct Link {
    up_at: Instant,
    generation: Option<u64>,
    peer: Option<String>,
}

#[derive(Default)]
pub struct LinkBindings {
    links: HashMap<String, Link>,
}

/// A live link as the fanout planner sees it.
#[derive(Debug, Clone, Copy)]
pub struct LinkView<'a> {
    pub id: &'a str,
    pub peer: Option<&'a str>,
    pub up_at: Instant,
}

impl LinkView<'_> {
    /// A phone subscribed to our GATT server, rather than one we write to.
    pub fn inbound(&self) -> bool {
        self.id.starts_with("in:")
    }
}

impl LinkBindings {
    #[cfg(test)]
    pub fn up(&mut self, link: &str, now: Instant) {
        self.links.insert(link.to_string(), Link { up_at: now, generation: None, peer: None });
    }

    /// Reconcile an authoritative writer snapshot. An address reused by a
    /// new generation must relearn its peer, even if no down event survived.
    pub fn observe(&mut self, key: &witchat_ble::LinkKey, since: Instant) -> bool {
        if self.links.get(&key.id).is_some_and(|link| link.generation == Some(key.generation)) {
            return false;
        }
        self.links.insert(key.id.clone(), Link { up_at: since, generation: Some(key.generation), peer: None });
        true
    }

    /// Reconcile an authoritative writer snapshot. An address reused by a
    /// new generation must relearn its peer, even if no down event survived.
    /// Returns the ids whose writer changed (a new id or a new generation)
    /// and whether any live link disappeared.
    pub fn reconcile(&mut self, known: &[(witchat_ble::LinkKey, Instant)]) -> (Vec<String>, bool) {
        let previous = self.links.len();
        self.links.retain(|id, _| known.iter().any(|(key, _)| key.id == *id));
        let removed = self.links.len() != previous;
        let mut settled = Vec::new();
        for (key, since) in known {
            if self.observe(key, *since) {
                settled.push(key.id.clone());
            }
        }
        (settled, removed)
    }

    pub fn key(&self, id: &str) -> Option<witchat_ble::LinkKey> {
        Some(witchat_ble::LinkKey { id: id.to_string(), generation: self.links.get(id)?.generation? })
    }

    /// Whether any live writer for `id` is in the reconciled table.
    pub fn holds(&self, id: &str) -> bool {
        self.links.contains_key(id)
    }

    #[cfg(test)]
    pub fn down(&mut self, link: &str) {
        self.links.remove(link);
    }

    /// Bind `link` to `peer`; returns outbound links to retire because a
    /// newer outbound link reaches the same peer. A phone may write to our
    /// GATT server without subscribing: no link comes up or goes down for
    /// it, so frames on links we never saw come up bind nothing.
    pub fn bind(&mut self, link: &str, peer: &str) -> Vec<String> {
        let Some(entry) = self.links.get_mut(link) else { return Vec::new() };
        if entry.generation.is_some() && entry.peer.as_deref().is_some_and(|bound| bound != peer) {
            return Vec::new();
        }
        entry.peer = Some(peer.to_string());
        let mut outbound: Vec<(&String, Instant)> = self
            .links
            .iter()
            .filter(|(id, l)| !id.starts_with("in:") && l.peer.as_deref() == Some(peer))
            .map(|(id, l)| (id, l.up_at))
            .collect();
        if outbound.len() < 2 {
            return Vec::new();
        }
        outbound.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        // Equal ages cannot establish which replacement is newer.
        let newest = outbound[0].1;
        outbound.into_iter().filter(|(_, at)| *at < newest).map(|(id, _)| id.clone()).collect()
    }

    /// Associate an announce with its writer generation before choosing retirement pairs.
    pub fn bind_current(
        &mut self,
        id: &str,
        generation: u64,
        peer: &str,
    ) -> Vec<(witchat_ble::LinkKey, witchat_ble::LinkKey)> {
        let Some(entry) = self.links.get_mut(id) else { return Vec::new() };
        if entry.generation.is_some_and(|current| current != generation) {
            return Vec::new();
        }
        entry.generation = Some(generation);
        if entry.peer.as_deref().is_some_and(|previous| previous != peer) {
            // Several phones can write through one BlueZ socket, so a
            // second peer's announce there does not prove the first left:
            // the first binding stays.
            if crate::fanout::possibly_shared(id) {
                return Vec::new();
            }
            // A dedicated writer reaches exactly one phone, and the router
            // verified the announce is that link's own: the phone reset its
            // identity, so the link follows it and the old peer's group is
            // left to its own links.
            entry.peer = Some(peer.to_string());
        }
        let retired = self.bind(id, peer);
        let Some(replacement) = self
            .views()
            .into_iter()
            .filter(|view| !view.inbound() && view.peer == Some(peer))
            .max_by_key(|view| view.up_at)
            .and_then(|view| self.key(view.id))
        else {
            return Vec::new();
        };
        retired.into_iter().filter_map(|id| self.key(&id).map(|old| (old, replacement.clone()))).collect()
    }

    pub fn peer_of(&self, link: &str) -> Option<&str> {
        self.links.get(link)?.peer.as_deref()
    }

    /// Live links in id order.
    pub fn views(&self) -> Vec<LinkView<'_>> {
        let mut views: Vec<LinkView<'_>> =
            self.links.iter().map(|(id, l)| LinkView { id, peer: l.peer.as_deref(), up_at: l.up_at }).collect();
        views.sort_by(|a, b| a.id.cmp(b.id));
        views
    }

    pub fn snapshot(&self) -> HashMap<String, String> {
        self.links.iter().filter_map(|(id, l)| Some((id.clone(), l.peer.clone()?))).collect()
    }

    /// Distinct neighbors: each bound peer once, each unbound link as one.
    pub fn degree(&self) -> usize {
        let bound: std::collections::HashSet<&str> = self.links.values().filter_map(|l| l.peer.as_deref()).collect();
        bound.len() + self.links.values().filter(|l| l.peer.is_none()).count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_rotated_address_retires_the_older_outbound_link() {
        let t0 = Instant::now();
        let mut b = LinkBindings::default();
        b.up("AA", t0);
        b.up("in:CC", t0);
        assert!(b.bind("AA", "p1").is_empty());
        assert!(b.bind("in:CC", "p1").is_empty(), "one link per role is fine");
        b.up("BB", t0 + Duration::from_secs(60));
        assert_eq!(b.bind("BB", "p1"), ["AA"]);
        assert_eq!(b.bind("AA", "p1"), ["AA"], "the older one either way");
        b.down("AA");
        assert!(b.bind("BB", "p1").is_empty());
        assert_eq!(b.peer_of("in:CC"), Some("p1"));
    }

    #[test]
    fn different_peers_and_unbound_links_are_left_alone() {
        let t0 = Instant::now();
        let mut b = LinkBindings::default();
        b.up("AA", t0);
        b.up("BB", t0 + Duration::from_secs(1));
        b.up("DD", t0 + Duration::from_secs(2));
        assert!(b.bind("AA", "p1").is_empty());
        assert!(b.bind("BB", "p2").is_empty());
        assert_eq!(b.snapshot().len(), 2, "DD has not announced");
        assert_eq!(b.degree(), 3);
        b.up("in:EE", t0);
        assert!(b.bind("in:EE", "p1").is_empty());
        assert_eq!(b.degree(), 3, "p1 on two links is one neighbor");
        assert!(b.bind("BB", "p1").len() == 1, "a link that now carries p1 joins its group");
    }

    #[test]
    fn a_snapshot_preserves_age_and_relearns_reused_addresses() {
        let t0 = Instant::now();
        let mut bindings = LinkBindings::default();
        let old = witchat_ble::LinkKey { id: "AA".into(), generation: 1 };
        let newer = witchat_ble::LinkKey { id: "ZZ".into(), generation: 2 };
        assert!(bindings.observe(&newer, t0 + Duration::from_secs(1)));
        assert!(bindings.observe(&old, t0));
        assert!(bindings.bind("AA", "p1").is_empty());
        assert_eq!(bindings.bind("ZZ", "p1"), ["AA"]);
        assert!(!bindings.observe(&newer, t0 + Duration::from_secs(10)));
        assert_eq!(bindings.peer_of("ZZ"), Some("p1"));
        assert_eq!(bindings.views().iter().find(|view| view.id == "ZZ").unwrap().up_at, t0 + Duration::from_secs(1));
        assert!(bindings.observe(&witchat_ble::LinkKey { generation: 3, ..newer }, t0 + Duration::from_secs(2)));
        assert_eq!(bindings.peer_of("ZZ"), None);
    }

    #[test]
    fn an_existing_binding_retries_retirement_after_the_replacement_leaves() {
        let mut links = LinkBindings::default();
        let key = |id: &str, generation| witchat_ble::LinkKey { id: id.into(), generation };
        let a = key("a", 1);
        let b = key("b", 2);
        let c = key("c", 3);
        let now = Instant::now();
        for link in [&a, &b, &c] {
            links.observe(link, now + Duration::from_secs(link.generation));
            links.bind_current(&link.id, link.generation, "peer");
        }
        links.down(&c.id);
        assert_eq!(links.bind_current(&b.id, b.generation, "peer"), [(a, b.clone())]);
        assert!(links.bind_current(&b.id, b.generation, "other").is_empty());
    }

    #[test]
    fn reconcile_reports_the_writers_it_settles() {
        let now = Instant::now();
        let mut b = LinkBindings::default();
        let key = |id: &str, generation| witchat_ble::LinkKey { id: id.into(), generation };
        // A new outbound writer, a new inbound one and a reused address on a
        // new generation all settle; re-observing the same generation does
        // not, and a departed link is not a settle.
        let (settled, removed) = b.reconcile(&[(key("AA", 1), now), (key("in:CC", 1), now)]);
        assert_eq!(settled, ["AA", "in:CC"]);
        assert!(!removed);
        let (settled, removed) = b.reconcile(&[(key("AA", 2), now + Duration::from_secs(1))]);
        assert_eq!(settled, ["AA"], "a new generation is a new writer on the same id");
        assert!(removed, "in:CC left the table");
        let (settled, removed) = b.reconcile(&[(key("AA", 2), now + Duration::from_secs(1))]);
        assert!(settled.is_empty());
        assert!(!removed);
    }

    #[test]
    fn a_departure_is_reported_only_when_no_writer_for_the_id_survives() {
        let now = Instant::now();
        let mut b = LinkBindings::default();
        let key = |id: &str, generation| witchat_ble::LinkKey { id: id.into(), generation };
        b.reconcile(&[(key("AA", 1), now), (key("BB", 1), now)]);
        assert!(b.holds("AA"));
        // A replacement generation keeps the id live, so the departure of
        // the old writer is not a link loss.
        b.reconcile(&[(key("AA", 2), now + Duration::from_secs(1))]);
        assert!(b.holds("AA"));
        // Once the snapshot drops the id, the departure is real.
        b.reconcile(&[(key("BB", 1), now)]);
        assert!(!b.holds("AA"));
        assert!(!b.holds("in:gone"));
    }

    #[test]
    fn equal_attachment_ages_do_not_choose_an_arbitrary_replacement() {
        let now = Instant::now();
        let mut bindings = LinkBindings::default();
        bindings.up("AA", now);
        bindings.up("ZZ", now);
        assert!(bindings.bind("AA", "p1").is_empty());
        assert!(bindings.bind("ZZ", "p1").is_empty());
    }

    #[test]
    fn a_write_only_inbound_phone_binds_nothing() {
        let mut b = LinkBindings::default();
        assert!(b.bind("in:EE", "p1").is_empty());
        assert_eq!(b.peer_of("in:EE"), None);
        assert!(b.snapshot().is_empty(), "nothing would ever unbind it");
    }

    #[test]
    fn a_dedicated_writer_rebinds_when_its_phone_announces_a_new_peer() {
        let now = Instant::now();
        let mut b = LinkBindings::default();
        b.up("AA", now + Duration::from_secs(2));
        b.up("BB", now);
        assert!(b.bind_current("BB", 1, "p2").is_empty());
        assert!(b.bind_current("AA", 2, "p1").is_empty());
        // The phone behind AA resets its identity and announces as p2 on the
        // same writer generation: the link follows it, and BB (older) is
        // offered for retirement under the new binding.
        let pairs = b.bind_current("AA", 2, "p2");
        assert_eq!(pairs, [(b.key("BB").unwrap(), b.key("AA").unwrap())]);
        assert_eq!(b.peer_of("AA"), Some("p2"));
        // The same announce keeps the binding and offers the same retirement
        // until it lands; nothing is retired twice once BB is gone.
        assert_eq!(b.bind_current("AA", 2, "p2"), pairs);
        b.down("BB");
        assert!(b.bind_current("AA", 2, "p2").is_empty());
    }

    #[test]
    fn a_shared_socket_keeps_its_first_binding() {
        let now = Instant::now();
        let mut b = LinkBindings::default();
        b.up("in:bluez:AA", now);
        assert!(b.bind_current("in:bluez:AA", 1, "p1").is_empty());
        assert!(b.bind_current("in:bluez:AA", 1, "p2").is_empty(), "several phones share one socket");
        assert_eq!(b.peer_of("in:bluez:AA"), Some("p1"));
    }
}

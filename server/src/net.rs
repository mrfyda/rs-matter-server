//! Network interface discovery and selection for mDNS.
//!
//! One place to enumerate and choose the interfaces mDNS runs on, shared by the
//! responder (which advertises the controller and answers queries) and the
//! browser (which discovers devices). Keeping them on the same list is what
//! makes an explicit `--mdns-interfaces` setting mean the same thing for both:
//! a device discovered on one interface is reachable on it, because the
//! controller advertises on it too.

use std::net::{Ipv4Addr, Ipv6Addr};

/// A network interface mDNS can run on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MdnsInterface {
    /// The interface name, e.g. `eth0`.
    pub name: String,
    /// The kernel interface index, used as the IPv6 scope id for link-local
    /// multicast and the argument to `join_multicast_v6`.
    pub index: u32,
    /// The interface's IPv4 address, if it has one.
    pub ipv4: Option<Ipv4Addr>,
    /// Every IPv6 address the interface holds — a link-local one and, where the
    /// network provides on-link prefixes, one or more routable (GUA/ULA) ones.
    pub ipv6: Vec<Ipv6Addr>,
}

impl MdnsInterface {
    /// A one-line description for logs.
    pub fn describe(&self) -> String {
        let v4 = self
            .ipv4
            .map(|a| a.to_string())
            .unwrap_or_else(|| "-".into());
        let v6 = if self.ipv6.is_empty() {
            "-".into()
        } else {
            self.ipv6
                .iter()
                .map(Ipv6Addr::to_string)
                .collect::<Vec<_>>()
                .join(",")
        };
        format!("{} ({} / {})", self.name, v4, v6)
    }
}

/// Enumerate every interface mDNS could run on: up, multicast-capable, neither
/// loopback nor point-to-point, with a valid index and at least one IPv6
/// address (Matter is IPv6-first).
///
/// `getifaddrs` reports one entry per address, so an interface with several
/// appears more than once; this walks the list once and groups the entries by
/// interface, keeping every IPv6 address and the first IPv4 one.
pub fn enumerate_interfaces() -> Vec<MdnsInterface> {
    use nix::net::if_::InterfaceFlags;

    /// An interface as it is being assembled from its addresses.
    struct Candidate {
        name: String,
        ipv4: Option<Ipv4Addr>,
        ipv6: Vec<Ipv6Addr>,
    }

    let entries = match nix::ifaddrs::getifaddrs() {
        Ok(entries) => entries,
        Err(error) => {
            log::debug!("Could not list interfaces for mDNS: {}", error);
            return Vec::new();
        }
    };

    let mut candidates: Vec<Candidate> = Vec::new();
    for entry in entries {
        if !entry
            .flags
            .contains(InterfaceFlags::IFF_UP | InterfaceFlags::IFF_MULTICAST)
            || entry
                .flags
                .intersects(InterfaceFlags::IFF_LOOPBACK | InterfaceFlags::IFF_POINTOPOINT)
        {
            continue;
        }

        let Some(address) = entry.address.as_ref() else {
            continue;
        };

        let candidate = match candidates
            .iter()
            .position(|candidate| candidate.name == entry.interface_name)
        {
            Some(index) => &mut candidates[index],
            None => {
                candidates.push(Candidate {
                    name: entry.interface_name.clone(),
                    ipv4: None,
                    ipv6: Vec::new(),
                });
                candidates.last_mut().expect("just pushed")
            }
        };

        if let Some(ipv4) = address.as_sockaddr_in() {
            candidate.ipv4.get_or_insert(ipv4.ip());
        } else if let Some(ipv6) = address.as_sockaddr_in6() {
            let ipv6 = ipv6.ip();
            if !ipv6.is_unspecified() && !candidate.ipv6.contains(&ipv6) {
                candidate.ipv6.push(ipv6);
            }
        }
    }

    candidates
        .into_iter()
        .filter_map(|candidate| {
            // Matter needs IPv6 to reach devices; an interface without it is
            // not one mDNS can operate on.
            if candidate.ipv6.is_empty() {
                return None;
            }
            let index = nix::net::if_::if_nametoindex(candidate.name.as_str()).ok()?;
            if index == 0 {
                return None;
            }
            Some(MdnsInterface {
                name: candidate.name,
                index,
                ipv4: candidate.ipv4,
                ipv6: candidate.ipv6,
            })
        })
        .collect()
}

/// Choose the interfaces mDNS runs on.
///
/// `None` selects every usable interface. `Some(names)` selects exactly those
/// interfaces, in the order given; an unknown or unusable name is a startup
/// error rather than a silent fall-back, because the operator asked for a
/// specific set and a mismatch means mDNS would silently run somewhere else.
pub fn select_interfaces(allowlist: Option<&[String]>) -> anyhow::Result<Vec<MdnsInterface>> {
    apply_allowlist(&enumerate_interfaces(), allowlist)
}

/// Apply an optional allowlist to an already-enumerated set of interfaces.
///
/// `None` selects every interface. `Some(names)` selects exactly those
/// interfaces, in the order given; an unknown or unusable name is an error
/// rather than a silent fall-back.
fn apply_allowlist(
    all: &[MdnsInterface],
    allowlist: Option<&[String]>,
) -> anyhow::Result<Vec<MdnsInterface>> {
    let selected = match allowlist {
        None => all.to_vec(),
        Some(names) => {
            let mut out: Vec<MdnsInterface> = Vec::new();
            let mut seen: Vec<String> = Vec::new();
            for name in names {
                let name = name.trim();
                if name.is_empty() {
                    continue;
                }
                if seen.iter().any(|s| s == name) {
                    continue;
                }
                seen.push(name.to_string());
                match all.iter().find(|iface| iface.name == name) {
                    Some(iface) => out.push(iface.clone()),
                    None => anyhow::bail!(
                        "mDNS interface '{name}' does not exist or is not usable (it must be up, \
                         multicast-capable, not loopback/point-to-point, and have an IPv6 address)"
                    ),
                }
            }
            out
        }
    };

    if selected.is_empty() {
        anyhow::bail!(
            "no usable interface for mDNS: nothing is up, multicast-capable, non-loopback, and \
             IPv6-addressed. In a container this usually means bridge networking — run it with \
             host networking instead."
        );
    }

    Ok(selected)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn interface(name: &str, index: u32) -> MdnsInterface {
        MdnsInterface {
            name: name.to_string(),
            index,
            ipv4: Some(Ipv4Addr::new(192, 168, 1, 1)),
            ipv6: vec![Ipv6Addr::LOCALHOST],
        }
    }

    #[test]
    fn no_allowlist_selects_every_interface() {
        let all = vec![interface("eth0", 2), interface("wlan0", 3)];
        let selected = apply_allowlist(&all, None).unwrap();
        assert_eq!(selected.len(), 2);
        assert_eq!(selected[0].name, "eth0");
        assert_eq!(selected[1].name, "wlan0");
    }

    #[test]
    fn an_allowlist_selects_exactly_those_in_order() {
        let all = vec![
            interface("eth0", 2),
            interface("wlan0", 3),
            interface("br0", 4),
        ];
        let names = vec!["wlan0".to_string(), "eth0".to_string()];
        let selected = apply_allowlist(&all, Some(&names)).unwrap();
        assert_eq!(selected.len(), 2);
        assert_eq!(selected[0].name, "wlan0");
        assert_eq!(selected[1].name, "eth0");
    }

    #[test]
    fn an_unknown_interface_is_an_error() {
        let all = vec![interface("eth0", 2)];
        let names = vec!["wlan0".to_string()];
        let error = apply_allowlist(&all, Some(&names)).unwrap_err();
        assert!(error.to_string().contains("wlan0"));
    }

    #[test]
    fn duplicates_and_blanks_are_ignored() {
        let all = vec![interface("eth0", 2), interface("wlan0", 3)];
        let names = vec![" eth0 ".to_string(), "".to_string(), "eth0".to_string()];
        let selected = apply_allowlist(&all, Some(&names)).unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].name, "eth0");
    }

    #[test]
    fn an_empty_allowlist_is_reported_as_no_interface() {
        let all = vec![interface("eth0", 2)];
        // A list of only blanks yields nothing to select, which is a
        // configuration error rather than "all interfaces".
        let names = vec!["".to_string()];
        assert!(apply_allowlist(&all, Some(&names)).is_err());
    }
}

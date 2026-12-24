//! The network interfaces mDNS runs on.
//!
//! The responder and the browser both choose from here, so
//! `--mdns-interfaces` means the same thing to each.

use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::Path;

/// A network interface mDNS can run on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MdnsInterface {
    pub name: String,
    pub index: u32,
    pub ipv4: Option<Ipv4Addr>,
    pub ipv6: Vec<Ipv6Addr>,
}

impl fmt::Display for MdnsInterface {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ipv4 = self.ipv4.iter().map(ToString::to_string);
        let ipv6 = self.ipv6.iter().map(ToString::to_string);
        let addresses: Vec<String> = ipv4.chain(ipv6).collect();
        write!(f, "{} ({})", self.name, addresses.join(", "))
    }
}

/// The interfaces mDNS can run on right now: up, multicast-capable, neither
/// loopback nor point-to-point, and holding an address. `names` limits them to
/// the ones the operator chose.
///
/// `getifaddrs` reports one entry per address, so entries are grouped by
/// interface, keeping the first IPv4 address and every IPv6 one.
pub fn usable_interfaces(names: Option<&[String]>) -> std::io::Result<Vec<MdnsInterface>> {
    use nix::net::if_::InterfaceFlags;

    let mut interfaces: Vec<MdnsInterface> = Vec::new();
    for entry in nix::ifaddrs::getifaddrs()? {
        if !entry
            .flags
            .contains(InterfaceFlags::IFF_UP | InterfaceFlags::IFF_MULTICAST)
            || entry
                .flags
                .intersects(InterfaceFlags::IFF_LOOPBACK | InterfaceFlags::IFF_POINTOPOINT)
        {
            continue;
        }
        let selected = match names {
            Some(names) => names.contains(&entry.interface_name),
            None => !is_bridge_port(&entry.interface_name),
        };
        let Some(address) = entry.address.as_ref().filter(|_| selected) else {
            continue;
        };

        let position = interfaces
            .iter()
            .position(|interface| interface.name == entry.interface_name);
        let position = match position {
            Some(position) => position,
            None => {
                // It can go away between being listed and being looked up.
                let Ok(index) = nix::net::if_::if_nametoindex(entry.interface_name.as_str()) else {
                    continue;
                };
                interfaces.push(MdnsInterface {
                    name: entry.interface_name.clone(),
                    index,
                    ipv4: None,
                    ipv6: Vec::new(),
                });
                interfaces.len() - 1
            }
        };
        let interface = &mut interfaces[position];

        if let Some(ipv4) = address.as_sockaddr_in() {
            interface.ipv4.get_or_insert(ipv4.ip());
        } else if let Some(ipv6) = address.as_sockaddr_in6() {
            if !interface.ipv6.contains(&ipv6.ip()) {
                interface.ipv6.push(ipv6.ip());
            }
        }
    }

    interfaces.retain(|interface| interface.ipv4.is_some() || !interface.ipv6.is_empty());
    Ok(interfaces)
}

/// Whether an interface is a member of a bridge, as each container's `veth` is.
/// Its traffic belongs to the bridge, which is listed in its own right.
fn is_bridge_port(name: &str) -> bool {
    Path::new("/sys/class/net")
        .join(name)
        .join("brport")
        .exists()
}

/// The interfaces the responder advertises on.
pub fn responder_interfaces(names: Option<&[String]>) -> anyhow::Result<Vec<MdnsInterface>> {
    require_ipv6(usable_interfaces(names)?, names)
}

/// Keep the interfaces with IPv6, which Matter reaches devices over. Every one
/// the operator named has to be among them.
fn require_ipv6(
    mut interfaces: Vec<MdnsInterface>,
    names: Option<&[String]>,
) -> anyhow::Result<Vec<MdnsInterface>> {
    interfaces.retain(|interface| !interface.ipv6.is_empty());

    let missing = names
        .unwrap_or_default()
        .iter()
        .find(|name| !interfaces.iter().any(|interface| interface.name == **name));
    if let Some(name) = missing {
        anyhow::bail!(
            "interface '{name}' cannot be used: it must exist, be up, support multicast, be \
             neither loopback nor point-to-point, and have an IPv6 address"
        );
    }
    if interfaces.is_empty() {
        anyhow::bail!("no interface is up with an IPv6 address");
    }
    Ok(interfaces)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn interface(name: &str, ipv6: &[&str]) -> MdnsInterface {
        MdnsInterface {
            name: name.to_string(),
            index: 2,
            ipv4: Some(Ipv4Addr::new(192, 0, 2, 1)),
            ipv6: ipv6.iter().map(|text| addr(text)).collect(),
        }
    }

    #[test]
    fn the_responder_leaves_out_interfaces_without_ipv6() {
        let eth0 = interface("eth0", &["fe80::1"]);
        let selected = require_ipv6(vec![interface("tap0", &[]), eth0.clone()], None).unwrap();
        assert_eq!(selected, vec![eth0]);
        assert!(require_ipv6(vec![interface("tap0", &[])], None).is_err());
    }

    #[test]
    fn a_named_interface_has_to_be_usable() {
        let names = ["eth0".to_string(), "wlan0".to_string()];
        let eth0 = interface("eth0", &["fe80::1"]);
        let wlan0 = interface("wlan0", &["fe80::2"]);

        let both = vec![eth0.clone(), wlan0];
        assert_eq!(require_ipv6(both.clone(), Some(&names)).unwrap(), both);

        for without_wlan0 in [vec![eth0.clone()], vec![eth0, interface("wlan0", &[])]] {
            let error = require_ipv6(without_wlan0, Some(&names)).unwrap_err();
            assert!(error.to_string().contains("'wlan0'"));
        }
    }

    #[test]
    fn an_interface_that_does_not_exist_is_not_listed() {
        let names = ["no-such-interface".to_string()];
        assert!(usable_interfaces(Some(&names)).unwrap().is_empty());
    }

    fn addr(text: &str) -> Ipv6Addr {
        text.parse().unwrap()
    }
}

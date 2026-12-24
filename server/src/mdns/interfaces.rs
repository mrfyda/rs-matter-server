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
    /// The IPv6 addresses to advertise, routable ones first. See
    /// [`advertised_ipv6`].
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

    let flags = read_ipv6_flags();
    for interface in &mut interfaces {
        let addresses = std::mem::take(&mut interface.ipv6);
        interface.ipv6 = advertised_ipv6(addresses, |address| {
            flags.get(&(interface.name.clone(), *address)).copied()
        });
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
#[cfg(not(target_os = "macos"))]
pub fn responder_interfaces(names: Option<&[String]>) -> anyhow::Result<Vec<MdnsInterface>> {
    require_ipv6(usable_interfaces(names)?, names)
}

/// Keep the interfaces with IPv6, which Matter reaches devices over. Every one
/// the operator named has to be among them.
#[cfg(any(not(target_os = "macos"), test))]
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

/// The IPv6 addresses to advertise, in the order to advertise them.
///
/// All of them, as rs-matter asks: a peer on this link reaches the host by
/// its link-local address, but one on the far side of a router — a Thread
/// device fetching a firmware image or checking in, which reaches this host
/// through its border router — can only use a routable one, and the first
/// address the OS listed is as likely as not to be `fe80::`. The list also
/// feeds rs-matter's own resolver, which prefers a peer address sharing a /64
/// with one of these.
///
/// Routable addresses go first, unique local ahead of global: a Thread border
/// router routes the whole of `fc00::/7` into its mesh whether or not the
/// infrastructure link has a route to the internet, while a global address is
/// reachable from the mesh only when it does. Within a tier the OS's order is
/// kept.
///
/// Left out are addresses a device must not cache: temporary (privacy)
/// addresses rotate, deprecated ones are on their way out, and one that
/// failed duplicate address detection belongs to someone else. `flags` gives
/// the kernel's `IFA_F_*` bits for an address where they are known.
fn advertised_ipv6(
    addresses: Vec<Ipv6Addr>,
    flags: impl Fn(&Ipv6Addr) -> Option<u8>,
) -> Vec<Ipv6Addr> {
    const IFA_F_TEMPORARY: u8 = 0x01;
    const IFA_F_DADFAILED: u8 = 0x08;
    const IFA_F_DEPRECATED: u8 = 0x20;
    const UNUSABLE: u8 = IFA_F_TEMPORARY | IFA_F_DADFAILED | IFA_F_DEPRECATED;

    let mut ranked: Vec<(u8, Ipv6Addr)> = addresses
        .into_iter()
        .filter(|address| flags(address).is_none_or(|bits| bits & UNUSABLE == 0))
        .filter_map(|address| {
            let tier = if address.is_unique_local() {
                0
            } else if address.segments()[0] & 0xe000 == 0x2000 {
                1
            } else if address.is_unicast_link_local() {
                2
            } else {
                return None;
            };
            Some((tier, address))
        })
        .collect();
    ranked.sort_by_key(|(tier, _)| *tier);
    ranked.into_iter().map(|(_, address)| address).collect()
}

/// The kernel's flags for every IPv6 address, keyed by interface and address.
///
/// `getifaddrs` does not carry them; Linux publishes them in
/// `/proc/net/if_inet6`, one address per line: the address as 32 hex digits,
/// then the interface index, prefix length, scope and flags in hex, then the
/// interface name. Anywhere that file cannot be read, nothing is known and no
/// address is filtered on its flags.
fn read_ipv6_flags() -> std::collections::BTreeMap<(String, Ipv6Addr), u8> {
    std::fs::read_to_string("/proc/net/if_inet6")
        .map(|text| parse_ipv6_flags(&text))
        .unwrap_or_default()
}

fn parse_ipv6_flags(text: &str) -> std::collections::BTreeMap<(String, Ipv6Addr), u8> {
    text.lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let [address, _index, _prefix, _scope, flags, name] = fields[..] else {
                return None;
            };
            let address = u128::from_str_radix(address, 16).ok()?;
            let flags = u8::from_str_radix(flags, 16).ok()?;
            Some(((name.to_string(), Ipv6Addr::from(address)), flags))
        })
        .collect()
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

    #[test]
    fn routable_addresses_are_advertised_ahead_of_link_local() {
        let advertised = advertised_ipv6(
            vec![
                addr("fe80::1"),
                addr("2001:db8::1"),
                addr("fd00:1::1"),
                addr("fd00:2::1"),
            ],
            |_| None,
        );
        assert_eq!(
            advertised,
            vec![
                addr("fd00:1::1"),
                addr("fd00:2::1"),
                addr("2001:db8::1"),
                addr("fe80::1"),
            ]
        );
    }

    #[test]
    fn addresses_a_device_must_not_cache_are_left_out() {
        let flags = |address: &Ipv6Addr| match address.segments()[7] {
            1 => Some(0x80), // permanent
            2 => Some(0x01), // temporary
            3 => Some(0x20), // deprecated
            4 => Some(0x08), // failed DAD
            5 => Some(0x40), // tentative: valid in a moment, so kept
            _ => None,
        };
        let advertised = advertised_ipv6(
            (1..=5).map(|n| addr(&format!("2001:db8::{n}"))).collect(),
            flags,
        );
        assert_eq!(advertised, vec![addr("2001:db8::1"), addr("2001:db8::5")]);
    }

    #[test]
    fn only_unicast_addresses_are_advertised() {
        let advertised = advertised_ipv6(
            vec![
                addr("::"),
                addr("::1"),
                addr("ff02::fb"),
                addr("::ffff:192.0.2.1"),
            ],
            |_| None,
        );
        assert!(advertised.is_empty());
    }

    #[test]
    fn the_kernels_address_flags_are_read() {
        let text = "\
fdfada62b015058f079993dcab6c9951 09 58 00 80 zt0
fe800000000000000022a9fffefff501 1277 40 20 80 veth0
20010db8000000000000000000000002 02 40 00 01 eth0
garbage
";
        let flags = parse_ipv6_flags(text);
        assert_eq!(flags.len(), 3);
        assert_eq!(
            flags.get(&("eth0".to_string(), addr("2001:db8::2"))),
            Some(&0x01)
        );
        assert_eq!(
            flags.get(&("veth0".to_string(), addr("fe80::22:a9ff:feff:f501"))),
            Some(&0x80)
        );
    }
}

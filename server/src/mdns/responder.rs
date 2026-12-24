//! Multi-interface mDNS responder and querier.
//!
//! rs-matter's `BuiltinMdns` runs on a single socket bound to one interface —
//! one IPv4 address and one IPv6 scope — so a host with two Matter-relevant
//! interfaces (a Thread border router and Ethernet, say) either picks one
//! arbitrarily or drops the other. This module runs the same responder,
//! querier, and browser over *every* selected interface, each on its own
//! dual-stack socket joined to that interface's mDNS groups.
//!
//! The four concurrent loops mirror `BuiltinMdns::run`, but the single-interface
//! socket and single `ipv4_interface`/`ipv6_interface` pair are replaced by a
//! slice of sockets, one per interface:
//!
//! - **broadcast** advertises each service on *every* interface.
//! - **respond** answers a query on the *same* interface it arrived on.
//! - **resolve** and **browse** fire each discovery query on *every* interface.
//!
//! Resolve and browse cannot simply run one `BuiltinMdns` per interface: the
//! resolve/browse request rendezvous in rs-matter's transport is single-slot, so
//! two responders would fight over each request and it would only ever go out
//! on whichever one won. One coordinated loop consumes each request once and
//! fans it out across all interfaces instead.

use std::io::IoSliceMut;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, UdpSocket};
use std::os::fd::AsRawFd;

use anyhow::Result;
use async_io::Async;
use embassy_time::{Duration, Timer};

use domain::base::{Message, Name};

use rs_matter::error::{Error, ErrorCode};
use rs_matter::transport::network::mdns::builtin::{
    build_browse_query, build_resolve_query, parse_into_answer, Host, RespondMode,
};
use rs_matter::transport::network::mdns::{
    CommissionableFilter, MdnsBrowseQuery, MDNS_IPV4_BROADCAST_ADDR, MDNS_IPV6_BROADCAST_ADDR,
    MDNS_PORT, MDNS_SOCKET_DEFAULT_BIND_ADDR,
};
use rs_matter::transport::network::{MatterLocalService, MatterRemoteService};
use rs_matter::transport::MdnsResponder;
use rs_matter::Matter;

use crate::mdns::interfaces::{self, MdnsInterface};

/// How often to look for a change in the host's interfaces and addresses.
const REFRESH: Duration = Duration::from_secs(15);

/// The responder and its per-interface sockets, ready to run.
pub struct MdnsSetup {
    hostname: String,
    /// What the host had, whether or not a socket could be bound on it.
    candidates: Vec<MdnsInterface>,
    interfaces: Vec<Interface>,
}

/// One interface's socket, joined to that interface's mDNS groups.
struct Interface {
    info: MdnsInterface,
    socket: Async<UdpSocket>,
}

impl Interface {
    /// The `Host` to advertise this interface's addresses under.
    fn host<'a>(&'a self, hostname: &'a str) -> Host<'a> {
        Host {
            hostname,
            ip: self.info.ipv4.unwrap_or(Ipv4Addr::UNSPECIFIED),
            ipv6: &self.info.ipv6,
        }
    }
}

/// Bind a socket on each interface mDNS is to run on.
///
/// Matter finds and reaches devices over mDNS, so having no interface at all is
/// a startup error, as is losing one the operator named. By default the list
/// takes in whatever the host has, so one that cannot be used is only skipped.
pub fn prepare(names: Option<&[String]>) -> Result<MdnsSetup> {
    let candidates = interfaces::responder_interfaces(names).map_err(|error| {
        anyhow::anyhow!(
            "Cannot start mDNS: {error}. Matter finds and reaches devices over mDNS on an \
             IPv6-capable interface, so the server cannot run without one. In a container this \
             usually means bridge networking — run it with host networking instead."
        )
    })?;

    let mut interfaces = Vec::with_capacity(candidates.len());
    for info in candidates.clone() {
        match bind_socket(&info) {
            Ok(socket) => {
                log::info!("Using interface {info} for mDNS");
                interfaces.push(Interface { info, socket });
            }
            Err(error) if names.is_none() => {
                log::warn!("Not using interface {info} for mDNS: {error}")
            }
            Err(error) => anyhow::bail!("Cannot use interface {info} for mDNS: {error}"),
        }
    }
    if interfaces.is_empty() {
        anyhow::bail!(
            "Cannot bind the mDNS socket on port 5353 for any interface. Another mDNS responder \
             may be holding it without SO_REUSEPORT."
        );
    }

    Ok(MdnsSetup {
        hostname: std::env::var("HOSTNAME").unwrap_or_else(|_| "rs-matter-server".to_string()),
        candidates,
        interfaces,
    })
}

/// Bind a dual-stack socket joined to one interface's IPv4 and IPv6 mDNS
/// groups, with IPv4 multicast forced out that interface rather than the
/// kernel's default route.
fn bind_socket(info: &MdnsInterface) -> anyhow::Result<Async<UdpSocket>> {
    use socket2::{Domain, Protocol, Socket, Type};

    let socket = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP))?;
    // Lets the responder share port 5353 with the host's own mDNS daemon.
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    // Dual stack, so one socket carries both mDNS groups.
    socket.set_only_v6(false)?;
    nix::sys::socket::setsockopt(
        &socket,
        nix::sys::socket::sockopt::Ipv6RecvPacketInfo,
        &true,
    )?;
    // IPv4 multicast must leave through this interface, not the default route.
    if let Some(ipv4) = info.ipv4 {
        socket.set_multicast_if_v4(&ipv4)?;
    }
    socket.bind(&MDNS_SOCKET_DEFAULT_BIND_ADDR.into())?;

    let socket = Async::<UdpSocket>::new(socket.into())?;
    socket
        .get_ref()
        .join_multicast_v6(&MDNS_IPV6_BROADCAST_ADDR, info.index)?;
    if let Some(ipv4) = info.ipv4 {
        socket
            .get_ref()
            .join_multicast_v4(&MDNS_IPV4_BROADCAST_ADDR, &ipv4)?;
    }
    Ok(socket)
}

/// Run mDNS until it fails, starting over whenever the host's interfaces or
/// addresses change: a prefix is renumbered, a cable is plugged in, or the
/// server started before the host had its routable addresses.
pub async fn run(matter: &Matter<'_>, mut setup: MdnsSetup, names: Option<&[String]>) {
    let responder = matter.transport().mdns_responder();
    loop {
        let failed = async {
            serve(matter, &responder, &setup).await;
            None
        };
        let changed = async { Some(wait_for_change(&setup, names).await) };
        match futures_lite::future::or(failed, changed).await {
            Some(changed) => setup = changed,
            None => return,
        }
    }
}

/// Wait until the host's interfaces differ from the ones in use, and prepare
/// for the new ones. While there are none to use, the old ones stay.
async fn wait_for_change(setup: &MdnsSetup, names: Option<&[String]>) -> MdnsSetup {
    loop {
        Timer::after(REFRESH).await;
        let same = interfaces::responder_interfaces(names).map(|found| found == setup.candidates);
        if !matches!(same, Ok(false)) {
            continue;
        }
        log::info!("The host's network interfaces or addresses changed");
        match prepare(names) {
            Ok(setup) => return setup,
            Err(error) => log::warn!("{error}"),
        }
    }
}

/// Run the responder, querier, and browser until one of them ends.
///
/// All four loops are long-lived; any of them returning ends mDNS and, with it,
/// the server — which is what should happen if the radio stops.
async fn serve(matter: &Matter<'_>, responder: &MdnsResponder<'_>, setup: &MdnsSetup) {
    use embassy_futures::select::{select4, Either4};

    let interfaces = &setup.interfaces;
    let hostname = setup.hostname.as_str();

    let mut broadcast = core::pin::pin!(broadcast_loop(matter, interfaces, hostname));
    let mut respond = core::pin::pin!(respond_loop(matter, interfaces, hostname));
    let mut resolve = core::pin::pin!(resolve_loop(responder, interfaces));
    let mut browse = core::pin::pin!(browse_loop(responder, interfaces));

    let result = match select4(&mut broadcast, &mut respond, &mut resolve, &mut browse).await {
        Either4::First(result)
        | Either4::Second(result)
        | Either4::Third(result)
        | Either4::Fourth(result) => result,
    };
    if let Err(error) = result {
        log::error!("mDNS stopped: {:?}", error);
    }
}

/// Advertise the controller's services on every interface: at startup and when
/// they change, twice, a second apart (RFC 6762 §8.3). Not periodically, which
/// would keep waking sleeping devices.
async fn broadcast_loop(
    matter: &Matter<'_>,
    interfaces: &[Interface],
    hostname: &str,
) -> Result<(), Error> {
    let mut services_cur: Vec<MatterLocalService> = Vec::new();
    let mut repeat = true;

    loop {
        let mut services_new: Vec<MatterLocalService> = Vec::new();
        matter.mdns_services(|service| {
            services_new.push(service);
            Ok(())
        })?;

        for interface in interfaces {
            let host = interface.host(hostname);

            // Retire services that are no longer published, then announce all
            // current ones — on this interface, as on every other.
            for service in &services_cur {
                if !services_new.contains(service) {
                    broadcast_one(interface, &host, service, true, matter).await?;
                }
            }
            for service in &services_new {
                broadcast_one(interface, &host, service, false, matter).await?;
            }
        }

        services_cur = services_new;

        let changed = async {
            matter.transport().wait_mdns().await;
            true
        };
        repeat = if repeat {
            let next = async {
                Timer::after(Duration::from_secs(1)).await;
                false
            };
            futures_lite::future::or(changed, next).await
        } else {
            changed.await
        };
    }
}

/// Send one service's announcement (or retirement) out an interface's IPv4 and
/// IPv6 groups.
async fn broadcast_one(
    interface: &Interface,
    host: &Host<'_>,
    service: &MatterLocalService,
    remove: bool,
    matter: &Matter<'_>,
) -> Result<(), Error> {
    let ttl = if remove { 0 } else { 60 };

    let mut buf = vec![0u8; 2048];
    let (service, buf) = service.service(matter, &mut buf)?;
    let len = host.broadcast(&service, buf, 60, ttl)?;
    if len == 0 {
        return Ok(());
    }

    if interface.info.ipv4.is_some() {
        send(
            &interface.socket,
            &buf[..len],
            SocketAddr::V4(SocketAddrV4::new(MDNS_IPV4_BROADCAST_ADDR, MDNS_PORT)),
            &interface.info.name,
            "broadcast",
        )
        .await;
    }
    send(
        &interface.socket,
        &buf[..len],
        SocketAddr::V6(SocketAddrV6::new(
            MDNS_IPV6_BROADCAST_ADDR,
            MDNS_PORT,
            0,
            interface.info.index,
        )),
        &interface.info.name,
        "broadcast",
    )
    .await;

    Ok(())
}

/// Receive and answer queries, and deposit answers to our own discovery
/// queries, on whatever interface each packet arrived on.
async fn respond_loop(
    matter: &Matter<'_>,
    interfaces: &[Interface],
    hostname: &str,
) -> Result<(), Error> {
    loop {
        let (index, packet, from) = recv_any(interfaces).await;
        let interface = &interfaces[index];

        // Demultiplex by the DNS QR bit: responses (QR=1) answer our own
        // browse/resolve queries; queries (QR=0) ask about our services.
        let is_response = matches!(
            Message::from_octets(&packet).map(|message| message.header().flags().qr),
            Ok(true)
        );

        if is_response {
            // Stamp the interface index as the IPv6 scope id, so a link-local
            // result is reachable through the interface it arrived on.
            if let Ok(Some(answer)) = parse_into_answer(&packet, Some(interface.info.index)) {
                matter
                    .transport()
                    .try_deposit_mdns_resolve(&answer, &interface.info.ipv6);
                matter.transport().try_deposit_mdns_browse(&answer);
            }
            continue;
        }

        let host = interface.host(hostname);
        let mut services: Vec<MatterLocalService> = Vec::new();
        matter.mdns_services(|service| {
            services.push(service);
            Ok(())
        })?;
        for service in &services {
            respond_one(interface, &host, from, &packet, service, matter).await?;
        }
    }
}

/// Answer one query about one service, on the interface the query arrived on.
async fn respond_one(
    interface: &Interface,
    host: &Host<'_>,
    src_addr: SocketAddr,
    query: &[u8],
    service: &MatterLocalService,
    matter: &Matter<'_>,
) -> Result<(), Error> {
    let mut buf = vec![0u8; 2048];
    let (service, buf) = service.service(matter, &mut buf)?;

    // A query whose source port is not 5353 is a legacy unicast resolver.
    let legacy_unicast = src_addr.port() != MDNS_PORT;

    let (len, mode) = match host.respond(&service, query, buf, 60, legacy_unicast) {
        Ok(response) => response,
        Err(error) => {
            log::warn!(
                "mDNS protocol error {} while replying to {}",
                error,
                src_addr
            );
            return Ok(());
        }
    };

    if len == 0 || matches!(mode, RespondMode::Skip) {
        return Ok(());
    }

    let reply_addr = match mode {
        RespondMode::Skip => return Ok(()),
        RespondMode::Unicast => Some(src_addr),
        RespondMode::Multicast { delay } => {
            if delay {
                rand_delay().await;
            }
            let ipv4 = matches!(src_addr.ip().to_canonical(), IpAddr::V4(_));
            if ipv4 {
                Some(SocketAddr::V4(SocketAddrV4::new(
                    MDNS_IPV4_BROADCAST_ADDR,
                    MDNS_PORT,
                )))
            } else {
                Some(SocketAddr::V6(SocketAddrV6::new(
                    MDNS_IPV6_BROADCAST_ADDR,
                    MDNS_PORT,
                    0,
                    interface.info.index,
                )))
            }
        }
    };

    if let Some(reply_addr) = reply_addr {
        send(
            &interface.socket,
            &buf[..len],
            reply_addr,
            &interface.info.name,
            "response",
        )
        .await;
    }

    Ok(())
}

/// Service an operational-resolve request, querying every interface.
async fn resolve_loop(
    responder: &MdnsResponder<'_>,
    interfaces: &[Interface],
) -> Result<(), Error> {
    loop {
        let service = responder.wait_resolve_request().await;
        rand_delay().await;

        let name = remote_service_name(&service)?;
        let mut buf = vec![0u8; 512];
        let len = build_resolve_query(&name, &mut buf)?;

        for interface in interfaces {
            send_query(interface, &buf[..len]).await;
        }
    }
}

/// Service a browse request, querying every interface.
async fn browse_loop(responder: &MdnsResponder<'_>, interfaces: &[Interface]) -> Result<(), Error> {
    loop {
        let query = responder.wait_browse_request().await;
        rand_delay().await;

        let name = browse_name(&query)?;
        let mut buf = vec![0u8; 512];
        let len = build_browse_query(&name, &mut buf)?;

        for interface in interfaces {
            send_query(interface, &buf[..len]).await;
        }
    }
}

/// The fully-qualified instance name to resolve, as an mDNS query name.
fn remote_service_name(service: &MatterRemoteService) -> Result<Name<Vec<u8>>, Error> {
    let name = match service {
        MatterRemoteService::Operational {
            compressed_fabric_id,
            node_id,
        } => format!(
            "{:016X}-{:016X}._matter._tcp.local",
            compressed_fabric_id, node_id
        ),
        MatterRemoteService::Commissionable { id } => {
            format!("{:016X}._matterc._udp.local", id)
        }
    };
    parse_name(&name)
}

/// The browse target: the most-selective subtype under the service type, or the
/// bare service type for an unfiltered browse.
fn browse_name(query: &MdnsBrowseQuery) -> Result<Name<Vec<u8>>, Error> {
    let subtype = match query {
        MdnsBrowseQuery::Commissionable(filter) => browse_subtype(filter),
        MdnsBrowseQuery::Operational {
            compressed_fabric_id,
        } => compressed_fabric_id.map(|id| format!("_I{id:016X}")),
    };
    let service = query.base_service_type();
    parse_name(&match subtype {
        Some(subtype) => format!("{subtype}._sub.{service}.local"),
        None => format!("{service}.local"),
    })
}

/// The single most-selective browse subtype a filter offers, in the priority
/// order `_L` > `_S` > `_V` > `_T` > `_CM` (mirrors rs-matter's
/// `CommissionableFilter::subtype`, which is crate-private).
fn browse_subtype(filter: &CommissionableFilter) -> Option<String> {
    if let Some(discriminator) = filter.discriminator {
        Some(format!("_L{discriminator}"))
    } else if let Some(short) = filter.short_discriminator {
        Some(format!("_S{short}"))
    } else if let Some(vendor) = filter.vendor_id {
        Some(format!("_V{vendor}"))
    } else if let Some(device_type) = filter.device_type {
        Some(format!("_T{device_type}"))
    } else if filter.commissioning_mode_only {
        Some("_CM".to_string())
    } else {
        None
    }
}

fn parse_name(text: &str) -> Result<Name<Vec<u8>>, Error> {
    text.parse::<Name<Vec<u8>>>().map_err(|error| {
        log::debug!("Could not parse mDNS query name '{text}': {error}");
        Error::from(ErrorCode::MdnsError)
    })
}

/// Send a query out one interface's IPv4 and IPv6 groups.
async fn send_query(interface: &Interface, query: &[u8]) {
    if interface.info.ipv4.is_some() {
        send(
            &interface.socket,
            query,
            SocketAddr::V4(SocketAddrV4::new(MDNS_IPV4_BROADCAST_ADDR, MDNS_PORT)),
            &interface.info.name,
            "query",
        )
        .await;
    }
    send(
        &interface.socket,
        query,
        SocketAddr::V6(SocketAddrV6::new(
            MDNS_IPV6_BROADCAST_ADDR,
            MDNS_PORT,
            0,
            interface.info.index,
        )),
        &interface.info.name,
        "query",
    )
    .await;
}

/// Best-effort send, logged rather than propagated: a single interface failing
/// to send is not a reason to stop mDNS everywhere else.
async fn send(
    socket: &Async<UdpSocket>,
    buf: &[u8],
    addr: SocketAddr,
    interface: &str,
    what: &str,
) {
    if let Err(error) = socket.send_to(buf, addr).await {
        log::warn!("Failed to send mDNS {what} to {addr} on {interface}: {error}");
    }
}

/// Wait for a packet on any interface socket, returning which interface it
/// arrived on, the packet bytes, and the source address.
async fn recv_any(interfaces: &[Interface]) -> (usize, Vec<u8>, SocketAddr) {
    use futures_lite::FutureExt;

    loop {
        // Wait for the first socket to become readable, fairly across
        // interfaces (race polls in random order).
        let socket = {
            let mut futures = interfaces.iter().enumerate().map(|(index, interface)| {
                let socket = &interface.socket;
                FutureExt::boxed_local(async move { (index, socket.readable().await) })
            });
            let first = futures.next().expect("at least one interface");
            futures.fold(first, |a, b| a.race(b).boxed_local()).await.0
        };

        let mut buf = vec![0u8; 4096];
        let Ok(received) = recv_packet(interfaces[socket].socket.get_ref(), &mut buf) else {
            continue;
        };
        let arrival = interfaces
            .iter()
            .position(|interface| interface.info.index == received.interface);
        if let Some(interface) = attribute(socket, arrival, &received.destination) {
            buf.truncate(received.len);
            return (interface, buf, received.from);
        }
    }
}

struct Received {
    len: usize,
    from: SocketAddr,
    destination: Ipv6Addr,
    /// The index of the interface it arrived on.
    interface: u32,
}

/// Receive one packet, with the arrival details `IPV6_RECVPKTINFO` adds. They
/// come for IPv4 packets too, on a dual-stack socket.
fn recv_packet(socket: &UdpSocket, buf: &mut [u8]) -> nix::Result<Received> {
    use nix::errno::Errno;
    use nix::sys::socket::{recvmsg, ControlMessageOwned, MsgFlags, SockaddrIn6};

    let mut control = nix::cmsg_space!(nix::libc::in6_pktinfo);
    let mut iov = [IoSliceMut::new(buf)];
    let message = recvmsg::<SockaddrIn6>(
        socket.as_raw_fd(),
        &mut iov,
        Some(&mut control),
        MsgFlags::empty(),
    )?;
    let info = message
        .cmsgs()?
        .find_map(|control| match control {
            ControlMessageOwned::Ipv6PacketInfo(info) => Some(info),
            _ => None,
        })
        .ok_or(Errno::ENOMSG)?;
    let from = message.address.ok_or(Errno::EDESTADDRREQ)?;

    Ok(Received {
        len: message.bytes,
        from: SocketAddr::V6(from.into()),
        destination: Ipv6Addr::from(info.ipi6_addr.s6_addr),
        interface: info.ipi6_ifindex,
    })
}

/// The interface to handle a packet on, or `None` to drop it.
///
/// Linux gives an IPv6 multicast packet to every socket in the group, whichever
/// interface each joined it on, so only the arrival interface's own copy
/// counts. A unicast packet goes to just one of the sockets sharing the port,
/// and not necessarily the arrival interface's; one from this host arrives on
/// loopback, which is no interface of ours.
fn attribute(socket: usize, arrival: Option<usize>, destination: &Ipv6Addr) -> Option<usize> {
    if destination.is_multicast() {
        arrival.filter(|arrival| *arrival == socket)
    } else {
        Some(arrival.unwrap_or(socket))
    }
}

/// A small random delay before a multicast send, per RFC 6762 §6 collision
/// avoidance.
async fn rand_delay() {
    let mut bytes = [0u8; 2];
    if getrandom::fill(&mut bytes).is_err() {
        return;
    }
    let value = u16::from_le_bytes(bytes);
    let millis = 20 + (value as u64 % 101);
    Timer::after(Duration::from_millis(millis)).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_multicast_packet_is_handled_once_on_the_interface_it_arrived_on() {
        let group = MDNS_IPV6_BROADCAST_ADDR;
        assert_eq!(attribute(0, Some(0), &group), Some(0));
        assert_eq!(attribute(1, Some(0), &group), None);
        assert_eq!(attribute(0, None, &group), None);
    }

    #[test]
    fn a_unicast_packet_is_never_dropped() {
        let host = "fe80::1".parse().unwrap();
        assert_eq!(attribute(1, Some(0), &host), Some(0));
        assert_eq!(attribute(1, None, &host), Some(1));
    }
}

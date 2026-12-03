//! Stable loopback addresses for the native CLI fixture, including its reopens.

use std::{
    fs, io,
    net::{Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
    ops::RangeInclusive,
};

const ENDPOINTS: usize = 12;

pub(super) struct EndpointLease {
    addresses: [SocketAddr; ENDPOINTS],
    sockets: Vec<UdpSocket>,
}

impl EndpointLease {
    pub(super) fn reserve() -> io::Result<Self> {
        let automatic = automatic_ports()?;
        let mut selected = Vec::with_capacity(ENDPOINTS);
        let candidates = (*automatic.end() + 1..=u32::from(u16::MAX))
            .chain((1024..*automatic.start()).rev())
            .map(|port| u16::try_from(port).unwrap());
        // A UDP bind coordinates participating fixtures across processes,
        // including while a voter is stopped. The CLI owns only the TCP bind;
        // the probe cannot prevent a later bind by an unrelated TCP user.
        for port in candidates.take(256) {
            let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
            let lease = UdpSocket::bind(address).and_then(|socket| {
                drop(TcpListener::bind(address)?);
                Ok(socket)
            });
            match lease {
                Ok(socket) => selected.push((address, socket)),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
                    ) => {}
                Err(error) => return Err(error),
            }
            if selected.len() == ENDPOINTS {
                return Ok(Self {
                    addresses: std::array::from_fn(|i| selected[i].0),
                    sockets: selected.into_iter().map(|(_, socket)| socket).collect(),
                });
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            format!(
                "could not lease {ENDPOINTS} replica ports outside the automatic range {automatic:?}"
            ),
        ))
    }

    pub(super) fn addresses(&self) -> &[SocketAddr; ENDPOINTS] {
        &self.addresses
    }
}

fn automatic_ports() -> io::Result<RangeInclusive<u32>> {
    let text = fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")?;
    let mut bounds = text.split_whitespace().map(str::parse::<u16>);
    if let (Some(Ok(first)), Some(Ok(last)), None) = (bounds.next(), bounds.next(), bounds.next())
        && first <= last
    {
        return Ok(u32::from(first)..=u32::from(last));
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid Linux automatic TCP port range",
    ))
}

#[test]
fn replica_endpoint_leases_are_distinct_and_outside_automatic_ports() -> io::Result<()> {
    use std::collections::BTreeSet;

    let automatic = automatic_ports()?;
    let first = EndpointLease::reserve()?;
    let second = EndpointLease::reserve()?;
    let third = EndpointLease::reserve()?;
    let mut ports = BTreeSet::new();
    for lease in [&first, &second, &third] {
        assert_eq!(lease.sockets.len(), ENDPOINTS);
        for (address, socket) in lease.addresses().iter().zip(&lease.sockets) {
            assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
            assert!(!automatic.contains(&u32::from(address.port())));
            assert!(ports.insert(address.port()), "overlapping held leases");
            assert_eq!(socket.local_addr()?, *address);
            assert_eq!(
                UdpSocket::bind(address).unwrap_err().kind(),
                io::ErrorKind::AddrInUse
            );
        }
    }
    Ok(())
}

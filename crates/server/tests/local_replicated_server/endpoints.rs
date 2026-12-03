//! Stable loopback addresses for the native CLI fixture, including its reopens.

use std::{
    collections::BTreeSet,
    fs, io,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    ops::RangeInclusive,
    sync::Mutex,
};

static LEASED: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());
const ENDPOINTS: usize = 12;

pub(super) struct EndpointLease([SocketAddr; ENDPOINTS]);

impl EndpointLease {
    pub(super) fn reserve() -> io::Result<Self> {
        let automatic = automatic_ports()?;
        let mut leased = LEASED.lock().unwrap();
        let mut selected = Vec::with_capacity(ENDPOINTS);
        let candidates = (*automatic.end() + 1..=u32::from(u16::MAX))
            .chain((1024..*automatic.start()).rev())
            .map(|port| u16::try_from(port).unwrap());
        // Exclude both automatically assigned client/listener ports and the
        // explicit ports owned by sibling tests in this binary. The probe only
        // rejects an already occupied port; the ordinary CLI still binds it.
        for port in candidates.filter(|port| !leased.contains(port)).take(256) {
            let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
            match TcpListener::bind(address) {
                Ok(_) => selected.push(address),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
                    ) => {}
                Err(error) => return Err(error),
            }
            if selected.len() == ENDPOINTS {
                let addresses: [SocketAddr; ENDPOINTS] = selected.try_into().unwrap();
                leased.extend(addresses.iter().map(SocketAddr::port));
                return Ok(Self(addresses));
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
        &self.0
    }
}

impl Drop for EndpointLease {
    fn drop(&mut self) {
        let mut leased = LEASED.lock().unwrap();
        for address in self.0 {
            leased.remove(&address.port());
        }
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
    let automatic = automatic_ports()?;
    let first = EndpointLease::reserve()?;
    let second = EndpointLease::reserve()?;
    let third = EndpointLease::reserve()?;
    let mut ports = BTreeSet::new();
    for lease in [&first, &second, &third] {
        for address in lease.addresses() {
            assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
            assert!(!automatic.contains(&u32::from(address.port())));
            assert!(ports.insert(address.port()), "overlapping held leases");
        }
    }
    Ok(())
}

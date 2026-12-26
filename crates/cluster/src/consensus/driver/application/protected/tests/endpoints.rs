use std::net::{Ipv4Addr, SocketAddr, TcpListener, UdpSocket};

// Keep the kernel's port reservation on localhost through every reopen. Linux
// routes all of 127/8 locally, so voters can bind the same port on a second IP
// without competing with localhost probes or outbound ephemeral connections.
#[cfg(target_os = "linux")]
pub(super) type Lease = TcpListener;
#[cfg(target_os = "linux")]
pub(super) const HOST: Ipv4Addr = Ipv4Addr::new(127, 0, 0, 2);

// Elsewhere only localhost may be configured. Coordinate participating
// fixtures via UDP while leaving TCP to the voters.
#[cfg(not(target_os = "linux"))]
pub(super) type Lease = UdpSocket;
#[cfg(not(target_os = "linux"))]
pub(super) const HOST: Ipv4Addr = Ipv4Addr::LOCALHOST;

#[cfg(target_os = "linux")]
pub(super) fn reserve() -> [Lease; 3] {
    std::array::from_fn(|_| Lease::bind((Ipv4Addr::LOCALHOST, 0)).unwrap())
}

#[cfg(not(target_os = "linux"))]
pub(super) fn reserve() -> [Lease; 3] {
    localhost_candidates().map(|(_, lease)| lease)
}

// Keep all three TCP probes open until the group is complete. A stopped
// fixture may still own the UDP lease for an otherwise free TCP candidate.
fn localhost_candidates() -> [(TcpListener, UdpSocket); 3] {
    std::array::from_fn(|_| {
        (0..32)
            .find_map(|_| {
                let probe = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
                match UdpSocket::bind(probe.local_addr().unwrap()) {
                    Ok(lease) => Some((probe, lease)),
                    Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => None,
                    Err(error) => panic!("cannot lease voter endpoint: {error}"),
                }
            })
            .expect("no TCP candidate with an available UDP lease")
    })
}

#[test]
fn localhost_candidates_hold_both_protocols_until_handoff() {
    let candidates = localhost_candidates();
    for (probe, lease) in &candidates {
        let address = probe.local_addr().unwrap();
        assert_eq!(address, lease.local_addr().unwrap());
        assert_eq!(
            TcpListener::bind(address).unwrap_err().kind(),
            std::io::ErrorKind::AddrInUse
        );
    }
}

pub(super) fn address(lease: &Lease) -> SocketAddr {
    (HOST, lease.local_addr().unwrap().port()).into()
}

#[test]
fn voter_ports_stay_leased_while_listeners_are_closed() {
    let first = reserve();
    let bind = || {
        first
            .each_ref()
            .map(|lease| TcpListener::bind(address(lease)).unwrap())
    };
    drop(bind());
    let other = reserve();
    for lease in &first {
        assert_eq!(
            Lease::bind(lease.local_addr().unwrap()).unwrap_err().kind(),
            std::io::ErrorKind::AddrInUse
        );
        assert!(other.iter().all(|peer| address(peer) != address(lease)));
    }
    drop(bind());
}

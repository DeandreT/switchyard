use std::{io, net::SocketAddr};

use auth::{
    policy_admin::transport::AdmittedForwardClientStream, workload::AdmittedWorkloadStream,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    time::Instant,
};

use super::{ForwardPlacement, ORDINARY_FORWARD_ALPN};

pub(super) trait Channel: AsyncRead + AsyncWrite + Unpin + Send {
    fn live(&self) -> bool;
}

impl Channel for TcpStream {
    fn live(&self) -> bool {
        true
    }
}

impl Channel for AdmittedForwardClientStream<TcpStream> {
    fn live(&self) -> bool {
        self.ensure_live().is_ok()
    }
}

impl Channel for AdmittedWorkloadStream<TcpStream> {
    fn live(&self) -> bool {
        self.peer().is_some_and(|peer| peer.ensure_live().is_ok())
    }
}

pub(super) struct Link {
    pub io: Box<dyn Channel>,
    pub local: SocketAddr,
    pub peer: SocketAddr,
}

impl ForwardPlacement {
    pub(super) async fn connect(&self, slot: usize, deadline: Instant) -> io::Result<Link> {
        let peer = self.addresses[slot];
        let tcp = TcpStream::connect(peer).await?;
        let local = tcp.local_addr()?;
        let io: Box<dyn Channel> = match &self.tls {
            Some(tls) => Box::new(
                tls.connect_protocol(
                    tcp,
                    self.identity.voters()[slot].id,
                    ORDINARY_FORWARD_ALPN,
                    deadline,
                )
                .await
                .map_err(io::Error::other)?,
            ),
            None => Box::new(tcp),
        };
        Ok(Link { io, local, peer })
    }

    pub(super) async fn accept(
        &self,
        tcp: TcpStream,
        deadline: Instant,
    ) -> io::Result<(Link, Option<u64>)> {
        let local = tcp.local_addr()?;
        let peer = tcp.peer_addr()?;
        let (io, source): (Box<dyn Channel>, _) = match &self.tls {
            Some(tls) => {
                let (stream, source) = tls
                    .accept_protocol(tcp, ORDINARY_FORWARD_ALPN, deadline)
                    .await
                    .map_err(io::Error::other)?;
                (Box::new(stream), Some(source))
            }
            None => (Box::new(tcp), None),
        };
        Ok((Link { io, local, peer }, source))
    }
}

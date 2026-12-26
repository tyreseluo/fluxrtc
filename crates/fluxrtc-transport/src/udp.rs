//! One concrete UDP socket per local IP. Only addresses that could not bind
//! (e.g. elastic IPs behind DNAT) share a wildcard within their address family.
use crate::mux::{local_ip, normalized};
use socket2::{SockAddr, Socket, Type};
use std::{
    collections::HashMap,
    future::poll_fn,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    task::Poll,
};
use tokio::net::UdpSocket;

pub(crate) fn bind_socket(addr: SocketAddr, kind: Type, reuse: bool) -> io::Result<Socket> {
    let sock_addr = SockAddr::from(addr);
    let socket = Socket::new(sock_addr.domain(), kind, None)?;
    if addr.is_ipv6() {
        // TCP uses one dual-stack listener. UDP sockets never overlap
        // address families, including the two possible DNAT fallbacks.
        socket.set_only_v6(kind == Type::DGRAM)?;
    }
    if reuse {
        socket.set_reuse_address(true)?;
    }
    socket.set_nonblocking(true)?;
    let _ = socket.set_recv_buffer_size(4 << 20);
    let _ = socket.set_send_buffer_size(4 << 20);
    socket.bind(&sock_addr)?;
    Ok(socket)
}

pub(crate) struct Endpoint {
    pub socket: Arc<UdpSocket>,
    ips: Vec<IpAddr>,
}

pub(crate) struct UdpSockets {
    pub port: u16,
    endpoints: Vec<Endpoint>,
    sources: HashMap<IpAddr, usize>,
}

impl UdpSockets {
    pub fn single(addr: SocketAddr) -> io::Result<Self> {
        let mut sockets = Self::new(addr.port());
        let socket = bind_socket(addr, Type::DGRAM, false)?;
        sockets.add(socket, vec![addr.ip()])?;
        Ok(sockets)
    }

    fn new(port: u16) -> Self {
        Self {
            port,
            endpoints: vec![],
            sources: HashMap::new(),
        }
    }

    fn add(&mut self, socket: Socket, ips: Vec<IpAddr>) -> io::Result<()> {
        let socket = Arc::new(UdpSocket::from_std(socket.into())?);
        self.port = socket.local_addr()?.port();
        for &ip in &ips {
            self.sources.insert(ip, self.endpoints.len());
        }
        self.endpoints.push(Endpoint { socket, ips });
        Ok(())
    }

    pub fn bind(ips: &[IpAddr], port: u16) -> io::Result<Self> {
        // An ephemeral port chosen on one NIC may already be bound on another.
        for _ in 0..3 {
            match Self::bind_once(ips, port) {
                Err(e) if port == 0 && e.kind() == io::ErrorKind::AddrInUse => continue,
                result => return result,
            }
        }
        Self::bind_once(ips, port)
    }

    fn bind_once(ips: &[IpAddr], port: u16) -> io::Result<Self> {
        let mut sockets = Self::new(port);
        let mut nat = [vec![], vec![]];
        for &ip in ips {
            match bind_socket((ip, sockets.port).into(), Type::DGRAM, false) {
                Ok(s) => sockets.add(s, vec![ip])?,
                Err(e) if e.kind() == io::ErrorKind::AddrNotAvailable => {
                    nat[usize::from(ip.is_ipv6())].push(ip)
                }
                Err(e) => return Err(e),
            }
        }
        for missing in nat {
            let Some(&first) = missing.first() else {
                continue;
            };
            let any = if first.is_ipv4() {
                IpAddr::V4(Ipv4Addr::UNSPECIFIED)
            } else {
                IpAddr::V6(Ipv6Addr::UNSPECIFIED)
            };
            let mut mixed = false;
            for endpoint in &sockets.endpoints {
                if endpoint.ips[0].is_ipv4() == first.is_ipv4() {
                    mixed = true;
                    // Only permit wildcard overlap after all concrete sockets
                    // have bound exclusively. Avoid Windows SO_REUSEADDR,
                    // which can steal an existing socket's traffic.
                    #[cfg(unix)]
                    socket2::SockRef::from(&*endpoint.socket).set_reuse_address(true)?;
                }
            }
            let wildcard =
                bind_socket((any, sockets.port).into(), Type::DGRAM, mixed && cfg!(unix));
            // No subsequent listener needs to share these bindings.
            #[cfg(unix)]
            if mixed {
                for endpoint in &sockets.endpoints {
                    if endpoint.ips[0].is_ipv4() == first.is_ipv4() {
                        socket2::SockRef::from(&*endpoint.socket).set_reuse_address(false)?;
                    }
                }
                if let Ok(bound) = &wildcard {
                    bound.set_reuse_address(false)?;
                }
            }
            match wildcard {
                Ok(s) => sockets.add(s, missing)?,
                Err(e) if mixed && e.kind() == io::ErrorKind::AddrInUse => {
                    tracing::warn!(
                        ?missing,
                        "UDP wildcard unavailable alongside concrete bindings"
                    );
                }
                Err(e) => return Err(e),
            }
        }
        Ok(sockets)
    }

    pub fn source(&self, local: SocketAddr) -> Option<&Arc<UdpSocket>> {
        if local.port() != self.port {
            return None;
        }
        if self.endpoints[0].ips[0] == local.ip() {
            return Some(&self.endpoints[0].socket);
        }
        self.sources
            .get(&local.ip())
            .map(|&i| &self.endpoints[i].socket)
    }

    // One reader polls every socket. Rotate after each bounded batch to avoid
    // starving a quieter interface, without a task or a copy per datagram.
    pub async fn readable(&self, start: &mut usize) -> io::Result<&Endpoint> {
        poll_fn(|cx| {
            for offset in 0..self.endpoints.len() {
                let i = (*start + offset) % self.endpoints.len();
                let endpoint = &self.endpoints[i];
                if let Poll::Ready(result) = endpoint.socket.poll_recv_ready(cx) {
                    *start = i + 1;
                    return Poll::Ready(result.map(|()| endpoint));
                }
            }
            Poll::Pending
        })
        .await
    }

    pub fn recv(
        &self,
        endpoint: &Endpoint,
        buf: &mut [u8],
    ) -> io::Result<(usize, SocketAddr, SocketAddr)> {
        let (n, remote) = endpoint.socket.try_recv_from(buf)?;
        let remote = normalized(remote);
        let local = local_ip(&endpoint.ips, remote.ip())
            .ok_or_else(|| crate::invalid("wrong UDP address family"))?;
        Ok((n, remote, SocketAddr::new(local, self.port)))
    }
}

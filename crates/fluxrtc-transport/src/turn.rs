//! RFC 5389 and TURN over UDP. Each control tuple owns a separate sans-I/O
//! server so expired REST credentials, nonces and permissions die together.
use crate::{
    invalid,
    mux::{local_ip, normalize_ips, normalized, wildcard},
    udp::UdpSockets,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use fluxrtc_proto::IceServerConfig;
use hmac::{Hmac, Mac};
use sha1::Sha1;
use std::io;
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{net::UdpSocket, sync::mpsc, task::JoinSet, time::sleep_until};
use turn_server_proto::{
    api::{SocketAllocateError, Transmit, TurnServerApi, TurnServerPollRet as Poll},
    server::TurnServer,
    types::{
        stun::{attribute::Username, message::Message},
        AddressFamily, Instant as TurnTime,
        TransportType::Udp,
    },
};

/// Bind a dedicated STUN/TURN control socket. Only the media mux port of
/// the advertised addresses can exchange packets through a relay allocation.
pub struct TurnConfig {
    pub advertised_ips: Vec<IpAddr>,
    pub udp_mux_port: u16,
    pub stun_turn_port: u16,
    pub turn_secret: String,
}
impl TurnConfig {
    fn permits(&self, addr: SocketAddr) -> bool {
        addr.port() == self.udp_mux_port && self.advertised_ips.contains(&addr.ip().to_canonical())
    }
}

pub struct TurnService {
    config: Arc<TurnConfig>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for TurnService {
    fn drop(&mut self) {
        self.task.abort()
    }
}
impl TurnService {
    pub async fn bind(ip: IpAddr, mut cfg: TurnConfig) -> io::Result<Self> {
        normalize_ips(&mut cfg.advertised_ips)?;
        let ip = if ip.is_unspecified() {
            wildcard(&cfg.advertised_ips)
        } else {
            ip.to_canonical()
        };
        if cfg.turn_secret.len() < 16
            || cfg.udp_mux_port == 0
            || (!ip.is_unspecified()
                && cfg
                    .advertised_ips
                    .iter()
                    .any(|a| a.is_ipv4() != ip.is_ipv4()))
        {
            return Err(invalid("invalid TURN configuration"));
        }
        let sockets = if ip.is_unspecified() {
            UdpSockets::bind(&cfg.advertised_ips, cfg.stun_turn_port)?
        } else {
            UdpSockets::single((ip, cfg.stun_turn_port).into())?
        };
        cfg.stun_turn_port = sockets.port;
        let config = Arc::new(cfg);
        let task = tokio::spawn(run(sockets, config.clone()));
        Ok(Self { config, task })
    }
    pub fn credentials(&self, peer_id: &str, ttl_secs: u64) -> IceServerConfig {
        generate_turn_credentials(&self.config, peer_id, ttl_secs)
    }
    pub fn port(&self) -> u16 {
        self.config.stun_turn_port
    }
}

fn unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn password(secret: &str, username: &str) -> String {
    let mut mac = Hmac::<Sha1>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts arbitrary length keys");
    mac.update(username.as_bytes());
    STANDARD.encode(mac.finalize().into_bytes())
}

/// TURN REST convention: base64(HMAC-SHA1(secret, "expiry:peer_id")).
pub fn generate_turn_credentials(
    config: &TurnConfig,
    peer_id: &str,
    ttl_secs: u64,
) -> IceServerConfig {
    let username = format!("{}:{}", unix().saturating_add(ttl_secs), peer_id);
    let credential = password(&config.turn_secret, &username);
    let urls = config
        .advertised_ips
        .iter()
        .flat_map(|ip| {
            let addr = SocketAddr::new(*ip, config.stun_turn_port);
            [format!("stun:{addr}"), format!("turn:{addr}?transport=udp")]
        })
        .collect();
    IceServerConfig {
        urls,
        username: Some(username),
        credential: Some(credential),
    }
}

const REALM: &str = "fluxrtc";

async fn run(sockets: UdpSockets, cfg: Arc<TurnConfig>) {
    let mut cursor = 0;
    let mut sessions = JoinSet::new();
    let mut clients = HashMap::<(SocketAddr, SocketAddr), mpsc::Sender<Vec<u8>>>::new();
    let mut buf = vec![0; 65536];
    let mut bindings = HashMap::new();
    let start = Instant::now();
    loop {
        tokio::select! {
            Some(Ok(addr)) = sessions.join_next(), if !sessions.is_empty() => {
                clients.remove(&addr);
            }
            result = sockets.readable(&mut cursor) => {
                let Ok(endpoint) = result else { return };
                let Ok((len, src, local)) = sockets.recv(endpoint, &mut buf) else { continue };
                let socket = &endpoint.socket;
                let key = (local, src);
                // Explicitly bound control sockets may sit behind a public IP.
                let ip = if cfg.advertised_ips.contains(&local.ip()) {
                    local.ip()
                } else if let Some(mapped) = local_ip(&cfg.advertised_ips, src.ip()) {
                    mapped
                } else {
                    continue;
                };
                let bytes = &buf[..len];
                if bytes.starts_with(&[0, 1]) {
                    let binding = bindings.entry(ip).or_insert_with(|| {
                        TurnServer::new(Udp, (ip, cfg.stun_turn_port).into(), REALM.into())
                    });
                    let tx = Transmit::new(bytes, Udp, src, binding.listen_address());
                    if let Some(reply) = binding.recv(tx, TurnTime::ZERO + start.elapsed()) {
                        let _ = socket.send_to(&reply.build().data, src).await;
                    }
                    continue;
                }
                if let Some(tx) = clients.get(&key) {
                    if let Ok(permit) = tx.try_reserve() {
                        permit.send(bytes.to_vec());
                    } else {
                        tracing::debug!("TURN relay queue unavailable");
                    }
                } else if sessions.len() < 1024 && bytes.starts_with(&[0, 3])
                    && Message::from_bytes(bytes).is_ok() {
                    let (tx, rx) = mpsc::channel(256);
                    let _ = tx.try_send(bytes.to_vec());
                    clients.insert(key, tx);
                    let socket = socket.clone();
                    let cfg = cfg.clone();
                    sessions.spawn(async move {
                        session(socket, cfg, src, rx, ip).await;
                        key
                    });
                }
            }
        }
    }
}

struct Relay {
    socket: UdpSocket,
    advertised: SocketAddr,
}

impl Relay {
    async fn allocate(
        ips: &[IpAddr],
        local: IpAddr,
        family: AddressFamily,
    ) -> Result<Self, SocketAllocateError> {
        // TURN allocation address family is independent of the control tuple.
        let ip = std::iter::once(local)
            .chain(ips.iter().copied())
            .find(|ip| ip.is_ipv4() == (family == AddressFamily::IPV4))
            .ok_or(SocketAllocateError::AddressFamilyNotSupported)?;
        let any = if ip.is_ipv4() {
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        } else {
            IpAddr::V6(Ipv6Addr::UNSPECIFIED)
        };
        let socket = match UdpSocket::bind((ip, 0)).await {
            Err(e) if e.kind() == io::ErrorKind::AddrNotAvailable => {
                UdpSocket::bind((any, 0)).await
            }
            result => result,
        }
        .map_err(|_| SocketAllocateError::InsufficientCapacity)?;
        let port = socket
            .local_addr()
            .map_err(|_| SocketAllocateError::InsufficientCapacity)?
            .port();
        Ok(Self {
            socket,
            advertised: SocketAddr::new(ip, port),
        })
    }
}

// This selects the long-term key only. turn-server-proto validates the
// nonce, realm and MESSAGE-INTEGRITY before requesting a relay socket.
fn install_user(server: &mut TurnServer, data: &[u8], secret: &str) -> Option<u64> {
    let msg = Message::from_bytes(data).ok()?;
    let user = msg.attribute::<Username>().ok()?;
    let name = user.username();
    let (stamp, peer) = name.split_once(':')?;
    let end = stamp.parse::<u64>().ok()?;
    if end <= unix() || peer.is_empty() {
        return None;
    }
    server.add_user(name.into(), password(secret, name));
    Some(end)
}

async fn session(
    control: Arc<UdpSocket>,
    cfg: Arc<TurnConfig>,
    client: SocketAddr,
    mut rx: mpsc::Receiver<Vec<u8>>,
    ip: IpAddr,
) {
    let local = SocketAddr::new(ip, cfg.stun_turn_port);
    let mut server = TurnServer::new(Udp, local, REALM.into());
    let mut relay: Option<Relay> = None;
    let mut buf = Vec::new();
    let start = Instant::now();
    let mut wake = start + Duration::from_secs(20);
    let mut expires = None;
    loop {
        let input = tokio::select! {
            _ = sleep_until(wake.into()) => None,
            Some(data) = rx.recv() => {
                if expires.is_none() {
                    expires = install_user(&mut server, &data, &cfg.turn_secret);
                }
                Some(Transmit::new(data, Udp, client, local))
            }
            Ok((n, peer)) = async {
                relay.as_ref().unwrap().socket.recv_from(&mut buf).await
            }, if relay.is_some() => {
                let peer = normalized(peer);
                let advertised = relay.as_ref().unwrap().advertised;
                if !cfg.permits(peer) || peer.is_ipv4() != advertised.is_ipv4() { continue }
                Some(Transmit::new(buf[..n].to_vec(), Udp, peer, advertised))
            }
        };
        if expires.is_some_and(|end| end <= unix())
            || (relay.is_none() && start.elapsed() >= Duration::from_secs(20))
        {
            return;
        }
        let now = TurnTime::ZERO + start.elapsed();
        if let Some(tx) = input
            .and_then(|input| server.recv(input, now))
            .map(|tx| tx.build())
        {
            if tx.from == local && tx.to == client {
                let _ = control.send_to(&tx.data, client).await;
            } else if let Some(r) = &relay {
                // This embedded relay only serves the SFU. Even an authenticated
                // guest cannot use it to reach another port or an internal host.
                let peer = normalized(tx.to);
                if tx.from == r.advertised
                    && peer.is_ipv4() == r.advertised.is_ipv4()
                    && cfg.permits(peer)
                {
                    let _ = r.socket.send_to(&tx.data, peer).await;
                }
            }
        }
        loop {
            match server.poll(now) {
                Poll::AllocateSocket {
                    transport,
                    listen_addr,
                    client_addr,
                    allocation_transport,
                    family,
                } => {
                    let answer =
                        if allocation_transport != Udp || relay.is_some() || expires.is_none() {
                            Err(SocketAllocateError::InsufficientCapacity)
                        } else {
                            Relay::allocate(&cfg.advertised_ips, ip, family)
                                .await
                                .map(|r| {
                                    let addr = r.advertised;
                                    buf.resize(65536, 0);
                                    relay = Some(r);
                                    addr
                                })
                        };
                    server.allocated_socket(
                        transport,
                        listen_addr,
                        client_addr,
                        allocation_transport,
                        family,
                        answer,
                        now,
                    );
                }
                Poll::WaitUntil(next) => {
                    // Sleep to the earliest protocol or credential deadline, without a
                    // synchronized periodic wakeup for every active allocation.
                    let limit = if relay.is_some() {
                        Instant::now()
                            + Duration::from_secs(
                                expires.unwrap_or(0).saturating_sub(unix()).min(86400),
                            )
                    } else {
                        start + Duration::from_secs(20)
                    };
                    wake = start
                        .checked_add(next.saturating_duration_since(TurnTime::ZERO))
                        .unwrap_or(limit)
                        .min(limit);
                    break;
                }
                _ => return,
            }
        }
        while let Some(tx) = server.poll_transmit(now) {
            if tx.to == client && tx.from == local {
                let _ = control.send_to(&tx.data, client).await;
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use turn_server_proto::types::{
        attribute::{
            ChannelNumber, RequestedAddressFamily, RequestedTransport, XorPeerAddress,
            XorRelayedAddress,
        },
        channel::ChannelData,
        message::{ALLOCATE, CHANNEL_BIND, CREATE_PERMISSION},
        stun::{
            attribute::{ErrorCode, Nonce, Realm, XorMappedAddress},
            message::{
                IntegrityAlgorithm, MessageClass, MessageWrite, MessageWriteExt, MessageWriteVec,
                BINDING,
            },
        },
        TurnCredentials,
    };
    fn config() -> TurnConfig {
        TurnConfig {
            turn_secret: "test-only-private-turn-key".into(),
            udp_mux_port: 9000,
            stun_turn_port: 0,
            advertised_ips: vec!["127.0.0.1".parse().unwrap()],
        }
    }
    #[test]
    fn only_sfu_udp_destination() {
        let cfg = config();
        assert!(cfg.permits("127.0.0.1:9000".parse().unwrap()));
        assert!(!cfg.permits("127.0.0.1:22".parse().unwrap()));
        assert!(!cfg.permits("10.0.0.1:9000".parse().unwrap()));
    }
    #[tokio::test]
    async fn authenticated_turn_channel_round_trip_to_mux_only() {
        let ip = config().advertised_ips[0];
        let mux = crate::Mux::bind((ip, 0).into(), 1, |_, _, _, _| {})
            .await
            .unwrap();
        let service = mux.turn(0, config().turn_secret).await.unwrap();
        round_trip(&mux, &service, ip, 1).await;
    }

    #[tokio::test]
    async fn dual_stack_turn_relay_and_advertised_allowlist() {
        let cfg = crate::tests::multi_config(true);
        let mux = crate::Mux::bind_config(cfg, |_, _, _, _| {}).await.unwrap();
        let service = mux.turn(0, config().turn_secret).await.unwrap();
        let urls = service.credentials("bob", 60).urls;
        for &ip in mux.advertised_ips() {
            assert!(service.config.permits((ip, mux.udp_port()).into()));
            assert!(!service.config.permits((ip, mux.tcp_port()).into()));
            let addr = SocketAddr::new(ip, service.port());
            assert!(urls.contains(&format!("turn:{addr}?transport=udp")));
            assert!(urls.contains(&format!("stun:{addr}")));
        }
        round_trip(&mux, &service, Ipv4Addr::LOCALHOST.into(), 1).await;
        round_trip(&mux, &service, Ipv6Addr::LOCALHOST.into(), 2).await;
    }

    async fn round_trip(mux: &crate::Mux, service: &TurnService, ip: IpAddr, slot: u32) {
        round_trip_from(mux, service, ip, slot, (ip, 0).into()).await;
    }

    #[tokio::test]
    async fn turn_allocations_are_separate_on_two_local_interfaces() {
        let a = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let b = crate::tests::second_local_ip();
        let cfg = crate::MuxConfig {
            advertised_ips: vec![a, b],
            ..crate::tests::multi_config(false)
        };
        let mux = crate::Mux::bind_config(cfg, |_, _, _, _| {}).await.unwrap();
        let service = mux.turn(0, config().turn_secret).await.unwrap();
        // Reuse the client address while the original allocation is still live.
        let first = round_trip_from(&mux, &service, a, 1, (a, 0).into()).await;
        let second = if b.is_ipv4() { first } else { (b, 0).into() };
        assert_eq!(
            round_trip_from(&mux, &service, b, 2, second).await.ip(),
            second.ip()
        );
    }

    async fn round_trip_from(
        mux: &crate::Mux,
        service: &TurnService,
        ip: IpAddr,
        slot: u32,
        client: SocketAddr,
    ) -> SocketAddr {
        use crate::tests::{check, peer};
        use fluxrtc_proto::{PeerKey, RoomKey};
        use str0m::{
            ice::StunMessage,
            media::{Direction, MediaKind},
        };
        use tokio::time::timeout;

        let room = RoomKey::new(0, 1);
        let key = PeerKey::new(slot, 1);
        let (_, offer) = peer(3, false, false)
            .offer(MediaKind::Audio, Direction::SendOnly, "mic".into())
            .unwrap();
        let copy = offer.clone();
        let answer = mux
            .call(room, move |s| {
                s.join(room, key, false)?;
                s.with_peer(key, |p| p.answer(&copy))
            })
            .await
            .unwrap()
            .unwrap();
        let binding = check(&offer, &answer, true, true);
        let socket = UdpSocket::bind(client).await.unwrap();
        socket.connect((ip, service.port())).await.unwrap();
        let mut buf = [0; 2048];
        let probe = Message::builder_request(BINDING, MessageWriteVec::new()).finish();
        socket.send(&probe).await.unwrap();
        let n = timeout(Duration::from_secs(2), socket.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let response = Message::from_bytes(&buf[..n]).unwrap();
        assert_eq!(
            response
                .attribute::<XorMappedAddress>()
                .unwrap()
                .addr(response.transaction_id()),
            socket.local_addr().unwrap()
        );
        let initial = Message::builder_request(ALLOCATE, MessageWriteVec::new()).finish();
        socket.send(&initial).await.unwrap();
        let n = tokio::time::timeout(Duration::from_secs(2), socket.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let reply = Message::from_bytes(&buf[..n]).unwrap();
        assert_eq!(reply.attribute::<ErrorCode>().unwrap().code(), 401);
        let ice = service.credentials("alice", 60);
        let realm = reply.attribute::<Realm>().unwrap();
        let nonce = reply.attribute::<Nonce>().unwrap();
        let user = ice.username.unwrap();
        let cred = TurnCredentials::new(&user, &ice.credential.unwrap())
            .into_long_term_credentials(realm.realm());
        let mut req = Message::builder_request(ALLOCATE, MessageWriteVec::new());
        req.add_attribute(&nonce).unwrap();
        req.add_attribute(&realm).unwrap();
        req.add_attribute(&Username::new(&user).unwrap()).unwrap();
        req.add_attribute(&RequestedTransport::new(RequestedTransport::UDP))
            .unwrap();
        if ip.is_ipv6() {
            req.add_attribute(&RequestedAddressFamily::new(AddressFamily::IPV6))
                .unwrap();
        }
        req.add_message_integrity(&cred.clone().into(), IntegrityAlgorithm::Sha1)
            .unwrap();
        socket.send(&req.finish()).await.unwrap();
        let mut buf = [0; 2048];
        let n = tokio::time::timeout(Duration::from_secs(2), socket.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let response = Message::from_bytes(&buf[..n]).unwrap();
        response.validate_integrity(&cred.clone().into()).unwrap();
        let relay = response
            .attribute::<XorRelayedAddress>()
            .unwrap()
            .addr(response.transaction_id());
        assert_eq!(relay.ip(), ip);
        let forbidden = UdpSocket::bind((ip, 0)).await.unwrap();
        let wrong_ip = SocketAddr::new(
            if ip.is_ipv4() {
                [127, 0, 0, 2].into()
            } else {
                "2001:db8::2".parse().unwrap()
            },
            mux.udp_port(),
        );
        for (channel, target) in [
            (0x4000, SocketAddr::new(ip, mux.udp_port())),
            (0x4001, forbidden.local_addr().unwrap()),
            (0x4002, wrong_ip),
        ] {
            for method in [CREATE_PERMISSION, CHANNEL_BIND] {
                let mut req = Message::builder_request(method, MessageWriteVec::new());
                if method == CHANNEL_BIND {
                    req.add_attribute(&ChannelNumber::new(channel)).unwrap();
                }
                req.add_attribute(&XorPeerAddress::new(target, req.transaction_id()))
                    .unwrap();
                req.add_attribute(&nonce).unwrap();
                req.add_attribute(&realm).unwrap();
                req.add_attribute(&Username::new(&user).unwrap()).unwrap();
                req.add_message_integrity(&cred.clone().into(), IntegrityAlgorithm::Sha1)
                    .unwrap();
                let id = req.transaction_id();
                socket.send(&req.finish()).await.unwrap();
                let n = timeout(Duration::from_secs(2), socket.recv(&mut buf))
                    .await
                    .unwrap()
                    .unwrap();
                let reply = Message::from_bytes(&buf[..n]).unwrap();
                assert_eq!(reply.transaction_id(), id);
                assert!(reply.has_class(MessageClass::Success));
                reply.validate_integrity(&cred.clone().into()).unwrap();
            }
            let mut wire = vec![0; 4 + binding.len()];
            ChannelData::new(channel, &binding).write_into_unchecked(&mut wire);
            socket.send(&wire).await.unwrap();
            if channel == 0x4000 {
                let n = timeout(Duration::from_secs(2), socket.recv(&mut buf))
                    .await
                    .unwrap()
                    .unwrap();
                let reply = ChannelData::parse(&buf[..n]).unwrap();
                assert_eq!(reply.id(), channel);
                let stun = StunMessage::parse(reply.data()).unwrap();
                assert!(stun.is_successful_binding_response());
                assert_eq!(
                    stun.trans_id(),
                    StunMessage::parse(&binding).unwrap().trans_id()
                );
            } else {
                // TURN permissions alone do not authorize a mux destination.
                assert!(!service.config.permits(target));
            }
        }
        forbidden.send_to(&binding, relay).await.unwrap();
        assert!(timeout(Duration::from_millis(100), async {
            let mut extra = [0; 2048];
            tokio::select! { r=socket.recv(&mut buf)=>r, r=forbidden.recv(&mut extra)=>r }
        })
        .await
        .is_err());
        socket.local_addr().unwrap()
    }
}

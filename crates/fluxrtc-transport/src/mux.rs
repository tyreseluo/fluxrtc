//! A single dispatcher classifies by ICE ufrag or consented tuple. Room-affine
//! workers own all Rtc instances, clocks, and forwarding state. Control closures
//! and the event handler execute on the owning shard and must never block.
use crate::{
    arena::{PacketArena, PacketLease},
    invalid,
    peer::{Check, Peer, PeerEvent},
    scheduler::{preferred, Grant, Pending, BURST},
    spsc,
    timers::Timers,
    turn::{TurnConfig, TurnService},
    udp::{bind_socket, UdpSockets},
};
use arc_swap::ArcSwap;
use fluxrtc_proto::{
    ArenaStats, EgressSink, ForwardEdge, IngressPacketRef, PacketRewrite, PeerKey, RoomKey,
    SendOutcome,
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};
use str0m::{ice::StunMessage, net::Protocol};
use tokio::{
    io::{AsyncReadExt, AsyncWrite},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::{mpsc, oneshot, Notify},
    task::JoinSet,
    time::{sleep_until, timeout},
};

/// Per-interface UDP and wildcard TCP listeners with independent public ICE candidates. Ports of zero
/// request distinct ephemeral ports. Use the same nonzero port for both to
/// explicitly share a port number. Address order determines [Mux::addr].
#[derive(Clone, Debug)]
pub struct MuxConfig {
    pub udp_port: u16,
    pub tcp_port: u16,
    pub advertised_ips: Vec<IpAddr>,
    pub shards: usize,
}

pub(crate) fn normalize_ips(ips: &mut Vec<IpAddr>) -> io::Result<()> {
    let mut unique = HashSet::new();
    ips.retain_mut(|ip| {
        *ip = ip.to_canonical();
        unique.insert(*ip)
    });
    if ips.is_empty()
        || ips
            .iter()
            .any(|ip| ip.is_unspecified() || ip.is_multicast())
    {
        return Err(invalid("expected concrete advertised IP addresses"));
    }
    Ok(())
}

pub(crate) fn wildcard(ips: &[IpAddr]) -> IpAddr {
    if ips.iter().any(IpAddr::is_ipv6) {
        Ipv6Addr::UNSPECIFIED.into()
    } else {
        Ipv4Addr::UNSPECIFIED.into()
    }
}

pub(crate) fn normalized(addr: SocketAddr) -> SocketAddr {
    match addr.ip().to_canonical() {
        IpAddr::V4(ip) => SocketAddr::new(ip.into(), addr.port()),
        IpAddr::V6(_) => addr, // preserve the IPv6 scope ID
    }
}

// recv_from on a wildcard socket has no destination IP. Use the advertised
// address with the longest common prefix, keeping config order for ties.
pub(crate) fn local_ip(ips: &[IpAddr], remote: IpAddr) -> Option<IpAddr> {
    if let &[ip] = ips {
        return (ip.is_ipv4() == remote.is_ipv4()).then_some(ip);
    }
    ips.iter()
        .rev()
        .copied()
        .filter_map(|ip| {
            let prefix = match (ip, remote) {
                (IpAddr::V4(a), IpAddr::V4(b)) => (a.to_bits() ^ b.to_bits()).leading_zeros(),
                (IpAddr::V6(a), IpAddr::V6(b)) => (a.to_bits() ^ b.to_bits()).leading_zeros(),
                _ => return None,
            };
            Some((prefix, ip))
        })
        .max_by_key(|p| p.0)
        .map(|p| p.1)
}

impl MuxConfig {
    fn tcp_destination(&self, remote: SocketAddr, local: IpAddr) -> Option<SocketAddr> {
        let ip = if self.advertised_ips.contains(&local) {
            local
        } else {
            local_ip(&self.advertised_ips, remote.ip())?
        };
        Some(SocketAddr::new(ip, self.tcp_port))
    }
}

// Both endpoints participate in ICE consent, provisional handshakes,
// scheduling and connection identity. A remote may probe many local NICs.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
struct Tuple {
    proto: Protocol,
    remote: SocketAddr,
    local: SocketAddr,
}
// A queued frame must not keep its own channel or registration alive.
struct TcpLease {
    paths: std::sync::Weak<ArcSwap<Consent>>,
    writer: mpsc::WeakSender<Frame>,
    addr: Tuple,
    until: Instant,
}
impl TcpLease {
    fn new(paths: &SharedPaths, writer: &Writer, path: Path) -> Self {
        Self {
            paths: Arc::downgrade(paths),
            writer: writer.downgrade(),
            addr: path.addr,
            until: path.until,
        }
    }
    fn valid(&self) -> bool {
        let Some(shared) = self.paths.upgrade() else {
            return false;
        };
        let paths = shared.load();
        let now = Instant::now();
        now < self.until
            && paths.allows(self.addr, now)
            && paths.writers.get(&self.addr).is_some_and(|w| {
                self.writer
                    .upgrade()
                    .is_some_and(|live| live.same_channel(w))
            })
    }
}
struct Frame {
    data: Vec<u8>,
    grant: Option<Grant>,
    // UDP is checked on its shard. STUN replies can precede nomination.
    path: Option<TcpLease>,
}
impl Frame {
    fn valid(&self) -> bool {
        self.grant.as_ref().is_none_or(Grant::valid)
            && self.path.as_ref().is_none_or(TcpLease::valid)
    }
}
type Writer = mpsc::Sender<Frame>;
type SharedPaths = Arc<ArcSwap<Consent>>;
type Command = Box<dyn FnOnce(&mut Shard) + Send>;
const MAX_CANDIDATES: usize = 4;
const GRACE: Duration = Duration::from_secs(10);
const CONSENT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
struct Owner {
    shard: usize,
    peer: PeerKey,
}
enum Route {
    Inspect(usize, oneshot::Sender<ArenaStats>),
    Register(Owner, String, SharedPaths),
    Forget(Owner),
    Verified(Owner, Tuple, bool, Instant, Option<Writer>),
    Selected(Owner, Tuple, Instant),
    Rejected(Owner, Tuple, Instant),
}
#[derive(Default)]
struct Routes {
    ice: HashMap<String, Owner>,
    owners: HashMap<Owner, (String, SharedPaths)>,
    tuples: HashMap<Tuple, (Owner, Instant)>,
}
impl Routes {
    fn lookup(&self, tuple: Tuple, now: Instant) -> Option<Owner> {
        self.tuples
            .get(&tuple)
            .filter(|(_, expiry)| *expiry > now)
            .map(|v| v.0)
    }
    fn apply(&mut self, cmd: Route) {
        match cmd {
            Route::Rejected(..) | Route::Inspect(..) => unreachable!("handled by dispatcher"),
            Route::Register(owner, frag, shared) => {
                self.apply(Route::Forget(owner));
                self.ice.insert(frag.clone(), owner);
                self.owners.insert(owner, (frag, shared));
            }
            Route::Forget(owner) => {
                if let Some((frag, shared)) = self.owners.remove(&owner) {
                    self.ice.remove(&frag);
                    for path in shared.swap(Arc::default()).paths() {
                        if self.tuples.get(&path.addr).is_some_and(|v| v.0 == owner) {
                            self.tuples.remove(&path.addr);
                        }
                    }
                }
            }
            Route::Verified(owner, addr, nom, now, writer) => {
                if self.lookup(addr, now).is_some_and(|other| other != owner) {
                    return;
                }
                // An expired registration from another owner can be replaced.
                if self
                    .tuples
                    .get(&addr)
                    .is_some_and(|(_, expires)| *expires <= now)
                {
                    self.tuples.remove(&addr);
                }
                self.update(owner, |p| {
                    if !p.refresh(addr, nom, now) {
                        return false;
                    }
                    if let Some(w) = writer {
                        if !nom
                            && !p
                                .writers
                                .get(&addr)
                                .is_some_and(|live| live.same_channel(&w))
                        {
                            return false;
                        }
                        p.writers.insert(addr, w);
                    }
                    true
                })
            }
            Route::Selected(owner, addr, now) => {
                if self.lookup(addr, now) != Some(owner) {
                    return;
                }
                self.update(owner, |p| p.select(addr, now))
            }
        }
    }
    // Only the socket owner publishes routes. Rejected requests and failed
    // channel sends cannot accidentally refresh a worker's outbound consent.
    fn update(&mut self, owner: Owner, edit: impl FnOnce(&mut Consent) -> bool) {
        let Some((_, shared)) = self.owners.get(&owner) else {
            return;
        };
        let old = shared.load();
        let mut next = (**old).clone();
        if !edit(&mut next) {
            return;
        }
        for path in old.paths() {
            if self.tuples.get(&path.addr).is_some_and(|v| v.0 == owner) {
                self.tuples.remove(&path.addr);
            }
        }
        // A previously expired tuple may already have been claimed by
        // another owner. Never republish it while refreshing a different path.
        let mut publish = |p: &Path| {
            if let std::collections::hash_map::Entry::Vacant(entry) = self.tuples.entry(p.addr) {
                entry.insert((owner, p.until));
                true
            } else {
                false
            }
        };
        next.selected = next.selected.filter(&mut publish);
        next.candidates.retain(publish);
        let mut writers = std::mem::take(&mut next.writers);
        writers.retain(|addr, _| next.paths().any(|p| p.addr == *addr));
        next.writers = writers;
        shared.store(Arc::new(next));
    }
}

struct Datagram {
    peer: PeerKey,
    source: Tuple,
    check: Option<Check>,
    at: Instant,
    bytes: PacketLease,
    writer: Option<Writer>,
}
const HANDSHAKE_TTL: Duration = Duration::from_secs(2);
const MAX_HANDSHAKES: usize = 256;
const FLIGHT_PACKETS: usize = 4;
const FLIGHT_BYTES: usize = 16 * 1024;

fn dtls(bytes: &[u8]) -> bool {
    matches!(bytes.first(), Some(20..=25))
}
fn same_writer(a: Option<&Writer>, b: Option<&Writer>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => a.same_channel(b) && !a.is_closed(),
        _ => false,
    }
}

// Keep unauthenticated bytes outside the shard arena. Even a full provisional
// table cannot pin all the audio or jumbo slots needed for authenticated I/O.
struct Handshake {
    owner: Owner,
    since: Instant,
    writer: Option<Writer>,
    records: Vec<(Instant, Vec<u8>)>,
    bytes: usize,
}

enum Incoming {
    Packet(Datagram),
    // FIFO with the triggering check and any released records. Does not
    // compete with the (potentially backlogged) application command queue.
    Installed(PeerKey),
}

struct Inlet {
    arena: PacketArena,
    queue: spsc::Producer<Incoming>,
    wake: Arc<Notify>,
}
impl Inlet {
    fn deliver(
        &mut self,
        peer: PeerKey,
        source: Tuple,
        bytes: &[u8],
        writer: Option<Writer>,
        at: Instant,
        check: Option<Check>,
    ) -> bool {
        let Ok(bytes) = self.arena.store(bytes) else {
            return false;
        };
        if self
            .queue
            .try_push(Incoming::Packet(Datagram {
                peer,
                source,
                check,
                at,
                bytes,
                writer,
            }))
            .is_err()
        {
            return false;
        }
        self.wake.notify_one();
        true
    }
}
struct Dispatcher {
    routes: Routes,
    inlets: Vec<Inlet>,
    pending: HashMap<Tuple, Handshake>,
}
impl Dispatcher {
    fn routed(&self, addr: Tuple, at: Instant, writer: Option<&Writer>) -> Option<Owner> {
        let owner = self.routes.lookup(addr, at)?;
        if addr.proto == Protocol::Tcp {
            let paths = self.routes.owners.get(&owner)?.1.load();
            if writer.is_none() || !same_writer(paths.writers.get(&addr), writer) {
                return None;
            }
        }
        Some(owner)
    }

    fn apply(&mut self, c: Route) {
        match c {
            Route::Inspect(index, reply) => {
                let _ = reply.send(self.inlets[index].arena.stats());
            }
            Route::Rejected(owner, addr, at) => {
                if self
                    .pending
                    .get(&addr)
                    .is_some_and(|p| p.owner == owner && p.since <= at)
                {
                    self.pending.remove(&addr);
                }
            }
            Route::Forget(owner) | Route::Register(owner, ..) => {
                self.pending.retain(|_, p| p.owner != owner);
                self.routes.apply(c);
            }
            Route::Verified(owner, addr, nom, at, ref writer) => {
                let writer = writer.clone();
                self.routes.apply(c);
                // A successful non-nominating check is not permission to send.
                // Keep early DTLS until the following USE-CANDIDATE arrives.
                if !nom {
                    return;
                }
                let now = Instant::now();
                // An older connection's result cannot claim or erase a new
                // connection's slot, even if the OS reused its remote port.
                let pending = match self.pending.entry(addr) {
                    std::collections::hash_map::Entry::Occupied(e) if e.get().since <= at => {
                        Some(e.remove())
                    }
                    _ => None,
                };
                if self.routed(addr, now, writer.as_ref()) != Some(owner) {
                    return;
                }
                let inlet = &mut self.inlets[owner.shard];
                // Wake active-role senders even if the unauthenticated stash
                // was full. The authoritative consent is already published.
                if inlet
                    .queue
                    .try_push(Incoming::Installed(owner.peer))
                    .is_ok()
                {
                    inlet.wake.notify_one();
                }
                let Some(p) = pending else { return };
                if p.owner != owner
                    || now >= p.since + HANDSHAKE_TTL
                    || !same_writer(p.writer.as_ref(), writer.as_ref())
                {
                    return;
                }
                for (received, bytes) in p.records {
                    if !inlet.deliver(owner.peer, addr, &bytes, writer.clone(), received, None) {
                        break;
                    }
                }
            }
            other => self.routes.apply(other),
        }
    }
    fn dispatch(&mut self, source: Tuple, bytes: &[u8], writer: Option<Writer>) {
        let at = Instant::now();
        if bytes.starts_with(&[0, 1]) {
            let Ok(msg) = StunMessage::parse(bytes) else {
                return;
            };
            let Some((local, _)) = msg.split_username() else {
                return;
            };
            let Some(&owner) = self.routes.ice.get(local) else {
                return;
            };
            let routed = self.routed(source, at, writer.as_ref());
            if self.pending.get(&source).is_some_and(|p| {
                p.owner != owner
                    || p.since + HANDSHAKE_TTL <= at
                    || !same_writer(p.writer.as_ref(), writer.as_ref())
            }) {
                self.pending.remove(&source);
            }
            let check = Some((msg.trans_id(), msg.use_candidate()));
            if !self.inlets[owner.shard].deliver(
                owner.peer,
                source,
                bytes,
                writer.clone(),
                at,
                check,
            ) {
                self.pending.remove(&source);
                return;
            }
            if routed.is_none() && self.pending.len() < MAX_HANDSHAKES {
                self.pending.entry(source).or_insert_with(|| Handshake {
                    owner,
                    since: at,
                    writer,
                    records: Vec::new(),
                    bytes: 0,
                });
            }
        } else if let Some(owner) = self.routed(source, at, writer.as_ref()) {
            self.inlets[owner.shard].deliver(owner.peer, source, bytes, writer, at, None);
        } else if dtls(bytes) {
            let Some(p) = self.pending.get_mut(&source) else {
                return;
            };
            if at < p.since + HANDSHAKE_TTL
                && same_writer(p.writer.as_ref(), writer.as_ref())
                && p.records.len() < FLIGHT_PACKETS
                && p.bytes + bytes.len() <= FLIGHT_BYTES
            {
                p.bytes += bytes.len();
                p.records.push((at, bytes.to_vec()));
            }
        }
    }
    async fn run(
        mut self,
        sockets: Arc<UdpSockets>,
        config: Arc<MuxConfig>,
        listener: TcpListener,
        mut routes: mpsc::Receiver<Route>,
    ) {
        let mut buf = vec![0; 65536];
        let mut streams = JoinSet::new();
        let mut cursor = 0;
        let mut expiry = None;
        let (tx, mut frames) = mpsc::channel::<TcpPacket>(256);
        loop {
            for _ in 0..BURST {
                let Ok(c) = routes.try_recv() else { break };
                self.apply(c)
            }
            if expiry.is_none() && !self.pending.is_empty() {
                expiry = self.pending.values().map(|p| p.since + HANDSHAKE_TTL).min();
            }
            tokio::select! {
                _ = async { sleep_until(expiry.unwrap().into()).await }, if expiry.is_some() => {
                    let now = Instant::now();
                    self.pending.retain(|_, p| p.since + HANDSHAKE_TTL > now);
                    expiry = None;
                }
                cmd = routes.recv() => match cmd {
                    Some(c) => self.apply(c),
                    None => return,
                },
                result = sockets.readable(&mut cursor) => {
                    let Ok(endpoint) = result else { return };
                    // An answered ICE check and its first DTLS datagram can
                    // wake this task together. Install the route first.
                    for _ in 0..BURST {
                        let Ok(c) = routes.try_recv() else { break };
                        self.apply(c);
                    }
                    for _ in 0..BURST {
                        let Ok((n, remote, local)) = sockets.recv(endpoint, &mut buf) else { break };
                        self.dispatch(Tuple { proto: Protocol::Udp, remote, local }, &buf[..n], None);
                    }
                }
                Ok((stream, addr)) = listener.accept(), if streams.len() < 1024 => {
                    streams.spawn(tcp_stream(stream, normalized(addr), tx.clone()));
                }
                Some(_) = streams.join_next(), if !streams.is_empty() => {}
                Some((addr, local, bytes, writer)) = frames.recv() => {
                    if let Some(local) = config.tcp_destination(addr, local) {
                        self.dispatch(Tuple { proto: Protocol::Tcp, remote: addr, local }, &bytes, Some(writer));
                    }
                }
            }
        }
    }
}

type TcpPacket = (SocketAddr, IpAddr, Vec<u8>, Writer);
async fn tcp_stream(
    stream: TcpStream,
    addr: SocketAddr,
    frames: mpsc::Sender<TcpPacket>,
) -> io::Result<()> {
    let local = stream.local_addr()?.ip().to_canonical();
    stream.set_nodelay(true)?;
    let (mut reader, writer) = stream.into_split();
    let (send, recv) = mpsc::channel(256);
    let read = async {
        loop {
            let len = timeout(CONSENT, reader.read_u16()).await?? as usize;
            if len == 0 {
                continue;
            }
            let mut bytes = vec![0; len];
            timeout(CONSENT, reader.read_exact(&mut bytes)).await??;
            frames
                .send((addr, local, bytes, send.clone()))
                .await
                .map_err(|_| invalid("mux closed"))?;
        }
    };
    tokio::select! {
        r = read => r,
        r = write_frames(writer, recv) => r,
    }
}
async fn write_frames(
    mut out: impl AsyncWrite + Unpin,
    mut rx: mpsc::Receiver<Frame>,
) -> io::Result<()> {
    let mut wire = Vec::new();
    while let Some(frame) = rx.recv().await {
        if !frame.valid() {
            continue;
        }
        let len = u16::try_from(frame.data.len()).map_err(invalid)?;
        wire.clear();
        wire.extend_from_slice(&len.to_be_bytes());
        wire.extend_from_slice(&frame.data);
        // Check on every writable wakeup, not just when dequeuing. A partial
        // RFC 4571 frame cannot be skipped without desynchronizing the stream.
        let mut sent = 0;
        timeout(
            CONSENT,
            std::future::poll_fn(|cx| {
                while sent < wire.len() {
                    if !frame.valid() {
                        return std::task::Poll::Ready(if sent == 0 {
                            Ok(())
                        } else {
                            Err(invalid("revoked partial TCP frame"))
                        });
                    }
                    let n = std::task::ready!(
                        std::pin::Pin::new(&mut out).poll_write(cx, &wire[sent..])
                    )?;
                    if n == 0 {
                        return std::task::Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
                    }
                    sent += n;
                }
                std::task::Poll::Ready(Ok(()))
            }),
        )
        .await??;
    }
    Ok(())
}

pub struct Mux {
    config: Arc<MuxConfig>,
    commands: Vec<mpsc::Sender<Command>>,
    updates: mpsc::Sender<Route>,
    _tasks: JoinSet<()>,
}
impl Mux {
    /// One concrete advertised interface per listener. UDP and passive TCP
    /// use the same port. A port of zero requests an ephemeral port.
    pub async fn bind(
        addr: SocketAddr,
        count: usize,
        handler: impl Fn(&mut Shard, RoomKey, PeerKey, PeerEvent) + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let handler = Arc::new(handler);
        Self::bind_with(addr, count, move |_| {
            let callback = handler.clone();
            move |s: &mut Shard, r, p, e| callback(s, r, p, e)
        })
        .await
    }
    /// Each factory invocation can capture an independent mutable router.
    pub async fn bind_with<H>(
        addr: SocketAddr,
        count: usize,
        factory: impl FnMut(usize) -> H,
    ) -> io::Result<Self>
    where
        H: FnMut(&mut Shard, RoomKey, PeerKey, PeerEvent) + Send + 'static,
    {
        if !(1..=256).contains(&count) || addr.ip().is_unspecified() {
            return Err(invalid("expected advertised address and 1..=256 shards"));
        }
        let addr = normalized(addr);
        let socket = UdpSockets::single(addr)?;
        let mut tcp = addr;
        tcp.set_port(socket.port);
        let listener = TcpListener::bind(tcp).await?;
        let config = MuxConfig {
            udp_port: addr.port(),
            tcp_port: addr.port(),
            advertised_ips: vec![addr.ip().to_canonical()],
            shards: count,
        };
        Self::start(config, socket, listener, factory)
    }

    /// Bind the configured UDP addresses, with wildcard fallback for cloud NAT.
    pub async fn bind_config(
        config: MuxConfig,
        handler: impl Fn(&mut Shard, RoomKey, PeerKey, PeerEvent) + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let handler = Arc::new(handler);
        Self::bind_config_with(config, move |_| {
            let callback = handler.clone();
            move |s: &mut Shard, r, p, e| callback(s, r, p, e)
        })
        .await
    }

    /// As [Self::bind_config], with one mutable callback per shard.
    pub async fn bind_config_with<H>(
        mut config: MuxConfig,
        factory: impl FnMut(usize) -> H,
    ) -> io::Result<Self>
    where
        H: FnMut(&mut Shard, RoomKey, PeerKey, PeerEvent) + Send + 'static,
    {
        if !(1..=256).contains(&config.shards) {
            return Err(invalid("expected 1..=256 shards"));
        }
        normalize_ips(&mut config.advertised_ips)?;
        let ip = wildcard(&config.advertised_ips);
        let udp = || UdpSockets::bind(&config.advertised_ips, config.udp_port);
        let tcp = || {
            let s = bind_socket((ip, config.tcp_port).into(), socket2::Type::STREAM, false)?;
            s.listen(128)?;
            TcpListener::from_std(s.into())
        };
        let mut socket = udp()?;
        let mut listener = tcp()?;
        // UDP and TCP ephemeral ranges can overlap. Keep the first socket
        // alive during retry so the OS cannot allocate the same port.
        if socket.port == listener.local_addr()?.port() {
            if config.tcp_port == 0 {
                listener = tcp()?;
            } else if config.udp_port == 0 {
                socket = udp()?;
            }
        }
        Self::start(config, socket, listener, factory)
    }

    fn start<H>(
        mut config: MuxConfig,
        udp: UdpSockets,
        listener: TcpListener,
        mut factory: impl FnMut(usize) -> H,
    ) -> io::Result<Self>
    where
        H: FnMut(&mut Shard, RoomKey, PeerKey, PeerEvent) + Send + 'static,
    {
        config.udp_port = udp.port;
        config.tcp_port = listener.local_addr()?.port();
        let count = config.shards;
        let config = Arc::new(config);
        let socket = Arc::new(udp);
        let (updates, rx) = mpsc::channel(4096);
        let mut tasks = JoinSet::new();
        let mut commands = Vec::new();
        let mut inlets = Vec::new();
        for index in 0..count {
            let (queue, incoming) = spsc::channel(1024);
            let wake = Arc::new(Notify::new());
            let (tx, control) = mpsc::channel(256);
            inlets.push(Inlet {
                queue,
                arena: PacketArena::new(256, 1024, 16),
                wake: wake.clone(),
            });
            commands.push(tx);
            let worker = Shard {
                index,
                config: config.clone(),
                sockets: socket.clone(),
                routes: updates.clone(),
                timers: Timers::default(),
                peers: HashMap::new(),
                ready: VecDeque::new(),
                queued: HashSet::new(),
                incoming,
                wake,
                blocked: None,
                dirty: HashSet::new(),
                dropped: spsc::Padded::default(),
            };
            tasks.spawn(worker.run(control, factory(index)));
        }
        tasks.spawn(
            Dispatcher {
                pending: HashMap::new(),
                routes: Routes::default(),
                inlets,
            }
            .run(socket, config.clone(), listener, rx),
        );
        Ok(Self {
            config,
            commands,
            updates,
            _tasks: tasks,
        })
    }
    /// The first advertised UDP endpoint, including the assigned port.
    pub fn addr(&self) -> SocketAddr {
        SocketAddr::new(self.config.advertised_ips[0], self.udp_port())
    }
    pub fn udp_port(&self) -> u16 {
        self.config.udp_port
    }
    pub fn tcp_port(&self) -> u16 {
        self.config.tcp_port
    }
    pub fn advertised_ips(&self) -> &[IpAddr] {
        &self.config.advertised_ips
    }
    pub async fn turn(&self, port: u16, secret: String) -> io::Result<TurnService> {
        TurnService::bind(
            wildcard(self.advertised_ips()),
            TurnConfig {
                advertised_ips: self.advertised_ips().to_vec(),
                udp_mux_port: self.udp_port(),
                stun_turn_port: port,
                turn_secret: secret,
            },
        )
        .await
    }
    pub async fn arena_stats(&self, room: RoomKey) -> io::Result<ArenaStats> {
        let (tx, rx) = oneshot::channel();
        self.updates
            .send(Route::Inspect(self.shard_for(room), tx))
            .await
            .map_err(|_| invalid("dispatcher offline"))?;
        rx.await.map_err(invalid)
    }
    pub fn shard_for(&self, room: RoomKey) -> usize {
        room.index() % self.commands.len()
    }
    /// Control-plane only. Media fanout runs in the callback, not through this channel.
    pub async fn call<T: Send + 'static>(
        &self,
        room: RoomKey,
        f: impl FnOnce(&mut Shard) -> T + Send + 'static,
    ) -> io::Result<T> {
        let (send, rx) = oneshot::channel();
        self.commands[self.shard_for(room)]
            .send(Box::new(move |s| {
                let _ = send.send(f(s));
            }))
            .await
            .map_err(|_| invalid("shard offline"))?;
        rx.await.map_err(invalid)
    }
}
#[derive(Clone, Copy)]
struct Path {
    addr: Tuple,
    consent: Instant,
    until: Instant,
}
#[derive(Default, Clone)]
struct Consent {
    // Only an observed non-STUN transmit selects a path. Nominations
    // cannot evict it before its own consent expires.
    selected: Option<Path>,
    candidates: VecDeque<Path>,
    writers: HashMap<Tuple, Writer>,
}
impl Consent {
    fn paths(&self) -> impl Iterator<Item = Path> + '_ {
        self.selected
            .into_iter()
            .chain(self.candidates.iter().copied())
    }
    fn path(&self, addr: Tuple, now: Instant) -> Option<Path> {
        self.paths().find(|p| p.addr == addr && p.until > now)
    }
    fn allows(&self, addr: Tuple, now: Instant) -> bool {
        self.path(addr, now).is_some()
    }
    fn matches(&self, addr: Tuple, now: Instant, writer: Option<&Writer>) -> bool {
        self.allows(addr, now)
            && (addr.proto != Protocol::Tcp || same_writer(self.writers.get(&addr), writer))
    }
    fn prune(&mut self, now: Instant) {
        self.selected = self.selected.filter(|p| p.until > now);
        self.candidates.retain(|p| p.until > now);
    }
    fn shorten_candidates(&mut self, now: Instant) {
        for candidate in &mut self.candidates {
            candidate.until = candidate.until.min(now + GRACE);
        }
    }
    fn refresh(&mut self, addr: Tuple, nom: bool, now: Instant) -> bool {
        self.prune(now);
        let path = Path {
            addr,
            consent: now + CONSENT,
            until: now + CONSENT,
        };
        if self.selected.is_some_and(|p| p.addr == addr) {
            self.selected = Some(path);
            return true;
        }
        if let Some(i) = self.candidates.iter().position(|p| p.addr == addr) {
            self.candidates.remove(i);
        } else if !nom {
            return false;
        }
        self.shorten_candidates(now);
        self.candidates.push_front(path);
        self.candidates.truncate(MAX_CANDIDATES);
        true
    }
    // Promotion restores the original consent deadline, never a fresh lease.
    fn select(&mut self, addr: Tuple, now: Instant) -> bool {
        self.prune(now);
        let Some(i) = self.candidates.iter().position(|p| p.addr == addr) else {
            return false;
        };
        let mut path = self.candidates.remove(i).unwrap();
        path.until = path.consent;
        if let Some(old) = self.selected.replace(path) {
            self.candidates.push_front(old);
        }
        self.shorten_candidates(now);
        true
    }
}
// Only a successful ICE check can open this outbound staging area. The
// dispatcher acknowledges nomination via the owning shard's inlet.
struct Flight {
    dest: Tuple,
    since: Instant,
    writer: Option<Writer>,
    records: VecDeque<Pending>,
    ready: bool,
}
impl Flight {
    fn matches(&self, dest: Tuple, at: Instant, writer: Option<&Writer>) -> bool {
        self.dest == dest
            && self.since <= at
            && at < self.since + HANDSHAKE_TTL
            && same_writer(self.writer.as_ref(), writer)
    }
    fn stage(&mut self, item: Pending) -> bool {
        if self.records.len() >= FLIGHT_PACKETS
            || self
                .records
                .iter()
                .map(|p| p.tx.contents.len())
                .sum::<usize>()
                + item.tx.contents.len()
                > FLIGHT_BYTES
        {
            return false;
        }
        self.records.push_back(item);
        true
    }
}
struct Member {
    flights: Vec<Flight>,
    room: RoomKey,
    peer: Peer,
    consent: SharedPaths,
    frag: String,
    // Only STUN replies may use provisional writers. Media uses registered paths.
    probes: HashMap<Tuple, Writer>,
}
struct Blocked {
    key: PeerKey,
    dst: Tuple,
    socket: Arc<UdpSocket>,
    frame: Frame,
    at: Instant,
}
pub struct Shard {
    pub index: usize,
    config: Arc<MuxConfig>,
    sockets: Arc<UdpSockets>,
    routes: mpsc::Sender<Route>,
    timers: Timers,
    peers: HashMap<PeerKey, Member>,
    incoming: spsc::Consumer<Incoming>,
    wake: Arc<Notify>,
    ready: VecDeque<PeerKey>,
    queued: HashSet<PeerKey>,
    blocked: Option<Blocked>,
    dirty: HashSet<PeerKey>,
    dropped: spsc::Padded<u64>,
}
impl Shard {
    pub fn dropped(&self) -> u64 {
        self.dropped.0
    }
    fn owner(&self, peer: PeerKey) -> Owner {
        Owner {
            shard: self.index,
            peer,
        }
    }
    pub fn join(&mut self, room: RoomKey, key: PeerKey, red: bool) -> io::Result<()> {
        if room == RoomKey::INVALID
            || room.index() % self.config.shards != self.index
            || key == PeerKey::INVALID
            || self.peers.keys().any(|k| k.slot == key.slot)
        {
            return Err(invalid("invalid room or occupied peer slot"));
        }
        let mut peer = Peer::new(key, true, red, Instant::now())?;
        for &ip in &self.config.advertised_ips {
            peer.add_host(SocketAddr::new(ip, self.config.udp_port), false)?;
            peer.add_host(SocketAddr::new(ip, self.config.tcp_port), true)?;
        }
        let frag = peer.ufrag();
        let registration = self.routes.try_reserve().map_err(invalid)?;
        if !self.timers.update(key, peer.deadline()) {
            return Err(invalid("stale peer generation"));
        }
        let consent = SharedPaths::default();
        registration.send(Route::Register(
            self.owner(key),
            frag.clone(),
            consent.clone(),
        ));
        self.peers.insert(
            key,
            Member {
                room,
                peer,
                consent,
                frag,
                probes: HashMap::new(),
                flights: Vec::new(),
            },
        );
        self.schedule(key);
        Ok(())
    }
    pub fn leave(&mut self, key: PeerKey) -> io::Result<()> {
        let permit = self.routes.try_reserve().map_err(invalid)?;
        self.peers.remove(&key);
        self.timers.retire(key);
        self.dirty.remove(&key);
        permit.send(Route::Forget(self.owner(key)));
        Ok(())
    }
    /// Apply SDP, bind downlinks or query telemetry. ICE restarts replace all routes.
    pub fn with_peer<T>(
        &mut self,
        key: PeerKey,
        f: impl FnOnce(&mut Peer) -> io::Result<T>,
    ) -> io::Result<T> {
        let owner = self.owner(key);
        let member = self
            .peers
            .get_mut(&key)
            .ok_or_else(|| invalid("peer missing"))?;
        let result = f(&mut member.peer);
        let frag = member.peer.ufrag();
        if frag != member.frag {
            member.consent = SharedPaths::default();
            self.routes
                .try_send(Route::Register(owner, frag.clone(), member.consent.clone()))
                .map_err(invalid)?;
            member.frag = frag;
            member.probes.clear();
            member.flights.clear();
        }
        self.schedule(key);
        result
    }
    fn schedule(&mut self, key: PeerKey) {
        if self.peers.contains_key(&key) {
            self.dirty.insert(key);
            if self.queued.insert(key) {
                self.ready.push_back(key)
            }
        }
    }
    fn input(&mut self, d: Datagram) {
        let owner = self.owner(d.peer);
        let Some(member) = self.peers.get_mut(&d.peer) else {
            return;
        };
        if let Ok(Some(nom)) = member.peer.receive_routed(
            Instant::now(),
            d.source.proto,
            d.source.remote,
            d.source.local,
            &d.bytes,
            d.check,
        ) {
            if let Some(w) = d.writer.as_ref() {
                if member.probes.len() < BURST {
                    member.probes.insert(d.source, w.clone());
                }
            }
            // Simultaneous UDP and TCP checks must not evict one another.
            if !member
                .consent
                .load()
                .matches(d.source, d.at, d.writer.as_ref())
            {
                member.flights.retain(|f| {
                    d.at < f.since + HANDSHAKE_TTL
                        && (f.dest != d.source || same_writer(f.writer.as_ref(), d.writer.as_ref()))
                });
                if !member
                    .flights
                    .iter()
                    .any(|f| f.matches(d.source, d.at, d.writer.as_ref()))
                {
                    if member.flights.len() == MAX_CANDIDATES {
                        member.flights.remove(0);
                    }
                    member.flights.push(Flight {
                        dest: d.source,
                        since: d.at,
                        writer: d.writer.clone(),
                        records: VecDeque::new(),
                        ready: false,
                    });
                }
            }
            if self
                .routes
                .try_send(Route::Verified(owner, d.source, nom, d.at, d.writer))
                .is_err()
            {
                self.dropped.0 += 1
            }
        } else if d.check.is_some() {
            member
                .flights
                .retain(|f| !f.matches(d.source, d.at, d.writer.as_ref()));
            if self
                .routes
                .try_send(Route::Rejected(owner, d.source, d.at))
                .is_err()
            {
                self.dropped.0 += 1;
            }
        }
        self.schedule(d.peer);
    }
    fn retry_udp(&mut self) {
        let Some(p) = self.blocked.take() else { return };
        if p.at.elapsed() > Duration::from_millis(100)
            || !p.frame.valid()
            || !self.peers.get(&p.key).is_some_and(|m| {
                p.frame.data.starts_with(&[1, 1]) || m.consent.load().allows(p.dst, Instant::now())
            })
        {
            self.dropped.0 += 1;
        } else if let Err(e) = p.socket.try_send_to(&p.frame.data, p.dst.remote) {
            if e.kind() == io::ErrorKind::WouldBlock {
                self.blocked = Some(p)
            } else {
                self.dropped.0 += 1
            }
        }
    }
    fn flush(&mut self, key: PeerKey) {
        if self.blocked.is_some() {
            return;
        }
        let owner = self.owner(key);
        let Some(m) = self.peers.get_mut(&key) else {
            return;
        };
        let now = Instant::now();
        let paths = m.consent.load();
        let mut transmitting = None;
        // The notification is only a wakeup. Consent for this peer,
        // protocol, tuple and TCP connection is the actual release barrier.
        m.flights.retain_mut(|f| {
            if now >= f.since + HANDSHAKE_TTL {
                return false;
            }
            if paths.matches(f.dest, now, f.writer.as_ref()) {
                f.ready = true;
                return true;
            }
            !f.ready
        });
        for _ in 0..BURST {
            let staged = m
                .flights
                .iter_mut()
                .filter(|f| f.ready)
                .find_map(|f| f.records.pop_front());
            let Some(Pending { tx, grant }) = staged.or_else(|| m.peer.next_pending(now)) else {
                break;
            };
            let dest = Tuple {
                proto: tx.proto,
                remote: tx.destination,
                local: tx.source,
            };
            let stun = tx.contents.starts_with(&[1, 1]) || tx.contents.starts_with(&[1, 17]);
            let path = if stun {
                None
            } else {
                // A new TCP connection can reuse an old tuple before its
                // nomination replaces the old writer. Never send its hello on
                // the old connection, even when that tuple still has consent.
                if dtls(&tx.contents) {
                    if let Some(f) = m
                        .flights
                        .iter_mut()
                        .rev()
                        .find(|f| f.dest == dest && !f.ready)
                    {
                        if !f.stage(Pending { tx, grant }) {
                            self.dropped.0 += 1;
                        }
                        continue;
                    }
                }
                let Some(path) = paths.path(dest, now) else {
                    self.dropped.0 += 1;
                    continue;
                };
                transmitting = Some(dest);
                Some(path)
            };
            let mut frame = Frame {
                data: tx.contents.into(),
                grant,
                path: None,
            };
            if tx.proto == Protocol::Tcp {
                let writer = if stun { m.probes.get(&dest) } else { None }
                    .or_else(|| paths.writers.get(&dest));
                let Some(writer) = writer else {
                    self.dropped.0 += 1;
                    continue;
                };
                frame.path = path.map(|p| TcpLease::new(&m.consent, writer, p));
                if writer.try_send(frame).is_err() {
                    self.dropped.0 += 1
                }
            } else {
                let Some(socket) = self.sockets.source(dest.local) else {
                    self.dropped.0 += 1;
                    continue;
                };
                let Err(e) = socket.try_send_to(&frame.data, dest.remote) else {
                    continue;
                };
                if e.kind() == io::ErrorKind::WouldBlock {
                    self.blocked = Some(Blocked {
                        key,
                        dst: dest,
                        socket: socket.clone(),
                        frame,
                        at: now,
                    });
                    break;
                }
                self.dropped.0 += 1;
            }
        }
        if let Some(dest) =
            transmitting.filter(|&addr| paths.selected.is_none_or(|p| p.addr != addr))
        {
            let _ = self.routes.try_send(Route::Selected(owner, dest, now));
        }
        m.flights.retain(|f| !f.ready || !f.records.is_empty());
        if m.peer.queue_empty() {
            m.probes.clear()
        }
    }
    async fn run(
        mut self,
        mut rx: mpsc::Receiver<Command>,
        mut callback: impl FnMut(&mut Shard, RoomKey, PeerKey, PeerEvent),
    ) {
        // Order only the current bounded batch, retaining FIFO within each lane.
        // An in-order datagram never waits for the batch to fill.
        let mut lanes: [VecDeque<Datagram>; 3] =
            std::array::from_fn(|_| VecDeque::with_capacity(BURST));
        loop {
            let now = Instant::now();
            let deadline = self
                .timers
                .deadline()
                .unwrap_or(now + Duration::from_secs(60));
            tokio::select! {
                cmd = rx.recv() => match cmd {
                    Some(f) => f(&mut self),
                    None => return,
                },
                _ = self.wake.notified() => {},
                _ = sleep_until(deadline.into()) => {},
                _ = tokio::task::yield_now(), if !self.ready.is_empty() && self.blocked.is_none() => {},
                _ = async { self.blocked.as_ref().unwrap().socket.writable().await }, if self.blocked.is_some() => self.retry_udp(),
            }
            for i in 0..BURST {
                let Some(d) = self.incoming.try_pop() else {
                    break;
                };
                match d {
                    Incoming::Packet(d) => {
                        if let Some(m) = self.peers.get(&d.peer) {
                            lanes[m.peer.priority(&d.bytes) as usize].push_back(d);
                        }
                    }
                    Incoming::Installed(peer) => self.schedule(peer),
                }
                if i == BURST - 1 {
                    self.wake.notify_one()
                }
            }
            for i in 0..BURST {
                let Some(d) = lanes[preferred(i)]
                    .pop_front()
                    .or_else(|| lanes.iter_mut().find_map(VecDeque::pop_front))
                else {
                    break;
                };
                self.input(d);
            }
            for _ in 0..BURST {
                let Some(key) = self.timers.pop_due(Instant::now()) else {
                    break;
                };
                if let Some(m) = self.peers.get_mut(&key) {
                    // A packet earlier in this batch may have rearmed it.
                    if m.peer.deadline() > Instant::now() {
                        self.dirty.insert(key);
                        continue;
                    }
                    if m.peer.timeout(Instant::now()).is_err() {
                        let _ = self.leave(key);
                    } else {
                        self.schedule(key)
                    }
                }
            }
            for _ in 0..self.ready.len().min(BURST) {
                let key = self.ready.pop_front().unwrap();
                self.queued.remove(&key);
                for _ in 0..BURST {
                    let Some((room, event)) = self
                        .peers
                        .get_mut(&key)
                        .and_then(|m| Some((m.room, m.peer.event()?)))
                    else {
                        break;
                    };
                    callback(&mut self, room, key, event);
                }
                self.flush(key);
                if self.peers.get(&key).is_some_and(|m| {
                    m.peer.has_pending()
                        || m.flights.iter().any(|f| f.ready && !f.records.is_empty())
                }) {
                    self.schedule(key)
                }
            }
            // Coalesce all RTP fanout, callbacks and timeouts in this batch.
            for key in self.dirty.drain() {
                if let Some(m) = self.peers.get(&key) {
                    self.timers.update(key, m.peer.deadline());
                }
            }
        }
    }
    /// Pass this sink to the router when it borrows an Inbound payload. All
    /// subscribers share its Arc until SRTP encryption or RED repacketization.
    pub fn fanout<'a>(&'a mut self, payload: &'a Arc<[u8]>) -> Fanout<'a> {
        Fanout {
            shard: self,
            payload,
        }
    }
    fn send(
        &mut self,
        e: &ForwardEdge,
        p: &IngressPacketRef<'_>,
        r: PacketRewrite,
        payload: Arc<[u8]>,
    ) -> SendOutcome {
        let key = e.downlink.peer;
        let Some(member) = self.peers.get_mut(&key).filter(|m| m.room == p.room) else {
            return SendOutcome::PeerMissing;
        };
        let outcome = member.peer.forward(e, p, r, payload);
        self.schedule(key);
        outcome
    }
}
pub struct Fanout<'a> {
    shard: &'a mut Shard,
    payload: &'a Arc<[u8]>,
}
impl EgressSink for Fanout<'_> {
    fn try_send(
        &mut self,
        e: &ForwardEdge,
        p: &IngressPacketRef<'_>,
        r: PacketRewrite,
    ) -> SendOutcome {
        if !std::ptr::eq(p.payload, self.payload.as_ref()) {
            return SendOutcome::Expired;
        }
        self.shard.send(e, p, r, self.payload.clone())
    }
}
impl EgressSink for Shard {
    fn try_send(
        &mut self,
        e: &ForwardEdge,
        p: &IngressPacketRef<'_>,
        r: PacketRewrite,
    ) -> SendOutcome {
        self.send(e, p, r, p.payload.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        pin::Pin,
        task::{Context, Poll},
    };
    fn tuple(proto: Protocol, remote: SocketAddr) -> Tuple {
        Tuple {
            proto,
            remote,
            local: crate::tests::address(12001),
        }
    }

    fn handshake_fixture() -> (Dispatcher, spsc::Consumer<Incoming>, Owner, Vec<u8>) {
        let (queue, rx) = spsc::channel(512);
        let mut d = Dispatcher {
            routes: Routes::default(),
            pending: HashMap::new(),
            inlets: vec![Inlet {
                queue,
                arena: PacketArena::new(512, 8, 4),
                wake: Arc::default(),
            }],
        };
        let owner = Owner {
            shard: 0,
            peer: PeerKey::new(1, 1),
        };
        d.apply(Route::Register(
            owner,
            "test".into(),
            SharedPaths::default(),
        ));
        let check = crate::tests::check(
            "a=ice-ufrag:remote",
            "a=ice-ufrag:test\na=ice-pwd:secret",
            true,
            true,
        );
        (d, rx, owner, check)
    }

    #[test]
    fn nomination_releases_only_bounded_dtls_in_arrival_order() {
        let (mut d, mut rx, owner, check) = handshake_fixture();
        let src = tuple(Protocol::Udp, crate::tests::address(10001));
        d.dispatch(src, &[22, 0], None); // no pending check
        d.dispatch(src, &check, None);
        let Some(Incoming::Packet(request)) = rx.try_pop() else {
            panic!()
        };
        d.dispatch(src, &[128, 96], None);
        d.dispatch(src, &[128, 200], None);
        d.dispatch(src, &[22; FLIGHT_BYTES + 1], None);
        for n in 1..=5 {
            d.dispatch(src, &[22, n], None);
        }
        d.apply(Route::Verified(owner, src, false, request.at, None));
        assert!(rx.try_pop().is_none());
        d.dispatch(src, &check, None);
        let Some(Incoming::Packet(nomination)) = rx.try_pop() else {
            panic!()
        };
        d.apply(Route::Verified(owner, src, true, nomination.at, None));
        assert!(matches!(rx.try_pop(), Some(Incoming::Installed(_))));
        for n in 1..=4 {
            let Some(Incoming::Packet(packet)) = rx.try_pop() else {
                panic!()
            };
            assert_eq!(&*packet.bytes, &[22, n]);
        }
        assert!(rx.try_pop().is_none());
        assert!(d.pending.is_empty());
    }

    #[test]
    fn udp_nomination_and_early_dtls_are_isolated_by_local_endpoint() {
        let (mut d, mut rx, owner, check) = handshake_fixture();
        let first = tuple(Protocol::Udp, crate::tests::address(10002));
        let second = Tuple {
            local: "192.168.2.188:12001".parse().unwrap(),
            ..first
        };
        for (path, value) in [(first, 1), (second, 2)] {
            d.dispatch(path, &check, None);
            assert!(matches!(rx.try_pop(), Some(Incoming::Packet(_))));
            d.dispatch(path, &[22, value], None);
        }
        assert_eq!(d.pending.len(), 2);
        for (path, value) in [(second, 2), (first, 1)] {
            d.apply(Route::Verified(owner, path, true, Instant::now(), None));
            assert!(matches!(rx.try_pop(), Some(Incoming::Installed(_))));
            let Some(Incoming::Packet(packet)) = rx.try_pop() else {
                panic!()
            };
            assert_eq!(packet.source, path);
            assert_eq!(&*packet.bytes, &[22, value]);
            if path == second {
                d.dispatch(first, &[128, 96], None);
                assert!(rx.try_pop().is_none());
            }
        }
    }

    #[test]
    fn provisional_tcp_records_are_bound_to_connection_and_local_ip() {
        let (mut d, mut rx, owner, check) = handshake_fixture();
        let mut src = tuple(Protocol::Tcp, crate::tests::address(10002));
        let ip = "192.168.2.188".parse().unwrap();
        src.local.set_ip(ip);
        let (a, _one) = mpsc::channel(4);
        let (b, _two) = mpsc::channel(4);
        d.dispatch(src, &check, Some(a.clone()));
        d.dispatch(src, &[22, 1], Some(a.clone()));
        d.dispatch(src, &check, Some(b.clone()));
        d.dispatch(src, &[22, 2], Some(a.clone()));
        d.dispatch(src, &[22, 3], Some(b.clone()));
        for _ in 0..2 {
            assert!(matches!(rx.try_pop(), Some(Incoming::Packet(_))));
        }
        d.apply(Route::Verified(
            owner,
            src,
            true,
            Instant::now(),
            Some(b.clone()),
        ));
        assert!(matches!(rx.try_pop(), Some(Incoming::Installed(_))));
        let Some(Incoming::Packet(p)) = rx.try_pop() else {
            panic!()
        };
        assert_eq!(p.source.local.ip(), ip);
        assert_eq!(&*p.bytes, &[22, 3]);
        assert!(p.writer.unwrap().same_channel(&b));
        d.dispatch(src, &[22, 4], Some(a));
        assert!(rx.try_pop().is_none());
    }

    #[test]
    fn provisional_tuple_capacity_expiry_generation_conflict_and_forget() {
        let (mut d, mut rx, owner, check) = handshake_fixture();
        let addr = |port| tuple(Protocol::Udp, crate::tests::address(port));
        for i in 1..=MAX_HANDSHAKES + 1 {
            d.dispatch(addr(i as u16), &check, None);
            assert!(matches!(rx.try_pop(), Some(Incoming::Packet(_))));
        }
        assert_eq!(d.pending.len(), MAX_HANDSHAKES);
        d.dispatch(addr(1), &[22], None);
        d.pending.get_mut(&addr(1)).unwrap().since -= HANDSHAKE_TTL;
        d.apply(Route::Verified(owner, addr(1), true, Instant::now(), None));
        d.dispatch(addr(2), &[22], None);
        let next = Owner {
            peer: PeerKey::new(1, 2),
            ..owner
        };
        d.apply(Route::Register(next, "new".into(), SharedPaths::default()));
        d.apply(Route::Verified(next, addr(2), true, Instant::now(), None));
        assert!(matches!(rx.try_pop(), Some(Incoming::Installed(k)) if k == owner.peer));
        assert!(matches!(rx.try_pop(), Some(Incoming::Installed(k)) if k == next.peer));
        assert!(rx.try_pop().is_none());
        d.apply(Route::Forget(owner));
        assert!(d.pending.is_empty());
    }

    // Feed the real shard an invalid MESSAGE-INTEGRITY check and examine
    // both queues, so a silent DTLS rejection inside str0m cannot hide a leak.
    #[tokio::test]
    async fn failed_ice_authentication_discards_forged_dtls_before_shard_delivery() {
        use crate::tests::{address, check, peer};
        use str0m::media::{Direction, MediaKind};
        let mux = Mux::bind(address(0), 1, |_, _, _, _| {}).await.unwrap();
        let room = RoomKey::new(1, 1);
        mux.call(room, move |s| {
            let (mut dispatcher, mut rx, owner, _) = handshake_fixture();
            let (updates, mut results) = mpsc::channel(8);
            s.routes = updates;
            s.join(room, owner.peer, false).unwrap();
            dispatcher.apply(results.try_recv().unwrap());
            let (_, offer) = peer(3, false, false)
                .offer(MediaKind::Audio, Direction::SendOnly, "mic".into())
                .unwrap();
            let answer = s.with_peer(owner.peer, |p| p.answer(&offer)).unwrap();
            let src = Tuple {
                proto: Protocol::Udp,
                remote: address(12003),
                local: address(s.config.udp_port),
            };
            for good in [false, true] {
                dispatcher.dispatch(src, &check(&offer, &answer, good, true), None);
                if !good {
                    dispatcher.dispatch(src, &[22, 1, 2], None);
                    assert_eq!(dispatcher.pending[&src].records.len(), 1);
                }
                let Some(Incoming::Packet(packet)) = rx.try_pop() else {
                    panic!()
                };
                s.input(packet);
                let result = results.try_recv().unwrap();
                assert_eq!(matches!(result, Route::Verified(..)), good);
                dispatcher.apply(result);
                assert!(dispatcher.pending.is_empty());
                if good {
                    assert!(matches!(rx.try_pop(), Some(Incoming::Installed(_))));
                }
                assert!(rx.try_pop().is_none());
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn match_lan_tailscale_and_nat_destinations() {
        let lan: IpAddr = "192.168.2.188".parse().unwrap();
        let tail: IpAddr = "100.111.75.16".parse().unwrap();
        let cfg = MuxConfig {
            advertised_ips: vec![lan, tail],
            udp_port: 7882,
            tcp_port: 7881,
            shards: 1,
        };
        let remote: SocketAddr = "100.111.75.17:1234".parse().unwrap();
        assert_eq!(local_ip(&cfg.advertised_ips, remote.ip()), Some(tail));
        assert_eq!(cfg.tcp_destination(remote, lan), Some((lan, 7881).into()));
        // An internal destination rewritten by the cloud NAT is not a candidate.
        assert_eq!(
            cfg.tcp_destination(remote, "10.0.0.7".parse().unwrap()),
            Some((tail, 7881).into())
        );
        assert_eq!(
            local_ip(&cfg.advertised_ips, Ipv6Addr::LOCALHOST.into()),
            None
        );
    }

    #[derive(Default)]
    struct Writes(Vec<Vec<u8>>, bool);
    impl AsyncWrite for Writes {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            data: &[u8],
        ) -> Poll<io::Result<usize>> {
            if std::mem::take(&mut self.1) {
                return Poll::Pending;
            }
            self.0.push(data.to_vec());
            Poll::Ready(Ok(data.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    #[tokio::test]
    async fn single_write_for_each_rfc4571_frame() {
        let (tx, rx) = mpsc::channel(256);
        tx.try_send(Frame {
            data: vec![1, 2, 3],
            grant: None,
            path: None,
        })
        .unwrap();
        tx.try_send(Frame {
            data: vec![9; 65535],
            grant: None,
            path: None,
        })
        .unwrap();
        drop(tx);
        let mut capture = Writes::default();
        write_frames(&mut capture, rx).await.unwrap();
        assert_eq!(capture.0.len(), 2);
        assert_eq!(capture.0[0], [0, 3, 1, 2, 3]);
        assert_eq!(&capture.0[1][..2], &[255, 255]);
        assert_eq!(capture.0[1].len(), 65537);
    }
    #[test]
    fn outbound_consent_requires_nomination_and_refresh() {
        let mut permit = Consent::default();
        let a = tuple(Protocol::Udp, "127.0.0.1:7000".parse().unwrap());
        let b = tuple(Protocol::Udp, "127.0.0.1:7001".parse().unwrap());
        let now = Instant::now();
        permit.refresh(a, false, now);
        assert!(!permit.allows(a, now));
        permit.refresh(a, true, now);
        permit.refresh(b, true, now);
        assert!(permit.allows(a, now));
        assert!(!permit.allows(a, now + GRACE));
        permit.refresh(b, false, now + GRACE);
        assert!(permit.allows(b, now + CONSENT));
        assert!(!permit.allows(b, now + CONSENT + GRACE));
    }
    #[test]
    fn consent_and_nomination_retire_only_the_old_path() {
        let owner = Owner {
            peer: PeerKey::new(0, 1),
            shard: 1,
        };
        let first = tuple(Protocol::Udp, "127.0.0.1:9090".parse().unwrap());
        let second = tuple(Protocol::Udp, "127.0.0.1:9091".parse().unwrap());
        let mut routes = Routes::default();
        let now = Instant::now();
        routes.apply(Route::Register(owner, "abc".into(), SharedPaths::default()));
        routes.apply(Route::Verified(owner, first, true, now, None));
        routes.apply(Route::Verified(owner, second, false, now, None));
        assert_eq!(routes.lookup(first, now), Some(owner));
        assert_eq!(routes.lookup(second, now), None);
        assert_eq!(routes.lookup(tuple(Protocol::Tcp, first.remote), now), None);
        routes.apply(Route::Verified(owner, second, true, now, None));
        assert_eq!(routes.lookup(first, now), Some(owner));
        assert_eq!(routes.lookup(first, now + GRACE), None);
        assert_eq!(routes.lookup(second, now + GRACE), Some(owner));
        assert_eq!(routes.lookup(second, now + CONSENT), None);
        routes.apply(Route::Forget(owner));
        assert!(routes.tuples.is_empty());
    }
    #[tokio::test]
    async fn blocked_udp_retry_keeps_the_original_local_socket_and_consent() {
        use crate::tests::{address, multi_config, second_local_ip};
        let ip = second_local_ip();
        let cfg = MuxConfig {
            advertised_ips: vec![address(0).ip(), ip],
            ..multi_config(false)
        };
        let mux = Mux::bind_config(cfg, |_, _, _, _| {}).await.unwrap();
        let sink = UdpSocket::bind((if ip.is_ipv4() { address(0).ip() } else { ip }, 0))
            .await
            .unwrap();
        let local = SocketAddr::new(ip, mux.udp_port());
        sink.connect(local).await.unwrap();
        let dst = Tuple {
            proto: Protocol::Udp,
            remote: sink.local_addr().unwrap(),
            local,
        };
        let room = RoomKey::new(1, 1);
        mux.call(room, move |s| {
            let key = PeerKey::new(1, 1);
            s.join(room, key, false).unwrap();
            let mut paths = Consent::default();
            paths.refresh(dst, true, Instant::now());
            s.peers[&key].consent.store(Arc::new(paths));
            s.blocked = Some(Blocked {
                key,
                dst,
                socket: s.sockets.source(local).unwrap().clone(),
                frame: Frame {
                    data: vec![22, 42],
                    grant: None,
                    path: None,
                },
                at: Instant::now(),
            });
        })
        .await
        .unwrap();
        let mut data = [0; 2];
        let (len, from) = timeout(Duration::from_secs(1), sink.recv_from(&mut data))
            .await
            .unwrap()
            .unwrap();
        assert_eq!((len, from, data), (2, local, [22, 42]));
    }

    #[tokio::test]
    async fn revoked_earpiece_cannot_escape_blocked_udp_tcp_or_peer_queues() {
        use crate::tests::{address, connected_pair, edge, forward_scoped};
        use fluxrtc_proto::{ScopeEpoch, VoiceScope};
        use std::future::Future;
        let mux = Mux::bind(address(0), 1, |_, _, _, _| {}).await.unwrap();
        let sink = UdpSocket::bind(address(0)).await.unwrap();
        let dst = sink.local_addr().unwrap();
        let (mut peer, _remote, mid) = connected_pair(false);
        let (e, r, _) = edge(&mut peer, mid);
        let private = VoiceScope::EarPiece {
            agent_id: "a".into(),
            owner_peer_id: "b".into(),
            owner_device_id: None,
            scope_epoch: ScopeEpoch(2),
        };
        for i in 1..=4 {
            assert_eq!(
                forward_scoped(&mut peer, &e, r, i, &private),
                SendOutcome::Queued
            );
        }
        let mut next = || loop {
            let Pending { tx, grant } = peer.next_pending(Instant::now()).unwrap();
            if grant.is_some() {
                break Frame {
                    data: tx.contents.into(),
                    grant,
                    path: None,
                };
            }
        };
        let blocked = Blocked {
            key: e.downlink.peer,
            dst: tuple(Protocol::Udp, dst),
            socket: Arc::new(UdpSocket::bind(address(0)).await.unwrap()),
            frame: next(),
            at: Instant::now(),
        };
        let (tx, rx) = mpsc::channel(2);
        tx.try_send(next()).unwrap();
        tx.try_send(next()).unwrap();
        drop(tx);
        assert!(!peer.queue_empty());
        let mut capture = Writes(vec![], true);
        {
            let mut writer = std::pin::pin!(write_frames(&mut capture, rx));
            std::future::poll_fn(|cx| {
                assert!(writer.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert!(blocked.frame.valid());
            peer.unbind(e.downlink);
            assert!(!blocked.frame.valid());
            assert!(peer.queue_empty());
            // A new grant on the same SSRC must never resurrect old frames.
            assert_eq!(edge(&mut peer, mid).0.dst_ssrc, e.dst_ssrc);
            writer.await.unwrap();
        }
        assert!(capture.0.is_empty());
        let room = RoomKey::new(1, 1);
        mux.call(room, move |s| {
            let key = peer.key();
            s.join(room, key, false).unwrap();
            let mut path = Consent::default();
            path.refresh(tuple(Protocol::Udp, dst), true, Instant::now());
            s.peers[&key].consent.store(Arc::new(path));
            s.blocked = Some(blocked);
            s.retry_udp();
            assert!(s.blocked.is_none());
            assert_eq!(s.dropped(), 1);
        })
        .await
        .unwrap();
        assert!(
            timeout(Duration::from_millis(50), sink.recv(&mut [0; 2048]))
                .await
                .is_err()
        );
    }

    #[test]
    fn tcp_probe_and_conflicting_registration_do_not_replace_writer() {
        let owner = Owner {
            shard: 0,
            peer: PeerKey::new(1, 1),
        };
        let other = Owner { shard: 1, ..owner };
        let live = SharedPaths::default();
        let rejected = SharedPaths::default();
        let mut routes = Routes::default();
        routes.apply(Route::Register(owner, "a".into(), live.clone()));
        routes.apply(Route::Register(other, "b".into(), rejected.clone()));
        let now = Instant::now();
        let first = tuple(Protocol::Tcp, crate::tests::address(9000));
        let second = tuple(Protocol::Tcp, crate::tests::address(9001));
        let (active, _rx) = mpsc::channel(2);
        let (probe, _rx2) = mpsc::channel(2);
        routes.apply(Route::Verified(
            owner,
            first,
            true,
            now,
            Some(active.clone()),
        ));
        routes.apply(Route::Verified(
            owner,
            second,
            false,
            now,
            Some(probe.clone()),
        ));
        routes.apply(Route::Verified(
            other,
            first,
            true,
            now,
            Some(probe.clone()),
        ));
        routes.apply(Route::Verified(
            owner,
            first,
            false,
            now,
            Some(probe.clone()),
        ));
        assert!(rejected.load().writers.is_empty());
        assert_eq!(live.load().writers.len(), 1);
        assert!(live.load().writers[&first].same_channel(&active));
        routes.apply(Route::Verified(
            owner,
            second,
            true,
            now,
            Some(probe.clone()),
        ));
        assert!(live.load().writers[&second].same_channel(&probe));
        assert!(live.load().writers[&first].same_channel(&active));
    }

    #[test]
    fn selected_prior_tuple_outlives_six_second_ice_preference_window() {
        let now = Instant::now();
        let owner = Owner {
            shard: 0,
            peer: PeerKey::new(1, 1),
        };
        let mut routes = Routes::default();
        let first = tuple(Protocol::Udp, crate::tests::address(9000));
        let second = tuple(Protocol::Udp, crate::tests::address(9001));
        routes.apply(Route::Register(owner, "abc".into(), SharedPaths::default()));
        routes.apply(Route::Verified(owner, first, true, now, None));
        routes.apply(Route::Verified(owner, second, true, now, None));
        let later = now + Duration::from_millis(9999);
        assert_eq!(routes.lookup(first, later), Some(owner));
        routes.apply(Route::Selected(owner, first, later));
        assert_eq!(routes.lookup(first, later + GRACE), Some(owner));
        assert_eq!(routes.lookup(second, later + GRACE), None);
        assert_eq!(routes.lookup(first, now + CONSENT), None);
    }

    #[test]
    fn old_consent_refresh_cannot_reclaim_reassigned_tuple() {
        let first = Owner {
            shard: 0,
            peer: PeerKey::new(1, 1),
        };
        let other = Owner { shard: 1, ..first };
        let mut routes = Routes::default();
        let a = tuple(Protocol::Udp, crate::tests::address(9000));
        let b = tuple(Protocol::Udp, crate::tests::address(9001));
        let now = Instant::now();
        let later = now + GRACE;
        routes.apply(Route::Register(first, "a".into(), SharedPaths::default()));
        routes.apply(Route::Register(other, "b".into(), SharedPaths::default()));
        routes.apply(Route::Verified(first, a, true, now, None));
        routes.apply(Route::Verified(first, b, true, now, None));
        routes.apply(Route::Verified(other, a, true, later, None));
        routes.apply(Route::Verified(first, b, false, later, None));
        assert_eq!(routes.lookup(a, later), Some(other));
        assert_eq!(routes.lookup(b, later), Some(first));
    }

    #[test]
    fn selected_path_is_outside_bounded_nomination_history() {
        let now = Instant::now();
        let owner = Owner {
            shard: 0,
            peer: PeerKey::new(1, 1),
        };
        let paths = SharedPaths::default();
        let mut routes = Routes::default();
        let addr = |port| tuple(Protocol::Udp, crate::tests::address(port));
        routes.apply(Route::Register(owner, "host".into(), paths.clone()));
        routes.apply(Route::Verified(owner, addr(9000), true, now, None));
        routes.apply(Route::Selected(owner, addr(9000), now));
        for port in 9001..=9010 {
            routes.apply(Route::Verified(owner, addr(port), true, now, None));
        }
        assert_eq!(routes.tuples.len(), 1 + MAX_CANDIDATES);
        assert_eq!(routes.lookup(addr(9001), now), None);
        assert_eq!(paths.load().selected.unwrap().addr, addr(9000));
        assert_eq!(routes.lookup(addr(9000), now + GRACE), Some(owner));
        assert_eq!(routes.lookup(addr(9000), now + CONSENT), None);
        let switched = now + GRACE;
        routes.apply(Route::Selected(owner, addr(9010), switched));
        assert_eq!(paths.load().selected.unwrap().addr, addr(9010));
        assert_eq!(routes.lookup(addr(9000), switched + GRACE), None);
    }

    // Use a one-byte socket so we can suspend the writer before the length
    // prefix or halfway through it, independently of downlink revocation.
    async fn blocked_tcp_path(expire: bool, partial: bool) {
        use std::future::Future;
        use tokio::io::{duplex, AsyncWriteExt};
        let owner = Owner {
            shard: 0,
            peer: PeerKey::new(1, 1),
        };
        let addr = tuple(Protocol::Tcp, crate::tests::address(9876));
        let paths = SharedPaths::default();
        let (tx, mut rx) = mpsc::channel(2);
        let mut routes = Routes::default();
        routes.apply(Route::Register(owner, "host".into(), paths.clone()));
        let now = Instant::now();
        let verified = if expire {
            now - CONSENT + Duration::from_millis(80)
        } else {
            now
        };
        routes.apply(Route::Verified(
            owner,
            addr,
            true,
            verified,
            Some(tx.clone()),
        ));
        let path = paths.load().path(addr, now).unwrap();
        let grant = Grant::new();
        let frame = Frame {
            data: vec![1, 2, 3],
            grant: Some(grant.clone()),
            path: Some(TcpLease::new(&paths, &tx, path)),
        };
        assert!(frame.valid());
        tx.try_send(frame).unwrap();
        rx.close();
        let (mut out, mut sink) = duplex(1);
        if !partial {
            out.write_all(&[9]).await.unwrap();
        }
        let mut writer = std::pin::pin!(write_frames(out, rx));
        std::future::poll_fn(|cx| {
            assert!(writer.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        if expire {
            sleep_until(path.until.into()).await;
            assert!(!paths.load().allows(addr, Instant::now()));
        } else {
            let (replacement, _rx) = mpsc::channel(1);
            routes.apply(Route::Verified(
                owner,
                addr,
                true,
                Instant::now(),
                Some(replacement),
            ));
            assert!(paths.load().allows(addr, Instant::now()));
            assert!(!paths.load().writers[&addr].same_channel(&tx));
        }
        assert!(grant.valid());
        assert_eq!(sink.read_u8().await.unwrap(), if partial { 0 } else { 9 });
        let result = timeout(Duration::from_secs(1), writer).await.unwrap();
        assert_eq!(result.is_err(), partial);
        assert_eq!(sink.read(&mut [0; 8]).await.unwrap(), 0);
    }
    #[tokio::test]
    async fn tcp_consent_expires_while_writable_is_pending() {
        blocked_tcp_path(true, false).await;
    }
    #[tokio::test]
    async fn tcp_replaced_connection_discards_full_frame() {
        blocked_tcp_path(false, false).await;
    }
    #[tokio::test]
    async fn tcp_replaced_connection_closes_partial_frame() {
        blocked_tcp_path(false, true).await;
    }
}

//! Single socket owner classifies by ICE ufrag or consented tuple. Room-affine
//! workers own all Rtc instances, clocks, and forwarding state. Control closures
//! and the event handler execute on the owning shard and must never block.
use crate::{
    arena::{PacketArena, PacketLease},
    invalid,
    peer::{Peer, PeerEvent},
    scheduler::{preferred, BURST},
    spsc,
    timers::Timers,
    turn::{TurnConfig, TurnService},
};
use fluxrtc_proto::{
    ArenaStats, EgressSink, ForwardEdge, IngressPacketRef, PacketRewrite, PeerKey, RoomKey,
    SendOutcome,
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use str0m::{ice::StunMessage, net::Protocol};
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::{mpsc, oneshot, Notify},
    task::JoinSet,
    time::{sleep_until, timeout},
};

type Tuple = (Protocol, SocketAddr);
type Writer = mpsc::Sender<Vec<u8>>;
type Command = Box<dyn FnOnce(&mut Shard) + Send>;
const GRACE: Duration = Duration::from_secs(3);
const CONSENT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
struct Owner {
    shard: usize,
    peer: PeerKey,
}
enum Route {
    Inspect(usize, oneshot::Sender<ArenaStats>),
    Register(Owner, String),
    Forget(Owner),
    Verified(Owner, Tuple, bool, Instant),
}
#[derive(Default)]
struct Paths {
    current: Option<Tuple>,
    previous: Option<Tuple>,
}
#[derive(Default)]
struct Routes {
    ice: HashMap<String, Owner>,
    owners: HashMap<Owner, (String, Paths)>,
    tuples: HashMap<Tuple, (Owner, Instant)>,
}
impl Routes {
    fn lookup(&self, tuple: Tuple, bytes: &[u8], now: Instant) -> Option<Owner> {
        if bytes.starts_with(&[0, 1]) {
            let msg = StunMessage::parse(bytes).ok()?;
            let (local, _) = msg.split_username()?;
            return self.ice.get(local).copied();
        }
        self.tuples
            .get(&tuple)
            .filter(|(_, expiry)| *expiry > now)
            .map(|v| v.0)
    }
    fn apply(&mut self, cmd: Route) {
        match cmd {
            Route::Inspect(..) => unreachable!("handled at the socket owner"),
            Route::Register(owner, ufrag) => {
                self.apply(Route::Forget(owner));
                self.ice.insert(ufrag.clone(), owner);
                self.owners.insert(owner, (ufrag, Paths::default()));
            }
            Route::Forget(owner) => {
                if let Some((frag, p)) = self.owners.remove(&owner) {
                    self.ice.remove(&frag);
                    for addr in [p.current, p.previous].into_iter().flatten() {
                        if self.tuples.get(&addr).is_some_and(|v| v.0 == owner) {
                            self.tuples.remove(&addr);
                        }
                    }
                }
            }
            Route::Verified(owner, tuple, nominated, now) => {
                let Some((_, paths)) = self.owners.get_mut(&owner) else {
                    return;
                };
                if self
                    .tuples
                    .get(&tuple)
                    .is_some_and(|&(other, t)| other != owner && t > now)
                {
                    return;
                }
                if paths.current != Some(tuple) {
                    if !nominated {
                        return;
                    }
                    if let Some(prev) = paths.previous.take() {
                        if self.tuples.get(&prev).is_some_and(|v| v.0 == owner) {
                            self.tuples.remove(&prev);
                        }
                    }
                    paths.previous = paths.current.replace(tuple);
                    if let Some(old) = paths.previous.and_then(|a| self.tuples.get_mut(&a)) {
                        if old.0 == owner {
                            old.1 = old.1.min(now + GRACE)
                        }
                    }
                }
                self.tuples.insert(tuple, (owner, now + CONSENT));
            }
        }
    }
}

struct Datagram {
    peer: PeerKey,
    source: Tuple,
    at: Instant,
    bytes: PacketLease,
    writer: Option<Writer>,
}
struct Inlet {
    arena: PacketArena,
    queue: spsc::Producer<Datagram>,
    wake: Arc<Notify>,
}
struct Dispatcher {
    routes: Routes,
    inlets: Vec<Inlet>,
}
impl Dispatcher {
    fn apply(&mut self, c: Route) {
        match c {
            Route::Inspect(index, reply) => {
                let _ = reply.send(self.inlets[index].arena.stats());
            }
            other => self.routes.apply(other),
        }
    }
    fn dispatch(&mut self, source: Tuple, bytes: &[u8], writer: Option<Writer>) {
        let at = Instant::now();
        let Some(owner) = self.routes.lookup(source, bytes, at) else {
            return;
        };
        let inlet = &mut self.inlets[owner.shard];
        let Ok(bytes) = inlet.arena.store(bytes) else {
            return;
        };
        if inlet
            .queue
            .try_push(Datagram {
                peer: owner.peer,
                source,
                at,
                bytes,
                writer,
            })
            .is_ok()
        {
            inlet.wake.notify_one()
        }
    }
    async fn run(
        mut self,
        socket: Arc<UdpSocket>,
        listener: TcpListener,
        mut routes: mpsc::Receiver<Route>,
    ) {
        let mut buf = vec![0; 65536];
        let mut streams = JoinSet::new();
        let (tx, mut frames) = mpsc::channel::<(SocketAddr, Vec<u8>, Writer)>(256);
        loop {
            for _ in 0..BURST {
                let Ok(c) = routes.try_recv() else { break };
                self.apply(c)
            }
            tokio::select! {
                cmd = routes.recv() => match cmd {
                    Some(c) => self.apply(c),
                    None => return,
                },
                result = socket.readable() => {
                    if result.is_err() { return }
                    // An answered ICE check and its first DTLS datagram can
                    // wake this task together. Install the route first.
                    for _ in 0..BURST {
                        let Ok(c) = routes.try_recv() else { break };
                        self.apply(c);
                    }
                    for _ in 0..BURST {
                        let Ok((n, src)) = socket.try_recv_from(&mut buf) else { break };
                        self.dispatch((Protocol::Udp, src), &buf[..n], None);
                    }
                }
                Ok((stream, addr)) = listener.accept(), if streams.len() < 1024 => {
                    streams.spawn(tcp_stream(stream, addr, tx.clone()));
                }
                Some(_) = streams.join_next(), if !streams.is_empty() => {}
                Some((addr, bytes, writer)) = frames.recv() => {
                    self.dispatch((Protocol::Tcp, addr), &bytes, Some(writer));
                }
            }
        }
    }
}

async fn tcp_stream(
    stream: TcpStream,
    addr: SocketAddr,
    frames: mpsc::Sender<(SocketAddr, Vec<u8>, Writer)>,
) -> io::Result<()> {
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
                .send((addr, bytes, send.clone()))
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
    mut rx: mpsc::Receiver<Vec<u8>>,
) -> io::Result<()> {
    let mut wire = Vec::new();
    while let Some(bytes) = rx.recv().await {
        let len = u16::try_from(bytes.len()).map_err(invalid)?;
        wire.clear();
        wire.extend_from_slice(&len.to_be_bytes());
        wire.extend_from_slice(&bytes);
        timeout(CONSENT, out.write_all(&wire)).await??;
    }
    Ok(())
}

pub struct Mux {
    addr: SocketAddr,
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
        mut factory: impl FnMut(usize) -> H,
    ) -> io::Result<Self>
    where
        H: FnMut(&mut Shard, RoomKey, PeerKey, PeerEvent) + Send + 'static,
    {
        if !(1..=256).contains(&count) || addr.ip().is_unspecified() {
            return Err(invalid("expected advertised address and 1..=256 shards"));
        }
        let udp = std::net::UdpSocket::bind(addr)?;
        udp.set_nonblocking(true)?;
        let sock = socket2::SockRef::from(&udp);
        let _ = sock.set_recv_buffer_size(4 << 20);
        let _ = sock.set_send_buffer_size(4 << 20);
        let socket = Arc::new(UdpSocket::from_std(udp)?);
        let addr = socket.local_addr()?;
        let listener = TcpListener::bind(addr).await?;
        let (updates, rx) = mpsc::channel(4096);
        let mut tasks = JoinSet::new();
        let mut commands = Vec::new();
        let mut inlets = Vec::new();
        for index in 0..count {
            let (queue, incoming) = spsc::channel(1024);
            let wake = Arc::new(Notify::new());
            inlets.push(Inlet {
                queue,
                arena: PacketArena::new(256, 1024, 16),
                wake: wake.clone(),
            });
            let (tx, control) = mpsc::channel(256);
            commands.push(tx);
            let worker = Shard {
                index,
                count,
                addr,
                socket: socket.clone(),
                routes: updates.clone(),
                timers: Timers::default(),
                peers: HashMap::new(),
                ready: VecDeque::new(),
                queued: HashSet::new(),
                incoming,
                wake,
                blocked: None,
                dropped: spsc::Padded::default(),
            };
            tasks.spawn(worker.run(control, factory(index)));
        }
        tasks.spawn(
            Dispatcher {
                routes: Routes::default(),
                inlets,
            }
            .run(socket, listener, rx),
        );
        Ok(Self {
            addr,
            commands,
            updates,
            _tasks: tasks,
        })
    }
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
    pub async fn turn(&self, port: u16, secret: String) -> io::Result<TurnService> {
        TurnService::bind(
            self.addr.ip(),
            TurnConfig {
                advertised_ips: vec![self.addr.ip()],
                udp_mux_port: self.addr.port(),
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
#[derive(Default)]
struct Consent {
    current: Option<(Tuple, Instant)>,
    previous: Option<(Tuple, Instant)>,
}
impl Consent {
    fn refresh(&mut self, tuple: Tuple, nomination: bool, now: Instant) {
        if self.current.is_some_and(|(addr, _)| addr == tuple) {
            self.current = Some((tuple, now + CONSENT));
        } else if nomination {
            self.previous = self.current.map(|(addr, end)| (addr, end.min(now + GRACE)));
            self.current = Some((tuple, now + CONSENT));
        }
    }
    fn allows(&self, dest: Tuple, now: Instant) -> bool {
        [self.current, self.previous]
            .into_iter()
            .flatten()
            .any(|(a, t)| a == dest && t > now)
    }
}

struct Member {
    room: RoomKey,
    peer: Peer,
    consent: Consent,
    frag: String,
    writer: Option<(SocketAddr, Writer)>,
}
pub struct Shard {
    pub index: usize,
    count: usize,
    addr: SocketAddr,
    socket: Arc<UdpSocket>,
    routes: mpsc::Sender<Route>,
    timers: Timers,
    peers: HashMap<PeerKey, Member>,
    incoming: spsc::Consumer<Datagram>,
    wake: Arc<Notify>,
    ready: VecDeque<PeerKey>,
    queued: HashSet<PeerKey>,
    blocked: Option<(PeerKey, SocketAddr, Vec<u8>, Instant)>,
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
            || room.index() % self.count != self.index
            || key == PeerKey::INVALID
            || self.peers.keys().any(|k| k.slot == key.slot)
        {
            return Err(invalid("invalid room or occupied peer slot"));
        }
        let mut peer = Peer::new(key, true, red, Instant::now())?;
        peer.add_host(self.addr, false)?;
        peer.add_host(self.addr, true)?;
        let frag = peer.ufrag();
        let registration = self.routes.try_reserve().map_err(invalid)?;
        if !self.timers.update(key, peer.deadline()) {
            return Err(invalid("stale peer generation"));
        }
        registration.send(Route::Register(self.owner(key), frag.clone()));
        self.peers.insert(
            key,
            Member {
                room,
                peer,
                consent: Consent::default(),
                frag,
                writer: None,
            },
        );
        self.schedule(key);
        Ok(())
    }
    pub fn leave(&mut self, key: PeerKey) -> io::Result<()> {
        let permit = self.routes.try_reserve().map_err(invalid)?;
        self.peers.remove(&key);
        self.timers.remove(key);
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
            self.routes
                .try_send(Route::Register(owner, frag.clone()))
                .map_err(invalid)?;
            member.consent = Consent::default();
            member.frag = frag;
            member.writer = None;
        }
        self.schedule(key);
        result
    }
    fn schedule(&mut self, key: PeerKey) {
        if let Some(m) = self.peers.get(&key) {
            self.timers.update(key, m.peer.deadline());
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
        let (proto, source) = d.source;
        if let Ok(Some(nom)) =
            member
                .peer
                .receive(Instant::now(), proto, source, self.addr, &d.bytes)
        {
            if self
                .routes
                .try_send(Route::Verified(owner, d.source, nom, d.at))
                .is_err()
            {
                self.dropped.0 += 1
            }
            member.consent.refresh(d.source, nom, d.at);
            if let Some(writer) = d.writer {
                member.writer = Some((source, writer))
            }
        }
        self.schedule(d.peer);
    }
    fn retry_udp(&mut self) {
        let Some((key, dst, data, at)) = self.blocked.take() else {
            return;
        };
        if at.elapsed() > Duration::from_millis(100)
            || !self.peers.get(&key).is_some_and(|m| {
                data.starts_with(&[1, 1]) || m.consent.allows((Protocol::Udp, dst), Instant::now())
            })
        {
            self.dropped.0 += 1
        } else if let Err(e) = self.socket.try_send_to(&data, dst) {
            if e.kind() == io::ErrorKind::WouldBlock {
                self.blocked = Some((key, dst, data, at))
            } else {
                self.dropped.0 += 1
            }
        }
    }
    fn flush(&mut self, key: PeerKey) {
        if self.blocked.is_some() {
            return;
        }
        let Some(m) = self.peers.get_mut(&key) else {
            return;
        };
        let now = Instant::now();
        for _ in 0..BURST {
            let Some(tx) = m.peer.transmit(now) else {
                break;
            };
            // STUN transactions may establish consent. DTLS and SRTP require
            // live consent even if an ICE implementation still holds a path.
            if !tx.contents.starts_with(&[1, 1])
                && !tx.contents.starts_with(&[1, 17])
                && !m.consent.allows((tx.proto, tx.destination), now)
            {
                self.dropped.0 += 1;
                continue;
            }
            let bytes: Vec<u8> = tx.contents.into();
            if tx.proto == Protocol::Tcp {
                if !m
                    .writer
                    .as_ref()
                    .is_some_and(|(addr, w)| *addr == tx.destination && w.try_send(bytes).is_ok())
                {
                    self.dropped.0 += 1
                }
            } else if let Err(e) = self.socket.try_send_to(&bytes, tx.destination) {
                if e.kind() == io::ErrorKind::WouldBlock {
                    self.blocked = Some((key, tx.destination, bytes, now));
                    break;
                }
                self.dropped.0 += 1;
            }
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
                _ = self.socket.writable(), if self.blocked.is_some() => self.retry_udp(),
            }
            for i in 0..BURST {
                let Some(d) = self.incoming.try_pop() else {
                    break;
                };
                if let Some(m) = self.peers.get(&d.peer) {
                    lanes[m.peer.priority(&d.bytes) as usize].push_back(d);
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
                if self.peers.get(&key).is_some_and(|m| m.peer.has_pending()) {
                    self.schedule(key)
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
    #[derive(Default)]
    struct Writes(Vec<Vec<u8>>);
    impl AsyncWrite for Writes {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            data: &[u8],
        ) -> Poll<io::Result<usize>> {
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
        tx.try_send(vec![1, 2, 3]).unwrap();
        tx.try_send(vec![9; 65535]).unwrap();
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
        let a = (Protocol::Udp, "127.0.0.1:7000".parse().unwrap());
        let b = (Protocol::Udp, "127.0.0.1:7001".parse().unwrap());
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
        let first = (Protocol::Udp, "127.0.0.1:9090".parse().unwrap());
        let second = (Protocol::Udp, "127.0.0.1:9091".parse().unwrap());
        let mut routes = Routes::default();
        let now = Instant::now();
        routes.apply(Route::Register(owner, "abc".into()));
        routes.apply(Route::Verified(owner, first, true, now));
        routes.apply(Route::Verified(owner, second, false, now));
        assert_eq!(routes.lookup(first, b"media", now), Some(owner));
        assert_eq!(routes.lookup(second, b"media", now), None);
        assert_eq!(routes.lookup((Protocol::Tcp, first.1), b"media", now), None);
        routes.apply(Route::Verified(owner, second, true, now));
        assert_eq!(routes.lookup(first, b"media", now), Some(owner));
        assert_eq!(routes.lookup(first, b"media", now + GRACE), None);
        assert_eq!(routes.lookup(second, b"media", now + GRACE), Some(owner));
        assert_eq!(routes.lookup(second, b"media", now + CONSENT), None);
        routes.apply(Route::Forget(owner));
        assert!(routes.tuples.is_empty());
    }
}

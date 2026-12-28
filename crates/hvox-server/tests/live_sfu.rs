#![forbid(unsafe_code)]
use futures_util::{SinkExt, StreamExt};
use hvox_proto::*;
use hvox_server::{HvoxRoomHandle, HvoxServer, LiveSfuBackend, ServerConfig};
use hvox_transport::{
    str0m::{
        media::{Direction, MediaKind as Kind, Mid},
        net::Protocol,
    },
    Peer, PeerEvent,
};
use std::time::{Duration, Instant};
use tokio::{
    net::{TcpListener, TcpStream, UdpSocket},
    time::timeout,
};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const OPUS: &[u8] = &[0xf8, 0xff, 0xfe];
const IDR: &[u8] = &[
    24, 0, 5, 0x67, 0x42, 0xe0, 0x1f, 0x80, 0, 2, 0x68, 0xc0, 0, 4, 0x65, 0x88, 0x84, 0x21,
];
const PRIVATE: &[u8] = &[0xba; 160];

struct App {
    server: HvoxServer<LiveSfuBackend>,
    room: HvoxRoomHandle<LiveSfuBackend>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for App {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl App {
    async fn start() -> Self {
        Self::start_with_ips(vec!["127.0.0.1".parse().unwrap()]).await
    }
    async fn start_with_ips(advertised_ips: Vec<std::net::IpAddr>) -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listen = listener.local_addr().unwrap();
        let cfg = ServerConfig {
            listen,
            advertised_ips,
            udp_mux_port: 0,
            ice_tcp_port: 0,
            stun_turn_port: 0,
            workers: 2.try_into().unwrap(),
            ..Default::default()
        };
        let server = HvoxServer::bind_live(cfg).await.unwrap();
        let cfg = server.config();
        assert_ne!(cfg.udp_mux_port, 0);
        assert_ne!(cfg.stun_turn_port, 0);
        assert_ne!(cfg.ice_tcp_port, cfg.udp_mux_port);
        TcpStream::connect((cfg.advertised_ips[0], cfg.ice_tcp_port))
            .await
            .unwrap();
        let router = server.router();
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        // Exercise a nonzero Mux shard and its distinct router-local RoomKey.
        for id in ["other", "live"] {
            http.post(format!("http://{listen}/api/v1/rooms"))
                .json(&serde_json::json!({"room_id":id,"host_passcode":"host-secret"}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
        }
        let room = server.room("live").unwrap();
        Self { server, room, task }
    }
    async fn client(&self, name: &str, slot: u32) -> Client {
        let req = JoinRoomRequest {
            protocol_version: PROTOCOL_VERSION,
            display_name: name.into(),
            passcode: None,
            resume_ticket: None,
            companions: vec![CompanionBadge {
                agent_id: "assistant".into(),
                display_name: "Assistant".into(),
                active: true,
            }],
        };
        let j: JoinRoomResponse = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!(
                "http://{}/api/v1/rooms/live/join",
                self.server.config().listen
            ))
            .json(&req)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let (ws, _) = connect_async(j.ws_url).await.unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut peer = Peer::new(PeerKey::new(slot, 1), false, false, Instant::now()).unwrap();
        peer.add_host(socket.local_addr().unwrap(), false).unwrap();
        let mut c = Client {
            ws,
            id: j.peer_id,
            socket,
            peer,
            seen: vec![],
            keyframes: vec![],
            offer: String::new(),
        };
        c.send(HvoxClientMsg::Auth {
            protocol_version: PROTOCOL_VERSION,
            session_ticket: j.session_ticket,
        })
        .await;
        assert!(matches!(c.recv().await, HvoxServerMsg::Welcome { .. }));
        c
    }
    async fn pair(&self, whisper: bool) -> (Client, Client, Vec<Track>) {
        let mut a = self.client("alice", 1).await;
        let mut b = self.client("bob", 2).await;
        let mic = a.add(Kind::Audio, Direction::SendOnly, "mic").await;
        let cam = a.add(Kind::Video, Direction::SendOnly, "cam").await;
        let private = if whisper {
            Some(
                a.add(Kind::Audio, Direction::SendOnly, "alice-whisper")
                    .await,
            )
        } else {
            None
        };
        b.add(Kind::Audio, Direction::RecvOnly, "receiveaudio")
            .await;
        b.add(Kind::Video, Direction::RecvOnly, "receivevideo")
            .await;
        if whisper {
            b.add(Kind::Audio, Direction::RecvOnly, "receiveextra")
                .await;
        }
        let mut tracks = vec![
            a.bind(mic, 0, CodecKind::Opus),
            a.bind(cam, 1, CodecKind::H264),
        ];
        if let Some(mid) = private {
            tracks.push(a.bind(mid, 2, CodecKind::Pcmu));
        }
        for _ in 0..1200 {
            pump(&mut a, &mut b).await;
            if a.peer.connected() && b.peer.connected() {
                return (a, b, tracks);
            }
        }
        panic!("ICE/DTLS did not connect");
    }
}

struct Track {
    mid: Mid,
    codec: CodecKind,
    edge: ForwardEdge,
    seq: u64,
}
struct Client {
    id: String,
    ws: Socket,
    socket: UdpSocket,
    peer: Peer,
    seen: Vec<(CodecKind, Vec<u8>)>,
    keyframes: Vec<Mid>,
    offer: String,
}
impl Client {
    async fn send(&mut self, msg: HvoxClientMsg) {
        self.ws
            .send(Message::Text(serde_json::to_string(&msg).unwrap().into()))
            .await
            .unwrap();
    }
    async fn recv(&mut self) -> HvoxServerMsg {
        loop {
            match self.next_signal().await {
                HvoxServerMsg::DownlinkMapped { .. } | HvoxServerMsg::DownlinkUnmapped { .. } => {
                    continue
                }
                other => return other,
            }
        }
    }
    async fn next_signal(&mut self) -> HvoxServerMsg {
        timeout(Duration::from_secs(4), async {
            loop {
                let v = self.ws.next().await.unwrap().unwrap();
                let msg = serde_json::from_str(v.to_text().unwrap()).unwrap();
                match msg {
                    HvoxServerMsg::LayerDemand { .. } | HvoxServerMsg::PeerJoined { .. } => {
                        continue
                    }
                    other => return other,
                }
            }
        })
        .await
        .expect("WS timeout")
    }
    async fn add(&mut self, kind: Kind, dir: Direction, stream: &str) -> Mid {
        let (mid, sdp) = self.peer.offer(kind, dir, stream.into()).unwrap();
        self.offer = sdp.clone();
        self.send(HvoxClientMsg::SdpOffer { sdp }).await;
        let msg = self.recv().await;
        let HvoxServerMsg::SdpAnswer { sdp } = msg else {
            panic!("expected SDP answer: {msg:?}")
        };
        self.peer.accept(&sdp).unwrap();
        mid
    }
    fn bind(&mut self, mid: Mid, slot: u16, codec: CodecKind) -> Track {
        let downlink = DownlinkKey::new(self.peer.key(), slot, 1);
        let b = self
            .peer
            .bind(downlink, mid, None, codec, ScopeEpoch(0))
            .unwrap();
        Track {
            mid,
            codec,
            seq: 0,
            edge: ForwardEdge {
                downlink,
                dst_pt: b.pt,
                dst_ssrc: b.ssrc,
                target_layer: QualityLayer::High,
                scope_epoch: ScopeEpoch(0),
            },
        }
    }
    fn publish(&mut self, t: &mut Track, payload: &[u8]) {
        let step = if t.codec.clock_rate() == 90_000 {
            3000
        } else {
            t.codec.clock_rate() / 50
        };
        self.fragment(t, payload, (t.seq as u32 + 1) * step, true);
    }
    fn fragment(&mut self, t: &mut Track, payload: &[u8], rtp_timestamp: u32, marker: bool) {
        t.seq += 1;
        let video = t.codec.clock_rate() == 90_000;
        let header = RtpHeaderMeta {
            seq_no: t.seq,
            rtp_timestamp,
            marker,
            pt: t.edge.dst_pt,
            ..Default::default()
        };
        let pkt = IngressPacketRef {
            room: RoomKey::new(0, 1),
            publisher: PeerKey::new(3, 1),
            track: TrackKey::new(1, 1),
            kind: if video {
                MediaKind::Camera
            } else {
                MediaKind::Audio
            },
            codec: t.codec,
            layer: None,
            scope: &VoiceScope::Public,
            scope_epoch: ScopeEpoch(0),
            header,
            video_meta: None,
            payload,
            arrival: Tick::ZERO,
        };
        let rewrite = PacketRewrite {
            dst_pt: t.edge.dst_pt,
            dst_ssrc: t.edge.dst_ssrc,
            reset_seq_anchor: false,
            layer: QualityLayer::High,
            scope_epoch: ScopeEpoch(0),
        };
        assert_eq!(
            self.peer.try_send(&t.edge, &pkt, rewrite),
            SendOutcome::Queued
        );
    }
    async fn step(&mut self) {
        let now = Instant::now();
        if self.peer.deadline() <= now {
            self.peer.timeout(now).unwrap();
        }
        while let Some(t) = self.peer.transmit(Instant::now()) {
            self.socket
                .send_to(&t.contents, t.destination)
                .await
                .unwrap();
        }
        let mut buf = [0u8; 4096];
        while let Ok((n, src)) = self.socket.try_recv_from(&mut buf) {
            self.peer
                .receive(
                    Instant::now(),
                    Protocol::Udp,
                    src,
                    self.socket.local_addr().unwrap(),
                    &buf[..n],
                )
                .unwrap();
        }
        while let Some(e) = self.peer.event() {
            match e {
                PeerEvent::Media(p) => self.seen.push((p.codec, p.payload.to_vec())),
                PeerEvent::Rtc(e) => {
                    if let hvox_transport::str0m::Event::KeyframeRequest(k) = *e {
                        self.keyframes.push(k.mid);
                    }
                }
            }
        }
    }
}
async fn pump(a: &mut Client, b: &mut Client) {
    a.step().await;
    b.step().await;
    tokio::time::sleep(Duration::from_millis(2)).await;
}

#[tokio::test]
async fn encrypted_opus_and_h264_reach_subscriber() {
    let app = App::start().await;
    let (mut a, mut b, mut tracks) = app.pair(false).await;
    for i in 0..400 {
        if i % 8 == 0 {
            a.publish(&mut tracks[0], OPUS);
            a.publish(&mut tracks[1], IDR);
        }
        pump(&mut a, &mut b).await;
        if b.seen
            .iter()
            .any(|(c, p)| *c == CodecKind::Opus && p == OPUS)
            && b.seen
                .iter()
                .any(|(c, p)| *c == CodecKind::H264 && p == IDR)
        {
            return;
        }
    }
    panic!("public media missing: {:?}", b.seen.len());
}

#[tokio::test]
async fn encrypted_private_mid_only_reaches_confirmed_companion_until_revoke() {
    let app = App::start().await;
    let (mut a, mut b, mut tracks) = app.pair(true).await;
    let id = a.id.clone();
    let stats = || {
        app.room
            .inspect_backend(|backend| backend.tap_stats(&id, "assistant").unwrap())
            .unwrap()
    };
    app.room
        .register_companion_lease(&id, "assistant", 1, app.server.now_us() + 30_000_000)
        .unwrap();
    app.room
        .inspect_backend(|backend| backend.set_room_agent_consent(&id, "room", true))
        .unwrap()
        .unwrap();
    let public = || {
        app.room
            .inspect_backend(|backend| backend.room_agent_stats(&id, "room").unwrap())
            .unwrap()
    };
    let mid = tracks[2].mid.to_string();
    a.send(HvoxClientMsg::RequestWhisperGrant {
        request_id: 91,
        dedicated_mid: mid.clone(),
        target_agent_ids: vec!["assistant".into()],
        ttl_ms: 20_000,
    })
    .await;
    let msg = a.recv().await;
    let HvoxServerMsg::WhisperGrantIssued {
        grant,
        scope_epoch,
        request_id: 91,
        ..
    } = msg
    else {
        panic!("{msg:?}")
    };
    a.send(HvoxClientMsg::ActivateWhisperTrack {
        request_id: 91,
        dedicated_mid: mid.clone(),
        grant,
    })
    .await;
    let ack = a.recv().await;
    assert_eq!(
        ack,
        HvoxServerMsg::WhisperTrackActivated {
            request_id: 91,
            dedicated_mid: mid,
            scope_epoch
        }
    );
    for i in 0..100 {
        if i % 8 == 0 {
            a.publish(&mut tracks[0], OPUS);
            a.publish(&mut tracks[2], PRIVATE);
        }
        pump(&mut a, &mut b).await;
    }
    let before = stats();
    let public_before = public();
    assert!(public_before.authorized_packets > 0);
    assert_eq!(public_before.last_epoch, ScopeEpoch(0));
    assert_eq!(public_before.pcm_frames, 0);
    assert!(before.pcm_frames >= 2, "{before:?}");
    assert!(before.last_downlink.is_some());
    assert_eq!(before.last_epoch, scope_epoch);
    a.send(HvoxClientMsg::RevokeWhisperScope { scope_epoch })
        .await;
    assert_eq!(
        a.recv().await,
        HvoxServerMsg::WhisperScopeRevoked { scope_epoch }
    );
    let stopped = stats();
    for i in 0..80 {
        if i % 8 == 0 {
            a.publish(&mut tracks[2], PRIVATE);
        }
        pump(&mut a, &mut b).await;
    }
    assert_eq!(stopped.authorized_packets, stats().authorized_packets);
    assert_eq!(public().pcm_frames, 0);
    assert_eq!(public().last_epoch, ScopeEpoch(0));
    assert!(!b.seen.is_empty());
    assert!(b
        .seen
        .iter()
        .all(|(c, p)| *c == CodecKind::Opus && p == OPUS));
}

#[tokio::test]
async fn activation_needs_negotiated_audio_and_current_generation() {
    let app = App::start().await;
    let mut a = app.client("alice", 1).await;
    let id = a.id.clone();
    let deadline = app.server.now_us() + 60_000_000;
    app.room
        .register_companion_lease(&id, "assistant", 1, deadline)
        .unwrap();
    a.send(HvoxClientMsg::RequestWhisperGrant {
        request_id: 17,
        dedicated_mid: "pending".into(),
        target_agent_ids: vec!["assistant".into()],
        ttl_ms: 20_000,
    })
    .await;
    let HvoxServerMsg::WhisperGrantIssued {
        grant, scope_epoch, ..
    } = a.recv().await
    else {
        panic!("missing grant")
    };
    let activate = HvoxClientMsg::ActivateWhisperTrack {
        request_id: 17,
        dedicated_mid: "pending".into(),
        grant,
    };
    a.send(activate.clone()).await;
    assert!(matches!(a.recv().await,HvoxServerMsg::Error{code,..} if code=="whisper_not_ready"));
    app.room
        .register_companion_lease(&id, "assistant", 2, deadline)
        .unwrap();
    assert_eq!(
        a.recv().await,
        HvoxServerMsg::WhisperScopeRevoked { scope_epoch }
    );
    a.send(activate).await;
    assert!(matches!(a.recv().await,HvoxServerMsg::Error{code,..} if code=="scope_revoked"));
}

#[tokio::test]
async fn resubscription_replays_complete_h264_gop_without_new_publisher_packets() {
    let app = App::start().await;
    let (mut a, mut b, mut tracks) = app.pair(false).await;
    let subscribe = |layer| HvoxClientMsg::SetSubscription {
        publisher_id: a.id.clone(),
        kind: MediaKind::Camera,
        layer,
    };
    let off = subscribe(None);
    let on = subscribe(Some(QualityLayer::High));
    b.send(off).await;
    b.send(HvoxClientMsg::Ping { client_ts_us: 1 }).await;
    assert!(matches!(b.recv().await, HvoxServerMsg::Pong { .. }));
    for i in 0..40 {
        if i % 10 == 0 {
            a.publish(&mut tracks[1], IDR);
        }
        pump(&mut a, &mut b).await;
    }
    assert!(b.seen.is_empty());
    b.send(on).await;
    for _ in 0..160 {
        pump(&mut a, &mut b).await;
        if b.seen
            .iter()
            .any(|(c, p)| *c == CodecKind::H264 && p == IDR)
        {
            return;
        }
    }
    panic!("no cached keyframe replayed");
}

#[tokio::test]
async fn publisher_receives_rtcp_keyframe_request_on_cache_miss() {
    let app = App::start().await;
    let (mut a, mut b, mut tracks) = app.pair(false).await;
    for i in 0..300 {
        if i % 10 == 0 {
            a.publish(&mut tracks[1], &[0x41, 1, 2]);
        }
        pump(&mut a, &mut b).await;
        // Only str0m's decrypted RTCP event counts, never a WS demand.
        if a.keyframes.contains(&tracks[1].mid) {
            assert!(b.seen.is_empty());
            return;
        }
    }
    panic!("no RTCP request for the source video MID");
}

async fn subscribe(b: &mut Client, a: &Client, enabled: bool) {
    b.send(HvoxClientMsg::SetSubscription {
        publisher_id: a.id.clone(),
        kind: MediaKind::Camera,
        layer: enabled.then_some(QualityLayer::High),
    })
    .await;
    b.send(HvoxClientMsg::Ping { client_ts_us: 1 }).await;
    assert!(matches!(b.recv().await, HvoxServerMsg::Pong { .. }));
}

#[tokio::test]
async fn replay_includes_same_timestamp_parameter_sets_before_fragmented_idr() {
    let app = App::start().await;
    let (mut a, mut b, mut tracks) = app.pair(false).await;
    subscribe(&mut b, &a, false).await;
    let packets: &[&[u8]] = &[
        &[0x67, 0x42, 0xe0, 0x1f, 0x80],
        &[0x68, 0xc0],
        &[0x7c, 0x85, 0x88],
        &[0x7c, 0x45, 0x84, 0x21],
    ];
    for (i, p) in packets.iter().enumerate() {
        a.fragment(&mut tracks[1], p, 3000, i + 1 == packets.len());
    }
    for _ in 0..30 {
        pump(&mut a, &mut b).await;
    }
    assert!(b.seen.is_empty());
    subscribe(&mut b, &a, true).await;
    for _ in 0..150 {
        pump(&mut a, &mut b).await;
        if b.seen.len() == packets.len() {
            break;
        }
    }
    assert_eq!(
        b.seen.iter().map(|(_, p)| p.as_slice()).collect::<Vec<_>>(),
        packets
    );
}

impl Client {
    async fn renegotiate(&mut self, sdp: String) -> String {
        self.send(HvoxClientMsg::SdpOffer { sdp }).await;
        let msg = self.recv().await;
        let HvoxServerMsg::SdpAnswer { sdp } = msg else {
            panic!("expected answer: {msg:?}")
        };
        sdp
    }
}
async fn send_video(a: &mut Client, b: &mut Client, t: &mut Track, data: &[u8]) {
    for i in 0..45 {
        if i % 10 == 0 {
            a.publish(t, data);
        }
        pump(a, b).await;
    }
}

#[tokio::test]
async fn stopping_source_discards_cached_gop_and_resume_needs_fresh_idr() {
    let app = App::start().await;
    let (mut a, mut b, mut tracks) = app.pair(false).await;
    send_video(&mut a, &mut b, &mut tracks[1], IDR).await;
    assert!(!b.seen.is_empty());
    b.seen.clear();
    let offer = a.offer.clone();
    let (audio, video) = offer.split_once("m=video").unwrap();
    let paused = format!(
        "{audio}m=video{}",
        video.replace("a=sendonly", "a=inactive")
    );
    a.renegotiate(paused).await;
    subscribe(&mut b, &a, false).await;
    subscribe(&mut b, &a, true).await;
    send_video(&mut a, &mut b, &mut tracks[1], IDR).await;
    assert!(
        b.seen.is_empty(),
        "inactive source leaked a cached or new frame"
    );
    a.renegotiate(offer).await;
    send_video(&mut a, &mut b, &mut tracks[1], &[0x41, 1]).await;
    assert!(b.seen.is_empty(), "resumed delta used previous GOP");
    send_video(&mut a, &mut b, &mut tracks[1], IDR).await;
    assert!(b.seen.iter().any(|(_, p)| p == IDR));
}

#[tokio::test]
async fn renegotiating_video_to_vp8_replaces_h264_track_and_bindings() {
    let app = App::start().await;
    let (mut a, mut b, mut tracks) = app.pair(false).await;
    send_video(&mut a, &mut b, &mut tracks[1], IDR).await;
    assert!(!b.seen.is_empty());
    b.seen.clear();
    let (audio, video) = a.offer.split_once("m=video ").unwrap();
    let vp8 = video
        .lines()
        .find_map(|l| {
            l.strip_prefix("a=rtpmap:")?
                .split_once(' ')
                .filter(|(_, name)| name.eq_ignore_ascii_case("vp8/90000"))
                .map(|(pt, _)| pt)
        })
        .unwrap();
    let mut sdp = format!(
        "{audio}m=video {} {vp8}\r\n",
        video
            .split_ascii_whitespace()
            .take(2)
            .collect::<Vec<_>>()
            .join(" ")
    );
    for line in video.lines().skip(1) {
        if ["a=rtpmap:", "a=fmtp:", "a=rtcp-fb:"].iter().any(|p| {
            line.strip_prefix(p)
                .and_then(|v| v.split_once(' '))
                .is_some_and(|(pt, _)| pt != vp8 && pt != "*")
        }) {
            continue;
        }
        sdp.push_str(line);
        sdp.push_str("\r\n");
    }
    a.renegotiate(sdp).await;
    subscribe(&mut b, &a, false).await;
    subscribe(&mut b, &a, true).await;
    a.peer.unbind(tracks[1].edge.downlink);
    let mut t = a.bind(tracks[1].mid, 1, CodecKind::Vp8);
    t.seq = tracks[1].seq;
    let frame = &[0x10, 0, 0, 0, 0x9d, 1, 0x2a, 0x10, 0, 0x10, 0];
    send_video(&mut a, &mut b, &mut t, frame).await;
    assert!(!b.seen.is_empty(), "no VP8 after switch");
    assert!(b
        .seen
        .iter()
        .all(|(c, p)| *c == CodecKind::Vp8 && p == frame));
}

#[tokio::test]
async fn private_mid_stop_revokes_scope_even_after_resume() {
    let app = App::start().await;
    let (mut a, _b, tracks) = app.pair(true).await;
    app.room
        .register_companion_lease(&a.id, "assistant", 1, app.server.now_us() + 30_000_000)
        .unwrap();
    let mid = tracks[2].mid.to_string();
    a.send(HvoxClientMsg::RequestWhisperGrant {
        request_id: 81,
        dedicated_mid: mid.clone(),
        target_agent_ids: vec!["assistant".into()],
        ttl_ms: 20_000,
    })
    .await;
    let HvoxServerMsg::WhisperGrantIssued {
        grant, scope_epoch, ..
    } = a.recv().await
    else {
        panic!("missing grant")
    };
    let activate = HvoxClientMsg::ActivateWhisperTrack {
        request_id: 81,
        dedicated_mid: mid,
        grant,
    };
    a.send(activate.clone()).await;
    assert!(matches!(
        a.recv().await,
        HvoxServerMsg::WhisperTrackActivated { .. }
    ));
    let original = a.offer.clone();
    let (public, private) = original.rsplit_once("m=audio").unwrap();
    let sdp = format!(
        "{public}m=audio{}",
        private.replace("a=sendonly", "a=inactive")
    );
    a.send(HvoxClientMsg::SdpOffer { sdp }).await;
    assert_eq!(
        a.recv().await,
        HvoxServerMsg::WhisperScopeRevoked { scope_epoch }
    );
    assert!(matches!(a.recv().await, HvoxServerMsg::SdpAnswer { .. }));
    a.renegotiate(original).await;
    a.send(activate).await;
    assert!(matches!(a.recv().await,HvoxServerMsg::Error{code,..} if code=="scope_revoked"));
}

#[tokio::test]
async fn advertised_addresses_and_independent_ports_reach_sdp() {
    let app = App::start_with_ips(vec![
        "127.0.0.1".parse().unwrap(),
        "192.0.2.7".parse().unwrap(),
    ])
    .await;
    let mut a = app.client("alice", 1).await;
    let (_, sdp) = a
        .peer
        .offer(Kind::Audio, Direction::SendOnly, "mic".into())
        .unwrap();
    let answer = a.renegotiate(sdp).await;
    let cfg = app.server.config();
    for ip in &cfg.advertised_ips {
        for (proto, port) in [("udp", cfg.udp_mux_port), ("tcp", cfg.ice_tcp_port)] {
            assert!(
                answer
                    .lines()
                    .filter(|line| line.starts_with("a=candidate:"))
                    .any(|line| {
                        let fields: Vec<_> = line.split_ascii_whitespace().collect();
                        fields[2].eq_ignore_ascii_case(proto)
                            && fields[4] == ip.to_string()
                            && fields[5] == port.to_string()
                    }),
                "missing {proto} {ip} {port}"
            );
        }
    }
}

/// Answer one server offer at a time, just like a browser with no spare m-lines.
async fn receive_public(c: &mut Client, publisher: &str) -> (String, u64) {
    let mut generation = 0;
    let mut offers = 0;
    let mut mappings = std::collections::HashMap::new();
    let mut latest = String::new();
    while mappings.len() < 4 {
        match c.next_signal().await {
            HvoxServerMsg::SdpOffer { sdp } => {
                offers += 1;
                assert!(offers <= 4, "unexpected repeated negotiation");
                let answer = c.peer.answer(&sdp).unwrap();
                latest = sdp;
                c.send(HvoxClientMsg::SdpAnswer { sdp: answer }).await;
            }
            HvoxServerMsg::DownlinkMapped {
                mid,
                publisher_id,
                kind,
                stream_id,
                generation: next,
            } => {
                assert!(next > generation);
                generation = next;
                assert_eq!(publisher_id, publisher);
                let screen = kind == MediaKind::ScreenShare;
                let expected = if kind == MediaKind::ScreenAudio {
                    format!("{publisher}-screen-audio")
                } else if screen {
                    format!("{publisher}-screen")
                } else {
                    publisher.to_owned()
                };
                assert_eq!(stream_id, expected);
                let section = latest
                    .split("\nm=")
                    .find(|s| s.lines().any(|l| l == format!("a=mid:{mid}")))
                    .unwrap();
                assert!(section.lines().any(|l| l == "a=sendonly"));
                assert!(
                    section
                        .lines()
                        .any(|l| l.starts_with(&format!("a=msid:{expected} "))),
                    "missing {expected}: {section}"
                );
                assert_eq!(section.lines().any(|l| l == "a=content:slides"), screen);
                assert!(mappings.insert(kind, mid).is_none());
            }
            m => panic!("unexpected signal {m:?}"),
        }
    }
    assert_eq!(offers, 4);
    assert_ne!(
        mappings[&MediaKind::Audio],
        mappings[&MediaKind::ScreenAudio]
    );
    assert!(mappings.contains_key(&MediaKind::Camera));
    (
        mappings.remove(&MediaKind::ScreenShare).unwrap(),
        generation,
    )
}

#[tokio::test]
async fn three_send_only_peers_negotiate_attributed_downstreams_and_unmap() {
    let app = App::start().await;
    let mut a = app.client("alice", 1).await;
    let mut b = app.client("bob", 2).await;
    let mut c = app.client("clara", 3).await;
    let system_audio = a.add(Kind::Audio, Direction::SendOnly, "tab").await;
    let mic = a.add(Kind::Audio, Direction::SendOnly, "mic").await;
    let cam = a.add(Kind::Video, Direction::SendOnly, "camera").await;
    let screen = a.add(Kind::Video, Direction::SendOnly, "opaque").await;
    b.add(Kind::Audio, Direction::SendOnly, "bob").await;
    c.add(Kind::Audio, Direction::SendOnly, "clara").await;
    a.send(HvoxClientMsg::UpdateMediaState {
        audio_muted: false,
        video_muted: false,
        screen_sharing: true,
        presentation_mids: vec![screen.to_string(), system_audio.to_string()],
    })
    .await;
    for peer in [&mut a, &mut b, &mut c] {
        assert!(matches!(
            peer.recv().await,
            HvoxServerMsg::PeerMediaUpdated {
                screen_sharing: true,
                audio_muted: false,
                video_muted: false,
                ..
            }
        ));
    }
    let tab_payload: &[u8] = &[0xf8, 0xff, 0xfd];
    let mut tab = a.bind(system_audio, 3, CodecKind::Opus);
    let mut mic = a.bind(mic, 0, CodecKind::Opus);
    let mut cam = a.bind(cam, 1, CodecKind::H264);
    let mut screen = a.bind(screen, 2, CodecKind::H264);
    for _ in 0..1000 {
        c.step().await;
        pump(&mut a, &mut b).await;
        if a.peer.connected() && b.peer.connected() && c.peer.connected() {
            break;
        }
    }
    assert!(a.peer.connected() && b.peer.connected() && c.peer.connected());
    for _ in 0..8 {
        a.publish(&mut mic, OPUS);
        a.publish(&mut tab, tab_payload);
        a.publish(&mut cam, IDR);
        a.publish(&mut screen, IDR);
        c.step().await;
        pump(&mut a, &mut b).await;
    }
    let ((mid, generation), _) =
        tokio::join!(receive_public(&mut b, &a.id), receive_public(&mut c, &a.id));
    for _ in 0..100 {
        a.publish(&mut mic, OPUS);
        a.publish(&mut tab, tab_payload);
        a.publish(&mut cam, IDR);
        a.publish(&mut screen, IDR);
        c.step().await;
        pump(&mut a, &mut b).await;
        if [&b, &c].iter().all(|p| {
            p.seen.iter().any(|(_, p)| p == tab_payload)
                && p.seen.iter().any(|(_, p)| p == OPUS)
                && p.seen.iter().any(|(_, p)| p == IDR)
        }) {
            break;
        }
    }
    for p in [&b, &c] {
        assert!(p.seen.iter().any(|(_, p)| p == OPUS));
        assert!(p.seen.iter().any(|(_, p)| p == tab_payload));
        assert!(p.seen.iter().any(|(_, p)| p == IDR));
    }
    let subscribe = |layer| HvoxClientMsg::SetSubscription {
        publisher_id: a.id.clone(),
        kind: MediaKind::ScreenShare,
        layer,
    };
    b.send(subscribe(None)).await;
    let HvoxServerMsg::DownlinkUnmapped {
        mid: old,
        generation: removed,
    } = b.next_signal().await
    else {
        panic!("expected unmapping")
    };
    assert_eq!(old, mid);
    assert!(removed > generation);
    b.send(subscribe(Some(QualityLayer::High))).await;
    assert!(
        matches!(b.next_signal().await,HvoxServerMsg::DownlinkMapped{mid:again,generation:next,kind:MediaKind::ScreenShare,..} if again==mid && next>removed)
    );
}

#[tokio::test]
async fn host_registration_before_whisper_offer_and_explicit_cancel() {
    let app = App::start().await;
    let mut a = app.client("owner", 1).await;
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let url = format!(
        "http://{}/api/v1/rooms/live/companions",
        app.server.config().listen
    );
    let register = |secret: &str| {
        http.post(&url)
            .bearer_auth(secret)
            .json(&serde_json::json!({"peer_id":a.id,"agent_ids":["assistant"]}))
    };
    assert_eq!(register("not-host").send().await.unwrap().status(), 403);
    assert_eq!(register("host-secret").send().await.unwrap().status(), 204);
    let (mid, sdp) = a
        .peer
        .offer(Kind::Audio, Direction::SendOnly, "opaque".into())
        .unwrap();
    a.send(HvoxClientMsg::RequestWhisperGrant {
        request_id: 5,
        dedicated_mid: mid.to_string(),
        target_agent_ids: vec!["assistant".into()],
        ttl_ms: 30000,
    })
    .await;
    let HvoxServerMsg::WhisperGrantIssued {
        grant,
        scope_epoch,
        request_id: 5,
        ..
    } = a.recv().await
    else {
        panic!("expected grant")
    };
    let answer = a.renegotiate(sdp).await;
    a.peer.accept(&answer).unwrap();
    a.send(HvoxClientMsg::ActivateWhisperTrack {
        request_id: 5,
        grant,
        dedicated_mid: mid.to_string(),
    })
    .await;
    assert!(
        matches!(a.recv().await,HvoxServerMsg::WhisperTrackActivated{scope_epoch:e,..} if e==scope_epoch)
    );
    a.send(HvoxClientMsg::CancelAgentTurn {
        reason: "stop".into(),
    })
    .await;
    assert_eq!(
        a.recv().await,
        HvoxServerMsg::AgentTurnCancelled {
            reason: "stop".into()
        }
    );
    let stats = app
        .room
        .inspect_backend(|backend| backend.tap_stats(&a.id, "assistant").unwrap())
        .unwrap();
    assert_eq!(stats.cancelled_turns, 1);
    a.send(HvoxClientMsg::RevokeWhisperScope { scope_epoch })
        .await;
    assert_eq!(
        a.recv().await,
        HvoxServerMsg::WhisperScopeRevoked { scope_epoch }
    );
}

async fn answer_two_publishers(c: &mut Client, remote: [String; 2]) {
    let mut publishers = std::collections::HashSet::new();
    let mut mids = std::collections::HashSet::new();
    let mut last = 0;
    let mut offers = 0;
    while publishers.len() < 2 {
        match c.next_signal().await {
            HvoxServerMsg::SdpOffer { sdp } => {
                offers += 1;
                assert_eq!(offers, publishers.len() + 1);
                let answer = c.peer.answer(&sdp).unwrap();
                c.send(HvoxClientMsg::SdpAnswer { sdp: answer }).await;
            }
            HvoxServerMsg::DownlinkMapped {
                mid,
                publisher_id,
                kind: MediaKind::Audio,
                stream_id,
                generation,
            } => {
                assert!(remote.contains(&publisher_id));
                assert_eq!(stream_id, publisher_id);
                assert!(publishers.insert(publisher_id));
                assert!(mids.insert(mid));
                assert!(generation > last);
                last = generation;
            }
            other => panic!("unexpected mapping {other:?}"),
        }
    }
    assert_eq!(offers, 2);
}

#[tokio::test]
async fn three_simultaneous_publishers_get_distinct_mids_for_each_other() {
    let app = App::start().await;
    let mut a = app.client("a", 1).await;
    let mut b = app.client("b", 2).await;
    let mut c = app.client("c", 3).await;
    let mut tracks = Vec::new();
    for client in [&mut a, &mut b, &mut c] {
        let mid = client.add(Kind::Audio, Direction::SendOnly, "mic").await;
        tracks.push(client.bind(mid, 0, CodecKind::Opus));
    }
    for _ in 0..1000 {
        c.step().await;
        pump(&mut a, &mut b).await;
        if a.peer.connected() && b.peer.connected() && c.peer.connected() {
            break;
        }
    }
    assert!(a.peer.connected() && b.peer.connected() && c.peer.connected());
    for _ in 0..5 {
        for (client, track) in [&mut a, &mut b, &mut c].into_iter().zip(&mut tracks) {
            client.publish(track, OPUS);
            client.step().await;
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    let (aid, bid, cid) = (a.id.clone(), b.id.clone(), c.id.clone());
    tokio::join!(
        answer_two_publishers(&mut a, [bid.clone(), cid.clone()]),
        answer_two_publishers(&mut b, [aid.clone(), cid]),
        answer_two_publishers(&mut c, [aid, bid]),
    );
}

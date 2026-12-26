#![forbid(unsafe_code)]
use fluxrtc_proto::*;
use fluxrtc_server::{FluxRoomHandle, FluxServer, LiveSfuBackend, ServerConfig};
use fluxrtc_transport::{
    str0m::{
        media::{Direction, MediaKind as Kind, Mid},
        net::Protocol,
    },
    Peer, PeerEvent,
};
use futures_util::{SinkExt, StreamExt};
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
    server: FluxServer<LiveSfuBackend>,
    room: FluxRoomHandle<LiveSfuBackend>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for App {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl App {
    async fn start() -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listen = listener.local_addr().unwrap();
        let cfg = ServerConfig {
            listen,
            udp_mux_port: 0,
            ice_tcp_port: 0,
            stun_turn_port: 0,
            workers: 2.try_into().unwrap(),
            ..Default::default()
        };
        let server = FluxServer::bind_live(cfg).await.unwrap();
        let cfg = server.config();
        assert_ne!(cfg.udp_mux_port, 0);
        assert_ne!(cfg.stun_turn_port, 0);
        assert_eq!(cfg.ice_tcp_port, cfg.udp_mux_port);
        TcpStream::connect((cfg.advertised_ips[0], cfg.ice_tcp_port))
            .await
            .unwrap();
        let router = server.router();
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        // Exercise a nonzero Mux shard and its distinct router-local RoomKey.
        for id in ["other", "live"] {
            http.post(format!("http://{listen}/api/v1/rooms"))
                .json(&serde_json::json!({"room_id":id}))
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
        };
        c.send(FluxClientMsg::Auth {
            protocol_version: PROTOCOL_VERSION,
            session_ticket: j.session_ticket,
        })
        .await;
        assert!(matches!(c.recv().await, FluxServerMsg::Welcome { .. }));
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
}
impl Client {
    async fn send(&mut self, msg: FluxClientMsg) {
        self.ws
            .send(Message::Text(serde_json::to_string(&msg).unwrap().into()))
            .await
            .unwrap();
    }
    async fn recv(&mut self) -> FluxServerMsg {
        timeout(Duration::from_secs(4), async {
            loop {
                let v = self.ws.next().await.unwrap().unwrap();
                let msg = serde_json::from_str(v.to_text().unwrap()).unwrap();
                match msg {
                    FluxServerMsg::LayerDemand { .. } | FluxServerMsg::PeerJoined { .. } => {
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
        self.send(FluxClientMsg::SdpOffer { sdp }).await;
        let msg = self.recv().await;
        let FluxServerMsg::SdpAnswer { sdp } = msg else {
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
        t.seq += 1;
        let video = t.codec == CodecKind::H264;
        let header = RtpHeaderMeta {
            seq_no: t.seq,
            rtp_timestamp: t.seq as u32
                * if video {
                    3000
                } else {
                    t.codec.clock_rate() / 50
                },
            marker: true,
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
            if let PeerEvent::Media(p) = e {
                self.seen.push((p.codec, p.payload.to_vec()));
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
    a.send(FluxClientMsg::RequestWhisperGrant {
        request_id: 91,
        dedicated_mid: mid.clone(),
        target_agent_ids: vec!["assistant".into()],
        ttl_ms: 20_000,
    })
    .await;
    let msg = a.recv().await;
    let FluxServerMsg::WhisperGrantIssued {
        grant,
        scope_epoch,
        request_id: 91,
        ..
    } = msg
    else {
        panic!("{msg:?}")
    };
    a.send(FluxClientMsg::ActivateWhisperTrack {
        request_id: 91,
        dedicated_mid: mid.clone(),
        grant,
    })
    .await;
    let ack = a.recv().await;
    assert_eq!(
        ack,
        FluxServerMsg::WhisperTrackActivated {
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
    a.send(FluxClientMsg::RevokeWhisperScope { scope_epoch })
        .await;
    assert_eq!(
        a.recv().await,
        FluxServerMsg::WhisperScopeRevoked { scope_epoch }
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
    a.send(FluxClientMsg::RequestWhisperGrant {
        request_id: 17,
        dedicated_mid: "pending".into(),
        target_agent_ids: vec!["assistant".into()],
        ttl_ms: 20_000,
    })
    .await;
    let FluxServerMsg::WhisperGrantIssued {
        grant, scope_epoch, ..
    } = a.recv().await
    else {
        panic!("missing grant")
    };
    let activate = FluxClientMsg::ActivateWhisperTrack {
        request_id: 17,
        dedicated_mid: "pending".into(),
        grant,
    };
    a.send(activate.clone()).await;
    assert!(matches!(a.recv().await,FluxServerMsg::Error{code,..} if code=="whisper_not_ready"));
    app.room
        .register_companion_lease(&id, "assistant", 2, deadline)
        .unwrap();
    assert_eq!(
        a.recv().await,
        FluxServerMsg::WhisperScopeRevoked { scope_epoch }
    );
    a.send(activate).await;
    assert!(matches!(a.recv().await,FluxServerMsg::Error{code,..} if code=="scope_revoked"));
}

#[tokio::test]
async fn resubscription_replays_complete_h264_gop_without_new_publisher_packets() {
    let app = App::start().await;
    let (mut a, mut b, mut tracks) = app.pair(false).await;
    let subscribe = |layer| FluxClientMsg::SetSubscription {
        publisher_id: a.id.clone(),
        kind: MediaKind::Camera,
        layer,
    };
    let off = subscribe(None);
    let on = subscribe(Some(QualityLayer::High));
    b.send(off).await;
    b.send(FluxClientMsg::Ping { client_ts_us: 1 }).await;
    assert!(matches!(b.recv().await, FluxServerMsg::Pong { .. }));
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

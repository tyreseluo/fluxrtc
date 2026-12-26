use crate::*;
use fluxrtc_proto::*;
use hmac::{Hmac, Mac};
use sha1::Sha1;
use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};
use str0m::{
    ice::{StunMessage, TransId},
    media::{Direction, MediaKind as Kind, Mid},
    net::Protocol,
};
use tokio::net::UdpSocket;

pub(crate) fn address(port: u16) -> SocketAddr {
    ([127, 0, 0, 1], port).into()
}
pub(crate) fn peer(index: u32, lite: bool, red: bool) -> Peer {
    let mut p = Peer::new(PeerKey::new(index, 1), lite, red, Instant::now()).unwrap();
    p.add_host(address(12000 + index as u16), false).unwrap();
    p
}
fn negotiate(red: bool) -> (Peer, Peer, Mid) {
    let mut a = peer(1, false, true);
    let mut b = peer(2, true, red);
    let (mid, sdp) = a
        .offer(Kind::Audio, Direction::SendOnly, "mic".into())
        .unwrap();
    assert!(sdp.contains("red/48000"));
    assert!(sdp.contains("transport-cc"));
    let answer = b.answer(&sdp).unwrap();
    assert_eq!(answer.contains("red/48000"), red);
    a.accept(&answer).unwrap();
    (a, b, mid)
}
#[test]
fn reanchor_preserves_holes_and_timestamp_wrap() {
    let mut seq = SequenceMapper::default();
    assert_eq!(
        seq.map(8, u32::MAX - 959, false, 960),
        Some((1, u32::MAX - 959))
    );
    assert_eq!(seq.map(2, 1234, true, 960), Some((2, 0)));
    assert_eq!(seq.map(4, 3154, false, 960), Some((4, 1920)));
    assert_eq!(seq.map(3, 2194, false, 960), Some((3, 960)));
    assert!(seq.map(1, 111, false, 960).is_none());
}
fn transfer(a: &mut Peer, b: &mut Peer, drop_pt: Option<u8>) -> bool {
    let now = Instant::now();
    if a.deadline() <= now {
        a.timeout(now).unwrap();
    }
    let mut dropped = false;
    while let Some(tx) = a.transmit(Instant::now()) {
        if !dropped && tx.contents[0] >> 6 == 2 && Some(tx.contents[1] & 127) == drop_pt {
            dropped = true;
            continue;
        }
        b.receive(
            Instant::now(),
            tx.proto,
            tx.source,
            tx.destination,
            &tx.contents,
        )
        .unwrap();
    }
    dropped
}
pub(crate) fn edge(a: &mut Peer, mid: Mid) -> (ForwardEdge, PacketRewrite, Option<u8>) {
    codec_edge(a, mid, CodecKind::Opus)
}
fn codec_edge(
    a: &mut Peer,
    mid: Mid,
    codec: CodecKind,
) -> (ForwardEdge, PacketRewrite, Option<u8>) {
    let downlink = DownlinkKey::new(a.key(), 0, 1);
    let b = a.bind(downlink, mid, None, codec, ScopeEpoch(2)).unwrap();
    let e = ForwardEdge {
        downlink,
        dst_ssrc: b.ssrc,
        dst_pt: b.pt,
        target_layer: QualityLayer::High,
        scope_epoch: ScopeEpoch(2),
    };
    let r = PacketRewrite {
        dst_ssrc: b.ssrc,
        dst_pt: b.pt,
        reset_seq_anchor: false,
        layer: e.target_layer,
        scope_epoch: e.scope_epoch,
    };
    (e, r, b.red_pt)
}
fn forward(a: &mut Peer, e: &ForwardEdge, r: PacketRewrite, i: u8) -> SendOutcome {
    forward_scoped(a, e, r, i, &VoiceScope::Public)
}
pub(crate) fn forward_scoped(
    a: &mut Peer,
    e: &ForwardEdge,
    r: PacketRewrite,
    i: u8,
    scope: &VoiceScope,
) -> SendOutcome {
    a.try_send(
        e,
        &IngressPacketRef {
            room: RoomKey::new(0, 1),
            publisher: PeerKey::new(4, 1),
            track: TrackKey::new(2, 1),
            kind: MediaKind::Audio,
            codec: CodecKind::Opus,
            layer: None,
            scope,
            scope_epoch: ScopeEpoch(2),
            header: RtpHeaderMeta {
                pt: 111,
                seq_no: i as u64,
                rtp_timestamp: 960 * i as u32,
                ..Default::default()
            },
            video_meta: None,
            payload: &[0xf8, i],
            arrival: Tick::ZERO,
        },
        r,
    )
}
fn loopback(red: bool) {
    let (mut a, mut b, mid) = negotiate(red);
    if !red {
        let (first, _, _) = edge(&mut a, mid);
        a.reset_ssrc(first.downlink, 7777, None).unwrap();
    }
    let (e, r, red_pt) = edge(&mut a, mid);
    assert_eq!(red_pt.is_some(), red);
    let start = Instant::now();
    let mut sent = 0;
    let mut received = Vec::new();
    let mut dropped = false;
    while start.elapsed() < Duration::from_secs(4) {
        dropped |= transfer(
            &mut a,
            &mut b,
            if red && sent == 2 && !dropped {
                red_pt
            } else {
                None
            },
        );
        transfer(&mut b, &mut a, None);
        if a.connected() && b.connected() && sent < 4 {
            if sent == 0 {
                let mut stale = r;
                stale.scope_epoch = ScopeEpoch(1);
                assert_eq!(forward(&mut a, &e, stale, 0), SendOutcome::ScopeRevoked);
            }
            sent += 1;
            assert_eq!(forward(&mut a, &e, r, sent), SendOutcome::Queued);
        }
        while let Some(ev) = b.event() {
            if let PeerEvent::Media(pkt) = ev {
                assert_eq!(pkt.header.ssrc, e.dst_ssrc);
                assert_eq!(pkt.header.pt, e.dst_pt);
                received.push((pkt.payload[1], pkt.recovered));
            }
        }
        if received.len() >= 4 {
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(dropped, red);
    assert_eq!(received, [(1, false), (2, red), (3, false), (4, false)]);
}
#[test]
fn encrypted_cached_ssrc_opus() {
    loopback(false)
}
#[test]
fn encrypted_red_repairs_a_missing_primary_once() {
    loopback(true)
}
#[test]
fn reset_rekeys_cached_ssrc() {
    let (mut a, _, mid) = negotiate(false);
    let (e, r, _) = edge(&mut a, mid);
    let b = a.reset_ssrc(e.downlink, 7777, None).unwrap();
    assert_eq!(b.ssrc, 7777);
    assert_eq!(forward(&mut a, &e, r, 1), SendOutcome::PeerMissing);
    assert_eq!(edge(&mut a, mid).0.dst_ssrc, 7777);
}

fn attr<'a>(sdp: &'a str, name: &str) -> &'a str {
    sdp.lines()
        .find_map(|line| line.strip_prefix(name))
        .unwrap()
}
pub(crate) fn check(offer: &str, answer: &str, good: bool, nominate: bool) -> Vec<u8> {
    check_priority(offer, answer, good, nominate, 1862270975)
}
fn check_priority(offer: &str, answer: &str, good: bool, nominate: bool, priority: u32) -> Vec<u8> {
    let user = format!(
        "{}:{}",
        attr(answer, "a=ice-ufrag:"),
        attr(offer, "a=ice-ufrag:")
    );
    let pass = if good {
        attr(answer, "a=ice-pwd:")
    } else {
        "bad-key"
    };
    let mut wire = vec![0; 512];
    let request =
        StunMessage::binding_request(&user, TransId::new(), true, 100, priority, nominate);
    let n = request
        .to_bytes(Some(pass.as_bytes()), &mut wire, |key, parts| {
            let mut mac = Hmac::<Sha1>::new_from_slice(key).unwrap();
            for bytes in parts {
                mac.update(bytes)
            }
            mac.finalize().into_bytes().into()
        })
        .unwrap();
    wire.truncate(n);
    wire
}
#[test]
fn authenticated_nat_rebinding_requires_integrity() {
    let mut a = peer(1, false, false);
    let mut b = peer(2, true, false);
    let (_, offer) = a
        .offer(Kind::Audio, Direction::SendOnly, "alice".into())
        .unwrap();
    let answer = b.answer(&offer).unwrap();
    for (port, auth, nominate, result) in [
        (12001, true, true, Some(true)),
        (12001, false, true, None),
        (12003, false, true, None),
        (12003, true, false, Some(false)),
        (12003, true, true, Some(true)),
    ] {
        assert_eq!(
            b.receive(
                Instant::now(),
                Protocol::Udp,
                address(port),
                address(12002),
                &check(&offer, &answer, auth, nominate)
            )
            .unwrap(),
            result
        );
    }
}
#[tokio::test]
async fn two_rooms_share_udp_port_and_rebind() {
    let mux = Mux::bind(address(0), 2, |_, _, _, _| {}).await.unwrap();
    for i in 0..2 {
        let room = RoomKey::new(i, 1);
        let key = PeerKey::new(0, 1);
        let mut client = peer(10 + i, false, false);
        let (_, offer) = client
            .offer(Kind::Audio, Direction::SendOnly, "mic".into())
            .unwrap();
        let copy = offer.clone();
        let answer = mux
            .call(room, move |s| {
                assert_eq!(s.index, i as usize);
                s.join(room, key, false)?;
                s.with_peer(key, |p| p.answer(&copy))
            })
            .await
            .unwrap()
            .unwrap();
        assert!(answer.contains("tcptype passive"));
        for _ in 0..2 {
            let socket = UdpSocket::bind(address(0)).await.unwrap();
            let req = check(&offer, &answer, true, true);
            socket.send_to(&req, mux.addr()).await.unwrap();
            let mut buf = [0; 2048];
            let n = tokio::time::timeout(Duration::from_secs(2), socket.recv(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert!(StunMessage::parse(&buf[..n])
                .unwrap()
                .is_successful_binding_response());
        }
    }
}

#[tokio::test]
async fn passive_tcp_binding_over_framed_stream() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let room = RoomKey::new(0, 1);
    let key = PeerKey::new(1, 1);
    let mux = Mux::bind(address(0), 1, |_, _, _, _| {}).await.unwrap();
    let mut client = peer(11, false, false);
    let (_, offer) = client
        .offer(Kind::Audio, Direction::SendOnly, "mic".into())
        .unwrap();
    let sdp = offer.clone();
    let answer = mux
        .call(room, move |s| {
            s.join(room, key, false)?;
            s.with_peer(key, |p| p.answer(&sdp))
        })
        .await
        .unwrap()
        .unwrap();
    let mut tcp = tokio::net::TcpStream::connect(mux.addr()).await.unwrap();
    let req = check(&offer, &answer, true, true);
    tcp.write_u16(0).await.unwrap();
    tcp.write_u16(req.len() as u16).await.unwrap();
    tcp.write_all(&req).await.unwrap();
    let len = tokio::time::timeout(Duration::from_secs(2), tcp.read_u16())
        .await
        .unwrap()
        .unwrap();
    let mut buf = vec![0; len as usize];
    tcp.read_exact(&mut buf).await.unwrap();
    assert!(StunMessage::parse(&buf)
        .unwrap()
        .is_successful_binding_response());
}

#[tokio::test]
async fn bidirectional_srtp_pins_high_priority_path_across_two_lower_nominations() {
    let room = RoomKey::new(2, 1);
    let key = PeerKey::new(1, 1);
    let (send, mut events) = tokio::sync::mpsc::channel(8);
    let mux = Mux::bind(address(0), 2, move |_, r, k, event| {
        if let PeerEvent::Media(p) = event {
            send.try_send((r, k, p.payload[1])).unwrap();
        }
    })
    .await
    .unwrap();
    let sockets = [
        UdpSocket::bind(address(0)).await.unwrap(),
        UdpSocket::bind(address(0)).await.unwrap(),
        UdpSocket::bind(address(0)).await.unwrap(),
    ];
    let extra = UdpSocket::bind(address(0)).await.unwrap();
    let local = sockets[0].local_addr().unwrap();
    let mut client = Peer::new(key, false, false, Instant::now()).unwrap();
    client.add_host(local, false).unwrap();
    let (mid, offer) = client
        .offer(Kind::Audio, Direction::SendRecv, "mic".into())
        .unwrap();
    let copy = offer.clone();
    let (answer, (down, rewrite, _)) = mux
        .call(room, move |s| {
            s.join(room, key, false)?;
            s.with_peer(key, |p| {
                let answer = p.answer(&copy)?;
                Ok((answer, edge(p, mid)))
            })
        })
        .await
        .unwrap()
        .unwrap();
    client.accept(&answer).unwrap();
    let (up, input, _) = edge(&mut client, mid);
    let mut buf = [[0; 2048]; 3];
    // Original host, two concurrent lower-priority nominations (host
    // still selected), then a higher-priority nomination that wins.
    for (idx, priority, expected) in [(0, 0, 0), (1, 100, 0), (2, 2_130_706_431, 2)] {
        let socket = &sockets[idx];
        let value = 1 + idx as u8;
        if idx != 0 {
            let request = check_priority(&offer, &answer, true, true, priority);
            socket.send_to(&request, mux.addr()).await.unwrap();
            if idx == 1 {
                let other = check_priority(&offer, &answer, true, true, 101);
                extra.send_to(&other, mux.addr()).await.unwrap();
                let n = tokio::time::timeout(Duration::from_secs(2), extra.recv(&mut buf[idx]))
                    .await
                    .unwrap()
                    .unwrap();
                assert!(StunMessage::parse(&buf[idx][..n])
                    .unwrap()
                    .is_successful_binding_response());
            }
            let n = tokio::time::timeout(Duration::from_secs(2), socket.recv(&mut buf[idx]))
                .await
                .unwrap()
                .unwrap();
            assert!(StunMessage::parse(&buf[idx][..n])
                .unwrap()
                .is_successful_binding_response());
        }
        let mut sent = false;
        let round_trip = async {
            loop {
                if client.connected() && !sent {
                    sent = true;
                    assert_eq!(forward(&mut client, &up, input, value), SendOutcome::Queued);
                }
                while let Some(tx) = client.transmit(Instant::now()) {
                    socket.send_to(&tx.contents, tx.destination).await.unwrap();
                }
                let [a, b, c] = &mut buf;
                let (path, n) = tokio::select! {
                    Ok(n) = sockets[0].recv(a) => (0, n),
                    Ok(n) = sockets[1].recv(b) => (1, n),
                    Ok(n) = sockets[2].recv(c) => (2, n),
                    _ = tokio::time::sleep_until(client.deadline().into()) => {
                        client.timeout(Instant::now()).unwrap();
                        continue;
                    },
                    Some((r, k, v)) = events.recv() => {
                        assert_eq!((r, k, v), (room, key, value));
                        let result = mux.call(room, move |s| {
                            s.with_peer(key, |p| Ok(forward(p, &down, rewrite, v)))
                        }).await.unwrap().unwrap();
                        assert_eq!(result, SendOutcome::Queued);
                        continue;
                    }
                };
                client
                    .receive(
                        Instant::now(),
                        Protocol::Udp,
                        mux.addr(),
                        local,
                        &buf[path][..n],
                    )
                    .unwrap();
                while let Some(event) = client.event() {
                    if let PeerEvent::Media(pkt) = event {
                        assert_eq!((pkt.payload[1], path), (value, expected));
                        return;
                    }
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), round_trip)
            .await
            .unwrap();
    }
}

#[test]
fn renegotiating_video_invalidates_old_binding() {
    let (mut a, mut b, mid) = negotiate(true);
    let (old, r, _) = edge(&mut a, mid);
    let (video, offer) = a
        .offer(Kind::Video, Direction::SendOnly, "slides".into())
        .unwrap();
    a.accept(&b.answer(&offer).unwrap()).unwrap();
    assert_eq!(forward(&mut a, &old, r, 2), SendOutcome::PeerMissing);
    let (fresh, _, _) = edge(&mut a, mid);
    assert_eq!(fresh.dst_ssrc, old.dst_ssrc);
    let binding = a
        .bind(
            DownlinkKey::new(a.key(), 1, 1),
            video,
            None,
            CodecKind::H264,
            ScopeEpoch(1),
        )
        .unwrap();
    assert_ne!(fresh.dst_ssrc, binding.ssrc);
    assert_eq!(binding.red_pt, None);
    a.bandwidth_target(0, 3_000_000).unwrap();
}

#[tokio::test]
async fn shard_stats_and_peer_generation_survive_leave() {
    let mux = Mux::bind(address(0), 1, |_, _, _, _| {}).await.unwrap();
    let room = RoomKey::new(2, 1);
    mux.call(room, move |s| {
        let key = PeerKey::new(1, 4);
        s.join(room, key, true).unwrap();
        s.leave(key).unwrap();
        assert!(s.join(room, key, true).is_err());
        assert!(s.join(room, PeerKey::new(1, 3), true).is_err());
        s.join(room, PeerKey::new(1, 5), true).unwrap();
        assert!(s.with_peer(key, |_| Ok(())).is_err());
    })
    .await
    .unwrap();
    assert_eq!(mux.arena_stats(room).await.unwrap(), ArenaStats::default());
}

#[test]
fn extended_sequence_reordering_across_wrap_then_source_switch() {
    let mut s = SequenceMapper::default();
    assert_eq!(s.map(65534, 1000, false, 960), Some((1, 1000)));
    assert_eq!(s.map(65536, 2920, false, 960), Some((3, 2920)));
    assert_eq!(s.map(65535, 1960, false, 960), Some((2, 1960)));
    assert_eq!(s.map(7, 50, true, 960), Some((4, 3880)));
    assert_eq!(s.map(6, 0, false, 960), None);
    assert_eq!(s.map(8, 1010, false, 960), Some((5, 4840)));
}

pub(crate) fn connected_pair(red: bool) -> (Peer, Peer, Mid) {
    let (mut a, mut b, mid) = negotiate(red);
    let start = Instant::now();
    while !a.connected() || !b.connected() {
        assert!(start.elapsed() < Duration::from_secs(3));
        transfer(&mut a, &mut b, None);
        transfer(&mut b, &mut a, None);
        std::thread::sleep(Duration::from_millis(1));
    }
    (a, b, mid)
}

#[test]
fn srtp_sequence_survives_unbind_and_two_renegotiations() {
    let (mut a, mut b, mid) = connected_pair(false);
    let (e, r, _) = edge(&mut a, mid);
    assert_eq!(forward(&mut a, &e, r, 1), SendOutcome::Queued);
    transfer(&mut a, &mut b, None);
    a.unbind(e.downlink);
    for name in ["slides", "camera"] {
        let (_, offer) = a
            .offer(Kind::Video, Direction::SendOnly, name.into())
            .unwrap();
        assert!(a.accept("malformed answer").is_err());
        a.accept(&b.answer(&offer).unwrap()).unwrap();
    }
    let (next, r, _) = edge(&mut a, mid);
    assert_eq!(e.dst_ssrc, next.dst_ssrc);
    assert_eq!(forward(&mut a, &next, r, 2), SendOutcome::Queued);
    transfer(&mut a, &mut b, None);
    let mut seq = vec![];
    while let Some(ev) = b.event() {
        if let PeerEvent::Media(pkt) = ev {
            seq.push(pkt.header.seq_no)
        }
    }
    assert_eq!(seq, [1, 2]);
}

#[test]
fn reset_checks_unbound_primary_and_rtx() {
    let (mut a, mut b, mid) = negotiate(false);
    let (_, offer) = a
        .offer(Kind::Video, Direction::SendOnly, "slides".into())
        .unwrap();
    a.accept(&b.answer(&offer).unwrap()).unwrap();
    let (e, _, _) = edge(&mut a, mid);
    let pair = attr(&offer, "a=ssrc-group:FID ")
        .split_whitespace()
        .map(|v| v.parse::<u32>().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(pair.len(), 2);
    for id in pair {
        assert!(a.reset_ssrc(e.downlink, id, None).is_err());
        assert!(a.reset_ssrc(e.downlink, 7777, Some(id)).is_err());
    }
}

#[test]
fn late_downlink_packet_does_not_rewind_red_history() {
    let (mut a, mut b, mid) = connected_pair(true);
    let (e, r, red) = edge(&mut a, mid);
    for i in [1, 3, 2, 4] {
        assert_eq!(forward(&mut a, &e, r, i), SendOutcome::Queued);
        let dropped = transfer(&mut a, &mut b, if i == 3 { red } else { None });
        assert_eq!(dropped, i == 3);
    }
    let mut seq = vec![];
    while let Some(ev) = b.event() {
        if let PeerEvent::Media(pkt) = ev {
            seq.push((pkt.header.seq_no, pkt.recovered))
        }
    }
    assert_eq!(seq, [(1, false), (2, false), (3, true), (4, false)]);
}

// A complete H.264 STAP-A access unit. SPS, PPS and one flat 16x16
// I_16x16 IDR with no residual, alternating idr_pic_id between 0 and 1.
fn video_frame(n: u8) -> [u8; 22] {
    let [a, b, c] = if n.is_multiple_of(2) {
        [0x42, 0x22, 0x78]
    } else {
        [0x20, 0x88, 0x9e]
    };
    [
        0x78, 0, 6, 0x67, 0x42, 0xe0, 0x1f, 0xda, 0x79, 0, 4, 0x68, 0xce, 0x31, 0xb2, 0, 5, 0x65,
        0xb8, a, b, c,
    ]
}

fn send_video(a: &mut Peer, e: &ForwardEdge, rewrite: PacketRewrite, n: u8) {
    let packet = IngressPacketRef {
        room: RoomKey::new(0, 1),
        publisher: PeerKey::new(4, 1),
        track: TrackKey::new(2, 1),
        kind: MediaKind::Camera,
        codec: CodecKind::H264,
        layer: None,
        scope: &VoiceScope::Public,
        scope_epoch: e.scope_epoch,
        header: RtpHeaderMeta {
            pt: e.dst_pt,
            seq_no: n.into(),
            rtp_timestamp: u32::from(n) * 3000,
            marker: true,
            ..Default::default()
        },
        video_meta: None,
        payload: &video_frame(n),
        arrival: Tick::ZERO,
    };
    assert_eq!(a.try_send(e, &packet, rewrite), SendOutcome::Queued);
}

// Drop one encrypted primary and drive both peers, including RTCP. A repair
// counts only if the receiver authenticates it and restores the original RTP.
fn recover_video_loss(
    a: &mut Peer,
    b: &mut Peer,
    e: ForwardEdge,
    rewrite: PacketRewrite,
    rtx: u32,
    base: u8,
) -> u16 {
    let lost = base + 9;
    let mut dropped = false;
    let mut repair = None;
    let mut received = Vec::new();
    let start = Instant::now();
    let mut sent = 0;
    while start.elapsed() < Duration::from_secs(3) {
        if sent < 12 {
            sent += 1;
            let n = base + sent;
            send_video(a, &e, rewrite, n);
        }
        let now = Instant::now();
        if a.deadline() <= now {
            a.timeout(now).unwrap();
        }
        while let Some(tx) = a.transmit(Instant::now()) {
            let data = &tx.contents;
            if data.len() >= 12 && data[0] >> 6 == 2 && !(192..=223).contains(&data[1]) {
                let id = u32::from_be_bytes(data[8..12].try_into().unwrap());
                let seq = u16::from_be_bytes([data[2], data[3]]);
                if id == e.dst_ssrc && seq == u16::from(lost) {
                    dropped = true;
                    continue;
                }
                if id == rtx && data[0] & 32 == 0 {
                    repair = Some(seq);
                }
            }
            b.receive(Instant::now(), tx.proto, tx.source, tx.destination, data)
                .unwrap();
        }
        transfer(b, a, None);
        while let Some(event) = b.event() {
            if let PeerEvent::Media(packet) = event {
                assert_eq!(packet.header.ssrc, e.dst_ssrc);
                let seq = u8::try_from(packet.header.seq_no).unwrap();
                assert_eq!(packet.header.rtp_timestamp, u32::from(seq) * 3000);
                assert_eq!(packet.payload.as_ref(), video_frame(seq));
                received.push(seq);
            }
        }
        if received.len() == 12 {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(dropped);
    received.sort_unstable();
    assert_eq!(received, (base + 1..=base + 12).collect::<Vec<_>>());
    repair.expect("NACK must produce a repair on the negotiated RTX SSRC")
}

#[test]
fn encrypted_nack_rtx_continues_after_unbind_and_two_renegotiations() {
    let (mut a, mut b, _) = connected_pair(false);
    let (video, offer) = a
        .offer(Kind::Video, Direction::SendOnly, "camera".into())
        .unwrap();
    let rtx = attr(&offer, "a=ssrc-group:FID ")
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    a.accept(&b.answer(&offer).unwrap()).unwrap();
    let (e, r, _) = codec_edge(&mut a, video, CodecKind::H264);
    let first = recover_video_loss(&mut a, &mut b, e, r, rtx, 0);
    a.unbind(DownlinkKey::new(a.key(), 0, 1));
    for name in ["mic2", "mic3"] {
        let (_, offer) = a
            .offer(Kind::Audio, Direction::SendOnly, name.into())
            .unwrap();
        a.accept(&b.answer(&offer).unwrap()).unwrap();
    }
    let (e, r, _) = codec_edge(&mut a, video, CodecKind::H264);
    let second = recover_video_loss(&mut a, &mut b, e, r, rtx, 12);
    // Pacer padding shares the RTX sequence space, including probes discarded
    // while the slot was unbound. Both repairs must be close and forward.
    assert!(
        (1..=64).contains(&second.wrapping_sub(first)),
        "{first} -> {second}"
    );
}

fn saw_nack(peer: &mut Peer, ssrc: u32, seq: u16, tx: bool) -> bool {
    use str0m::rtp::{rtcp::Rtcp, RawPacket};
    while let Some(event) = peer.event() {
        let PeerEvent::Rtc(event) = event else {
            continue;
        };
        let Some(packet) = event.as_raw_packet() else {
            continue;
        };
        let nack = match (tx, packet) {
            (true, RawPacket::RtcpTx(Rtcp::Nack(n)))
            | (false, RawPacket::RtcpRx(Rtcp::Nack(n))) => n,
            _ => continue,
        };
        if *nack.ssrc == ssrc && nack.reports.iter().any(|r| r.pid == seq) {
            return true;
        }
    }
    false
}

#[test]
fn sendrecv_pause_rejects_pre_pause_nack_and_preserves_new_rtx() {
    let (mut a, mut b, _) = connected_pair(false);
    let (video, offer) = a
        .offer(Kind::Video, Direction::SendRecv, "camera".into())
        .unwrap();
    let rtx = attr(&offer, "a=ssrc-group:FID ")
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    a.accept(&b.answer(&offer).unwrap()).unwrap();
    let (mut e, mut rewrite, _) = codec_edge(&mut a, video, CodecKind::H264);
    let first = recover_video_loss(&mut a, &mut b, e, rewrite, rtx, 0);

    // Deliver 14 without 13, delaying the actual SRTCP feedback until after
    // the change of direction and authorization. No synthetic NACK injection.
    send_video(&mut a, &e, rewrite, 13);
    send_video(&mut a, &e, rewrite, 14);
    let mut dropped = false;
    let start = Instant::now();
    loop {
        assert!(start.elapsed() < Duration::from_secs(2), "no NACK for 13");
        dropped |= transfer(&mut a, &mut b, (!dropped).then_some(e.dst_pt));
        if b.deadline() <= Instant::now() {
            b.timeout(Instant::now()).unwrap();
        }
        if saw_nack(&mut b, e.dst_ssrc, 13, true) {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(dropped);
    let mut held = Vec::new();
    while let Some(packet) = b.transmit(Instant::now()) {
        held.push(packet);
    }
    for dir in [Direction::SendOnly, Direction::SendRecv] {
        let offer = b.direction_offer(video, dir);
        let answer = a.answer(&offer).unwrap();
        b.accept(&answer).unwrap();
        if dir == Direction::SendOnly {
            assert!(a.preview_binding(video, None).is_err());
            assert!(a
                .bind(e.downlink, video, None, CodecKind::H264, e.scope_epoch)
                .is_err());
        }
    }
    e.downlink = DownlinkKey::new(a.key(), 0, 2);
    e.scope_epoch = ScopeEpoch(3);
    rewrite.scope_epoch = e.scope_epoch;
    let preview = a.preview_binding_for(video, None, CodecKind::H264).unwrap();
    let binding = a
        .bind(e.downlink, video, None, CodecKind::H264, e.scope_epoch)
        .unwrap();
    assert_eq!(binding, preview);
    assert_eq!(binding.ssrc, e.dst_ssrc);
    for tx in held {
        a.receive(
            Instant::now(),
            tx.proto,
            tx.source,
            tx.destination,
            &tx.contents,
        )
        .unwrap();
    }
    assert!(saw_nack(&mut a, e.dst_ssrc, 13, false));
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(80) {
        if a.deadline() <= Instant::now() {
            a.timeout(Instant::now()).unwrap();
        }
        while let Some(tx) = a.transmit(Instant::now()) {
            let data = &tx.contents;
            if data.len() >= 12 && data[0] >> 6 == 2 && !(192..=223).contains(&data[1]) {
                let id = u32::from_be_bytes(data[8..12].try_into().unwrap());
                assert!(!(id == rtx && data[0] & 32 == 0), "stale RTX on wire");
            }
            b.receive(Instant::now(), tx.proto, tx.source, tx.destination, data)
                .unwrap();
        }
        transfer(&mut b, &mut a, None);
        while let Some(event) = b.event() {
            if let PeerEvent::Media(p) = event {
                assert_ne!(p.header.seq_no, 13, "stale repair");
            }
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let second = recover_video_loss(&mut a, &mut b, e, rewrite, rtx, 14);
    assert!(
        (1..=64).contains(&second.wrapping_sub(first)),
        "{first} -> {second}"
    );
}

#[test]
fn preview_resolves_audio_before_subscription_and_preserves_live_grants() {
    let (mut a, mut b, mid) = connected_pair(true);
    let preview = a.preview_binding(mid, None).unwrap();
    assert_eq!(
        preview,
        a.preview_binding_for(mid, None, CodecKind::Opus).unwrap()
    );
    assert!(preview.red_pt.is_some());
    assert!(b.preview_binding(mid, None).is_err());
    assert!(a.preview_binding_for(mid, None, CodecKind::H264).is_err());
    assert!(a.preview_binding(mid, Some("unused".into())).is_err());
    let (edge, r, _) = edge(&mut a, mid);
    assert_eq!((preview.ssrc, preview.pt), (edge.dst_ssrc, edge.dst_pt));
    assert_eq!(forward(&mut a, &edge, r, 1), SendOutcome::Queued);
    assert_eq!(a.preview_binding(mid, None).unwrap(), preview);
    assert_eq!(forward(&mut a, &edge, r, 2), SendOutcome::Queued);
    transfer(&mut a, &mut b, None);
    let mut received = vec![];
    while let Some(event) = b.event() {
        if let PeerEvent::Media(p) = event {
            received.push(p.header.seq_no);
        }
    }
    assert_eq!(received, [1, 2]);
}

#[test]
fn preview_selects_codec_and_tracks_ssrc_reset() {
    let (mut a, mut b, _) = negotiate(false);
    let (mid, offer) = a
        .offer(Kind::Video, Direction::SendOnly, "camera".into())
        .unwrap();
    assert!(a.preview_binding(mid, None).is_err());
    a.accept(&b.answer(&offer).unwrap()).unwrap();
    let vp8 = a.preview_binding_for(mid, None, CodecKind::Vp8).unwrap();
    let h264 = a.preview_binding_for(mid, None, CodecKind::H264).unwrap();
    assert_eq!(vp8.ssrc, h264.ssrc);
    assert_ne!(vp8.pt, h264.pt);
    assert!([vp8, h264].contains(&a.preview_binding(mid, None).unwrap()));
    let key = DownlinkKey::new(a.key(), 3, 7);
    assert_eq!(
        a.bind(key, mid, None, CodecKind::H264, ScopeEpoch(1))
            .unwrap(),
        h264
    );
    let fresh = a.reset_ssrc(key, 7777, Some(7778)).unwrap();
    assert_eq!(
        a.preview_binding_for(mid, None, CodecKind::H264).unwrap(),
        fresh
    );
    assert_eq!(fresh.ssrc, 7777);
}

pub(crate) fn multi_config(dual: bool) -> MuxConfig {
    let mut ips = vec!["198.51.100.10".parse().unwrap(), address(0).ip()];
    if dual {
        ips.push("::1".parse().unwrap());
    }
    MuxConfig {
        udp_port: 0,
        tcp_port: 0,
        advertised_ips: ips,
        shards: 2,
    }
}

#[tokio::test]
async fn invalid_mux_configs_fail_before_listening() {
    for ips in [
        vec![],
        vec!["0.0.0.0"],
        vec!["::"],
        vec!["224.0.0.1"],
        vec!["ff02::1"],
        vec!["::ffff:0.0.0.0"],
    ] {
        let cfg = MuxConfig {
            advertised_ips: ips.into_iter().map(|v| v.parse().unwrap()).collect(),
            ..multi_config(false)
        };
        assert!(Mux::bind_config(cfg, |_, _, _, _| {}).await.is_err());
    }
    for shards in [0, 257] {
        let cfg = MuxConfig {
            shards,
            ..multi_config(false)
        };
        assert!(Mux::bind_config(cfg, |_, _, _, _| {}).await.is_err());
    }
}

#[tokio::test]
async fn legacy_listener_retains_concrete_shared_port() {
    let mux = Mux::bind(address(0), 1, |_, _, _, _| {}).await.unwrap();
    assert_eq!(mux.addr(), address(mux.udp_port()));
    assert_eq!(mux.tcp_port(), mux.udp_port());
    assert_eq!(mux.advertised_ips(), [address(0).ip()]);
}

enum Loopback {
    Udp(UdpSocket),
    Tcp(tokio::net::TcpStream),
}
impl Loopback {
    async fn readable(&self) -> std::io::Result<()> {
        match self {
            Self::Udp(s) => s.peek(&mut [0; 1]).await.map(|_| ()),
            Self::Tcp(s) => s.peek(&mut [0; 1]).await.map(|_| ()),
        }
    }
    async fn receive(&mut self, buf: &mut [u8]) -> usize {
        use tokio::io::AsyncReadExt;
        match self {
            Self::Udp(s) => {
                let (n, from) = s.recv_from(buf).await.unwrap();
                assert_eq!(from, s.peer_addr().unwrap());
                n
            }
            Self::Tcp(s) => {
                let n = s.read_u16().await.unwrap() as usize;
                s.read_exact(&mut buf[..n]).await.unwrap();
                n
            }
        }
    }
    async fn send(&mut self, data: &[u8]) {
        use tokio::io::AsyncWriteExt;
        match self {
            Self::Udp(s) => assert_eq!(s.send(data).await.unwrap(), data.len()),
            Self::Tcp(s) => {
                let mut frame = (data.len() as u16).to_be_bytes().to_vec();
                frame.extend_from_slice(data);
                s.write_all(&frame).await.unwrap();
            }
        }
    }
}

fn assert_candidates(answer: &str, mux: &Mux) {
    let lines: Vec<_> = answer
        .lines()
        .filter(|s| s.starts_with("a=candidate:"))
        .collect();
    for ip in mux.advertised_ips() {
        for (proto, port) in [("udp", mux.udp_port()), ("tcp", mux.tcp_port())] {
            assert!(
                lines.iter().any(|line| {
                    let fields: Vec<_> = line.split_ascii_whitespace().collect();
                    fields[2].eq_ignore_ascii_case(proto)
                        && fields[4] == ip.to_string()
                        && fields[5] == port.to_string()
                        && fields[7] == "host"
                        && (proto == "udp" || line.contains("tcptype passive"))
                }),
                "missing {ip}:{port}/{proto} in {lines:?}"
            );
        }
    }
}

#[tokio::test]
async fn same_burst_nomination_and_client_hello() {
    for proto in [Protocol::Udp, Protocol::Tcp] {
        let elapsed = multi_srtp(multi_config(false), address(0).ip(), proto, false).await;
        assert!(elapsed < Duration::from_millis(25), "{proto:?} {elapsed:?}");
    }
}

#[tokio::test]
async fn active_role_first_flight_survives_async_nomination() {
    for proto in [Protocol::Udp, Protocol::Tcp] {
        let elapsed = multi_srtp(multi_config(false), address(0).ip(), proto, true).await;
        assert!(elapsed < Duration::from_millis(25), "{proto:?} {elapsed:?}");
    }
}

async fn multi_srtp(
    cfg: MuxConfig,
    ip: std::net::IpAddr,
    proto: Protocol,
    server_active: bool,
) -> Duration {
    // Simulate port-preserving DNAT only for the public documentation address.
    let dial = if ip == std::net::Ipv4Addr::new(198, 51, 100, 10) {
        address(0).ip()
    } else {
        ip
    };
    exchange_srtp(cfg, ip, proto, server_active, dial, dial).await
}

pub(crate) fn second_local_ip() -> std::net::IpAddr {
    // UDP connect selects a local route without sending any packets.
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").unwrap();
    if socket.connect("192.0.2.1:9").is_ok() {
        let ip = socket.local_addr().unwrap().ip();
        if !ip.is_loopback() && !ip.is_unspecified() && std::net::UdpSocket::bind((ip, 0)).is_ok() {
            return ip;
        }
    }
    std::net::Ipv6Addr::LOCALHOST.into()
}

#[tokio::test]
async fn connected_udp_client_receives_srtp_from_the_probed_interface() {
    let a = address(0).ip();
    let b = second_local_ip();
    let cfg = MuxConfig {
        advertised_ips: vec![a, b],
        ..multi_config(false)
    };
    for (target, other) in [(a, b), (b, a)] {
        let client = if target.is_ipv4() == other.is_ipv4() {
            other
        } else {
            target
        };
        eprintln!("connected UDP {client} -> {target}");
        exchange_srtp(cfg.clone(), target, Protocol::Udp, false, target, client).await;
    }
}

async fn exchange_srtp(
    cfg: MuxConfig,
    ip: std::net::IpAddr,
    proto: Protocol,
    server_active: bool,
    dial_ip: std::net::IpAddr,
    client_ip: std::net::IpAddr,
) -> Duration {
    let room = RoomKey::new(1, 1);
    let key = PeerKey::new(2, 1);
    let mux = Mux::bind_config_with(cfg.clone(), |index| {
        move |s: &mut Shard, r, k, event| {
            if let PeerEvent::Media(p) = event {
                assert_eq!((index, r, k), (1, room, key));
                s.with_peer(k, |peer| {
                    let (down, rewrite, _) = edge(peer, p.mid);
                    assert_eq!(
                        forward(peer, &down, rewrite, p.payload[1]),
                        SendOutcome::Queued
                    );
                    Ok(())
                })
                .unwrap();
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(mux.advertised_ips(), cfg.advertised_ips);
    assert_eq!(
        mux.addr(),
        SocketAddr::new(cfg.advertised_ips[0], mux.udp_port())
    );
    assert_ne!(mux.udp_port(), 0);
    assert_ne!(mux.tcp_port(), 0);
    assert_ne!(mux.udp_port(), mux.tcp_port());
    let mut client = Peer::new(key, false, false, Instant::now()).unwrap();
    let remote = SocketAddr::new(
        ip,
        if proto == Protocol::Udp {
            mux.udp_port()
        } else {
            mux.tcp_port()
        },
    );
    let dial = SocketAddr::new(dial_ip, remote.port());
    let (mut link, local) = if proto == Protocol::Udp {
        let socket = UdpSocket::bind((client_ip, 0)).await.unwrap();
        socket.connect(dial).await.unwrap();
        let addr = socket.local_addr().unwrap();
        client.add_host(addr, false).unwrap();
        (Loopback::Udp(socket), addr)
    } else {
        let socket = tokio::net::TcpStream::connect(dial).await.unwrap();
        socket.set_nodelay(true).unwrap();
        let addr = socket.local_addr().unwrap();
        client
            .add_tcp_host(addr, str0m::net::TcpType::Active)
            .unwrap();
        (Loopback::Tcp(socket), addr)
    };
    let (mid, offer) = client
        .offer(Kind::Audio, Direction::SendRecv, "mic".into())
        .unwrap();
    let offer = if server_active {
        offer.replace("a=setup:actpass", "a=setup:passive")
    } else {
        offer
    };
    let answer = mux
        .call(room, move |s| {
            s.join(room, key, false)?;
            s.with_peer(key, |p| p.answer(&offer))
        })
        .await
        .unwrap()
        .unwrap();
    assert_candidates(&answer, &mux);
    // Exercise only the selected local route. No probe leaves the host.
    let mut answer = answer
        .lines()
        .filter(|line| {
            !line.starts_with("a=candidate:")
                || line.contains(&format!(" {ip} {} typ host", remote.port()))
        })
        .collect::<Vec<_>>()
        .join("\r\n");
    answer.push_str("\r\n");
    client.accept(&answer).unwrap();
    let (up, rewrite, _) = edge(&mut client, mid);
    let mut nomination = None;
    let mut first_response = None;
    let mut completed = None;
    let mut sent = false;
    let mut buf = vec![0; 65536];
    let exchange = async {
        loop {
            if client.connected() && !sent {
                completed = Some(Instant::now());
                sent = true;
                assert_eq!(forward(&mut client, &up, rewrite, 7), SendOutcome::Queued);
            }
            let mut nominated_this_burst = false;
            while let Some(tx) = client.transmit(Instant::now()) {
                assert_eq!((tx.proto, tx.destination), (proto, remote));
                let t = Instant::now();
                if tx.contents[0] == 0 && StunMessage::parse(&tx.contents).unwrap().use_candidate()
                {
                    nomination.get_or_insert(t);
                    nominated_this_burst = true;
                }
                if tx.contents.first() == Some(&22) && first_response.is_none() {
                    // No intervening read or timer between USE-CANDIDATE and ClientHello.
                    assert!(!server_active && nominated_this_burst);
                }
                link.send(&tx.contents).await;
            }
            tokio::select! {
                result = link.readable() => {
                    result.unwrap();
                    let n = link.receive(&mut buf).await;
                    if buf[0] == 22 && first_response.is_none() {
                        assert_eq!(&buf[5..11], &[0; 6], "first DTLS record was lost");
                        first_response = Some(Instant::now());
                    }
                    client.receive(Instant::now(), proto, remote, local, &buf[..n]).unwrap();
                }
                _ = tokio::time::sleep_until(client.deadline().into()) => {
                    client.timeout(Instant::now()).unwrap();
                }
            }
            while let Some(event) = client.event() {
                if let PeerEvent::Media(packet) = event {
                    assert!(sent);
                    assert_eq!(packet.payload.as_ref(), [0xf8, 7]);
                    return;
                }
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), exchange)
        .await
        .unwrap();
    let start = nomination.unwrap();
    let first = first_response.unwrap() - start;
    let connected = completed.unwrap() - start;
    eprintln!("{proto:?} server_active={server_active} nomination to first DTLS {first:?}, to client connected {connected:?}");
    connected
}

#[tokio::test]
async fn cloud_nat_sdp_and_bidirectional_srtp_udp() {
    multi_srtp(multi_config(false), address(0).ip(), Protocol::Udp, false).await;
}

#[tokio::test]
async fn cloud_nat_sdp_and_bidirectional_srtp_ice_tcp() {
    multi_srtp(multi_config(false), address(0).ip(), Protocol::Tcp, false).await;
}

#[tokio::test]
async fn mixed_family_bidirectional_srtp_on_both_protocols() {
    for ip in [address(0).ip(), "::1".parse().unwrap()] {
        for proto in [Protocol::Udp, Protocol::Tcp] {
            multi_srtp(multi_config(true), ip, proto, false).await;
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn mixed_local_and_dnat_udp_use_distinct_sockets_on_one_port() {
    let lan = second_local_ip();
    let mut cfg = multi_config(false);
    let public = cfg.advertised_ips[0];
    cfg.advertised_ips[1] = lan;
    // A loopback packet to the unadvertised interface simulates DNAT.
    multi_srtp(cfg, public, Protocol::Udp, false).await;
}

#[tokio::test]
async fn public_only_candidate_through_simulated_dnat() {
    let mut cfg = multi_config(false);
    cfg.advertised_ips.truncate(1);
    let public = cfg.advertised_ips[0];
    for proto in [Protocol::Udp, Protocol::Tcp] {
        multi_srtp(cfg.clone(), public, proto, false).await;
    }
}

#[test]
fn upstream_keyframe_requests_reach_the_publisher_over_srtcp() {
    use str0m::media::KeyframeRequestKind;
    let (mut publisher, mut subscriber, _) = connected_pair(false);
    let (mid, offer) = publisher
        .offer(Kind::Video, Direction::SendOnly, "cam".into())
        .unwrap();
    assert!(!subscriber
        .request_keyframe(mid, None, KeyframeDemand::Pli)
        .unwrap());
    publisher
        .accept(&subscriber.answer(&offer).unwrap())
        .unwrap();
    let (edge, rewrite, _) = codec_edge(&mut publisher, mid, CodecKind::H264);
    send_video(&mut publisher, &edge, rewrite, 1);
    transfer(&mut publisher, &mut subscriber, None);
    for (kind, expected) in [
        (KeyframeDemand::Pli, KeyframeRequestKind::Pli),
        (KeyframeDemand::Fir, KeyframeRequestKind::Fir),
    ] {
        assert!(subscriber.request_keyframe(mid, None, kind).unwrap());
        let until = Instant::now() + Duration::from_millis(250);
        'drive: loop {
            transfer(&mut subscriber, &mut publisher, None);
            while let Some(PeerEvent::Rtc(event)) = publisher.event() {
                if let str0m::Event::KeyframeRequest(req) = *event {
                    assert_eq!((req.mid, req.rid, req.kind), (mid, None, expected));
                    break 'drive;
                }
            }
            assert!(Instant::now() < until, "missing {kind:?}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

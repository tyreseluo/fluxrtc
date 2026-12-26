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
    let downlink = DownlinkKey::new(a.key(), 0, 1);
    let b = a
        .bind(downlink, mid, None, CodecKind::Opus, ScopeEpoch(2))
        .unwrap();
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
async fn bidirectional_srtp_roaming_follows_selected_priority() {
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
    // Original host, lower-priority rebinding (host still selected),
    // then a third, higher-priority nomination which wins immediately.
    for (idx, priority, expected) in [(0, 0, 0), (1, 100, 0), (2, 2_130_706_431, 2)] {
        let socket = &sockets[idx];
        let value = 1 + idx as u8;
        if idx != 0 {
            let request = check_priority(&offer, &answer, true, true, priority);
            socket.send_to(&request, mux.addr()).await.unwrap();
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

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

fn address(port: u16) -> SocketAddr {
    ([127, 0, 0, 1], port).into()
}
fn peer(index: u32, lite: bool, red: bool) -> Peer {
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
fn edge(a: &mut Peer, mid: Mid) -> (ForwardEdge, PacketRewrite, Option<u8>) {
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
    a.try_send(
        e,
        &IngressPacketRef {
            room: RoomKey::new(0, 1),
            publisher: PeerKey::new(4, 1),
            track: TrackKey::new(2, 1),
            kind: MediaKind::Audio,
            codec: CodecKind::Opus,
            layer: None,
            scope: &VoiceScope::Public,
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
fn check(offer: &str, answer: &str, good: bool, nominate: bool) -> Vec<u8> {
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
        StunMessage::binding_request(&user, TransId::new(), true, 100, 1862270975, nominate);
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
async fn mux_delivers_srtp_before_and_after_udp_port_change() {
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
    let mut socket = UdpSocket::bind(address(0)).await.unwrap();
    let local = socket.local_addr().unwrap();
    let mut client = Peer::new(key, false, false, Instant::now()).unwrap();
    client.add_host(local, false).unwrap();
    let (mid, offer) = client
        .offer(Kind::Audio, Direction::SendOnly, "mic".into())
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
    client.accept(&answer).unwrap();
    let (edge, rewrite, _) = edge(&mut client, mid);
    let mut phase = 0;
    let mut buf = [0; 65536];
    tokio::time::timeout(Duration::from_secs(5),async{
        loop{
            if client.connected()&&phase==0{
                phase=1;
                assert_eq!(forward(&mut client,&edge,rewrite,1),SendOutcome::Queued);
            }
            while let Some(tx)=client.transmit(Instant::now()){
                socket.send_to(&tx.contents,tx.destination).await.unwrap();
            }
            tokio::select!{
                Ok((n,src))=socket.recv_from(&mut buf)=>{
                    if phase==2&&buf[..n].starts_with(&[1,1]){
                        phase=3;
                        assert_eq!(forward(&mut client,&edge,rewrite,2),SendOutcome::Queued);
                    }else{
                        client.receive(Instant::now(),Protocol::Udp,src,local,&buf[..n]).unwrap();
                    }
                }
                _=tokio::time::sleep_until(client.deadline().into())=>client.timeout(Instant::now()).unwrap(),
                Some((r,k,value))=events.recv()=>{
                    assert_eq!((r,k),(room,key));
                    if phase==3{assert_eq!(value,2);break}
                    assert_eq!(value,1);
                    socket=UdpSocket::bind(address(0)).await.unwrap();
                    assert_ne!(socket.local_addr().unwrap(),local);
                    phase=2;
                    socket.send_to(&check(&offer,&answer,true,true),mux.addr()).await.unwrap();
                }
            }
        }
    }).await.unwrap();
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
        assert!(s.join(room, PeerKey::new(1, 3), true).is_err());
        s.join(room, PeerKey::new(1, 5), true).unwrap();
        assert!(s.with_peer(key, |_| Ok(())).is_err());
    })
    .await
    .unwrap();
    assert_eq!(mux.arena_stats(room).await.unwrap(), ArenaStats::default());
}

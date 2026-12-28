//! Run with cargo test --manifest-path crates/hvox-core/alloc-check/Cargo.toml.
#![forbid(unsafe_code)]
#![cfg(test)]

use hvox_core::{hvox_proto::*, Router, ScopedEdgeTap, SubscriptionOptions};

use std::collections::VecDeque;

struct Queue(VecDeque<(ForwardEdge, TrackKey, [u8; 128])>);
impl Queue {
    fn push(&mut self, e: &ForwardEdge, p: &IngressPacketRef<'_>) -> SendOutcome {
        if self.0.len() == self.0.capacity() {
            return SendOutcome::QueueFull;
        }
        self.0
            .push_back((*e, p.track, p.payload.try_into().unwrap()));
        SendOutcome::Queued
    }
}
impl EgressSink for Queue {
    fn try_send(
        &mut self,
        e: &ForwardEdge,
        p: &IngressPacketRef<'_>,
        _: PacketRewrite,
    ) -> SendOutcome {
        self.push(e, p)
    }
}
impl ScopedEdgeTap for Queue {
    fn try_tap_edge(&mut self, e: &ForwardEdge, p: &IngressPacketRef<'_>) -> SendOutcome {
        self.push(e, p)
    }
}

#[test]
fn zero_heap_allocations_including_cache_rollovers_and_private_taps() {
    let mut router = Router::new();
    let room = router.create_room("room", RoomEpoch(1)).unwrap();
    let publisher = router
        .add_peer(room, "owner", None, EntityKind::Human)
        .unwrap();
    let agent = router
        .add_peer(
            room,
            "bot",
            None,
            EntityKind::CompanionAgent {
                agent_id: "bot".into(),
                owner_peer_id: "owner".into(),
                lease_expires_at: Tick::from_secs(10),
            },
        )
        .unwrap();
    let signer = WhisperGrantSigner::new(b"test");
    let signed = signer
        .issue(&WhisperGrantClaims {
            request_id: 1,
            room_id: "room".into(),
            room_epoch: RoomEpoch(1),
            owner_peer_id: "owner".into(),
            dedicated_mid: "w".into(),
            scope_epoch: ScopeEpoch(1),
            target_agent_ids: vec!["bot".into()],
            issued_at_us: 0,
            expires_at_us: 10_000_000,
        })
        .unwrap();
    let grant = signer
        .verify(&signed, "room", RoomEpoch(1), "owner", "w", Tick::ZERO)
        .unwrap();
    let scope = grant.to_voice_scope();
    let whisper = router
        .publish_whisper(publisher, "w", CodecKind::Opus, &grant, Tick::ZERO)
        .unwrap();
    let audio = router
        .publish_public(publisher, "a", MediaKind::Audio, CodecKind::Opus, &[])
        .unwrap();
    let video = router
        .publish_public(
            publisher,
            "v",
            MediaKind::Camera,
            CodecKind::Vp8,
            &[QualityLayer::High],
        )
        .unwrap();
    let ear = router
        .publish_earpiece(whisper, agent, "ear", CodecKind::Opus, None, Tick::ZERO)
        .unwrap();
    let ear_scope = router.scope(ear).unwrap().0.clone();
    let mut targets = vec![(whisper, agent), (ear, publisher)];
    for i in 0..32 {
        let peer = router
            .add_peer(room, &format!("peer-{i}"), None, EntityKind::Human)
            .unwrap();
        targets.extend([(audio, peer), (video, peer)]);
    }
    for (track, target) in targets {
        router
            .subscribe(
                track,
                target,
                SubscriptionOptions {
                    dst_pt: 96,
                    dst_ssrc: 11,
                    layer: QualityLayer::High,
                    temporal: TemporalLayer::Tl2,
                },
                Tick::ZERO,
                &mut Vec::new(),
            )
            .unwrap();
    }
    let mut out = Queue(VecDeque::with_capacity(65));
    let mut taps = Queue(VecDeque::with_capacity(1));
    let mut sent = 0;
    let mut tapped = 0;
    let info = allocation_counter::measure(|| {
        for seq_no in 0..12500 {
            let audio = IngressPacketRef {
                room,
                publisher,
                track: audio,
                kind: MediaKind::Audio,
                codec: CodecKind::Opus,
                layer: None,
                scope: &VoiceScope::Public,
                scope_epoch: ScopeEpoch(0),
                header: RtpHeaderMeta {
                    seq_no,
                    rtp_timestamp: seq_no as u32,
                    ..Default::default()
                },
                video_meta: None,
                payload: &[7; 128],
                arrival: Tick(seq_no),
            };
            let video = IngressPacketRef {
                track: video,
                kind: MediaKind::Camera,
                codec: CodecKind::Vp8,
                layer: Some(QualityLayer::High),
                video_meta: Some(VideoFrameMeta {
                    frame_start: true,
                    frame_end: true,
                    is_keyframe: seq_no % 50 == 0,
                    config_complete: true,
                    ..Default::default()
                }),
                ..audio
            };
            let private = IngressPacketRef {
                track: whisper,
                scope: &scope,
                scope_epoch: ScopeEpoch(1),
                ..audio
            };
            let reply = IngressPacketRef {
                publisher: agent,
                track: ear,
                scope: &ear_scope,
                ..private
            };
            for packet in [audio, video, private, reply] {
                assert_eq!(
                    router.route(&packet, &mut out, &mut taps),
                    SendOutcome::Queued
                );
            }
            while let Some((edge, track, payload)) = out.0.pop_front() {
                assert!(router.downlink_valid(track, &edge, Tick(seq_no)));
                assert_eq!(payload, [7; 128]);
                sent += 1;
            }
            while let Some((edge, _, payload)) = taps.0.pop_front() {
                assert!(router.tap_valid(&edge, Tick(seq_no)));
                assert_eq!(payload, [7; 128]);
                tapped += 1;
            }
        }
    });
    assert_eq!((sent, tapped), (12500 * 65, 12500));
    assert_eq!(info.count_total, 0);
    assert_eq!(info.bytes_total, 0);
}

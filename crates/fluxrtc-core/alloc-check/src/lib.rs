//! Run with cargo test --manifest-path crates/fluxrtc-core/alloc-check/Cargo.toml.
#![forbid(unsafe_code)]
#![cfg(test)]

use fluxrtc_core::{fluxrtc_proto::*, Router, SubscriptionOptions};

#[derive(Default)]
struct Counter(usize);
impl EgressSink for Counter {
    fn try_send(
        &mut self,
        _: &ForwardEdge,
        _: &IngressPacketRef<'_>,
        _: PacketRewrite,
    ) -> SendOutcome {
        self.0 += 1;
        SendOutcome::Queued
    }
}
impl ScopedAudioTap for Counter {
    fn try_tap_audio(&mut self, _: PeerKey, _: &IngressPacketRef<'_>) -> SendOutcome {
        self.0 += 1;
        SendOutcome::Queued
    }
}

#[test]
fn zero_heap_allocations_including_cache_rollovers_and_private_taps() {
    let mut router = Router::new();
    let room = router.create_room("room", RoomEpoch(1)).unwrap();
    let publisher = router
        .add_peer(room, "owner", None, EntityKind::Human)
        .unwrap();
    let peer = router
        .add_peer(room, "peer", None, EntityKind::Human)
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
    for (track, target) in [(audio, peer), (video, peer), (whisper, agent)] {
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
    let mut out = Counter::default();
    let mut taps = Counter::default();
    let info = allocation_counter::measure(|| {
        for seq_no in 0..10000 {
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
            for packet in [audio, video, private] {
                router.route(&packet, &mut out, &mut taps);
            }
        }
    });
    assert_eq!((out.0, taps.0), (20000, 10000));
    assert_eq!(info.count_total, 0);
    assert_eq!(info.bytes_total, 0);
}

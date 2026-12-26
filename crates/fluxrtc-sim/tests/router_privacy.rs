#![forbid(unsafe_code)]
//! Delayed releases keep real generational edges, never fresh peer lookups.
//! The oracle knows logical devices and TTL, independent of Router slot IDs.
use fluxrtc_core::{
    CacheLimits, ReplayBudget, ReplaySink, Router, ScopedEdgeTap, SubscriptionOptions,
};
use fluxrtc_proto::*;
use fluxrtc_sim::privacy_prop::*;
use std::collections::{HashMap, HashSet};

const AUDIO: SubscriptionOptions = SubscriptionOptions {
    dst_pt: 111,
    dst_ssrc: 123,
    layer: QualityLayer::AudioOnly,
    temporal: TemporalLayer::Tl0,
};
#[derive(Default)]
struct Queue(Vec<ForwardEdge>);
impl ScopedEdgeTap for Queue {
    fn try_tap_edge(&mut self, e: &ForwardEdge, _: &IngressPacketRef<'_>) -> SendOutcome {
        self.0.push(*e);
        SendOutcome::Queued
    }
}
impl EgressSink for Queue {
    fn try_send(
        &mut self,
        e: &ForwardEdge,
        _: &IngressPacketRef<'_>,
        _: PacketRewrite,
    ) -> SendOutcome {
        self.0.push(*e);
        SendOutcome::Queued
    }
}
#[derive(Default)]
struct Replay(Vec<(ForwardEdge, u64)>);
impl ReplaySink for Replay {
    fn stage(
        &mut self,
        epoch: u64,
        _: Tick,
        e: &ForwardEdge,
        p: &IngressPacketRef<'_>,
        _: PacketRewrite,
    ) -> SendOutcome {
        assert_eq!(p.scope, &VoiceScope::Public);
        assert_eq!(p.payload, b"public");
        self.0.push((*e, epoch));
        SendOutcome::Queued
    }
    fn commit(&mut self) -> SendOutcome {
        SendOutcome::Queued
    }
    fn abort(&mut self) {
        self.0.clear();
    }
}

struct Grant {
    room: RoomKey,
    owner: PeerKey,
    agent: PeerKey,
    other: PeerKey,
    public: TrackKey,
    whisper: TrackKey,
    ear: TrackKey,
    expires: u64,
    device: u8,
    live: bool,
}
struct Pending {
    origin: u8,
    track: TrackKey,
    edge: ForwardEdge,
    tap: bool,
    output: Delivery,
}
#[derive(Default)]
struct Real {
    router: Router,
    grants: HashMap<u8, Grant>,
    pending: HashMap<u32, Vec<Pending>>,
    seen: HashSet<u32>,
    generation: HashMap<u8, u32>,
    now: u64,
    epoch: u64,
}
impl Real {
    fn revoke(&mut self, room: u8) {
        if let Some(g) = self.grants.get_mut(&room) {
            if std::mem::take(&mut g.live) {
                self.router.revoke_whisper_scope(g.whisper).unwrap();
            }
        }
    }
    fn retire(&mut self, room: u8) {
        self.revoke(room);
        if let Some(g) = self.grants.remove(&room) {
            self.router.remove_room(g.room, &mut Vec::new()).unwrap();
        }
    }
    fn grant(&mut self, id: u8, ttl: u64, device: u8) {
        self.retire(id);
        self.epoch += 1;
        let r = &mut self.router;
        let name = format!("room-{id}");
        let epoch = RoomEpoch(self.epoch);
        let room = r.create_room(&name, epoch).unwrap();
        let now = Tick(self.now);
        let expires = self.now + ttl;
        let owner = r
            .add_peer(room, "owner", Some(device.to_string()), EntityKind::Human)
            .unwrap();
        let other = r
            .add_peer(
                room,
                "other",
                Some((1 - device).to_string()),
                EntityKind::Human,
            )
            .unwrap();
        let companion = |id: &str| EntityKind::CompanionAgent {
            agent_id: id.into(),
            owner_peer_id: "owner".into(),
            lease_expires_at: Tick(expires),
        };
        let agent = r.add_peer(room, "a", None, companion("a")).unwrap();
        let wrong = r.add_peer(room, "b", None, companion("b")).unwrap();
        let recorder = r
            .add_peer(
                room,
                "rec",
                None,
                EntityKind::ObserverTap {
                    observer_id: "tap".into(),
                    consent_token: "ok".into(),
                },
            )
            .unwrap();
        r.set_consent(recorder, true, &mut Vec::new()).unwrap();
        let public = r
            .publish_public(owner, "pub", MediaKind::Audio, CodecKind::Opus, &[])
            .unwrap();
        let signer = WhisperGrantSigner::new(b"trace");
        let signed = signer
            .issue(&WhisperGrantClaims {
                request_id: self.epoch,
                room_id: name.clone(),
                room_epoch: epoch,
                owner_peer_id: "owner".into(),
                dedicated_mid: "w".into(),
                scope_epoch: ScopeEpoch(self.epoch),
                target_agent_ids: vec!["a".into()],
                issued_at_us: self.now,
                // Alternate grant-bound and lease-bound traces. A longer
                // grant must never extend the companion's own lease.
                expires_at_us: if device == 1 { expires + 100 } else { expires },
            })
            .unwrap();
        let proof = signer
            .verify(&signed, &name, epoch, "owner", "w", now)
            .unwrap();
        let whisper = r
            .publish_whisper(owner, "w", CodecKind::Opus, &proof, now)
            .unwrap();
        assert!(r
            .publish_earpiece(
                whisper,
                agent,
                "wrong",
                CodecKind::Opus,
                Some((1 - device).to_string()),
                now
            )
            .is_err());
        let ear = r
            .publish_earpiece(
                whisper,
                agent,
                "ear",
                CodecKind::Opus,
                Some(device.to_string()),
                now,
            )
            .unwrap();
        for (track, key) in [(whisper, agent), (ear, owner)] {
            let link = r
                .subscribe(track, key, AUDIO, now, &mut Vec::new())
                .unwrap();
            let mut replay = Replay::default();
            assert!(r
                .catch_up(
                    link,
                    now,
                    ReplayBudget::burst(4096, 2),
                    &mut replay,
                    &mut Vec::new()
                )
                .is_err());
            assert!(replay.0.is_empty());
            for denied in [other, wrong, recorder]
                .into_iter()
                .chain(self.grants.values().map(|g| g.owner))
            {
                assert!(r
                    .subscribe(track, denied, AUDIO, now, &mut Vec::new())
                    .is_err());
            }
        }
        r.subscribe(public, recorder, AUDIO, now, &mut Vec::new())
            .unwrap();
        self.grants.insert(
            id,
            Grant {
                room,
                owner,
                agent,
                other,
                public,
                whisper,
                ear,
                expires,
                device,
                live: true,
            },
        );
    }
    fn capture(&mut self, id: u8, marker: u32, plane: Plane, spoof: bool) {
        if !self.seen.insert(marker) {
            return;
        }
        let Some(g) = self.grants.get(&id) else {
            return;
        };
        let (track, publisher) = match plane {
            Plane::Whisper => (g.whisper, g.owner),
            Plane::EarPiece => (g.ear, g.agent),
        };
        let (scope, epoch) = self.router.scope(track).unwrap();
        let scope = scope.clone();
        let pkt = IngressPacketRef {
            room: g.room,
            publisher: if spoof { g.other } else { publisher },
            track,
            scope: &scope,
            scope_epoch: epoch,
            kind: MediaKind::Audio,
            codec: CodecKind::Opus,
            layer: None,
            header: RtpHeaderMeta {
                seq_no: marker.into(),
                ..Default::default()
            },
            video_meta: None,
            payload: &marker.to_be_bytes(),
            arrival: Tick(self.now),
        };
        // Attempt relabel in both directions, then send genuine public audio
        // through the consented recorder as a positive control.
        let mut taps = Queue::default();
        let mut network = Queue::default();
        let public = IngressPacketRef {
            publisher: g.owner,
            track: g.public,
            scope_epoch: self.router.scope(g.public).unwrap().1,
            scope: &VoiceScope::Public,
            payload: b"public",
            ..pkt
        };
        self.router.route(&public, &mut network, &mut taps);
        assert_eq!(taps.0.len(), 1);
        taps.0.clear();
        self.router.route(
            &IngressPacketRef {
                scope: &scope,
                ..public
            },
            &mut network,
            &mut taps,
        );
        self.router.route(
            &IngressPacketRef {
                scope: &VoiceScope::Public,
                ..pkt
            },
            &mut network,
            &mut taps,
        );
        assert!(taps.0.is_empty() && network.0.is_empty());
        self.router.route(&pkt, &mut network, &mut taps);
        let generation = *self.generation.entry(id).or_default();
        for (tap, edges) in [(true, taps.0), (false, network.0)] {
            for edge in edges {
                let peer = edge.downlink.peer;
                let sink = if tap && peer == g.agent {
                    Sink::Agent
                } else if !tap && peer == g.owner {
                    if g.device == 0 {
                        Sink::Phone
                    } else {
                        Sink::Laptop
                    }
                } else {
                    Sink::Stranger
                };
                self.pending.entry(marker).or_default().push(Pending {
                    origin: id,
                    track,
                    edge,
                    tap,
                    output: Delivery {
                        room: id,
                        generation,
                        marker,
                        sink,
                    },
                });
            }
        }
    }
}
impl ScopedRouteTarget for Real {
    fn step(&mut self, a: Action) -> Vec<Delivery> {
        match a {
            Action::Grant { room, ttl, device } => self.grant(room, ttl, device),
            Action::ReuseSlot(id) => {
                self.retire(id);
                *self.generation.entry(id).or_default() += 1;
            }
            Action::Revoke(id) => self.revoke(id),
            Action::Advance(dt) => {
                self.now += dt;
                // Server TTL is exclusive. The merged Router's checks are inclusive,
                // so execute the control-plane revocation at equality before release.
                // Overshooting the boundary exercises the Router's own expiry checks.
                for g in self.grants.values_mut() {
                    if g.live && self.now == g.expires {
                        self.router.revoke_whisper_scope(g.whisper).unwrap();
                        g.live = false;
                    }
                }
            }
            Action::Capture {
                room,
                marker,
                plane,
                spoof,
            } => self.capture(room, marker, plane, spoof),
            Action::Deliver { room, marker } => {
                if self
                    .pending
                    .get(&marker)
                    .is_some_and(|v| v[0].origin == room)
                {
                    return self
                        .pending
                        .remove(&marker)
                        .unwrap()
                        .into_iter()
                        .filter(|q| {
                            if q.tap {
                                self.router.tap_valid(&q.edge, Tick(self.now))
                            } else {
                                self.router.downlink_valid(q.track, &q.edge, Tick(self.now))
                            }
                        })
                        .map(|q| q.output)
                        .collect();
                }
            }
        }
        Vec::new()
    }
}
fn agrees(t: &[Action]) -> bool {
    let actual = std::panic::catch_unwind(|| verify::<Real>(t));
    actual.is_ok_and(|v| v.is_ok() && v == verify::<ScopeHarness>(t))
}
#[test]
fn randomized_router_vs_oracle() {
    let mut delivered = 0;
    for seed in 0..512 {
        let mut trace = generate_trace(seed, 300);
        let flush: Vec<_> = trace
            .iter()
            .filter_map(|a| match *a {
                Action::Capture { room, marker, .. } => Some(Action::Deliver { room, marker }),
                _ => None,
            })
            .collect();
        trace.extend(flush);
        if !agrees(&trace) {
            panic!(
                "seed={seed} repro={:?}",
                shrink_failing_trace(&trace, |t| !agrees(t))
            );
        }
        delivered += verify::<ScopeHarness>(&trace).unwrap();
    }
    assert!(delivered > 1000);
    println!("authorized={delivered}, unauthorized=0");
}
#[test]
fn exact_expiry_revoke_and_reused_slots() {
    use Action::*;
    for plane in [Plane::Whisper, Plane::EarPiece] {
        let grant = Grant {
            room: 0,
            device: 1,
            ttl: 10,
        };
        let capture = Capture {
            room: 0,
            marker: 1,
            plane,
            spoof: false,
        };
        let deliver = Deliver { room: 0, marker: 1 };
        assert_eq!(
            verify::<Real>(&[grant, capture, Advance(9), deliver, deliver]),
            Ok(1)
        );
        for op in [Advance(10), Advance(11), Revoke(0), ReuseSlot(0)] {
            assert_eq!(verify::<Real>(&[grant, capture, op, deliver]), Ok(0));
            assert_eq!(verify::<Real>(&[grant, capture, op, grant, deliver]), Ok(0));
        }
    }
}
#[test]
fn gop_replay_rechecks_generations_and_never_caches_private_scope() {
    let mut r = Router::with_cache_limits(CacheLimits {
        packets: 4,
        max_age_us: 100,
    });
    let room = r.create_room("room", RoomEpoch(1)).unwrap();
    let owner = r.add_peer(room, "a", None, EntityKind::Human).unwrap();
    let sub = r.add_peer(room, "b", None, EntityKind::Human).unwrap();
    let track = r
        .publish_public(
            owner,
            "v",
            MediaKind::Camera,
            CodecKind::Vp8,
            &[QualityLayer::High],
        )
        .unwrap();
    let opts = SubscriptionOptions {
        layer: QualityLayer::High,
        ..AUDIO
    };
    let link = r
        .subscribe(track, sub, opts, Tick::ZERO, &mut Vec::new())
        .unwrap();
    let packet = IngressPacketRef {
        room,
        publisher: owner,
        track,
        scope: &VoiceScope::Public,
        scope_epoch: r.scope(track).unwrap().1,
        kind: MediaKind::Camera,
        codec: CodecKind::Vp8,
        layer: Some(QualityLayer::High),
        header: RtpHeaderMeta {
            seq_no: 1,
            ..Default::default()
        },
        video_meta: Some(VideoFrameMeta {
            is_keyframe: true,
            config_complete: true,
            frame_start: true,
            frame_end: true,
            ..Default::default()
        }),
        arrival: Tick(1),
        payload: b"public",
    };
    r.route(&packet, &mut Queue::default(), &mut Queue::default());
    let forged = VoiceScope::Whisper {
        owner_peer_id: "a".into(),
        target_agent_ids: vec!["bot".into()],
        scope_epoch: ScopeEpoch(1),
    };
    assert_eq!(
        r.route(
            &IngressPacketRef {
                payload: b"secret",
                scope: &forged,
                ..packet
            },
            &mut Queue::default(),
            &mut Queue::default()
        ),
        SendOutcome::ScopeRevoked
    );
    let mut replay = Replay::default();
    assert_eq!(
        r.catch_up(
            link,
            Tick(2),
            ReplayBudget::burst(4096, 4),
            &mut replay,
            &mut Vec::new()
        )
        .unwrap(),
        1
    );
    let (edge, epoch) = replay.0[0];
    assert!(r.replay_valid(link, edge.target_layer, epoch, Tick(3)));
    assert!(!r.replay_valid(link, edge.target_layer, epoch + 1, Tick(3)));
    assert_eq!(
        r.catch_up(
            link,
            Tick(102),
            ReplayBudget::burst(4096, 4),
            &mut replay,
            &mut Vec::new()
        )
        .unwrap(),
        0
    );
    r.remove_peer(sub, &mut Vec::new()).unwrap();
    let reused = r.add_peer(room, "b", None, EntityKind::Human).unwrap();
    assert_eq!(reused.slot, sub.slot);
    assert_ne!(reused.gen, sub.gen);
    assert!(!r.replay_valid(link, edge.target_layer, epoch, Tick(103)));
}

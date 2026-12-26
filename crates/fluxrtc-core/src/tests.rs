use crate::{slab::DenseSlab, *};
use fluxrtc_proto::*;
use std::sync::Arc;
use QualityLayer::{AudioOnly, High, Low, Medium};

const OPTIONS: SubscriptionOptions = SubscriptionOptions {
    dst_pt: 111,
    dst_ssrc: 42,
    layer: High,
    temporal: TemporalLayer::Tl1,
};
const BURST: ReplayBudget = ReplayBudget::burst(65536, 128);
const FREE: BandwidthSample = BandwidthSample {
    budget_kbps: 130,
    current_kbps: 50,
    next_kbps: 100,
    queue_delay_ms: 0,
};
const JAM: BandwidthSample = BandwidthSample {
    queue_delay_ms: 61,
    ..FREE
};

#[derive(Default)]
struct Log {
    peers: Vec<PeerKey>,
    rewrites: Vec<PacketRewrite>,
    replay: Vec<(Tick, u64)>,
    staged: Vec<(Tick, u64, PacketRewrite, u64)>,
    configs: Vec<u64>,
    reject_at: Option<usize>,
    aborted: bool,
}
impl EgressSink for Log {
    fn try_send(
        &mut self,
        e: &ForwardEdge,
        _: &IngressPacketRef<'_>,
        r: PacketRewrite,
    ) -> SendOutcome {
        self.peers.push(e.downlink.peer);
        self.rewrites.push(r);
        SendOutcome::Queued
    }
}
impl ScopedAudioTap for Log {
    fn try_tap_audio(&mut self, p: PeerKey, _: &IngressPacketRef<'_>) -> SendOutcome {
        self.peers.push(p);
        SendOutcome::Queued
    }
}
impl ReplaySink for Log {
    fn stage(
        &mut self,
        epoch: u64,
        at: Tick,
        _: &ForwardEdge,
        p: &IngressPacketRef<'_>,
        r: PacketRewrite,
    ) -> SendOutcome {
        assert_eq!(p.payload, &[1, 2, 3]);
        assert_eq!(p.scope, &VoiceScope::Public);
        if self.reject_at == Some(self.staged.len() + 1) {
            return SendOutcome::QueueFull;
        }
        self.staged.push((at, p.header.seq_no, r, epoch));
        SendOutcome::Queued
    }
    fn abort(&mut self) {
        self.staged.clear();
        self.aborted = true;
    }
    fn commit(&mut self) -> SendOutcome {
        for (at, seq, r, epoch) in self.staged.drain(..) {
            self.replay.push((at, seq));
            self.rewrites.push(r);
            self.configs.push(epoch);
        }
        SendOutcome::Queued
    }
}
struct Fixture {
    r: Router,
    room: RoomKey,
    owner: PeerKey,
    other: PeerKey,
    agent: PeerKey,
    tap: PeerKey,
    bot: PeerKey,
    out: Log,
    taps: Log,
    fx: Vec<RouterEffect>,
}
fn companion(owner: &str, agent: &str) -> EntityKind {
    EntityKind::CompanionAgent {
        agent_id: agent.into(),
        owner_peer_id: owner.into(),
        lease_expires_at: Tick(5000),
    }
}
fn grant(mid: &str, epoch: u64) -> VerifiedWhisperGrant {
    targeted(mid, epoch, vec!["bot".into()])
}
fn targeted(mid: &str, epoch: u64, target_agent_ids: Vec<String>) -> VerifiedWhisperGrant {
    let signer = WhisperGrantSigner::new(b"fixture");
    let signed = signer
        .issue(&WhisperGrantClaims {
            request_id: 0,
            room_id: "room".into(),
            room_epoch: RoomEpoch(1),
            owner_peer_id: "alice".into(),
            dedicated_mid: mid.into(),
            scope_epoch: ScopeEpoch(epoch),
            target_agent_ids,
            issued_at_us: 0,
            expires_at_us: 7000,
        })
        .unwrap();
    signer
        .verify(&signed, "room", RoomEpoch(1), "alice", mid, Tick::ZERO)
        .unwrap()
}
impl Fixture {
    fn new() -> Self {
        let mut r = Router::with_cache_limits(CacheLimits {
            packets: 4,
            max_age_us: 1000,
        });
        let room = r.create_room("room", RoomEpoch(1)).unwrap();
        let owner = r
            .add_peer(room, "alice", Some("phone".into()), EntityKind::Human)
            .unwrap();
        let other = r.add_peer(room, "bob", None, EntityKind::Human).unwrap();
        let agent = r
            .add_peer(room, "personal", None, companion("alice", "bot"))
            .unwrap();
        let bot = r
            .add_peer(
                room,
                "global",
                None,
                EntityKind::RoomAgent {
                    agent_id: "agent".into(),
                },
            )
            .unwrap();
        let tap = r
            .add_peer(
                room,
                "record",
                None,
                EntityKind::ObserverTap {
                    observer_id: "rec".into(),
                    consent_token: "ok".into(),
                },
            )
            .unwrap();
        Self {
            r,
            room,
            owner,
            other,
            agent,
            tap,
            bot,
            out: Log::default(),
            taps: Log::default(),
            fx: Vec::new(),
        }
    }
    fn audio(&mut self) -> TrackKey {
        self.r
            .publish_public(self.owner, "a", MediaKind::Audio, CodecKind::Opus, &[])
            .unwrap()
    }
    fn whisper(&mut self) -> TrackKey {
        self.r
            .publish_whisper(self.owner, "w", CodecKind::Opus, &grant("w", 1), Tick::ZERO)
            .unwrap()
    }
    fn ear(&mut self, w: TrackKey) -> TrackKey {
        self.r
            .publish_earpiece(
                w,
                self.agent,
                "e",
                CodecKind::Opus,
                Some("phone".into()),
                Tick::ZERO,
            )
            .unwrap()
    }
    fn packet<'a>(&self, track: TrackKey, scope: &'a VoiceScope) -> IngressPacketRef<'a> {
        let publisher = if matches!(scope, VoiceScope::EarPiece { .. }) {
            self.agent
        } else {
            self.owner
        };
        IngressPacketRef {
            room: self.room,
            publisher,
            track,
            scope,
            scope_epoch: self.r.scope(track).unwrap().1,
            kind: MediaKind::Audio,
            codec: CodecKind::Opus,
            layer: None,
            header: RtpHeaderMeta::default(),
            video_meta: None,
            payload: &[1, 2, 3],
            arrival: Tick(1),
        }
    }
    fn route(&mut self, p: &IngressPacketRef<'_>) -> SendOutcome {
        self.r.route(p, &mut self.out, &mut self.taps)
    }
    fn subscribe(
        &mut self,
        t: TrackKey,
        p: PeerKey,
    ) -> std::result::Result<DownlinkKey, RouterError> {
        self.r.subscribe(t, p, OPTIONS, Tick::ZERO, &mut self.fx)
    }
    fn video(&mut self) -> (TrackKey, DownlinkKey) {
        let t = self
            .r
            .publish_public(
                self.owner,
                "v",
                MediaKind::Camera,
                CodecKind::Vp8,
                &[Low, Medium, High],
            )
            .unwrap();
        let link = self.subscribe(t, self.other).unwrap();
        (t, link)
    }
    fn frame(&self, t: TrackKey, n: u64, key: bool) -> IngressPacketRef<'static> {
        IngressPacketRef {
            kind: MediaKind::Camera,
            codec: CodecKind::Vp8,
            layer: Some(High),
            header: RtpHeaderMeta {
                seq_no: n,
                rtp_timestamp: n as u32,
                ..Default::default()
            },
            arrival: Tick(n),
            video_meta: Some(VideoFrameMeta {
                is_keyframe: key,
                config_complete: key,
                frame_start: true,
                frame_end: true,
                ..Default::default()
            }),
            ..self.packet(t, &VoiceScope::Public)
        }
    }
    fn replay(&mut self, link: DownlinkKey, at: u64, budget: ReplayBudget) -> usize {
        self.r
            .catch_up(link, Tick(at), budget, &mut self.out, &mut self.fx)
            .unwrap()
    }
}

#[test]
fn packed_removal_and_freelist_reject_stale_keys() {
    let mut slab = DenseSlab::<TrackKey, _>::default();
    let a = slab.insert("a").unwrap();
    let b = slab.insert("b").unwrap();
    assert_eq!(slab.remove(a), Some("a"));
    assert_eq!(slab.get(b), Some(&"b"));
    let c = slab.insert("c").unwrap();
    assert_eq!(c.slot, a.slot);
    assert_eq!(c.gen, a.gen + 1);
    assert!(slab.remove(a).is_none());
    assert_eq!(slab.get(c), Some(&"c"));
}
#[test]
fn downlinks_require_both_generations() {
    let mut slab = DenseSlab::<DownlinkKey, _>::for_peer(PeerKey::new(1, 2));
    let old = slab.insert(1).unwrap();
    assert!(slab
        .get(DownlinkKey {
            peer: PeerKey::new(1, 3),
            ..old
        })
        .is_none());
    slab.remove(old);
    let new = slab.insert(2).unwrap();
    assert_eq!(old.out_idx, new.out_idx);
    assert_ne!(old.epoch, new.epoch);
    assert!(slab.get(old).is_none());
}
#[test]
fn stale_room_peer_and_track_are_independently_rejected() {
    let mut f = Fixture::new();
    let a = f.audio();
    f.subscribe(a, f.other).unwrap();
    let p = f.packet(a, &VoiceScope::Public);
    for bad in [
        IngressPacketRef {
            room: RoomKey::new(f.room.slot, 0),
            ..p
        },
        IngressPacketRef {
            publisher: PeerKey::new(f.owner.slot, 0),
            ..p
        },
        IngressPacketRef {
            track: TrackKey::new(a.slot, 0),
            ..p
        },
        IngressPacketRef {
            publisher: f.other,
            ..p
        },
    ] {
        assert_eq!(f.route(&bad), SendOutcome::PeerMissing)
    }
    assert!(f.out.peers.is_empty());
    f.r.remove_room(f.room, &mut f.fx).unwrap();
    let next = f.r.create_room("room", RoomEpoch(2)).unwrap();
    assert_eq!(next.slot, f.room.slot);
    assert_ne!(next.gen, f.room.gen);
    assert_eq!(f.route(&p), SendOutcome::PeerMissing);
}
#[test]
fn public_media_requires_consent_for_both_global_taps() {
    let mut f = Fixture::new();
    let a = f.audio();
    f.subscribe(a, f.other).unwrap();
    assert!(f.subscribe(a, f.owner).is_err());
    for key in [f.bot, f.tap] {
        assert!(f.subscribe(a, key).is_err());
        f.r.set_consent(key, true, &mut f.fx).unwrap();
        f.subscribe(a, key).unwrap();
    }
    let p = f.packet(a, &VoiceScope::Public);
    f.route(&p);
    assert_eq!(f.out.peers, [f.other]);
    assert_eq!(f.taps.peers, [f.bot, f.tap]);
    f.r.set_consent(f.tap, false, &mut f.fx).unwrap();
    f.taps.peers.clear();
    f.route(&p);
    assert_eq!(f.taps.peers, [f.bot]);
}
#[test]
fn cross_room_subscription_is_denied() {
    let mut f = Fixture::new();
    let room = f.r.create_room("other", RoomEpoch(2)).unwrap();
    let outsider = f.r.add_peer(room, "eve", None, EntityKind::Human).unwrap();
    let a = f.audio();
    assert!(f.subscribe(a, outsider).is_err());
}
#[test]
fn whisper_only_reaches_live_target_not_global_taps_or_other_companions() {
    let mut f = Fixture::new();
    let another =
        f.r.add_peer(f.room, "otherbot", None, companion("alice", "another"))
            .unwrap();
    let wrong_owner =
        f.r.add_peer(f.room, "bobsbot", None, companion("bob", "bot"))
            .unwrap();
    let w = f.whisper();
    for k in [f.bot, f.tap] {
        f.r.set_consent(k, true, &mut f.fx).unwrap()
    }
    for k in [f.other, f.owner, f.bot, f.tap, another, wrong_owner] {
        assert!(f.subscribe(w, k).is_err())
    }
    f.subscribe(w, f.agent).unwrap();
    let scope = grant("w", 1).to_voice_scope();
    let mut p = f.packet(w, &scope);
    p.header.audio_level = Some(-10);
    assert_eq!(f.route(&p), SendOutcome::Queued);
    for time in [5001, 7001] {
        p.arrival = Tick(time);
        assert_eq!(f.route(&p), SendOutcome::ScopeRevoked);
    }
    assert_eq!(f.taps.peers, [f.agent]);
    assert!(f.out.peers.is_empty());
}
#[test]
fn grant_bound_to_room_owner_mid_and_time() {
    let mut f = Fixture::new();
    let g = grant("w", 1);
    for (owner, mid, time) in [(f.other, "w", 0), (f.owner, "a", 0), (f.owner, "w", 7001)] {
        assert!(f
            .r
            .publish_whisper(owner, mid, CodecKind::Opus, &g, Tick(time))
            .is_err())
    }
    let r = f.r.create_room("not-room", RoomEpoch(1)).unwrap();
    let actor = f.r.add_peer(r, "alice", None, EntityKind::Human).unwrap();
    f.r.add_peer(r, "agent", None, companion("alice", "bot"))
        .unwrap();
    assert!(f
        .r
        .publish_whisper(actor, "w", CodecKind::Opus, &g, Tick::ZERO)
        .is_err());
}
#[test]
fn mid_plane_cannot_change_even_after_unpublish() {
    let mut f = Fixture::new();
    let a = f.audio();
    f.r.unpublish(a).unwrap();
    assert!(f
        .r
        .publish_whisper(f.owner, "a", CodecKind::Opus, &grant("a", 1), Tick::ZERO)
        .is_err());
    let w = f.whisper();
    f.r.unpublish(w).unwrap();
    assert!(f
        .r
        .publish_public(f.owner, "w", MediaKind::Audio, CodecKind::Opus, &[])
        .is_err());
    assert!(f
        .r
        .publish_whisper(f.owner, "w", CodecKind::Opus, &grant("w", 1), Tick::ZERO)
        .is_err());
}
#[test]
fn forged_scope_or_epoch_never_reaches_public_or_private_outputs() {
    let mut f = Fixture::new();
    let a = f.audio();
    let w = f.whisper();
    f.subscribe(w, f.agent).unwrap();
    f.subscribe(a, f.other).unwrap();
    let scope = grant("w", 1).to_voice_scope();
    let p = f.packet(w, &scope);
    for bad in [
        IngressPacketRef {
            scope: &VoiceScope::Public,
            ..p
        },
        IngressPacketRef {
            scope_epoch: ScopeEpoch(2),
            ..p
        },
        IngressPacketRef {
            track: a,
            scope_epoch: ScopeEpoch(0),
            ..p
        },
        IngressPacketRef {
            codec: CodecKind::Vp8,
            ..p
        },
    ] {
        assert_eq!(f.route(&bad), SendOutcome::ScopeRevoked)
    }
    assert!(f.out.peers.is_empty() && f.taps.peers.is_empty());
}
#[test]
fn earpiece_requires_authorized_publisher_and_exact_device() {
    let mut f = Fixture::new();
    let w = f.whisper();
    assert!(f
        .r
        .publish_earpiece(
            w,
            f.agent,
            "e",
            CodecKind::Opus,
            Some("laptop".into()),
            Tick::ZERO
        )
        .is_err());
    assert!(f
        .r
        .publish_earpiece(w, f.bot, "e", CodecKind::Opus, None, Tick::ZERO)
        .is_err());
    let e = f.ear(w);
    for recipient in [f.other, f.agent, f.tap, f.bot] {
        assert!(f.subscribe(e, recipient).is_err())
    }
    f.subscribe(e, f.owner).unwrap();
    let scope = f.r.scope(e).unwrap().0.clone();
    let mut packet = f.packet(e, &scope);
    assert_eq!(f.route(&packet), SendOutcome::Queued);
    packet.arrival = Tick(5001);
    assert_eq!(f.route(&packet), SendOutcome::ScopeRevoked);
    assert_eq!(f.out.peers, [f.owner]);
    assert!(f.taps.peers.is_empty());
}
#[test]
fn revoke_invalidates_both_directions_and_held_snapshots() {
    let mut f = Fixture::new();
    let w = f.whisper();
    let e = f.ear(w);
    let link = f.subscribe(w, f.agent).unwrap();
    f.subscribe(e, f.owner).unwrap();
    let readers = [f.r.reader(w).unwrap(), f.r.reader(e).unwrap()];
    let old = readers.each_ref().map(EdgeReader::load);
    let whisper = f.r.scope(w).unwrap().0.clone();
    let ear = f.r.scope(e).unwrap().0.clone();
    let packets = [f.packet(w, &whisper), f.packet(e, &ear)];
    assert_eq!(f.r.revoke_whisper_scope(w), Ok(ScopeEpoch(1)));
    assert!(f.r.unsubscribe(link, &mut f.fx).is_err());
    for i in 0..2 {
        assert!(!readers[i].is_current(&old[i], Tick::ZERO));
        assert!(readers[i].load().edges.is_empty());
        assert_eq!(f.route(&packets[i]), SendOutcome::ScopeRevoked);
    }
    assert!(f.out.peers.is_empty() && f.taps.peers.is_empty());
}
#[test]
fn reused_companion_slot_cannot_inherit_a_lease() {
    let mut f = Fixture::new();
    let w = f.whisper();
    f.subscribe(w, f.agent).unwrap();
    f.r.remove_peer(f.agent, &mut f.fx).unwrap();
    let next =
        f.r.add_peer(f.room, "personal", None, companion("alice", "bot"))
            .unwrap();
    assert_eq!(next.slot, f.agent.slot);
    assert_ne!(next.gen, f.agent.gen);
    assert!(f.subscribe(w, next).is_err());
    let scope = grant("w", 1).to_voice_scope();
    f.route(&f.packet(w, &scope));
    assert!(f.taps.peers.is_empty())
}
#[test]
fn owner_reuse_cannot_inherit_return_audio() {
    let mut f = Fixture::new();
    let w = f.whisper();
    let e = f.ear(w);
    f.subscribe(e, f.owner).unwrap();
    let scope = f.r.scope(e).unwrap().0.clone();
    let p = f.packet(e, &scope);
    f.r.remove_peer(f.owner, &mut f.fx).unwrap();
    let next =
        f.r.add_peer(f.room, "alice", Some("phone".into()), EntityKind::Human)
            .unwrap();
    assert_eq!(next.slot, f.owner.slot);
    assert_eq!(f.route(&p), SendOutcome::PeerMissing);
    assert!(f.out.peers.is_empty());
}

#[test]
fn steady_state_reuses_edge_storage_and_only_resets_first_packet() {
    let mut f = Fixture::new();
    let a = f.audio();
    let link = f.subscribe(a, f.other).unwrap();
    let reader = f.r.reader(a).unwrap();
    let before = reader.load();
    let p = f.packet(a, &VoiceScope::Public);
    for _ in 0..128 {
        assert_eq!(f.route(&p), SendOutcome::Queued)
    }
    assert!(Arc::ptr_eq(&before, &reader.load()));
    assert_eq!(
        f.out.rewrites.iter().filter(|r| r.reset_seq_anchor).count(),
        1
    );
    f.r.unsubscribe(link, &mut f.fx).unwrap();
    assert!(!reader.is_current(&before, Tick(1)));
}
#[test]
fn complete_gop_paced_from_keyframe_with_fresh_anchor() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    f.route(&f.frame(t, 1, true));
    f.route(&f.frame(t, 2, false));
    f.out.rewrites.clear();
    let pace = ReplayBudget {
        pace_bps: 24000,
        max_duration_us: 2000,
        ..BURST
    };
    assert_eq!(f.replay(l, 10, pace), 2);
    assert_eq!(f.out.replay, [(Tick(10), 1), (Tick(1010), 2)]);
    assert!(f.out.rewrites[0].reset_seq_anchor);
    assert!(!f.out.rewrites[1].reset_seq_anchor);
}
#[test]
fn incomplete_keyframe_cannot_be_replayed() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    let mut p = f.frame(t, 1, true);
    p.video_meta.as_mut().unwrap().frame_end = false;
    f.route(&p);
    assert_eq!(f.replay(l, 2, BURST), 0);
    p.header.seq_no += 1;
    p.video_meta.as_mut().unwrap().frame_start = false;
    p.video_meta.as_mut().unwrap().frame_end = true;
    f.route(&p);
    assert_eq!(f.replay(l, 3, BURST), 2);
}
#[test]
fn missing_config_and_sequence_gaps_invalidate_immediately() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    let mut bad = f.frame(t, 1, true);
    bad.video_meta.as_mut().unwrap().config_complete = false;
    f.route(&bad);
    assert_eq!(f.replay(l, 1, BURST), 0);
    f.route(&f.frame(t, 2, true));
    f.route(&f.frame(t, 4, false));
    assert_eq!(f.replay(l, 4, BURST), 0);
    f.route(&f.frame(t, 5, true));
    assert_eq!(f.replay(l, 6, BURST), 1);
}
#[test]
fn gop_capacity_and_timeout_never_leave_delta_only_replay() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    for n in 1..=5 {
        f.route(&f.frame(t, n, n == 1));
    }
    assert_eq!(f.replay(l, 5, BURST), 0);
    f.route(&f.frame(t, 6, true));
    assert_eq!(f.replay(l, 1007, BURST), 0);
}
#[test]
fn configuration_and_consent_invalidate_previous_video() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    f.route(&f.frame(t, 1, true));
    f.r.configure_layer(t, High, 2).unwrap();
    assert!(f.r.configure_layer(t, High, 1).is_err());
    assert_eq!(f.replay(l, 2, BURST), 0);
    f.route(&f.frame(t, 3, true));
    f.r.set_consent(f.tap, true, &mut f.fx).unwrap();
    let recording = f.subscribe(t, f.tap).unwrap();
    assert_eq!(f.replay(recording, 4, BURST), 0);
    f.route(&f.frame(t, 5, true));
    assert_eq!(f.replay(recording, 6, BURST), 1);
    f.r.set_consent(f.tap, false, &mut f.fx).unwrap();
    assert!(f
        .r
        .catch_up(recording, Tick(7), BURST, &mut f.out, &mut f.fx)
        .is_err());
}
#[test]
fn replay_budget_misses_send_no_partial_prefix() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    f.route(&f.frame(t, 1, true));
    f.route(&f.frame(t, 2, false));
    for budget in [
        ReplayBudget::burst(5, 2),
        ReplayBudget::burst(6, 1),
        ReplayBudget {
            pace_bps: 1,
            max_duration_us: 200,
            ..BURST
        },
    ] {
        assert_eq!(f.replay(l, 3, budget), 0)
    }
    assert!(f.out.replay.is_empty());
    assert_eq!(f.replay(l, 3, BURST), 2)
}
#[test]
fn hundred_cache_misses_coalesce_by_layer_and_track() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    f.fx.clear();
    for n in 0..100 {
        assert_eq!(f.replay(l, n, BURST), 0)
    }
    assert_eq!(f.fx.len(), 1);
    assert!(matches!(
        f.fx[0],
        RouterEffect::RequestKeyframe {
            layer: Some(High),
            kind: KeyframeDemand::Pli,
            ..
        }
    ));
    assert!(f.r.request_keyframe(t, Low, Tick(100), &mut f.fx).unwrap());
    assert!(!f
        .r
        .request_keyframe(t, High, Tick(299999), &mut f.fx)
        .unwrap());
    assert!(f
        .r
        .request_keyframe(t, High, Tick(300000), &mut f.fx)
        .unwrap());
}
#[test]
fn temporal_filter_drops_only_explicit_discardable_enhancements() {
    let mut f = Fixture::new();
    let (t, _) = f.video();
    f.route(&f.frame(t, 0, true));
    let mut p = f.frame(t, 1, false);
    for (layer, discardable, expected) in [
        (Some(TemporalLayer::Tl2), true, SendOutcome::Expired),
        (Some(TemporalLayer::Tl2), false, SendOutcome::Queued),
        (Some(TemporalLayer::Tl1), true, SendOutcome::Queued),
        (None, true, SendOutcome::Queued),
    ] {
        p.header.seq_no += 1;
        p.header.rtp_timestamp += 1;
        let meta = p.video_meta.as_mut().unwrap();
        meta.temporal_layer = layer;
        meta.discardable = discardable;
        assert_eq!(f.route(&p), expected)
    }
}
#[test]
fn opaque_h264_passes_without_temporal_guessing() {
    let mut f = Fixture::new();
    let t =
        f.r.publish_public(f.owner, "h", MediaKind::Camera, CodecKind::H264, &[High])
            .unwrap();
    f.subscribe(t, f.other).unwrap();
    let p = IngressPacketRef {
        codec: CodecKind::H264,
        video_meta: None,
        layer: None,
        ..f.frame(t, 1, false)
    };
    assert_eq!(f.route(&p), SendOutcome::Expired);
    let key = IngressPacketRef {
        codec: CodecKind::H264,
        layer: None,
        ..f.frame(t, 0, true)
    };
    assert_eq!(f.route(&key), SendOutcome::Queued);
    assert_eq!(f.route(&p), SendOutcome::Queued)
}
#[test]
fn budget_must_be_breached_continuously_over_200_ms() {
    let mut c = LayerController::new(High);
    let s = BandwidthSample {
        current_kbps: 131,
        ..FREE
    };
    assert!(c.update(Tick(0), s).is_none());
    assert!(c.update(Tick(200000), s).is_none());
    c.update(Tick(200001), FREE);
    c.update(Tick(200002), s);
    assert!(c.update(Tick(400002), s).is_none());
    assert_eq!(
        c.update(Tick(400003), s),
        Some(DegradeReason::BandwidthBudget)
    );
    assert_eq!(c.layer(), Medium);
}
#[test]
fn queue_degradation_preserves_audio_and_emits_demand() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    let a = f.audio();
    let audio = f.subscribe(a, f.other).unwrap();
    for next in [Medium, Low, AudioOnly] {
        f.r.update_bandwidth(l, Tick(0), JAM, &mut f.fx).unwrap();
        let Some(RouterEffect::LayerDemandChanged(notice)) = f.fx.last() else {
            panic!()
        };
        assert_eq!(notice.degraded_reason, DegradeReason::QueueDelayExceeded);
        assert_eq!(
            notice.active_layers.first().copied().unwrap_or(AudioOnly),
            next
        );
    }
    f.r.update_bandwidth(audio, Tick(1), JAM, &mut f.fx)
        .unwrap();
    assert_eq!(
        f.route(&f.packet(a, &VoiceScope::Public)),
        SendOutcome::Queued
    );
    assert_eq!(f.route(&f.frame(t, 2, true)), SendOutcome::Expired)
}
#[test]
fn three_seconds_of_uninterrupted_thirty_percent_headroom_per_upgrade() {
    let mut c = LayerController::new(Medium);
    assert!(c
        .update(
            Tick(0),
            BandwidthSample {
                queue_delay_ms: 60,
                ..FREE
            }
        )
        .is_none());
    c.update(Tick(1), JAM);
    c.update(Tick(2), JAM);
    assert_eq!(c.layer(), AudioOnly);
    c.update(Tick(10), FREE);
    c.update(
        Tick(3_000_010),
        BandwidthSample {
            budget_kbps: 129,
            ..FREE
        },
    );
    c.update(Tick(3_000_011), FREE);
    assert!(c.update(Tick(6_000_010), FREE).is_none());
    assert_eq!(c.update(Tick(6_000_011), FREE), Some(DegradeReason::None));
    assert_eq!(c.layer(), Low);
    c.update(Tick(6_000_012), FREE);
    c.update(Tick(9_000_012), FREE);
    assert_eq!(c.layer(), Medium);
    assert!(c.update(Tick(15_000_000), FREE).is_none());
}
#[test]
fn layer_switch_reads_only_the_selected_cache() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    let mut p = f.frame(t, 1, true);
    f.route(&p);
    f.r.update_bandwidth(l, Tick(2), JAM, &mut f.fx).unwrap();
    assert_eq!(f.replay(l, 2, BURST), 0);
    p.layer = Some(Medium);
    p.arrival = Tick(3);
    assert_eq!(f.route(&p), SendOutcome::Queued);
    assert_eq!(f.replay(l, 4, BURST), 1);
    assert_eq!(f.out.rewrites.last().unwrap().layer, Medium)
}

#[test]
fn private_packet_clock_cannot_backdate_activation_or_resurrect_an_expired_grant() {
    let mut f = Fixture::new();
    let g = grant("w", 3);
    let w =
        f.r.publish_whisper(f.owner, "w", CodecKind::Opus, &g, Tick(100))
            .unwrap();
    let scope = g.to_voice_scope();
    f.r.subscribe(w, f.agent, OPTIONS, Tick(100), &mut f.fx)
        .unwrap();
    let mut packet = f.packet(w, &scope);
    for time in [99, 8000, 101] {
        packet.arrival = Tick(time);
        assert_eq!(f.route(&packet), SendOutcome::ScopeRevoked);
    }
    assert!(f.taps.peers.is_empty());
}

#[test]
fn shard_drop_and_lease_expiry_invalidate_cross_shard_reads() {
    let mut f = Fixture::new();
    let w = f.whisper();
    f.subscribe(w, f.agent).unwrap();
    let reader = f.r.reader(w).unwrap();
    let snapshot = reader.load();
    assert!(reader.is_current(&snapshot, Tick(1)));
    assert!(!snapshot.edge_is_live(0, Tick(5001)));
    drop(f);
    assert!(!reader.is_current(&snapshot, Tick(1)));
    assert!(reader.load().edges.is_empty());
}

#[test]
fn stale_downlink_after_reuse_cannot_receive_a_cached_gop() {
    let mut f = Fixture::new();
    let (t, link) = f.video();
    f.route(&f.frame(t, 1, true));
    f.r.unsubscribe(link, &mut f.fx).unwrap();
    let replacement = f.subscribe(t, f.other).unwrap();
    assert_eq!(link.out_idx, replacement.out_idx);
    assert_ne!(link.epoch, replacement.epoch);
    assert_eq!(
        f.r.catch_up(link, Tick(3), BURST, &mut f.out, &mut f.fx),
        Err(RouterError::Missing)
    );
    assert_eq!(f.replay(replacement, 3, BURST), 1);
}

#[test]
fn queue_refusal_requests_one_keyframe_and_resets_rewrite() {
    let mut f = Fixture::new();
    let (t, link) = f.video();
    f.route(&f.frame(t, 1, true));
    f.fx.clear();
    f.out.reject_at = Some(1);
    for _ in 0..2 {
        assert_eq!(
            f.r.catch_up(link, Tick(2), BURST, &mut f.out, &mut f.fx),
            Ok(0)
        );
    }
    assert!(matches!(
        f.fx.as_slice(),
        [RouterEffect::RequestKeyframe { .. }]
    ));
    f.route(&f.frame(t, 3, true));
    assert!(f.out.rewrites.last().unwrap().reset_seq_anchor);
}

#[test]
fn queued_deliveries_require_a_live_lease_and_current_downlink() {
    let mut f = Fixture::new();
    let w = f.whisper();
    let e = f.ear(w);
    let first = f.subscribe(w, f.agent).unwrap();
    f.subscribe(e, f.owner).unwrap();
    let edge = f.r.reader(w).unwrap().load().edges[0];
    let reply = f.r.reader(e).unwrap().load().edges[0];
    assert!(f.r.downlink_valid(w, &edge, Tick(5)));
    assert!(!f.r.downlink_valid(e, &edge, Tick(5)));
    assert!(!f.r.downlink_valid(w, &edge, Tick(5001)));
    f.r.unsubscribe(first, &mut f.fx).unwrap();
    f.subscribe(w, f.agent).unwrap();
    assert!(!f.r.downlink_valid(w, &edge, Tick(6)));
    assert!(f.r.downlink_valid(e, &reply, Tick(6)));
    f.r.revoke_whisper_scope(w).unwrap();
    assert!(!f.r.downlink_valid(e, &reply, Tick(7)));
}

#[test]
fn revocation_echoes_wire_epoch_and_late_revoke_does_not_kill_successor() {
    let mut f = Fixture::new();
    let first = f.whisper();
    assert_eq!(f.r.revoke_whisper_scope(first), Ok(ScopeEpoch(1)));
    f.r.unpublish(first).unwrap();
    for old in [0, 1] {
        assert_eq!(
            f.r.publish_whisper(f.owner, "w", CodecKind::Opus, &grant("w", old), Tick(1)),
            Err(RouterError::StaleEpoch)
        );
    }
    let next = grant("w", 2);
    let key =
        f.r.publish_whisper(f.owner, "w", CodecKind::Opus, &next, Tick::ZERO)
            .unwrap();
    assert_eq!(key.slot, first.slot);
    f.subscribe(key, f.agent).unwrap();
    assert_eq!(
        f.r.revoke_whisper_scope(first),
        Err(RouterError::StaleEpoch)
    );
    let scope = next.to_voice_scope();
    assert_eq!(f.route(&f.packet(key, &scope)), SendOutcome::Queued);
    assert_eq!(f.taps.peers, [f.agent]);
}

#[derive(Default)]
struct AsyncTap(Vec<ForwardEdge>);
impl ScopedEdgeTap for AsyncTap {
    fn try_tap_edge(&mut self, e: &ForwardEdge, _: &IngressPacketRef<'_>) -> SendOutcome {
        self.0.push(*e);
        SendOutcome::Queued
    }
}
#[test]
fn queued_tap_rechecks_lease_at_dequeue() {
    let mut f = Fixture::new();
    let w = f.whisper();
    f.subscribe(w, f.agent).unwrap();
    let mut q = AsyncTap::default();
    let scope = grant("w", 1).to_voice_scope();
    let p = f.packet(w, &scope);
    f.r.route(&p, &mut f.out, &mut q);
    assert!(f.r.tap_valid(&q.0[0], Tick(5000)));
    assert!(!f.r.tap_valid(&q.0[0], Tick(5001)));
    assert!(!f.r.tap_valid(&q.0[0], Tick(7001)));
}
#[test]
fn consent_regrant_cannot_revive_a_queued_observer_packet() {
    let mut f = Fixture::new();
    let a = f.audio();
    let mut q = AsyncTap::default();
    let p = f.packet(a, &VoiceScope::Public);
    for _ in 0..2 {
        f.r.set_consent(f.tap, true, &mut f.fx).unwrap();
        f.subscribe(a, f.tap).unwrap();
        f.r.route(&p, &mut f.out, &mut q);
        assert!(f.r.tap_valid(q.0.last().unwrap(), Tick(2)));
        assert_eq!(f.r.tap_valid(&q.0[0], Tick(2)), q.0.len() == 1);
        f.r.set_consent(f.tap, false, &mut f.fx).unwrap();
        assert!(!f.r.tap_valid(q.0.last().unwrap(), Tick(3)));
    }
    assert_ne!(q.0[0].downlink.epoch, q.0[1].downlink.epoch);
}

#[test]
fn one_expired_edge_leaves_the_other_companion_live() {
    let mut f = Fixture::new();
    let second =
        f.r.add_peer(
            f.room,
            "long",
            None,
            EntityKind::CompanionAgent {
                agent_id: "second".into(),
                owner_peer_id: "alice".into(),
                lease_expires_at: Tick(6999),
            },
        )
        .unwrap();
    let g = targeted("w", 1, vec!["bot".into(), "second".into()]);
    let w =
        f.r.publish_whisper(f.owner, "w", CodecKind::Opus, &g, Tick::ZERO)
            .unwrap();
    f.subscribe(w, f.agent).unwrap();
    f.subscribe(w, second).unwrap();
    let reader = f.r.reader(w).unwrap();
    let snapshot = reader.load_guard();
    let now = Tick(6000);
    assert!(reader.is_current(&snapshot, now));
    assert!(!snapshot.edge_is_live(0, now));
    assert!(snapshot.edge_is_live(1, now));
    assert!(!snapshot.edge_is_live(2, now));
    let scope = g.to_voice_scope();
    let mut p = f.packet(w, &scope);
    p.arrival = now;
    assert_eq!(f.route(&p), SendOutcome::Queued);
    assert_eq!(f.taps.peers, [second]);
    f.r.revoke_whisper_scope(w).unwrap();
    assert!(!reader.is_current(&snapshot, now));
    assert!(!snapshot.edge_is_live(1, now));
}

fn fragments(f: &Fixture, t: TrackKey, seq: u64, key: bool) -> [IngressPacketRef<'static>; 2] {
    let mut first = f.frame(t, seq, key);
    first.video_meta.as_mut().unwrap().frame_end = false;
    let mut last = f.frame(t, seq + 1, false);
    last.header.rtp_timestamp = first.header.rtp_timestamp;
    last.video_meta.as_mut().unwrap().frame_start = false;
    [first, last]
}
#[test]
fn refusal_on_second_fragment_aborts_entire_replay_and_requests_pli() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    for p in fragments(&f, t, 1, true) {
        f.route(&p);
    }
    f.fx.clear();
    f.out.reject_at = Some(2);
    assert_eq!(f.replay(l, 3, BURST), 0);
    assert!(f.out.aborted);
    assert!(f.out.staged.is_empty() && f.out.replay.is_empty());
    assert!(matches!(
        f.fx.as_slice(),
        [RouterEffect::RequestKeyframe { .. }]
    ));
    assert_eq!(f.route(&f.frame(t, 3, false)), SendOutcome::Expired);
    f.out.reject_at = None;
    assert_eq!(f.replay(l, 4, BURST), 3);
    assert_eq!(f.route(&f.frame(t, 4, false)), SendOutcome::Queued);
}
#[test]
fn initial_join_and_layer_switch_wait_for_decodable_keyframes() {
    let mut f = Fixture::new();
    let (t, link) = f.video();
    f.fx.clear();
    for n in 1..=3 {
        let mut p = f.frame(t, n, n == 3);
        p.video_meta.as_mut().unwrap().config_complete = false;
        assert_eq!(f.route(&p), SendOutcome::Expired);
        f.r.drain_keyframe_requests(Tick(n), &mut f.fx);
    }
    assert!(matches!(
        f.fx.as_slice(),
        [RouterEffect::RequestKeyframe { .. }]
    ));
    assert_eq!(f.route(&f.frame(t, 4, true)), SendOutcome::Queued);
    f.r.update_bandwidth(link, Tick(5), JAM, &mut f.fx).unwrap();
    for key in [false, true] {
        let mut p = f.frame(t, 6 + u64::from(key), key);
        p.layer = Some(Medium);
        assert_eq!(
            f.route(&p),
            if key {
                SendOutcome::Queued
            } else {
                SendOutcome::Expired
            }
        );
    }
    assert_eq!(f.out.rewrites.len(), 2);
    assert!(f.out.rewrites.iter().all(|r| r.reset_seq_anchor));
}
#[test]
fn scheduled_replay_is_bound_to_layer_and_configuration_epoch() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    f.r.configure_layer(t, High, 7).unwrap();
    f.route(&f.frame(t, 1, true));
    assert_eq!(f.replay(l, 2, BURST), 1);
    assert_eq!(f.out.configs, [7]);
    assert!(f.r.replay_valid(l, High, 7, Tick(3)));
    assert!(!f.r.replay_valid(l, Low, 7, Tick(3)));
    f.r.configure_layer(t, Medium, 1).unwrap();
    assert!(f.r.replay_valid(l, High, 7, Tick(3)));
    f.r.configure_layer(t, High, 8).unwrap();
    assert!(!f.r.replay_valid(l, High, 7, Tick(3)));
    assert_eq!(f.route(&f.frame(t, 3, false)), SendOutcome::Expired);
    assert_eq!(f.route(&f.frame(t, 4, true)), SendOutcome::Queued);
    assert!(f.out.rewrites.last().unwrap().reset_seq_anchor);
    assert_eq!(f.replay(l, 5, BURST), 1);
    assert!(f.r.replay_valid(l, High, 8, Tick(6)));
    f.r.unsubscribe(l, &mut f.fx).unwrap();
    assert!(!f.r.replay_valid(l, High, 8, Tick(7)));
}
#[test]
fn missing_tail_tid_inherits_drop_in_live_and_replayed_frames() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    f.route(&f.frame(t, 1, true));
    let [mut first, tail] = fragments(&f, t, 2, false);
    let meta = first.video_meta.as_mut().unwrap();
    meta.discardable = true;
    meta.temporal_layer = Some(TemporalLayer::Tl2);
    assert_eq!(f.route(&first), SendOutcome::Expired);
    assert_eq!(f.route(&tail), SendOutcome::Expired);
    assert_eq!(f.route(&f.frame(t, 4, false)), SendOutcome::Queued);
    assert_eq!(f.replay(l, 5, BURST), 2);
    assert_eq!(f.out.replay, [(Tick(5), 1), (Tick(5), 4)]);
}
#[test]
fn contradictory_frame_tid_invalidates_cached_gop_and_gates_deltas() {
    let mut f = Fixture::new();
    let (t, l) = f.video();
    f.route(&f.frame(t, 1, true));
    let [mut first, mut tail] = fragments(&f, t, 2, false);
    first.video_meta.as_mut().unwrap().temporal_layer = Some(TemporalLayer::Tl1);
    tail.video_meta.as_mut().unwrap().temporal_layer = Some(TemporalLayer::Tl2);
    assert_eq!(f.route(&first), SendOutcome::Queued);
    assert_eq!(f.route(&tail), SendOutcome::Expired);
    assert_eq!(f.route(&f.frame(t, 4, false)), SendOutcome::Expired);
    assert_eq!(f.replay(l, 5, BURST), 0);
}

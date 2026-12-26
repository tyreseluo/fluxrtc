use super::{
    agent::{Agent, EdgeTap},
    sdp::{capture_offer, legs, Leg},
    video::{self, VideoState},
    *,
};
use fluxrtc_core::SubscriptionOptions;
use fluxrtc_transport::str0m::{media::Mid, Candidate, Event};
use fluxrtc_transport::Peer;
use std::collections::{hash_map::Entry, HashSet};

struct Member {
    id: String,
    legs: Vec<Leg>,
    reserved: HashSet<String>,
    subscriptions: HashMap<(PeerKey, MediaKind), Option<QualityLayer>>,
    outputs: HashMap<TrackKey, (Mid, DownlinkKey)>,
    connected: bool,
}
struct Track {
    key: TrackKey,
    codec: CodecKind,
    kind: MediaKind,
    scope: VoiceScope,
    epoch: ScopeEpoch,
    video: HashMap<QualityLayer, VideoState>,
}
pub(super) struct RoomMedia {
    id: String,
    clock: Clock,
    // Mux dispatch keys are globally sharded. Router keys are slab-local.
    wire: RoomKey,
    local: RoomKey,
    feedback: Feedback,
    members: HashMap<PeerKey, Member>,
    ids: HashMap<String, PeerKey>,
    tracks: HashMap<(PeerKey, Mid), Track>,
    agents: HashMap<(String, String), Agent>,
    public_agents: HashMap<(String, String), Agent>,
    tap: EdgeTap,
    replay_requests: HashSet<DownlinkKey>,
}
fn options(layer: QualityLayer) -> SubscriptionOptions {
    SubscriptionOptions {
        dst_pt: 0,
        dst_ssrc: 0,
        layer,
        temporal: TemporalLayer::Tl2,
    }
}
fn transport_error(_: io::Error) -> Error {
    Error::Invalid("transport_error")
}

impl RoomMedia {
    pub fn new(
        id: String,
        wire: RoomKey,
        local: RoomKey,
        feedback: Feedback,
        clock: Clock,
    ) -> Self {
        Self {
            id,
            clock,
            wire,
            local,
            feedback,
            members: HashMap::new(),
            ids: HashMap::new(),
            tracks: HashMap::new(),
            agents: HashMap::new(),
            public_agents: HashMap::new(),
            tap: EdgeTap::default(),
            replay_requests: HashSet::new(),
        }
    }
    fn key(&self, id: &str) -> Result<PeerKey> {
        self.ids
            .get(id)
            .copied()
            .ok_or(Error::Missing("peer_missing"))
    }
    pub fn join(&mut self, r: &mut Router, s: &mut Shard, id: String) -> Result<()> {
        let key = r
            .add_peer(self.local, &id, None, EntityKind::Human)
            .map_err(|_| Error::Busy)?;
        if let Err(e) = s.join(self.wire, key, true) {
            let _ = r.remove_peer(key, &mut Vec::new());
            return Err(transport_error(e));
        }
        self.ids.insert(id.clone(), key);
        self.members.insert(
            key,
            Member {
                id,
                legs: vec![],
                reserved: HashSet::new(),
                subscriptions: HashMap::new(),
                outputs: HashMap::new(),
                connected: false,
            },
        );
        Ok(())
    }
    pub fn shutdown(self, r: &mut Router, s: &mut Shard) {
        for key in self.members.keys() {
            let _ = s.leave(*key);
        }
        let _ = r.remove_room(self.local, &mut Vec::new());
    }
    pub fn leave(&mut self, r: &mut Router, s: &mut Shard, id: &str) {
        let Some(key) = self.ids.remove(id) else {
            return;
        };
        self.members.remove(&key);
        self.public_agents.retain(|(owner, _), agent| {
            if owner != id {
                return true;
            }
            agent.stop(ScopeEpoch(0), self.clock.now());
            let _ = r.remove_peer(agent.key, &mut Vec::new());
            false
        });
        self.agents.retain(|(owner, _), _| owner != id);
        for p in self.members.values_mut() {
            p.subscriptions.retain(|(k, _), _| *k != key);
        }
        self.drop_sources(r, s, key);
        let _ = s.leave(key);
        let _ = r.remove_peer(key, &mut Vec::new());
        self.reconcile(r, s);
    }
    fn drop_sources(&mut self, r: &mut Router, s: &mut Shard, key: PeerKey) {
        self.tracks.retain(|(publisher, _), t| {
            if *publisher != key {
                return true;
            }
            for (dst, p) in &mut self.members {
                if let Some((_, link)) = p.outputs.remove(&t.key) {
                    let _ = s.with_peer(*dst, |peer| {
                        peer.unbind(link);
                        Ok(())
                    });
                }
            }
            let _ = r.unpublish(t.key);
            false
        });
    }
    pub fn reserve(&mut self, id: &str, mid: String) -> Result<()> {
        let key = self.key(id)?;
        if *Mid::from(mid.as_str()) != mid
            || self.tracks.contains_key(&(key, Mid::from(mid.as_str())))
        {
            return Err(Error::Invalid("invalid_private_mid"));
        }
        self.members.get_mut(&key).unwrap().reserved.insert(mid);
        Ok(())
    }
    pub fn stats(&self, pair: &(String, String)) -> Result<TapStats> {
        self.agents
            .get(pair)
            .map(|a| a.stats)
            .ok_or(Error::Missing("agent_missing"))
    }
    pub fn room_agent_consent(
        &mut self,
        r: &mut Router,
        pair: (String, String),
        allowed: bool,
    ) -> Result<()> {
        let source = self.key(&pair.0)?;
        if pair.1.is_empty() {
            return Err(Error::Invalid("invalid_agent"));
        }
        if !allowed {
            if let Some(mut agent) = self.public_agents.remove(&pair) {
                agent.stop(ScopeEpoch(0), self.clock.now());
                r.set_consent(agent.key, false, &mut Vec::new())
                    .map_err(|_| Error::Busy)?;
                r.remove_peer(agent.key, &mut Vec::new())
                    .map_err(|_| Error::Busy)?;
            }
            return Ok(());
        }
        if self.public_agents.contains_key(&pair) {
            return Ok(());
        }
        if self
            .public_agents
            .keys()
            .filter(|(id, _)| id == &pair.0)
            .count()
            >= MAX_COMPANION_AGENTS_PER_OWNER
        {
            return Err(Error::Busy);
        }
        let id = format!("roomagent:{}:{}", pair.0, pair.1);
        let key = r
            .add_peer(
                self.local,
                &id,
                None,
                EntityKind::RoomAgent {
                    agent_id: pair.1.clone(),
                },
            )
            .map_err(|_| Error::Busy)?;
        r.set_consent(key, true, &mut Vec::new())
            .map_err(|_| Error::Busy)?;
        let mut agent = Agent::new(key, u64::from(key.gen), u64::MAX);
        agent.start(
            &self.id,
            &pair.0,
            &pair.1,
            source,
            ScopeEpoch(0),
            self.clock.now(),
        )?;
        self.public_agents.insert(pair, agent);
        self.attach_room_agents(r);
        Ok(())
    }
    fn attach_room_agents(&mut self, r: &mut Router) {
        for ((owner, _), a) in &mut self.public_agents {
            if a.public_track.is_some() {
                continue;
            }
            let Some(key) = self.ids.get(owner) else {
                continue;
            };
            for ((src, _), t) in &self.tracks {
                if src == key && t.kind == MediaKind::Audio && !t.scope.is_private() {
                    if r.subscribe(
                        t.key,
                        a.key,
                        options(QualityLayer::AudioOnly),
                        self.clock.now(),
                        &mut Vec::new(),
                    )
                    .is_ok()
                    {
                        a.public_track = Some(t.key);
                    }
                    break;
                }
            }
        }
    }
    pub fn room_agent_stats(&self, pair: &(String, String)) -> Result<TapStats> {
        self.public_agents
            .get(pair)
            .map(|a| a.stats)
            .ok_or(Error::Missing("agent_missing"))
    }
    pub fn lease(
        &mut self,
        r: &mut Router,
        pair: (String, String),
        generation: u64,
        until: Option<u64>,
        now: Tick,
    ) -> Result<()> {
        self.key(&pair.0)?;
        if let Some(agent) = self.agents.get_mut(&pair) {
            if generation < agent.generation {
                return Err(Error::Conflict("stale_generation"));
            }
            if let Some(end) = until {
                if generation == agent.generation && end == agent.until {
                    return Ok(());
                }
            }
            if let Some(session) = &mut agent.session {
                session.revoke(now);
            }
            r.remove_peer(agent.key, &mut Vec::new())
                .map_err(|_| Error::Busy)?;
            self.agents.remove(&pair);
        }
        if let Some(end) = until {
            if end <= now.0 {
                return Err(Error::Invalid("expired_lease"));
            }
            let entity = EntityKind::CompanionAgent {
                owner_peer_id: pair.0.clone(),
                agent_id: pair.1.clone(),
                lease_expires_at: Tick(end),
            };
            let id = format!("companion:{}:{}:{generation}", pair.0, pair.1);
            let key = r
                .add_peer(self.local, &id, None, entity)
                .map_err(|_| Error::Busy)?;
            self.agents.insert(pair, Agent::new(key, generation, end));
        }
        Ok(())
    }
    pub fn activate(
        &mut self,
        r: &mut Router,
        g: VerifiedWhisperGrant,
        generations: &[u64],
        clock: Clock,
    ) -> Result<()> {
        let c = g.claims();
        let owner = self.key(&c.owner_peer_id)?;
        let member = &self.members[&owner];
        let mid = Mid::from(c.dedicated_mid.as_str());
        let invalid = Error::Forbidden("whisper_not_ready");
        if !member.reserved.contains(&c.dedicated_mid)
            || c.target_agent_ids.len() != generations.len()
        {
            return Err(invalid);
        }
        let codec = member
            .legs
            .iter()
            .find(|l| !l.video && l.receiving && l.mid == mid)
            .and_then(|l| l.codecs.first().copied())
            .ok_or(invalid)?;
        let now = clock.now();
        if now.0 >= c.expires_at_us {
            return Err(invalid);
        }
        let mut targets = Vec::new();
        for (id, generation) in c.target_agent_ids.iter().zip(generations) {
            let pair = (c.owner_peer_id.clone(), id.clone());
            let a = self
                .agents
                .get(&pair)
                .filter(|a| a.generation == *generation && a.until >= c.expires_at_us)
                .ok_or(invalid)?;
            targets.push((pair, a.key));
        }
        if let Some(track) = self.tracks.get(&(owner, mid)) {
            // Idempotent ACKs are allowed only while the installed edges remain live.
            let snapshot = r.reader(track.key).ok_or(invalid)?.load();
            if track.epoch != c.scope_epoch
                || track.codec != codec
                || snapshot.edges.len() != targets.len()
                || !snapshot.edges.iter().all(|e| {
                    r.tap_valid(e, now) && targets.iter().any(|(_, key)| *key == e.downlink.peer)
                })
            {
                return Err(invalid);
            }
            return Ok(());
        }
        let key = r
            .publish_whisper(owner, &c.dedicated_mid, codec, &g, now)
            .map_err(|_| invalid)?;
        let install = (|| {
            for (pair, recipient) in &targets {
                r.subscribe(
                    key,
                    *recipient,
                    options(QualityLayer::AudioOnly),
                    now,
                    &mut Vec::new(),
                )
                .map_err(|_| invalid)?;
                self.agents.get_mut(pair).unwrap().start(
                    &self.id,
                    &pair.0,
                    &pair.1,
                    owner,
                    c.scope_epoch,
                    now,
                )?;
            }
            let snapshot = r.reader(key).ok_or(invalid)?.load();
            let at = clock.now();
            if at.0 >= c.expires_at_us
                || snapshot.edges.len() != targets.len()
                || !snapshot.edges.iter().all(|e| {
                    r.tap_valid(e, at) && targets.iter().any(|(_, key)| *key == e.downlink.peer)
                })
            {
                return Err(invalid);
            }
            Ok(())
        })();
        if let Err(e) = install {
            let _ = r.unpublish(key);
            for (pair, _) in targets {
                self.agents.get_mut(&pair).unwrap().stop(c.scope_epoch, now);
            }
            return Err(e);
        }
        self.tracks.insert(
            (owner, mid),
            Track {
                key,
                codec,
                kind: MediaKind::Audio,
                scope: g.to_voice_scope(),
                epoch: c.scope_epoch,
                video: HashMap::new(),
            },
        );
        Ok(())
    }
    pub fn revoke(&mut self, r: &mut Router, id: &str, epoch: ScopeEpoch, now: Tick) {
        let Ok(owner) = self.key(id) else { return };
        self.tracks.retain(|(k, _), track| {
            if *k != owner || !track.scope.is_private() || track.epoch != epoch {
                return true;
            }
            let _ = r.revoke_whisper_scope(track.key);
            let _ = r.unpublish(track.key);
            false
        });
        for ((agent_owner, _), a) in &mut self.agents {
            if agent_owner == id {
                a.stop(epoch, now);
            }
        }
    }
    pub fn signal(
        &mut self,
        r: &mut Router,
        s: &mut Shard,
        id: String,
        msg: FluxClientMsg,
    ) -> Result<Vec<MediaEffect>> {
        let key = self.key(&id)?;
        match msg {
            FluxClientMsg::SdpOffer { sdp } => {
                legs(&sdp)?;
                let sdp = capture_offer(sdp, &self.members[&key].reserved);
                let answer = s
                    .with_peer(key, |peer| peer.answer(&sdp))
                    .map_err(transport_error)?;
                let negotiated = legs(&answer)?;
                let member = self.members.get_mut(&key).unwrap();
                for (_, link) in member.outputs.values() {
                    let _ = r.unsubscribe(*link, &mut Vec::new());
                }
                member.outputs.clear();
                member.legs = negotiated;
                self.reconcile(r, s);
                Ok(vec![MediaEffect::Signal {
                    peer_id: id,
                    message: FluxServerMsg::SdpAnswer { sdp: answer },
                }])
            }
            FluxClientMsg::SdpAnswer { sdp } => {
                s.with_peer(key, |peer| peer.accept(&sdp))
                    .map_err(transport_error)?;
                Ok(vec![])
            }
            FluxClientMsg::IceCandidate { candidate, .. } => {
                if !candidate.is_empty() {
                    let c = Candidate::from_sdp_string(candidate.trim_start_matches("a="))
                        .map_err(|_| Error::Invalid("bad_ice"))?;
                    s.with_peer(key, |peer| peer.remote_candidate(c))
                        .map_err(transport_error)?;
                }
                Ok(vec![])
            }
            FluxClientMsg::SetSubscription {
                publisher_id,
                kind,
                layer,
            } => {
                let publisher = self.key(&publisher_id)?;
                let member = self.members.get_mut(&key).unwrap();
                member.subscriptions.insert((publisher, kind), layer);
                for ((source, _), track) in &self.tracks {
                    if publisher == *source && kind == track.kind {
                        if let Some((_, link)) = member.outputs.remove(&track.key) {
                            let _ = r.unsubscribe(link, &mut Vec::new());
                            let _ = s.with_peer(key, |peer| {
                                peer.unbind(link);
                                Ok(())
                            });
                        }
                    }
                }
                self.reconcile(r, s);
                Ok(vec![])
            }
            _ => Ok(vec![]),
        }
    }
    fn reconcile(&mut self, r: &mut Router, s: &mut Shard) {
        self.attach_room_agents(r);
        let mut effects = Vec::new();
        for (dst, p) in &mut self.members {
            if !p.connected {
                continue;
            }
            for ((publisher, _), t) in &self.tracks {
                if t.scope.is_private() || dst == publisher || p.outputs.contains_key(&t.key) {
                    continue;
                }
                let Some(layer) = p
                    .subscriptions
                    .get(&(*publisher, t.kind))
                    .copied()
                    .unwrap_or(Some(QualityLayer::High))
                else {
                    continue;
                };
                let Some(leg) = p.legs.iter().find(|l| {
                    l.sending
                        && l.video == t.kind.is_video()
                        && l.codecs.contains(&t.codec)
                        && !p.reserved.contains(&*l.mid)
                        && !p.outputs.values().any(|(mid, _)| *mid == l.mid)
                }) else {
                    continue;
                };
                let mid = leg.mid;
                let now = self.clock.now();
                let result =
                    s.with_peer(*dst, |peer| bind(peer, r, t, mid, layer, now, &mut effects));
                if let Ok(link) = result {
                    p.outputs.insert(t.key, (mid, link));
                    if t.kind.is_video() {
                        video::catch_up(r, s, self.wire, link, now, &mut effects);
                    }
                }
            }
        }
        self.feedback(&effects);
    }

    fn feedback(&self, effects: &[RouterEffect]) {
        for effect in effects {
            let notice = match effect {
                RouterEffect::LayerDemandChanged(n) if n.room_id == self.id => n.clone(),
                RouterEffect::RequestKeyframe {
                    publisher,
                    track,
                    layer,
                    ..
                } => {
                    let Some(p) = self.members.get(publisher) else {
                        continue;
                    };
                    let Some(t) = self.tracks.values().find(|t| t.key == *track) else {
                        continue;
                    };
                    LayerDemandNotice {
                        room_id: self.id.clone(),
                        publisher_id: p.id.clone(),
                        kind: t.kind,
                        active_layers: layer.iter().copied().collect(),
                        degraded_reason: DegradeReason::PacketLossRecovery,
                    }
                }
                _ => continue,
            };
            let mut queue = self.feedback.lock().expect("feedback");
            if queue.len() < 128 {
                queue.push(MediaEffect::Demand(notice));
            }
        }
    }
    pub fn maintain(
        &mut self,
        r: &mut Router,
        shard: &mut Shard,
        now: Tick,
        effects: &[RouterEffect],
    ) {
        self.feedback(effects);
        // Coalesce incoming PLI/FIR by generational downlink. A removed
        // subscription is rejected by catch_up and cannot feed a reused slot.
        if !self.replay_requests.is_empty() {
            let mut replay_effects = Vec::new();
            for link in self.replay_requests.drain() {
                video::catch_up(r, shard, self.wire, link, now, &mut replay_effects);
            }
            self.feedback(&replay_effects);
        }
        let expired: Vec<_> = self
            .tracks
            .values()
            .filter_map(|t| {
                if let VoiceScope::Whisper {
                    owner_peer_id,
                    scope_epoch,
                    target_agent_ids,
                } = &t.scope
                {
                    if r.reader(t.key).is_none_or(|reader| {
                        let snapshot = reader.load_guard();
                        snapshot.edges.len() != target_agent_ids.len()
                            || !snapshot.edges.iter().all(|e| r.tap_valid(e, now))
                    }) {
                        return Some((owner_peer_id.clone(), *scope_epoch));
                    }
                }
                None
            })
            .collect();
        for (id, epoch) in expired {
            self.revoke(r, &id, epoch, now);
        }
    }
    pub fn event(
        &mut self,
        r: &mut Router,
        s: &mut Shard,
        key: PeerKey,
        event: PeerEvent,
        clock: Clock,
    ) {
        let Some(member) = self.members.get_mut(&key) else {
            return;
        };
        let input = match event {
            PeerEvent::Rtc(e) => {
                match *e {
                    Event::Connected => {
                        member.connected = true;
                        self.reconcile(r, s);
                    }
                    Event::KeyframeRequest(request) => {
                        if let Some((_, link)) =
                            member.outputs.values().find(|(mid, _)| *mid == request.mid)
                        {
                            self.replay_requests.insert(*link);
                        }
                    }
                    _ => {}
                }
                return;
            }
            PeerEvent::Media(i) => i,
        };
        let now = Tick(
            clock.base
                + input
                    .arrival
                    .saturating_duration_since(clock.origin)
                    .as_micros() as u64,
        );
        let mid = input.mid;
        let Some(leg) = member
            .legs
            .iter()
            .find(|l| l.mid == mid && l.receiving && l.codecs.contains(&input.codec))
        else {
            return;
        };
        if let Entry::Vacant(entry) = self.tracks.entry((key, mid)) {
            if member.reserved.contains(&*mid) {
                return;
            }
            let kind = if !leg.video {
                MediaKind::Audio
            } else if input.header.is_presentation {
                MediaKind::ScreenShare
            } else {
                MediaKind::Camera
            };
            let layers: &[_] = if !leg.video {
                &[]
            } else if input.rid.is_some() {
                &[QualityLayer::Low, QualityLayer::Medium, QualityLayer::High]
            } else {
                &[QualityLayer::High]
            };
            let Ok(track) = r.publish_public(key, &mid, kind, input.codec, layers) else {
                return;
            };
            entry.insert(Track {
                key: track,
                kind,
                codec: input.codec,
                scope: VoiceScope::Public,
                epoch: ScopeEpoch(0),
                video: HashMap::new(),
            });
            self.reconcile(r, s);
        }
        let t = self.tracks.get_mut(&(key, mid)).unwrap();
        if t.codec != input.codec {
            return;
        }
        let layer = if t.kind.is_video() {
            match input.rid {
                Some(rid) => QualityLayer::from_rid(&rid),
                None => Some(QualityLayer::High),
            }
        } else {
            None
        };
        let video_meta = if let Some(layer) = layer {
            let state = t.video.entry(layer).or_default();
            let prior = state.config;
            let Some(meta) = state.parse(input.codec, input.header, &input.payload) else {
                return;
            };
            if prior != state.config {
                let _ = r.configure_layer(t.key, layer, state.config);
            }
            Some(meta)
        } else {
            None
        };
        let pkt = IngressPacketRef {
            room: self.local,
            publisher: key,
            track: t.key,
            kind: t.kind,
            codec: t.codec,
            layer,
            scope: &t.scope,
            scope_epoch: t.epoch,
            header: input.header,
            video_meta,
            payload: &input.payload,
            arrival: now,
        };
        let mut fanout = WireFanout {
            wire: self.wire,
            inner: s.fanout(&input.payload),
        };
        r.route(&pkt, &mut fanout, &mut self.tap);
        for edge in self.tap.0.drain(..) {
            let at = clock.now();
            if !r.tap_valid(&edge, at) {
                continue;
            }
            let targets = if pkt.scope.is_private() {
                &mut self.agents
            } else {
                &mut self.public_agents
            };
            if let Some(a) = targets.values_mut().find(|a| a.key == edge.downlink.peer) {
                a.deliver(&edge, &pkt, at);
            }
        }
    }
}

struct WireFanout<'a> {
    wire: RoomKey,
    inner: fluxrtc_transport::mux::Fanout<'a>,
}
impl EgressSink for WireFanout<'_> {
    fn try_send(
        &mut self,
        edge: &ForwardEdge,
        p: &IngressPacketRef<'_>,
        rewrite: PacketRewrite,
    ) -> SendOutcome {
        self.inner.try_send(
            edge,
            &IngressPacketRef {
                room: self.wire,
                ..*p
            },
            rewrite,
        )
    }
}

// Peer keeps direct_api private. A cold, unsent probe uses its actual
// stream_tx_by_mid lookup without guessing a PT or parsing SSRC/FID groups.
fn bind(
    peer: &mut Peer,
    r: &mut Router,
    t: &Track,
    mid: Mid,
    layer: QualityLayer,
    now: Tick,
    effects: &mut Vec<RouterEffect>,
) -> io::Result<DownlinkKey> {
    let probe = DownlinkKey::new(peer.key(), 128, 0);
    let binding = peer.bind(probe, mid, None, t.codec, t.epoch)?;
    peer.unbind(probe);
    let opts = SubscriptionOptions {
        dst_ssrc: binding.ssrc,
        dst_pt: binding.pt,
        ..options(layer)
    };
    let link = r
        .subscribe(t.key, peer.key(), opts, now, effects)
        .map_err(|e| io::Error::other(format!("{e:?}")))?;
    match peer.bind(link, mid, None, t.codec, t.epoch) {
        Ok(b) if b.pt == binding.pt && b.ssrc == binding.ssrc => Ok(link),
        _ => {
            peer.unbind(link);
            let _ = r.unsubscribe(link, effects);
            Err(io::Error::other("downlink binding changed"))
        }
    }
}

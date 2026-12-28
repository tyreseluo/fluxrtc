use super::{
    agent::{Agent, EdgeTap},
    sdp::{capture_offer, legs, slides, Leg},
    video::VideoState,
    *,
};
use hvox_core::SubscriptionOptions;
use hvox_transport::str0m::{
    media::{Direction, MediaKind as RtcKind, Mid},
    Candidate, Event,
};
use hvox_transport::Peer;
use std::collections::{hash_map::Entry, HashSet};

#[derive(Clone, Copy, PartialEq, Eq)]
struct Source {
    publisher: PeerKey,
    mid: Mid,
    kind: MediaKind,
}
impl Source {
    fn stream_id(self, id: &str) -> String {
        if self.kind == MediaKind::ScreenAudio {
            format!("{id}-screen-audio")
        } else if self.kind == MediaKind::ScreenShare {
            format!("{id}-screen")
        } else {
            id.to_owned()
        }
    }
}

struct Member {
    id: String,
    legs: Vec<Leg>,
    reserved: HashSet<String>,
    subscriptions: HashMap<(PeerKey, MediaKind), Option<QualityLayer>>,
    outputs: HashMap<TrackKey, (Mid, DownlinkKey)>,
    connected: bool,
    presentation_mids: HashSet<String>,
    // Ignore late RTP after the publisher withdraws a presentation. A delayed
    // system-audio packet must never reappear as a microphone or agent input.
    withdrawn: HashSet<Mid>,
    // Never bind an SDP stream ID to a different source. Also records rejected
    // sections to avoid continually offering an unsupported codec.
    dynamic: HashMap<Mid, Source>,
    pending_offer: bool,
    announced: HashMap<Mid, TrackKey>,
    generation: u64,
}
impl Member {
    fn describe(&self, sdp: String) -> String {
        let screens = self
            .dynamic
            .iter()
            .filter_map(|(mid, src)| (src.kind == MediaKind::ScreenShare).then_some(*mid))
            .collect();
        slides(sdp, &screens)
    }
    fn notify(&self, message: HvoxServerMsg) -> MediaEffect {
        MediaEffect::Signal {
            peer_id: self.id.clone(),
            message,
        }
    }
    fn offer(
        &mut self,
        s: &mut Shard,
        dst: PeerKey,
        source: Source,
        publisher_id: &str,
    ) -> Option<MediaEffect> {
        if self.pending_offer
            || self.legs.len() >= crate::mids::MAX_MIDS
            || self.dynamic.len() >= crate::mids::MAX_MIDS
        {
            return None;
        }
        let kind = if source.kind.is_video() {
            RtcKind::Video
        } else {
            RtcKind::Audio
        };
        let (mid, sdp) = s
            .with_peer(dst, |peer| {
                peer.offer(kind, Direction::SendOnly, source.stream_id(publisher_id))
            })
            .ok()?;
        self.pending_offer = true;
        self.dynamic.insert(mid, source);
        Some(self.notify(HvoxServerMsg::SdpOffer {
            sdp: self.describe(sdp),
        }))
    }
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
                presentation_mids: HashSet::new(),
                withdrawn: HashSet::new(),
                dynamic: HashMap::new(),
                pending_offer: false,
                announced: HashMap::new(),
                generation: 0,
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
        let mids: Vec<_> = self
            .tracks
            .keys()
            .filter_map(|(k, mid)| (*k == key).then_some(*mid))
            .collect();
        for mid in mids {
            self.retire(r, s, key, mid);
        }
    }

    fn retire(&mut self, r: &mut Router, s: &mut Shard, key: PeerKey, mid: Mid) {
        let Some(track) = self.tracks.remove(&(key, mid)) else {
            return;
        };
        if let VoiceScope::Whisper { owner_peer_id, .. } = &track.scope {
            let _ = r.revoke_whisper_scope(track.key);
            for ((owner, _), a) in &mut self.agents {
                if owner == owner_peer_id {
                    a.stop(track.epoch, self.clock.now());
                }
            }
        }
        for a in self.public_agents.values_mut() {
            if a.public_track == Some(track.key) {
                a.public_track = None;
            }
        }
        for (dst, p) in &mut self.members {
            if let Some((_, link)) = p.outputs.remove(&track.key) {
                self.replay_requests.remove(&link);
                let _ = s.with_peer(*dst, |peer| {
                    peer.unbind(link);
                    Ok(())
                });
            }
        }
        let _ = r.unpublish(track.key);
    }

    fn renegotiate(
        &mut self,
        r: &mut Router,
        s: &mut Shard,
        key: PeerKey,
        negotiated: Vec<Leg>,
    ) -> Vec<MediaEffect> {
        let member = self.members.get_mut(&key).unwrap();
        // Peer::renegotiated has already invalidated all transport outputs.
        for (_, (_, link)) in member.outputs.drain() {
            self.replay_requests.remove(&link);
            let _ = r.unsubscribe(link, &mut Vec::new());
        }
        let mut effects = Vec::new();
        let mut retired = Vec::new();
        for old in &member.legs {
            if !old.receiving {
                continue;
            }
            let kept = negotiated.iter().any(|leg| {
                leg.mid == old.mid
                    && leg.receiving
                    && leg.video == old.video
                    && leg.presentation == old.presentation
                    && leg.codecs == old.codecs
            });
            if !kept {
                retired.push(old.mid);
                if member.reserved.contains(&*old.mid) {
                    effects.push(MediaEffect::RetirePrivateMid {
                        peer_id: member.id.clone(),
                        mid: old.mid.to_string(),
                    });
                }
            }
        }
        member.legs = negotiated;
        for mid in retired {
            self.retire(r, s, key, mid);
        }
        self.reconcile(r, s);
        effects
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
        msg: HvoxClientMsg,
    ) -> Result<Vec<MediaEffect>> {
        let key = self.key(&id)?;
        match msg {
            HvoxClientMsg::SdpOffer { sdp } => {
                let sdp = capture_offer(sdp, &self.members[&key].reserved);
                let offered = legs(&sdp)?;
                let answer = s
                    .with_peer(key, |peer| peer.answer(&sdp))
                    .map_err(transport_error)?;
                let mut negotiated = legs(&answer)?;
                // Only accept directions and payloads agreed by both ends.
                negotiated.retain_mut(|leg| {
                    let Some(remote) = offered
                        .iter()
                        .find(|l| l.mid == leg.mid && leg.video == l.video)
                    else {
                        return false;
                    };
                    leg.presentation = remote.presentation;
                    leg.receiving &= remote.sending;
                    leg.sending &= remote.receiving;
                    leg.codecs.retain(|c| remote.codecs.contains(c));
                    true
                });
                let mut effects = self.renegotiate(r, s, key, negotiated);
                effects.push(MediaEffect::Signal {
                    peer_id: id,
                    message: HvoxServerMsg::SdpAnswer {
                        sdp: self.members[&key].describe(answer),
                    },
                });
                Ok(effects)
            }
            HvoxClientMsg::SdpAnswer { sdp } => {
                let mut negotiated = legs(&sdp)?;
                for leg in &mut negotiated {
                    std::mem::swap(&mut leg.receiving, &mut leg.sending);
                }
                s.with_peer(key, |peer| peer.accept(&sdp))
                    .map_err(transport_error)?;
                self.members.get_mut(&key).unwrap().pending_offer = false;
                Ok(self.renegotiate(r, s, key, negotiated))
            }
            HvoxClientMsg::IceCandidate { candidate, .. } => {
                if !candidate.is_empty() {
                    let c = Candidate::from_sdp_string(candidate.trim_start_matches("a="))
                        .map_err(|_| Error::Invalid("bad_ice"))?;
                    s.with_peer(key, |peer| peer.remote_candidate(c))
                        .map_err(transport_error)?;
                }
                Ok(vec![])
            }
            HvoxClientMsg::UpdateMediaState {
                presentation_mids, ..
            } => {
                let member = self.members.get_mut(&key).unwrap();
                let next: HashSet<_> = presentation_mids.into_iter().collect();
                for leg in &member.legs {
                    if !leg.receiving || member.reserved.contains(&*leg.mid) {
                        continue;
                    }
                    if next.contains(&*leg.mid) {
                        member.withdrawn.remove(&leg.mid);
                    } else if member.presentation_mids.contains(&*leg.mid) {
                        member.withdrawn.insert(leg.mid);
                    }
                }
                member.presentation_mids = next;
                let changed: Vec<_> = member
                    .legs
                    .iter()
                    .filter(|l| l.receiving && !member.reserved.contains(&*l.mid))
                    .filter(|l| {
                        self.tracks.get(&(key, l.mid)).is_some_and(|t| {
                            member.withdrawn.contains(&l.mid)
                                || matches!(t.kind, MediaKind::ScreenShare | MediaKind::ScreenAudio)
                                    != (l.presentation
                                        || member.presentation_mids.contains(&*l.mid))
                        })
                    })
                    .map(|l| l.mid)
                    .collect();
                for mid in &changed {
                    self.retire(r, s, key, *mid);
                }
                if !changed.is_empty() {
                    self.reconcile(r, s)
                }
                Ok(vec![])
            }
            HvoxClientMsg::CancelAgentTurn { reason } => {
                let now = self.clock.now();
                for ((owner, _), agent) in self.agents.iter_mut().chain(&mut self.public_agents) {
                    if *owner == id {
                        agent.cancel(now)
                    }
                }
                Ok(vec![MediaEffect::Signal {
                    peer_id: id,
                    message: HvoxServerMsg::AgentTurnCancelled { reason },
                }])
            }
            HvoxClientMsg::SetSubscription {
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
        let mut signals = Vec::new();
        let mut public: Vec<_> = self
            .tracks
            .iter()
            .filter(|(_, t)| !t.scope.is_private())
            .map(|(&(publisher, mid), t)| {
                (
                    Source {
                        publisher,
                        mid,
                        kind: t.kind,
                    },
                    self.members[&publisher].id.clone(),
                    t,
                )
            })
            .collect();
        public.sort_by_key(|(src, _, _)| (src.publisher, src.mid));
        for (dst, p) in &mut self.members {
            if !p.connected {
                continue;
            }
            let mut missing = None;
            for (source, publisher_id, t) in &public {
                if *dst == source.publisher || p.outputs.contains_key(&t.key) {
                    continue;
                }
                let Some(layer) = p
                    .subscriptions
                    .get(&(source.publisher, t.kind))
                    .copied()
                    .unwrap_or(Some(QualityLayer::High))
                else {
                    continue;
                };
                let leg = p
                    .legs
                    .iter()
                    .filter(|l| {
                        l.sending
                            && l.video == t.kind.is_video()
                            && l.codecs.contains(&t.codec)
                            && !p.reserved.contains(&*l.mid)
                            && p.dynamic.get(&l.mid).is_none_or(|slot| slot == source)
                            && !p.outputs.values().any(|(mid, _)| *mid == l.mid)
                    })
                    .min_by_key(|l| {
                        (
                            p.announced.get(&l.mid) != Some(&t.key),
                            !p.dynamic.contains_key(&l.mid),
                        )
                    });
                let bound = leg.and_then(|leg| {
                    let mid = leg.mid;
                    let now = self.clock.now();
                    s.with_peer(*dst, |peer| bind(peer, r, t, mid, layer, now, &mut effects))
                        .ok()
                        .map(|link| (mid, link))
                });
                if let Some((mid, link)) = bound {
                    p.outputs.insert(t.key, (mid, link));
                    if t.kind.is_video() {
                        replay::catch_up(
                            r,
                            s,
                            replay::Target {
                                track: t.key,
                                video: &t.video,
                                mid,
                                link,
                            },
                            self.clock,
                            &mut effects,
                        );
                    }
                } else if !p.pending_offer
                    && missing.is_none()
                    && !p.dynamic.values().any(|slot| slot == source)
                {
                    // A compatible-looking SDP leg can still lack a negotiated
                    // sender/SSRC. Try a dedicated section once for this source.
                    missing = Some((*source, publisher_id));
                }
            }
            // A renegotiation refreshes transport keys for every output. Compare
            // logical bindings only after all tracks have been reinstalled.
            let mut old = std::mem::take(&mut p.announced);
            old.retain(|mid, key| {
                if p.outputs
                    .get(key)
                    .is_some_and(|(current, _)| current == mid)
                {
                    return true;
                }
                p.generation += 1;
                signals.push(p.notify(HvoxServerMsg::DownlinkUnmapped {
                    mid: mid.to_string(),
                    generation: p.generation,
                }));
                false
            });
            p.announced = old;
            for (source, publisher_id, t) in &public {
                let Some(&(mid, _)) = p.outputs.get(&t.key) else {
                    continue;
                };
                if p.announced.insert(mid, t.key).is_none() {
                    p.generation += 1;
                    signals.push(p.notify(HvoxServerMsg::DownlinkMapped {
                        mid: mid.to_string(),
                        publisher_id: publisher_id.clone(),
                        kind: t.kind,
                        stream_id: source.stream_id(publisher_id),
                        generation: p.generation,
                    }));
                }
            }
            if let Some((source, publisher_id)) = missing {
                if let Some(signal) = p.offer(s, *dst, source, publisher_id) {
                    signals.push(signal)
                }
            }
        }
        if !signals.is_empty() {
            self.feedback.lock().expect("feedback").extend(signals);
        }
        self.feedback(s, &effects);
    }

    fn feedback(&self, shard: &mut Shard, effects: &[RouterEffect]) {
        for effect in effects {
            let notice = match effect {
                RouterEffect::LayerDemandChanged(n) if n.room_id == self.id => n.clone(),
                RouterEffect::RequestKeyframe {
                    publisher,
                    track,
                    layer,
                    kind,
                } => {
                    let Some(p) = self.members.get(publisher) else {
                        continue;
                    };
                    let Some(((_, mid), t)) = self.tracks.iter().find(|(_, t)| t.key == *track)
                    else {
                        continue;
                    };
                    let rid = layer.and_then(|q| t.video.get(&q)).and_then(|v| v.rid);
                    let _ =
                        shard.with_peer(*publisher, |peer| peer.request_keyframe(*mid, rid, *kind));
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
        self.feedback(shard, effects);
        // Coalesce incoming PLI/FIR by generational downlink. A removed
        // subscription is rejected by catch_up and cannot feed a reused slot.
        if !self.replay_requests.is_empty() {
            let mut replay_effects = Vec::new();
            for link in self.replay_requests.drain() {
                let Some((&track, &(mid, _))) = self
                    .members
                    .get(&link.peer)
                    .and_then(|m| m.outputs.iter().find(|(_, (_, l))| *l == link))
                else {
                    continue;
                };
                let Some(t) = self.tracks.values().find(|t| t.key == track) else {
                    continue;
                };
                replay::catch_up(
                    r,
                    shard,
                    replay::Target {
                        track,
                        video: &t.video,
                        mid,
                        link,
                    },
                    self.clock,
                    &mut replay_effects,
                );
            }
            self.feedback(shard, &replay_effects);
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
        if member.withdrawn.contains(&mid) && !member.reserved.contains(&*mid) {
            return;
        }
        let Some(leg) = member
            .legs
            .iter_mut()
            .find(|l| l.mid == mid && l.receiving && l.codecs.contains(&input.codec))
        else {
            return;
        };
        let video = leg.video;
        // The RTP extension may occur only on the first screen frame.
        leg.presentation |= video && input.header.is_presentation;
        let presentation = leg.presentation || member.presentation_mids.contains(&*mid);
        let layer = if video {
            match input.rid {
                Some(rid) => {
                    let Some(q) = QualityLayer::from_rid(&rid) else {
                        return;
                    };
                    Some(q)
                }
                None => Some(QualityLayer::High),
            }
        } else {
            None
        };
        let private = member.reserved.contains(&*mid);
        if !private
            && self.tracks.get(&(key, mid)).is_some_and(|t| {
                t.codec != input.codec || (presentation && t.kind == MediaKind::Camera)
            })
        {
            // A sender may switch between two already negotiated payload types.
            self.retire(r, s, key, mid);
        }
        if let Entry::Vacant(entry) = self.tracks.entry((key, mid)) {
            if private {
                return;
            }
            let kind = if !video && presentation {
                MediaKind::ScreenAudio
            } else if !video {
                MediaKind::Audio
            } else if presentation {
                MediaKind::ScreenShare
            } else {
                MediaKind::Camera
            };
            let layers: &[_] = if !video {
                &[]
            } else if input.rid.is_some() {
                &[QualityLayer::Low, QualityLayer::Medium, QualityLayer::High]
            } else {
                &[QualityLayer::High]
            };
            let Ok(track) = r.publish_public(key, &mid, kind, input.codec, layers) else {
                return;
            };
            let track = entry.insert(Track {
                key: track,
                kind,
                codec: input.codec,
                scope: VoiceScope::Public,
                epoch: ScopeEpoch(0),
                video: HashMap::new(),
            });
            if let Some(q) = layer {
                // The first subscription can immediately request a keyframe.
                track.video.entry(q).or_default().rid = input.rid;
            }
            self.reconcile(r, s);
        }
        let t = self.tracks.get_mut(&(key, mid)).unwrap();
        if t.codec != input.codec {
            return;
        }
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
            video_meta: None,
            payload: &input.payload,
            arrival: now,
        };
        if let Some(layer) = layer {
            let state = t.video.entry(layer).or_default();
            state.rid = input.rid;
            let prior = state.config;
            let meta = state.parse(input.codec, input.header, &input.payload);
            if prior != state.config {
                let _ = r.configure_layer(t.key, layer, state.config);
            }
            if let Some(meta) = meta {
                state.dispatch(input.header, &input.payload, meta, |header, payload, m| {
                    let mut out = WireFanout {
                        wire: self.wire,
                        inner: s.fanout(payload),
                    };
                    r.route(
                        &IngressPacketRef {
                            header,
                            video_meta: Some(m),
                            payload,
                            ..pkt
                        },
                        &mut out,
                        &mut self.tap,
                    );
                });
            }
            return;
        }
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
    inner: hvox_transport::mux::Fanout<'a>,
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

fn bind(
    peer: &mut Peer,
    r: &mut Router,
    t: &Track,
    mid: Mid,
    layer: QualityLayer,
    now: Tick,
    effects: &mut Vec<RouterEffect>,
) -> io::Result<DownlinkKey> {
    let binding = peer.preview_binding_for(mid, None, t.codec)?;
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

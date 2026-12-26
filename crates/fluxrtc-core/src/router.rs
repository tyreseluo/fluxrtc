use crate::{bwe::*, gop_cache::*, slab::DenseSlab};
use arc_swap::ArcSwap;
use fluxrtc_proto::*;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

#[derive(Debug, PartialEq, Eq)]
pub enum RouterError {
    Missing,
    Duplicate,
    Capacity,
    Unauthorized,
    InvalidMedia,
    StaleEpoch,
}
type Result<T> = std::result::Result<T, RouterError>;

struct Room {
    id: String,
    epoch: RoomEpoch,
    // Retain the high-water mark even if an owner leaves and rejoins.
    scopes: HashMap<String, ScopeEpoch>,
}
struct Peer {
    room: RoomKey,
    id: String,
    device: Option<String>,
    entity: EntityKind,
    consent: bool,
    // Retain MID classifications after unpublish for the transport's lifetime.
    mids: HashMap<String, Plane>,
    links: DenseSlab<DownlinkKey, Subscription>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Plane {
    Public,
    Whisper,
    EarPiece,
}

#[derive(Clone, Copy, Debug)]
pub struct SubscriptionOptions {
    pub dst_pt: u8,
    pub dst_ssrc: u32,
    pub layer: QualityLayer,
    pub temporal: TemporalLayer,
}
struct Subscription {
    track: TrackKey,
    controller: LayerController,
    temporal: TemporalLayer,
    reset: bool,
}
struct Grant {
    live: AtomicBool,
    activated: Tick,
    expires: Tick,
    owner: PeerKey,
    agents: Vec<PeerKey>,
}
impl Grant {
    fn valid(&self, now: Tick) -> bool {
        self.live.load(Ordering::Acquire) && self.activated <= now && now <= self.expires
    }
}
/// A read-only view. Cross-shard consumers must recheck is_current at dispatch
/// and the destination must validate its DownlinkKey before consuming queued data.
#[derive(Clone)]
pub struct EdgeReader(Arc<ArcSwap<EdgeSnapshot>>);
pub struct EdgeSnapshot {
    pub epoch: ScopeEpoch,
    pub edges: Box<[ForwardEdge]>,
    grant: Option<Arc<Grant>>,
    until: Tick,
}
impl EdgeReader {
    pub fn load(&self) -> Arc<EdgeSnapshot> {
        self.0.load_full()
    }
    pub fn is_current(&self, snapshot: &Arc<EdgeSnapshot>, now: Tick) -> bool {
        Arc::ptr_eq(snapshot, &self.0.load())
            && now <= snapshot.until
            && snapshot.grant.as_ref().is_none_or(|g| g.valid(now))
    }
}

struct Track {
    room: RoomKey,
    publisher: PeerKey,
    mid: String,
    kind: MediaKind,
    codec: CodecKind,
    scope: VoiceScope,
    epoch: ScopeEpoch,
    grant: Option<Arc<Grant>>,
    layers: Vec<(QualityLayer, GopCache)>,
    snapshot: Arc<EdgeSnapshot>,
    reader: EdgeReader,
    last_private_arrival: Tick,
}
impl Drop for Track {
    fn drop(&mut self) {
        // A reader can outlive the entire shard without an explicit unpublish.
        if !self.snapshot.edges.is_empty() && Arc::strong_count(&self.reader.0) > 1 {
            self.reader.0.store(Arc::new(EdgeSnapshot {
                epoch: self.epoch,
                edges: Box::default(),
                grant: None,
                until: Tick::ZERO,
            }));
        }
    }
}

impl Track {
    fn layer(&self, desired: QualityLayer) -> QualityLayer {
        self.layers
            .iter()
            .map(|(q, _)| *q)
            .filter(|q| *q <= desired)
            .max()
            .unwrap_or(QualityLayer::AudioOnly)
    }
    fn cache(&mut self, layer: QualityLayer) -> Option<&mut GopCache> {
        self.layers
            .iter_mut()
            .find(|(q, _)| *q == layer)
            .map(|(_, cache)| cache)
    }
    fn invalidate_cache(&mut self) {
        for (_, cache) in &mut self.layers {
            cache.invalidate()
        }
    }
    fn replace(&mut self, edges: Vec<ForwardEdge>, peers: &DenseSlab<PeerKey, Peer>) {
        let mut until = Tick(u64::MAX);
        for key in edges
            .iter()
            .map(|e| e.downlink.peer)
            .chain([self.publisher])
        {
            if let Some(Peer {
                entity:
                    EntityKind::CompanionAgent {
                        lease_expires_at, ..
                    },
                ..
            }) = peers.get(key)
            {
                until = until.min(*lease_expires_at)
            }
        }
        self.snapshot = Arc::new(EdgeSnapshot {
            edges: edges.into_boxed_slice(),
            epoch: self.epoch,
            grant: self.grant.clone(),
            until,
        });
        self.reader.0.store(self.snapshot.clone());
    }
    fn authorized(&self, key: PeerKey, peer: &Peer, publisher: &Peer, now: Tick) -> bool {
        if peer.room != self.room
            || !self.scope.permits_recipient(
                &publisher.id,
                &peer.id,
                &peer.entity,
                peer.device.as_deref(),
                now,
            )
        {
            return false;
        }
        match &self.scope {
            VoiceScope::Public => {
                self.scope.permits_recording_or_global_tap()
                    && match peer.entity {
                        EntityKind::Human => true,
                        EntityKind::RoomAgent { .. } | EntityKind::ObserverTap { .. } => {
                            peer.consent
                        }
                        EntityKind::CompanionAgent { .. } => false,
                    }
            }
            VoiceScope::Whisper { .. } => self
                .grant
                .as_ref()
                .is_some_and(|g| g.valid(now) && g.agents.contains(&key)),
            VoiceScope::EarPiece { .. } => self
                .grant
                .as_ref()
                .is_some_and(|g| g.valid(now) && g.owner == key),
        }
    }
    fn valid(&self, publisher: &Peer, now: Tick) -> bool {
        self.grant.as_ref().is_none_or(|g| g.valid(now))
            && !matches!(publisher.entity, EntityKind::CompanionAgent { lease_expires_at, .. } if now > lease_expires_at)
    }
}

/// Single shard. The host authenticates peer identities, room epochs and consent
/// before applying control operations. Packet arrivals use the same trusted clock.
#[derive(Default)]
pub struct Router {
    rooms: DenseSlab<RoomKey, Room>,
    peers: DenseSlab<PeerKey, Peer>,
    tracks: DenseSlab<TrackKey, Track>,
    limits: CacheLimits,
}

impl Router {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_cache_limits(limits: CacheLimits) -> Self {
        Self {
            limits,
            ..Self::default()
        }
    }
    pub fn create_room(&mut self, id: &str, epoch: RoomEpoch) -> Result<RoomKey> {
        if id.is_empty() || self.rooms.entries().iter().any(|(_, r)| r.id == id) {
            return Err(RouterError::Duplicate);
        }
        self.rooms
            .insert(Room {
                id: id.into(),
                epoch,
                scopes: HashMap::new(),
            })
            .ok_or(RouterError::Capacity)
    }
    pub fn add_peer(
        &mut self,
        room: RoomKey,
        id: &str,
        device: Option<String>,
        entity: EntityKind,
    ) -> Result<PeerKey> {
        self.rooms.get(room).ok_or(RouterError::Missing)?;
        if id.is_empty()
            || self
                .peers
                .entries()
                .iter()
                .any(|(_, peer)| peer.room == room && peer.id == id)
        {
            return Err(RouterError::Duplicate);
        }
        if let EntityKind::CompanionAgent {
            agent_id,
            owner_peer_id,
            ..
        } = &entity
        {
            if agent_id.is_empty()
                || !self.peers.entries().iter().any(|(_, p)| {
                    p.room == room
                        && p.id == *owner_peer_id
                        && matches!(p.entity, EntityKind::Human)
                })
            {
                return Err(RouterError::Unauthorized);
            }
            if self.peers.entries().iter().any(|(_, p)| {
                p.room == room
                    && matches!(&p.entity,
                    EntityKind::CompanionAgent { agent_id: a, owner_peer_id: o, .. }
                    if a == agent_id && o == owner_peer_id)
            }) {
                return Err(RouterError::Duplicate);
            }
        }
        let key = self
            .peers
            .insert(Peer {
                room,
                id: id.into(),
                device,
                entity,
                consent: false,
                mids: HashMap::new(),
                links: DenseSlab::default(),
            })
            .ok_or(RouterError::Capacity)?;
        self.peers.get_mut(key).unwrap().links = DenseSlab::for_peer(key);
        Ok(key)
    }

    /// Called only by the trusted control plane after validating consent.
    pub fn set_consent(
        &mut self,
        key: PeerKey,
        enabled: bool,
        effects: &mut dyn EffectSink,
    ) -> Result<()> {
        let p = self.peers.get_mut(key).ok_or(RouterError::Missing)?;
        if !matches!(&p.entity, EntityKind::RoomAgent { .. })
            && !matches!(&p.entity, EntityKind::ObserverTap { consent_token, .. } if !consent_token.trim().is_empty())
        {
            return Err(RouterError::Unauthorized);
        }
        if p.consent == enabled {
            return Ok(());
        }
        p.consent = enabled;
        let room = p.room;
        if !enabled {
            self.clear_links(key, effects)
        }
        // Never replay media captured before an authorization boundary.
        let affected: Vec<_> = self
            .tracks
            .entries()
            .iter()
            .filter(|(_, t)| t.room == room && t.kind.is_video())
            .map(|(k, _)| *k)
            .collect();
        for k in affected {
            self.tracks.get_mut(k).unwrap().invalidate_cache()
        }
        Ok(())
    }
    pub fn scope(&self, key: TrackKey) -> Option<(&VoiceScope, ScopeEpoch)> {
        self.tracks.get(key).map(|t| (&t.scope, t.epoch))
    }
    pub fn reader(&self, key: TrackKey) -> Option<EdgeReader> {
        self.tracks.get(key).map(|t| t.reader.clone())
    }
    /// Validate a queued delivery against the current subscriber generation,
    /// chosen spatial layer, scope and lease immediately before dispatch.
    pub fn downlink_valid(&self, key: TrackKey, edge: &ForwardEdge, now: Tick) -> bool {
        let Some(track) = self.tracks.get(key) else {
            return false;
        };
        let Some(publisher) = self.peers.get(track.publisher) else {
            return false;
        };
        let Some(peer) = self.peers.get(edge.downlink.peer) else {
            return false;
        };
        let Some(sub) = peer.links.get(edge.downlink) else {
            return false;
        };
        sub.track == key
            && track.epoch == edge.scope_epoch
            && track.layer(sub.controller.layer()) == edge.target_layer
            && (!track.kind.is_video() || edge.target_layer != QualityLayer::AudioOnly)
            && now >= track.last_private_arrival
            && track.valid(publisher, now)
            && track.authorized(edge.downlink.peer, peer, publisher, now)
    }

    /// Audio uses an empty layer list. For single-encoding video, supply one
    /// quality tier. Multiple encodings require an explicit layer on every packet.
    pub fn publish_public(
        &mut self,
        publisher: PeerKey,
        mid: &str,
        kind: MediaKind,
        codec: CodecKind,
        layers: &[QualityLayer],
    ) -> Result<TrackKey> {
        let p = self.peers.get(publisher).ok_or(RouterError::Missing)?;
        if !matches!(p.entity, EntityKind::Human | EntityKind::RoomAgent { .. }) {
            return Err(RouterError::Unauthorized);
        }
        self.publish(
            publisher,
            mid,
            Media {
                kind,
                codec,
                layers,
            },
            VoiceScope::Public,
            None,
        )
    }
    /// Bind only live, already registered companion generations. A replacement
    /// agent requires a new grant, even if it presents the same logical ID.
    pub fn publish_whisper(
        &mut self,
        owner: PeerKey,
        mid: &str,
        codec: CodecKind,
        grant: &VerifiedWhisperGrant,
        now: Tick,
    ) -> Result<TrackKey> {
        let p = self.peers.get(owner).ok_or(RouterError::Missing)?;
        let room = p.room;
        let r = self.rooms.get(room).ok_or(RouterError::Missing)?;
        let c = grant.claims();
        if !matches!(p.entity, EntityKind::Human)
            || c.room_id != r.id
            || c.room_epoch != r.epoch
            || c.owner_peer_id != p.id
            || c.dedicated_mid != mid
            || c.issued_at_us > now.0
            || c.expires_at_us < now.0
            || c.target_agent_ids.len() > MAX_COMPANION_AGENTS_PER_OWNER
        {
            return Err(RouterError::Unauthorized);
        }
        if c.scope_epoch.0 == u64::MAX
            || r.scopes
                .get(&p.id)
                .is_some_and(|last| *last >= c.scope_epoch)
        {
            return Err(RouterError::StaleEpoch);
        }
        let scope = grant.to_voice_scope();
        let agents: Vec<_> = self
            .peers
            .entries()
            .iter()
            .filter(|(_, a)| {
                a.room == room && scope.permits_recipient(&p.id, &a.id, &a.entity, None, now)
            })
            .map(|(k, _)| *k)
            .collect();
        if agents.is_empty() {
            return Err(RouterError::Unauthorized);
        }
        let auth = Arc::new(Grant {
            owner,
            agents,
            activated: now,
            expires: Tick(c.expires_at_us),
            live: AtomicBool::new(true),
        });
        let key = self.publish(owner, mid, Media::audio(codec), scope, Some(auth))?;
        self.rooms
            .get_mut(room)
            .unwrap()
            .scopes
            .insert(c.owner_peer_id.clone(), c.scope_epoch);
        Ok(key)
    }
    /// Return audio inherits the initiating grant and can never outlive it.
    pub fn publish_earpiece(
        &mut self,
        whisper: TrackKey,
        agent: PeerKey,
        mid: &str,
        codec: CodecKind,
        device: Option<String>,
        now: Tick,
    ) -> Result<TrackKey> {
        let t = self.tracks.get(whisper).ok_or(RouterError::Missing)?;
        let p = self.peers.get(agent).ok_or(RouterError::Missing)?;
        let owner = self.peers.get(t.publisher).ok_or(RouterError::Missing)?;
        let EntityKind::CompanionAgent { agent_id, .. } = &p.entity else {
            return Err(RouterError::Unauthorized);
        };
        if !matches!(t.scope, VoiceScope::Whisper { .. })
            || !t.authorized(agent, p, owner, now)
            || device
                .as_ref()
                .is_some_and(|d| Some(d) != owner.device.as_ref())
        {
            return Err(RouterError::Unauthorized);
        }
        let scope = VoiceScope::EarPiece {
            agent_id: agent_id.clone(),
            owner_peer_id: owner.id.clone(),
            owner_device_id: device,
            scope_epoch: t.epoch,
        };
        self.publish(agent, mid, Media::audio(codec), scope, t.grant.clone())
    }

    fn publish(
        &mut self,
        publisher: PeerKey,
        mid: &str,
        media: Media<'_>,
        scope: VoiceScope,
        grant: Option<Arc<Grant>>,
    ) -> Result<TrackKey> {
        let p = self.peers.get_mut(publisher).ok_or(RouterError::Missing)?;
        let (plane, epoch) = match &scope {
            VoiceScope::Public => (Plane::Public, ScopeEpoch(0)),
            VoiceScope::Whisper { scope_epoch, .. } => (Plane::Whisper, *scope_epoch),
            VoiceScope::EarPiece { scope_epoch, .. } => (Plane::EarPiece, *scope_epoch),
        };
        if mid.is_empty()
            || mid.chars().any(|c| c.is_whitespace() || c.is_control())
            || p.mids.get(mid).is_some_and(|old| *old != plane)
            || self
                .tracks
                .entries()
                .iter()
                .any(|(_, t)| t.publisher == publisher && t.mid == mid)
        {
            return Err(RouterError::Duplicate);
        }
        let Media {
            kind,
            codec,
            layers,
        } = media;
        if kind.is_video() != matches!(codec, CodecKind::Vp8 | CodecKind::H264)
            || kind.is_video() == layers.is_empty()
            || layers.len() > 3
            || layers
                .iter()
                .enumerate()
                .any(|(i, q)| *q == QualityLayer::AudioOnly || layers[..i].contains(q))
        {
            return Err(RouterError::InvalidMedia);
        }
        let layers = layers
            .iter()
            .map(|q| (*q, GopCache::new(self.limits)))
            .collect();
        let snapshot = Arc::new(EdgeSnapshot {
            edges: Box::default(),
            epoch,
            grant: grant.clone(),
            until: Tick(u64::MAX),
        });
        let reader = EdgeReader(Arc::new(ArcSwap::from(snapshot.clone())));
        let key = self
            .tracks
            .insert(Track {
                publisher,
                room: p.room,
                mid: mid.into(),
                kind,
                codec,
                layers,
                scope,
                epoch,
                grant,
                snapshot,
                reader,
                last_private_arrival: Tick::ZERO,
            })
            .ok_or(RouterError::Capacity)?;
        p.mids.insert(mid.into(), plane);
        Ok(key)
    }

    /// Human recipients use egress. Agent and observer audio goes to scoped
    /// taps. Public video for a consented observer uses the egress port.
    pub fn subscribe(
        &mut self,
        key: TrackKey,
        recipient: PeerKey,
        options: SubscriptionOptions,
        now: Tick,
        effects: &mut dyn EffectSink,
    ) -> Result<DownlinkKey> {
        let t = self.tracks.get_mut(key).ok_or(RouterError::Missing)?;
        let p = self.peers.get(recipient).ok_or(RouterError::Missing)?;
        let publisher = self.peers.get(t.publisher).ok_or(RouterError::Missing)?;
        if !t.valid(publisher, now) || !t.authorized(recipient, p, publisher, now) {
            return Err(RouterError::Unauthorized);
        }
        if t.snapshot
            .edges
            .iter()
            .any(|e| e.downlink.peer == recipient)
        {
            return Err(RouterError::Duplicate);
        }
        let layer = t.layer(options.layer);
        let link = self
            .peers
            .get_mut(recipient)
            .unwrap()
            .links
            .insert(Subscription {
                track: key,
                controller: LayerController::new(options.layer),
                temporal: options.temporal,
                reset: true,
            })
            .ok_or(RouterError::Capacity)?;
        let mut edges = t.snapshot.edges.to_vec();
        edges.push(ForwardEdge {
            downlink: link,
            dst_pt: options.dst_pt,
            dst_ssrc: options.dst_ssrc,
            target_layer: layer,
            scope_epoch: t.epoch,
        });
        t.replace(edges, &self.peers);
        self.demand(key, DegradeReason::SubscriberChoice, effects);
        Ok(link)
    }
    pub fn unsubscribe(&mut self, link: DownlinkKey, effects: &mut dyn EffectSink) -> Result<()> {
        let sub = self
            .peers
            .get_mut(link.peer)
            .and_then(|p| p.links.remove(link))
            .ok_or(RouterError::Missing)?;
        let t = self.tracks.get_mut(sub.track).unwrap();
        let mut edges = t.snapshot.edges.to_vec();
        edges.retain(|e| e.downlink != link);
        t.replace(edges, &self.peers);
        self.demand(sub.track, DegradeReason::SubscriberChoice, effects);
        Ok(())
    }
    fn clear_links(&mut self, peer: PeerKey, effects: &mut dyn EffectSink) {
        while let Some(&(key, _)) = self.peers.get(peer).unwrap().links.entries().last() {
            self.unsubscribe(key, effects).unwrap()
        }
    }
    fn demand(&self, key: TrackKey, reason: DegradeReason, effects: &mut dyn EffectSink) {
        let t = self.tracks.get(key).unwrap();
        if !t.kind.is_video() {
            return;
        }
        let mut active_layers: Vec<_> = t
            .snapshot
            .edges
            .iter()
            .map(|e| e.target_layer)
            .filter(|q| *q != QualityLayer::AudioOnly)
            .collect();
        active_layers.sort_unstable();
        active_layers.dedup();
        effects.emit(RouterEffect::LayerDemandChanged(LayerDemandNotice {
            room_id: self.rooms.get(t.room).unwrap().id.clone(),
            publisher_id: self.peers.get(t.publisher).unwrap().id.clone(),
            kind: t.kind,
            active_layers,
            degraded_reason: reason,
        }))
    }
    pub fn update_bandwidth(
        &mut self,
        link: DownlinkKey,
        now: Tick,
        sample: BandwidthSample,
        effects: &mut dyn EffectSink,
    ) -> Result<()> {
        let s = self
            .peers
            .get_mut(link.peer)
            .and_then(|p| p.links.get_mut(link))
            .ok_or(RouterError::Missing)?;
        let t = self.tracks.get_mut(s.track).unwrap();
        if !t.kind.is_video() {
            return Ok(());
        }
        let Some(reason) = s.controller.update(now, sample) else {
            return Ok(());
        };
        let layer = t.layer(s.controller.layer());
        let mut edges = t.snapshot.edges.to_vec();
        let e = edges.iter_mut().find(|e| e.downlink == link).unwrap();
        if e.target_layer == layer {
            return Ok(());
        }
        e.target_layer = layer;
        s.reset = true;
        let key = s.track;
        t.replace(edges, &self.peers);
        self.demand(key, reason, effects);
        Ok(())
    }
    /// Retire both directions before publishing the empty snapshots. Keeping
    /// the root track until unpublish gives stale ingress an explicit rejection.
    pub fn revoke_whisper_scope(&mut self, key: TrackKey) -> Result<ScopeEpoch> {
        let t = self.tracks.get(key).ok_or(RouterError::Missing)?;
        if !matches!(t.scope, VoiceScope::Whisper { .. }) {
            return Err(RouterError::Unauthorized);
        }
        let grant = t.grant.as_ref().unwrap().clone();
        if !grant.live.swap(false, Ordering::AcqRel) {
            return Err(RouterError::StaleEpoch);
        }
        let epoch = ScopeEpoch(t.epoch.0 + 1);
        let affected: Vec<_> = self
            .tracks
            .entries()
            .iter()
            .filter(|(_, t)| t.grant.as_ref().is_some_and(|g| Arc::ptr_eq(g, &grant)))
            .map(|(k, _)| *k)
            .collect();
        for k in affected {
            let track = self.tracks.get_mut(k).unwrap();
            track.epoch = epoch;
            match &mut track.scope {
                VoiceScope::Whisper { scope_epoch, .. }
                | VoiceScope::EarPiece { scope_epoch, .. } => *scope_epoch = epoch,
                VoiceScope::Public => unreachable!("public tracks never hold a private grant"),
            }
            self.detach(k);
        }
        Ok(epoch)
    }
    fn detach(&mut self, key: TrackKey) {
        let t = self.tracks.get_mut(key).unwrap();
        for e in &t.snapshot.edges {
            self.peers
                .get_mut(e.downlink.peer)
                .unwrap()
                .links
                .remove(e.downlink);
        }
        t.invalidate_cache();
        t.replace(Vec::new(), &self.peers);
    }
    pub fn unpublish(&mut self, key: TrackKey) -> Result<()> {
        let t = self.tracks.get(key).ok_or(RouterError::Missing)?;
        if matches!(t.scope, VoiceScope::Whisper { .. }) {
            let grant = t.grant.as_ref().unwrap().clone();
            if grant.live.load(Ordering::Acquire) {
                self.revoke_whisper_scope(key)?;
            }
            let children: Vec<_> = self
                .tracks
                .entries()
                .iter()
                .filter(|(k, t)| {
                    *k != key && t.grant.as_ref().is_some_and(|g| Arc::ptr_eq(g, &grant))
                })
                .map(|(k, _)| *k)
                .collect();
            for child in children {
                self.tracks.remove(child);
            }
        } else {
            self.detach(key)
        }
        self.tracks.remove(key);
        Ok(())
    }
    pub fn remove_peer(&mut self, key: PeerKey, effects: &mut dyn EffectSink) -> Result<()> {
        let peer = self.peers.get(key).ok_or(RouterError::Missing)?;
        let agents: Vec<_> = self
            .peers
            .entries()
            .iter()
            .filter(|(_, p)| {
                p.room == peer.room
                    && matches!(&p.entity,
                EntityKind::CompanionAgent { owner_peer_id, .. } if owner_peer_id == &peer.id)
            })
            .map(|(k, _)| *k)
            .collect();
        let published: Vec<_> = self
            .tracks
            .entries()
            .iter()
            .filter(|(_, t)| t.publisher == key)
            .map(|(k, _)| *k)
            .collect();
        for k in published {
            self.unpublish(k)?
        }
        self.clear_links(key, effects);
        for agent in agents {
            self.remove_peer(agent, effects)?
        }
        self.peers.remove(key);
        Ok(())
    }
    pub fn remove_room(&mut self, key: RoomKey, effects: &mut dyn EffectSink) -> Result<()> {
        self.rooms.get(key).ok_or(RouterError::Missing)?;
        while let Some(&(peer, _)) = self.peers.entries().iter().find(|(_, p)| p.room == key) {
            self.remove_peer(peer, effects)?
        }
        self.rooms.remove(key);
        Ok(())
    }

    /// Returns Queued if at least one recipient accepted the packet. An
    /// unselected layer or a track with no subscribers returns Expired.
    /// The data plane only borrows the current packed edges. ArcSwap is used
    /// by external readers, never loaded, stored or cloned on this path.
    pub fn route(
        &mut self,
        pkt: &IngressPacketRef<'_>,
        egress: &mut dyn EgressSink,
        audio_taps: &mut dyn ScopedAudioTap,
    ) -> SendOutcome {
        let Some(t) = self.tracks.get_mut(pkt.track) else {
            return SendOutcome::PeerMissing;
        };
        let Some(publisher) = self.peers.get(pkt.publisher) else {
            return SendOutcome::PeerMissing;
        };
        if self.rooms.get(pkt.room).is_none()
            || t.room != pkt.room
            || publisher.room != pkt.room
            || t.publisher != pkt.publisher
        {
            return SendOutcome::PeerMissing;
        }
        if pkt.scope_epoch != t.epoch
            || *pkt.scope != t.scope
            || pkt.arrival < t.last_private_arrival
            || t.kind != pkt.kind
            || t.codec != pkt.codec
        {
            return SendOutcome::ScopeRevoked;
        }
        if t.scope.is_private() {
            t.last_private_arrival = pkt.arrival;
            if !t.valid(publisher, pkt.arrival) {
                return SendOutcome::ScopeRevoked;
            }
        }
        if t.kind.is_video() {
            let Some(layer) = pkt
                .layer
                .or_else(|| (t.layers.len() == 1).then(|| t.layers[0].0))
            else {
                return SendOutcome::Expired;
            };
            let Some(cache) = t.cache(layer) else {
                return SendOutcome::Expired;
            };
            cache.push(pkt);
        }
        let mut outcome = SendOutcome::Expired;
        for e in &t.snapshot.edges {
            if e.scope_epoch != t.epoch
                || (t.kind.is_video()
                    && (e.target_layer == QualityLayer::AudioOnly
                        || pkt.layer.is_some_and(|q| q != e.target_layer)))
            {
                continue;
            }
            let Some(p) = self.peers.get(e.downlink.peer) else {
                continue;
            };
            let publisher = self.peers.get(pkt.publisher).unwrap();
            if !t.authorized(e.downlink.peer, p, publisher, pkt.arrival) {
                if outcome != SendOutcome::Queued {
                    outcome = SendOutcome::ScopeRevoked;
                }
                continue;
            }
            let tap = t.kind == MediaKind::Audio && !matches!(p.entity, EntityKind::Human);
            let Some(s) = self
                .peers
                .get_mut(e.downlink.peer)
                .and_then(|p| p.links.get_mut(e.downlink))
            else {
                continue;
            };
            if s.track != pkt.track
                || (t.kind.is_video() && !temporal_allowed(pkt.video_meta, s.temporal))
            {
                continue;
            }
            let sent = if tap {
                audio_taps.try_tap_audio(e.downlink.peer, pkt)
            } else {
                egress.try_send(e, pkt, rewrite(e, s.reset))
            };
            if sent == SendOutcome::Queued {
                s.reset = false
            }
            if outcome != SendOutcome::Queued {
                outcome = sent
            }
        }
        outcome
    }

    /// Call at the ordered decoder configuration boundary, before new ingress.
    pub fn configure_layer(
        &mut self,
        key: TrackKey,
        layer: QualityLayer,
        epoch: u64,
    ) -> Result<()> {
        let cache = self
            .tracks
            .get_mut(key)
            .and_then(|t| t.cache(layer))
            .ok_or(RouterError::Missing)?;
        if !cache.configure(epoch) {
            return Err(RouterError::StaleEpoch);
        }
        Ok(())
    }
    pub fn request_keyframe(
        &mut self,
        key: TrackKey,
        layer: QualityLayer,
        now: Tick,
        effects: &mut dyn EffectSink,
    ) -> Result<bool> {
        let t = self.tracks.get_mut(key).ok_or(RouterError::Missing)?;
        let cache = t.cache(layer).ok_or(RouterError::InvalidMedia)?;
        if !cache.request_pli(now) {
            return Ok(false);
        }
        effects.emit(RouterEffect::RequestKeyframe {
            publisher: t.publisher,
            track: key,
            layer: Some(layer),
            kind: KeyframeDemand::Pli,
        });
        Ok(true)
    }

    /// Schedule an entire decodable prefix, or coalesce a PLI on cache miss,
    /// insufficient budget or queue refusal. Only public video has a GOP cache.
    pub fn catch_up(
        &mut self,
        link: DownlinkKey,
        now: Tick,
        budget: ReplayBudget,
        sink: &mut dyn ReplaySink,
        effects: &mut dyn EffectSink,
    ) -> Result<usize> {
        let p = self.peers.get_mut(link.peer).ok_or(RouterError::Missing)?;
        let s = p.links.get_mut(link).ok_or(RouterError::Missing)?;
        let key = s.track;
        let t = self.tracks.get_mut(key).ok_or(RouterError::Missing)?;
        let edge = t
            .snapshot
            .edges
            .iter()
            .find(|e| e.downlink == link)
            .copied()
            .ok_or(RouterError::Missing)?;
        let layer = edge.target_layer;
        if layer == QualityLayer::AudioOnly || t.scope.is_private() {
            return Err(RouterError::InvalidMedia);
        }
        let (room, publisher, kind, codec) = (t.room, t.publisher, t.kind, t.codec);
        let mut count = 0;
        let mut bytes = 0;
        let mut failed = false;
        if let Some(packets) = t.cache(layer).unwrap().replay(now, budget) {
            for c in packets {
                if !temporal_allowed(Some(c.meta), s.temporal) {
                    continue;
                }
                let pkt = IngressPacketRef {
                    room,
                    publisher,
                    track: key,
                    kind,
                    codec,
                    layer: Some(layer),
                    scope: &VoiceScope::Public,
                    scope_epoch: edge.scope_epoch,
                    header: c.header,
                    video_meta: Some(c.meta),
                    payload: c.payload(),
                    arrival: c.arrival,
                };
                if sink.schedule(
                    now.saturating_add_us(budget.offset(bytes)),
                    &edge,
                    &pkt,
                    rewrite(&edge, count == 0),
                ) != SendOutcome::Queued
                {
                    failed = true;
                    break;
                }
                count += 1;
                bytes += pkt.payload.len();
            }
            s.reset = failed;
        }
        if failed || count == 0 {
            self.request_keyframe(key, layer, now, effects)?;
        }
        Ok(count)
    }
}

pub trait ReplaySink {
    fn schedule(
        &mut self,
        deadline: Tick,
        edge: &ForwardEdge,
        packet: &IngressPacketRef<'_>,
        rewrite: PacketRewrite,
    ) -> SendOutcome;
}

fn rewrite(e: &ForwardEdge, reset_seq_anchor: bool) -> PacketRewrite {
    PacketRewrite {
        dst_pt: e.dst_pt,
        dst_ssrc: e.dst_ssrc,
        layer: e.target_layer,
        scope_epoch: e.scope_epoch,
        reset_seq_anchor,
    }
}

struct Media<'a> {
    kind: MediaKind,
    codec: CodecKind,
    layers: &'a [QualityLayer],
}
impl Media<'_> {
    fn audio(codec: CodecKind) -> Self {
        Self {
            kind: MediaKind::Audio,
            codec,
            layers: &[],
        }
    }
}

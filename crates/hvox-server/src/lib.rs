#![forbid(unsafe_code)]
//! Embeddable HVox signaling. Create a [HvoxServer], serve its router, and
//! retain epoch-bound [HvoxRoomHandle]s for trusted agent and moderation calls.
//! All control timestamps use Unix microseconds advanced by a monotonic clock.
mod actions;
mod api;
mod backend;
mod config;
mod mids;
mod rooms;
mod sfu_backend;
pub use sfu_backend::{LiveSfuBackend, TapStats};
mod whisper;
mod ws;

pub use backend::{InMemorySignalingMediaBackend, MediaBackend, MediaEffect};
pub use config::ServerConfig;
pub use hvox_proto;
use hvox_proto::{
    ActionProposal, ActionReceipt, JoinRoomRequest, JoinRoomResponse, ResumeTicketCodec, RoomEpoch,
    WhisperGrantSigner,
};
use rooms::Room;
pub use rooms::{CreateRoomRequest, RoomInfo};
use serde::Serialize;
use std::{
    collections::HashMap,
    hash::{BuildHasher, RandomState},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Invalid(&'static str),
    Forbidden(&'static str),
    Missing(&'static str),
    Conflict(&'static str),
    Busy,
}
impl Error {
    pub fn code(self) -> &'static str {
        match self {
            Self::Invalid(s) | Self::Forbidden(s) | Self::Missing(s) | Self::Conflict(s) => s,
            Self::Busy => "capacity_exceeded",
        }
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}
impl std::error::Error for Error {}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Serialize, Default)]
pub struct Metrics {
    pub active_rooms: usize,
    pub active_human_peers: usize,
    pub companion_count: usize,
    pub whisper_grants_issued: u64,
    pub whisper_grants_revoked: u64,
    pub proposals_pending: usize,
    pub proposals_approved: u64,
    pub uptime_ms: u64,
}

#[derive(Default)]
struct Counters {
    issued: AtomicU64,
    revoked: AtomicU64,
    approved: AtomicU64,
}

type Factory<B> = dyn Fn(&str, RoomEpoch) -> B + Send + Sync;
struct Inner<B> {
    config: ServerConfig,
    factory: Box<Factory<B>>,
    shards: Vec<Mutex<HashMap<String, Room<B>>>>,
    hash: RandomState,
    started: Instant,
    base_us: u64,
    next_epoch: AtomicU64,
    signer: WhisperGrantSigner,
    resume: ResumeTicketCodec,
    counters: Arc<Counters>,
}
pub struct HvoxServer<B = InMemorySignalingMediaBackend>(Arc<Inner<B>>);
impl<B> Clone for HvoxServer<B> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl HvoxServer {
    pub fn new(config: ServerConfig) -> Self {
        Self::with_backend(config, |id, _| InMemorySignalingMediaBackend::new(id))
    }
}
impl<B: MediaBackend> HvoxServer<B> {
    /// The factory runs once on room creation. Per-message calls use static dispatch.
    pub fn with_backend(
        config: ServerConfig,
        factory: impl Fn(&str, RoomEpoch) -> B + Send + Sync + 'static,
    ) -> Self {
        let base_us = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as u64;
        Self(Arc::new(Inner {
            shards: (0..config.workers.get())
                .map(|_| Mutex::new(HashMap::new()))
                .collect(),
            hash: RandomState::new(),
            started: Instant::now(),
            base_us,
            next_epoch: AtomicU64::new(base_us),
            signer: WhisperGrantSigner::new(&config.whisper_secret),
            resume: ResumeTicketCodec::new(&config.resume_secret),
            counters: Default::default(),
            config,
            factory: Box::new(factory),
        }))
    }
    pub fn config(&self) -> &ServerConfig {
        &self.0.config
    }
    pub fn now_us(&self) -> u64 {
        self.0.base_us + self.0.started.elapsed().as_micros() as u64
    }
    fn shard(&self, id: &str) -> MutexGuard<'_, HashMap<String, Room<B>>> {
        let i = self.0.hash.hash_one(id) as usize % self.0.shards.len();
        self.0.shards[i].lock().expect("room shard poisoned")
    }
    pub fn create_room(&self, req: CreateRoomRequest) -> Result<HvoxRoomHandle<B>> {
        let id = req.room_id.clone().unwrap_or_else(config::random_id);
        if id.is_empty()
            || id.len() > 128
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err(Error::Invalid("invalid_room_id"));
        }
        let mut shard = self.shard(&id);
        if shard.contains_key(&id) {
            return Err(Error::Conflict("room_exists"));
        }
        let epoch = RoomEpoch(self.0.next_epoch.fetch_add(1, Ordering::Relaxed));
        let room = Room::new(
            id.clone(),
            epoch,
            req,
            (self.0.factory)(&id, epoch),
            self.0.counters.clone(),
        )?;
        shard.insert(id.clone(), room);
        Ok(HvoxRoomHandle {
            server: self.clone(),
            id,
            epoch,
        })
    }
    pub fn room(&self, id: &str) -> Result<HvoxRoomHandle<B>> {
        let shard = self.shard(id);
        let room = shard.get(id).ok_or(Error::Missing("room_missing"))?;
        Ok(HvoxRoomHandle {
            server: self.clone(),
            id: id.to_owned(),
            epoch: room.epoch,
        })
    }
    pub fn metrics(&self) -> Metrics {
        let mut out = Metrics::default();
        for shard in &self.0.shards {
            let mut rooms = shard.lock().expect("room shard poisoned");
            out.active_rooms += rooms.len();
            for room in rooms.values_mut() {
                room.sweep(self.now_us());
                out.active_human_peers += room.peers.len();
                out.companion_count += room
                    .peers
                    .values()
                    .map(|p| p.summary.companion_count)
                    .sum::<usize>();
                out.proposals_pending += room.pending_actions();
            }
        }
        out.uptime_ms = self.0.started.elapsed().as_millis() as u64;
        out.whisper_grants_issued = self.0.counters.issued.load(Ordering::Relaxed);
        out.whisper_grants_revoked = self.0.counters.revoked.load(Ordering::Relaxed);
        out.proposals_approved = self.0.counters.approved.load(Ordering::Relaxed);
        out
    }
}

/// A stale handle cannot access, ban, or end a replacement room of the same name.
pub struct HvoxRoomHandle<B = InMemorySignalingMediaBackend> {
    server: HvoxServer<B>,
    id: String,
    epoch: RoomEpoch,
}
impl<B> Clone for HvoxRoomHandle<B> {
    fn clone(&self) -> Self {
        Self {
            server: self.server.clone(),
            id: self.id.clone(),
            epoch: self.epoch,
        }
    }
}

impl<B: MediaBackend> HvoxRoomHandle<B> {
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn epoch(&self) -> RoomEpoch {
        self.epoch
    }
    fn access<T>(&self, f: impl FnOnce(&mut Room<B>, u64) -> Result<T>) -> Result<T> {
        let mut shard = self.server.shard(&self.id);
        let room = shard
            .get_mut(&self.id)
            .filter(|r| r.epoch == self.epoch)
            .ok_or(Error::Missing("room_missing"))?;
        let now = self.server.now_us();
        room.sweep(now);
        f(room, now)
    }
    pub fn info(&self) -> Result<RoomInfo> {
        self.access(|r, _| Ok(r.info()))
    }
    pub fn join(&self, req: JoinRoomRequest) -> Result<JoinRoomResponse> {
        self.access(|r, now| r.join(&self.server.0, req, None, now))
    }

    /// Bind admission to an identity authenticated by the embedding application.
    /// Never pass a name or an unverified header as the identity.
    pub fn join_for_subject(
        &self,
        subject: &str,
        req: JoinRoomRequest,
    ) -> Result<JoinRoomResponse> {
        if subject.trim().is_empty() {
            return Err(Error::Invalid("invalid_subject"));
        }
        self.access(|r, now| r.join(&self.server.0, req, Some(subject), now))
    }
    pub fn ban_peer(&self, peer: &str) -> Result<()> {
        self.access(|r, _| r.ban(peer))
    }
    /// Trusted runtime only. Generation numbers increase on replacement.
    /// Times use the same microsecond clock as HvoxServer::now_us.
    pub fn register_companion_lease(
        &self,
        owner_peer_id: &str,
        agent_id: &str,
        generation: u64,
        lease_expires_at_us: u64,
    ) -> Result<()> {
        self.access(|r, now| {
            r.register_lease(
                owner_peer_id,
                agent_id,
                generation,
                lease_expires_at_us,
                now,
            )
        })
    }
    /// A delayed removal cannot cancel a newer generation.
    pub fn revoke_companion_lease(
        &self,
        owner_peer_id: &str,
        agent_id: &str,
        generation: u64,
    ) -> Result<()> {
        self.access(|r, _| r.revoke_lease(owner_peer_id, agent_id, generation))
    }
    pub fn register_public_mid(&self, peer: &str, mid: &str) -> Result<()> {
        self.access(|r, _| r.register_public_mid(peer, mid))
    }
    pub fn propose(&self, p: ActionProposal) -> Result<()> {
        self.access(|r, now| r.propose(p, now))
    }
    pub fn receipt(&self, id: &str) -> Result<Option<ActionReceipt>> {
        self.access(|r, _| r.receipt(id))
    }
    pub fn emit(&self, effect: MediaEffect) -> Result<()> {
        self.access(|r, now| r.emit(effect, now))
    }
    pub fn inspect_backend<T>(&self, f: impl FnOnce(&B) -> T) -> Result<T> {
        self.access(|r, _| Ok(f(&r.backend)))
    }
    pub fn end(&self) -> Result<()> {
        let mut shard = self.server.shard(&self.id);
        if !shard.get(&self.id).is_some_and(|r| r.epoch == self.epoch) {
            return Err(Error::Missing("room_missing"));
        }
        let mut room = shard.remove(&self.id).expect("checked epoch");
        drop(shard);
        room.shutdown();
        Ok(())
    }
}

/// Legacy names retained for embedders.
pub type FluxServer<B = InMemorySignalingMediaBackend> = HvoxServer<B>;
pub type FluxRoomHandle<B = InMemorySignalingMediaBackend> = HvoxRoomHandle<B>;

#[cfg(test)]
mod tests {
    use super::*;
    use hvox_proto::PROTOCOL_VERSION;

    #[test]
    fn fresh_server_rejects_prior_admission_with_same_secret() {
        let cfg = ServerConfig::default();
        let request = || CreateRoomRequest {
            room_id: Some("restart".into()),
            ..Default::default()
        };
        let mut join = JoinRoomRequest {
            protocol_version: PROTOCOL_VERSION,
            display_name: "Alice".into(),
            resume_ticket: None,
            passcode: None,
            companions: vec![],
        };
        let first = HvoxServer::new(cfg.clone())
            .create_room(request())
            .unwrap()
            .join(join.clone())
            .unwrap();
        let restarted = HvoxServer::new(cfg).create_room(request()).unwrap();
        assert!(restarted.epoch() > first.room_epoch);
        join.resume_ticket = Some(first.resume_ticket);
        assert!(restarted.join(join).is_err());
    }
}

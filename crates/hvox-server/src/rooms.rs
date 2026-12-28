use crate::{
    actions::Entry,
    config::{mac, random_id},
    whisper::{Lease, Scope},
    Counters, Error, Inner, MediaBackend, MediaEffect, Result,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hvox_proto::{
    sanitize_companions, EntityKind, HvoxServerMsg as Event, JoinRoomRequest, JoinRoomResponse,
    ParticipantSummary, ResumeTicketClaims, ResumeTicketKind, RoomEpoch, Tick, PROTOCOL_VERSION,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use subtle::ConstantTimeEq;
use tokio::sync::{mpsc, oneshot};

const SESSION_US: u64 = 60_000_000;
const RESUME_US: u64 = 86_400_000_000;
const MAX_ADMISSIONS: usize = 8192;
const MAX_PEERS: usize = 512;

#[derive(Default, Deserialize, Serialize)]
pub struct CreateRoomRequest {
    pub room_id: Option<String>,
    pub passcode: Option<String>,
    pub host_passcode: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RoomInfo {
    pub room_id: String,
    pub room_epoch: RoomEpoch,
    pub has_passcode: bool,
    pub has_host_passcode: bool,
    pub participant_count: usize,
}

struct Password {
    salt: [u8; 16],
    digest: [u8; 32],
}
impl Password {
    fn new(s: String) -> Result<Self> {
        if s.trim().is_empty() || s.len() > 256 {
            return Err(Error::Invalid("invalid_passcode"));
        }
        let salt = rand::random();
        Ok(Self {
            salt,
            digest: Self::hash(salt, &s),
        })
    }
    fn hash(salt: [u8; 16], s: &str) -> [u8; 32] {
        Sha256::new()
            .chain_update(salt)
            .chain_update(s.as_bytes())
            .finalize()
            .into()
    }
    fn matches(&self, s: &str) -> bool {
        self.digest.ct_eq(&Self::hash(self.salt, s)).into()
    }
}

struct Admission {
    expires: u64,
    banned: bool,
}
struct Pending {
    subject: String,
    summary: ParticipantSummary,
    expires: u64,
    tag: String,
}
// Only roster events can take the shared path. Private events retain their
// typed authorization context until the last check at socket egress.
pub(crate) enum Outbound {
    Broadcast(Arc<str>),
    Direct(Box<Event>),
}

pub(crate) struct Peer {
    pub summary: ParticipantSummary,
    subject: String,
    tx: mpsc::Sender<Outbound>,
    close: Option<oneshot::Sender<()>>,
    pub public_mids: HashSet<String>,
    pub private_mids: HashSet<String>,
    pub leases: HashMap<String, Lease>,
    pub scope: Option<Scope>,
}
impl Peer {
    pub fn send(&mut self, event: Event) -> Result<()> {
        self.enqueue(Outbound::Direct(Box::new(event)))
    }
    fn enqueue(&mut self, event: Outbound) -> Result<()> {
        // Never block an entire room on a slow socket. A dropped close sender
        // also wakes the writer if the room ends or the subject is banned.
        self.tx.try_send(event).map_err(|_| {
            self.close.take();
            Error::Busy
        })
    }
    pub fn has_badge(&self, id: &str) -> bool {
        self.summary
            .companions
            .iter()
            .any(|a| a.active && a.agent_id == id)
    }
}
pub(crate) struct Room<B> {
    pub id: String,
    pub epoch: RoomEpoch,
    pass: Option<Password>,
    host: Option<Password>,
    admissions: HashMap<String, Admission>,
    pending: HashMap<String, Pending>,
    pub peers: HashMap<String, Peer>,
    pub backend: B,
    pub actions: HashMap<String, Entry>,
    pub next_scope: u64,
    next_sweep_us: u64,
    pub counters: Arc<Counters>,
}
impl<B: MediaBackend> Room<B> {
    pub fn new(
        id: String,
        epoch: RoomEpoch,
        req: CreateRoomRequest,
        backend: B,
        counters: Arc<Counters>,
    ) -> Result<Self> {
        Ok(Self {
            id,
            epoch,
            backend,
            counters,
            pass: req.passcode.map(Password::new).transpose()?,
            host: req.host_passcode.map(Password::new).transpose()?,
            admissions: HashMap::new(),
            pending: HashMap::new(),
            peers: HashMap::new(),
            actions: HashMap::new(),
            next_scope: 0,
            next_sweep_us: u64::MAX,
        })
    }
    pub fn info(&self) -> RoomInfo {
        RoomInfo {
            room_id: self.id.clone(),
            room_epoch: self.epoch,
            has_passcode: self.pass.is_some(),
            has_host_passcode: self.host.is_some(),
            participant_count: self.peers.len(),
        }
    }
    pub fn authorize_host(&self, pass: &str) -> Result<()> {
        if self.host.as_ref().is_some_and(|h| h.matches(pass)) {
            Ok(())
        } else {
            Err(Error::Forbidden("host_required"))
        }
    }
    pub fn join(
        &mut self,
        s: &Inner<B>,
        req: JoinRoomRequest,
        authenticated: Option<&str>,
        now: u64,
    ) -> Result<JoinRoomResponse> {
        if req.protocol_version != PROTOCOL_VERSION {
            return Err(Error::Invalid("protocol_version"));
        }
        let name = req.display_name.trim();
        if name.is_empty() || name.chars().count() > 96 || name.chars().any(char::is_control) {
            return Err(Error::Invalid("invalid_display_name"));
        }
        let fingerprint = authenticated.map(|subject| {
            URL_SAFE_NO_PAD.encode(mac(
                &s.config.session_secret,
                format!("fluxrtc.subject.v1:{}:{}:{subject}", self.id, self.epoch.0).as_bytes(),
            ))
        });
        // A supplied capability must authenticate even on an open room. Never
        // downgrade a rejected resume to an independent anonymous admission.
        // Session and subject domains retain their original v1 wire identifiers.
        let subject = if let Some(token) = req.resume_ticket {
            let claims = s
                .resume
                .decode_and_verify(
                    ResumeTicketKind::AdmittedSession,
                    &token,
                    &self.id,
                    self.epoch,
                    Tick(now),
                )
                .map_err(|_| Error::Forbidden("invalid_resume_ticket"))?;
            let admission = self
                .admissions
                .get(&claims.subject_fingerprint)
                .ok_or(Error::Forbidden("not_admitted"))?;
            if fingerprint
                .as_ref()
                .is_some_and(|fp| fp != &claims.subject_fingerprint)
            {
                return Err(Error::Forbidden("wrong_subject"));
            }
            if admission.banned {
                return Err(Error::Forbidden("banned"));
            }
            if claims.issued_at_us > now
                || claims.expires_at_us <= now
                || claims.expires_at_us > admission.expires
            {
                return Err(Error::Forbidden("invalid_resume_ticket"));
            }
            claims.subject_fingerprint
        } else {
            if self
                .pass
                .as_ref()
                .is_some_and(|p| !p.matches(req.passcode.as_deref().unwrap_or("")))
            {
                return Err(Error::Forbidden("invalid_passcode"));
            }
            let subject = fingerprint.unwrap_or_else(random_id);
            match self.admissions.get(&subject) {
                Some(a) if a.banned => return Err(Error::Forbidden("banned")),
                None if self.admissions.len() >= MAX_ADMISSIONS => return Err(Error::Busy),
                _ => subject,
            }
        };
        if self.pending.len() + self.peers.len() >= MAX_PEERS {
            return Err(Error::Busy);
        }
        let expires = now + RESUME_US;
        let resume_ticket = s
            .resume
            .encode(
                ResumeTicketKind::AdmittedSession,
                &ResumeTicketClaims {
                    room_id: self.id.clone(),
                    room_epoch: self.epoch,
                    subject_fingerprint: subject.clone(),
                    display_name: name.into(),
                    issued_at_us: now,
                    expires_at_us: expires,
                },
            )
            .map_err(|_| Error::Invalid("ticket_encoding"))?;
        let peer_id = random_id();
        let companions = sanitize_companions(&req.companions);
        let summary = ParticipantSummary {
            peer_id: peer_id.clone(),
            display_name: name.into(),
            entity: EntityKind::Human,
            audio_muted: true,
            video_muted: true,
            screen_sharing: false,
            companion_count: companions.len(),
            companions,
        };
        let tag = URL_SAFE_NO_PAD.encode(mac(
            &s.config.session_secret,
            format!(
                "fluxrtc.session.v1:{}:{}:{subject}:{peer_id}:{now}",
                self.id, self.epoch.0
            )
            .as_bytes(),
        ));
        let session_ticket = format!("{}.{peer_id}.{tag}", self.id);
        self.admissions.insert(
            subject.clone(),
            Admission {
                expires,
                banned: false,
            },
        );
        self.schedule_sweep(now + SESSION_US);
        self.pending.insert(
            peer_id.clone(),
            Pending {
                subject,
                summary,
                expires: now + SESSION_US,
                tag,
            },
        );
        Ok(JoinRoomResponse {
            protocol_version: PROTOCOL_VERSION,
            room_id: self.id.clone(),
            room_epoch: self.epoch,
            session_ticket,
            resume_ticket,
            ws_url: s
                .config
                .ws_url
                .clone()
                .unwrap_or_else(|| format!("ws://{}/api/v1/ws", s.config.listen)),
            ice_servers: s.config.ice_servers(&peer_id, now),
            peer_id,
        })
    }
    pub fn connect(
        &mut self,
        id: &str,
        tag: &str,
        tx: mpsc::Sender<Outbound>,
        close: oneshot::Sender<()>,
    ) -> Result<()> {
        let invalid = Error::Forbidden("invalid_session");
        let pending = self.pending.get(id).ok_or(invalid)?;
        if !bool::from(pending.tag.as_bytes().ct_eq(tag.as_bytes()))
            || !self
                .admissions
                .get(&pending.subject)
                .is_some_and(|a| !a.banned)
        {
            return Err(invalid);
        }
        let p = self.pending.remove(id).ok_or(invalid)?;
        let mut peer = Peer {
            summary: p.summary,
            subject: p.subject,
            tx,
            close: Some(close),
            public_mids: HashSet::new(),
            private_mids: HashSet::new(),
            leases: HashMap::new(),
            scope: None,
        };
        let participants = self
            .peers
            .values()
            .map(|p| p.summary.clone())
            .chain(std::iter::once(peer.summary.clone()))
            .collect();
        peer.send(Event::Welcome {
            protocol_version: PROTOCOL_VERSION,
            room_id: self.id.clone(),
            room_epoch: self.epoch,
            self_peer_id: id.into(),
            participants,
        })?;
        self.backend.joined(&peer.summary)?;
        self.broadcast(Event::PeerJoined {
            participant: peer.summary.clone(),
        });
        self.peers.insert(id.to_owned(), peer);
        Ok(())
    }
    pub fn peer(&mut self, id: &str) -> Result<&mut Peer> {
        self.peers.get_mut(id).ok_or(Error::Missing("peer_missing"))
    }
    pub fn broadcast(&mut self, event: Event) {
        if self.peers.is_empty()
            || !matches!(
                event,
                Event::PeerJoined { .. }
                    | Event::PeerMediaUpdated { .. }
                    | Event::PeerLeft { .. }
                    | Event::CompanionsUpdated { .. }
            )
        {
            return;
        }
        let json: Arc<str> = serde_json::to_string(&event)
            .expect("serializable roster event")
            .into();
        for p in self.peers.values_mut() {
            let _ = p.enqueue(Outbound::Broadcast(Arc::clone(&json)));
        }
    }
    pub fn emit(&mut self, effect: MediaEffect, now: u64) -> Result<()> {
        match effect {
            MediaEffect::Signal { peer_id, message } => {
                if let Event::SdpOffer { sdp } | Event::SdpAnswer { sdp } = &message {
                    self.register_sdp(&peer_id, sdp)?;
                }
                let peer = self.peer(&peer_id)?;
                if let Event::AgentEarPieceText {
                    agent_id,
                    scope_epoch,
                    ..
                } = &message
                {
                    peer.authorize_earpiece(agent_id, *scope_epoch, now)?;
                }
                peer.send(message)
            }
            MediaEffect::RetirePrivateMid { peer_id, mid } => {
                if self
                    .peer(&peer_id)?
                    .scope
                    .as_ref()
                    .is_some_and(|s| s.mid() == mid)
                {
                    self.revoke(&peer_id);
                }
                Ok(())
            }
            MediaEffect::Demand(notice) => {
                if notice.room_id != self.id {
                    return Err(Error::Invalid("wrong_room"));
                }
                self.peer(&notice.publisher_id)?
                    .send(Event::LayerDemand { notice })
            }
        }
    }
    pub fn disconnect(&mut self, id: &str) {
        if !self.peers.contains_key(id) {
            return;
        }
        self.revoke(id);
        self.expire_owner(id);
        self.peers.remove(id);
        self.backend.left(id);
        self.broadcast(Event::PeerLeft { peer_id: id.into() });
    }
    pub fn ban(&mut self, id: &str) -> Result<()> {
        let subject = self
            .peers
            .get(id)
            .map(|p| &p.subject)
            .or_else(|| self.pending.get(id).map(|p| &p.subject))
            .ok_or(Error::Missing("peer_missing"))?
            .clone();
        // A room ban survives even the original admission's expiry.
        self.admissions.insert(
            subject.clone(),
            Admission {
                expires: u64::MAX,
                banned: true,
            },
        );
        self.pending.retain(|_, p| p.subject != subject);
        let ids: Vec<_> = self
            .peers
            .iter()
            .filter(|(_, p)| p.subject == subject)
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            self.disconnect(&id);
        }
        Ok(())
    }
    pub fn schedule_sweep(&mut self, deadline: u64) {
        self.next_sweep_us = self.next_sweep_us.min(deadline);
    }

    // Every access checks the clock. Scan the room only when the earliest
    // lease is due, regardless of how many sockets are driving it.
    pub fn sweep(&mut self, now: u64) {
        if now < self.next_sweep_us {
            return;
        }
        self.pending.retain(|_, p| p.expires > now);
        self.admissions.retain(|_, a| a.expires > now);
        self.expire_actions(now);
        self.expire_scopes(now);
        self.next_sweep_us = self
            .pending
            .values()
            .map(|p| p.expires)
            .chain(self.admissions.values().map(|a| a.expires))
            .chain(self.actions.values().filter_map(Entry::deadline))
            .chain(
                self.peers
                    .values()
                    .filter_map(|p| p.scope.as_ref().map(Scope::deadline)),
            )
            .min()
            .unwrap_or(u64::MAX);
    }
    pub fn shutdown(&mut self) {
        for id in self.peers.keys().cloned().collect::<Vec<_>>() {
            self.disconnect(&id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn identical_passcodes_have_independent_salts() {
        let a = Password::new("1234".into()).unwrap();
        let b = Password::new("1234".into()).unwrap();
        assert_ne!(a.digest, b.digest);
        assert!(a.matches("1234"));
        assert!(!a.matches("123"));
        assert!(Password::new(String::new()).is_err());
    }
}

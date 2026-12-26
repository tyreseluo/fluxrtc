use crate::{rooms::Room, Error, MediaBackend, Result};
use fluxrtc_proto::{
    FluxServerMsg as Event, ScopeEpoch, SignedWhisperGrant, Tick, WhisperGrantClaims,
    WhisperGrantSigner, MAX_COMPANION_AGENTS_PER_OWNER,
};
use std::sync::atomic::Ordering;

const MAX_MIDS: usize = 128;
const MAX_TTL_MS: u32 = 60_000;
pub(crate) struct Scope {
    claims: WhisperGrantClaims,
    active: bool,
}

impl Scope {
    pub fn deadline(&self) -> u64 {
        self.claims.expires_at_us
    }
}

fn valid_mid(mid: &str) -> bool {
    !mid.is_empty() && mid.len() <= 64 && mid.bytes().all(|b| b.is_ascii_graphic())
}

impl<B: MediaBackend> Room<B> {
    pub fn register_sdp(&mut self, id: &str, sdp: &str) -> Result<()> {
        let mids: Vec<_> = sdp
            .lines()
            .filter_map(|l| l.trim().strip_prefix("a=mid:").map(str::trim))
            .take(MAX_MIDS + 1)
            .collect();
        self.add_public_mids(id, &mids)
    }

    // MIDs are local to the publishing peer connection. Never recycle a
    // previously private MID as public, even after a grant has been revoked.
    pub fn add_public_mids(&mut self, id: &str, mids: &[&str]) -> Result<()> {
        let peer = self.peer(id)?;
        if mids.len() > MAX_MIDS
            || mids
                .iter()
                .any(|mid| !valid_mid(mid) || peer.private_mids.contains(*mid))
        {
            return Err(Error::Invalid("invalid_public_mid"));
        }
        let new = mids
            .iter()
            .filter(|mid| !peer.public_mids.contains(**mid))
            .count();
        if peer.public_mids.len() + new > MAX_MIDS {
            return Err(Error::Busy);
        }
        peer.public_mids.extend(mids.iter().map(|m| m.to_string()));
        Ok(())
    }

    pub fn request(
        &mut self,
        id: &str,
        mid: String,
        targets: Vec<String>,
        ttl: u32,
        signer: &WhisperGrantSigner,
        now: u64,
    ) -> Result<()> {
        let peer = self.peer(id)?;
        if !valid_mid(&mid) || peer.public_mids.contains(&mid) {
            return Err(Error::Invalid("dedicated_mid_required"));
        }
        if !peer.private_mids.contains(&mid) && peer.private_mids.len() >= MAX_MIDS {
            return Err(Error::Busy);
        }
        if targets.is_empty()
            || targets.len() > MAX_COMPANION_AGENTS_PER_OWNER
            || targets
                .iter()
                .enumerate()
                .any(|(i, t)| !peer.has_agent(t) || targets[..i].contains(t))
        {
            return Err(Error::Forbidden("invalid_whisper_targets"));
        }
        if ttl == 0 {
            return Err(Error::Invalid("invalid_ttl"));
        }
        self.next_scope = self.next_scope.checked_add(1).ok_or(Error::Busy)?;
        let scope_epoch = ScopeEpoch(self.next_scope);
        let expires_at_us = now + u64::from(ttl.min(MAX_TTL_MS)) * 1000;
        let claims = WhisperGrantClaims {
            room_id: self.id.clone(),
            room_epoch: self.epoch,
            owner_peer_id: id.into(),
            dedicated_mid: mid.clone(),
            scope_epoch,
            target_agent_ids: targets,
            issued_at_us: now,
            expires_at_us,
        };
        let grant = signer
            .issue(&claims)
            .map_err(|_| Error::Invalid("invalid_grant"))?;
        self.revoke(id);
        self.schedule_sweep(expires_at_us);
        let peer = self.peer(id)?;
        peer.private_mids.insert(mid.clone());
        peer.scope = Some(Scope {
            claims,
            active: false,
        });
        peer.send(Event::WhisperGrantIssued {
            dedicated_mid: mid,
            scope_epoch,
            expires_at_us,
            grant,
        })?;
        self.counters.issued.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub fn activate(
        &mut self,
        id: &str,
        mid: &str,
        grant: &SignedWhisperGrant,
        signer: &WhisperGrantSigner,
        now: u64,
    ) -> Result<()> {
        let verified = signer
            .verify(grant, &self.id, self.epoch, id, mid, Tick(now))
            .map_err(|_| Error::Forbidden("invalid_grant"))?;
        let scope = self
            .peers
            .get_mut(id)
            .and_then(|p| p.scope.as_mut())
            .filter(|scope| &scope.claims == verified.claims())
            .ok_or(Error::Forbidden("scope_revoked"))?;
        if !scope.active {
            self.backend.activate(verified)?;
            scope.active = true;
        }
        Ok(())
    }
    pub fn revoke_epoch(&mut self, id: &str, epoch: ScopeEpoch) -> Result<()> {
        if self.peer(id)?.scope.as_ref().map(|s| s.claims.scope_epoch) != Some(epoch) {
            return Err(Error::Forbidden("scope_revoked"));
        }
        self.revoke(id);
        Ok(())
    }
    pub fn revoke(&mut self, id: &str) {
        if let Some(peer) = self.peers.get_mut(id) {
            if let Some(scope) = peer.scope.take() {
                let scope_epoch = scope.claims.scope_epoch;
                self.backend.revoke(id, scope_epoch);
                self.counters.revoked.fetch_add(1, Ordering::Relaxed);
                let _ = peer.send(Event::WhisperScopeRevoked { scope_epoch });
            }
        }
    }
    pub fn expire_scopes(&mut self, now: u64) {
        let ids: Vec<_> = self
            .peers
            .iter()
            .filter(|(_, p)| {
                p.scope.as_ref().is_some_and(|s| {
                    now >= s.claims.expires_at_us
                        || s.claims.target_agent_ids.iter().any(|t| !p.has_agent(t))
                })
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            self.revoke(&id);
        }
    }
}

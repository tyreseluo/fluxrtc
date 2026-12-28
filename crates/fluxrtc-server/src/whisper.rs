use crate::{
    rooms::{Peer, Room},
    Error, MediaBackend, Result,
};
use fluxrtc_proto::{
    FluxServerMsg as Event, ScopeEpoch, SignedWhisperGrant, Tick, WhisperGrantClaims,
    WhisperGrantSigner, MAX_AGENT_ID_CHARS, MAX_COMPANION_AGENTS_PER_OWNER,
};
use std::sync::atomic::Ordering;

pub(crate) struct Lease {
    generation: u64,
    expires: u64,
}
const MAX_TTL_MS: u32 = 60_000;
const HOST_LEASE_US: u64 = 3_600_000_000;
pub(crate) struct Scope {
    claims: WhisperGrantClaims,
    // Same order as the signed target_agent_ids. Only the server creates these bindings.
    generations: Vec<u64>,
    active: bool,
}

impl Scope {
    pub fn mid(&self) -> &str {
        &self.claims.dedicated_mid
    }
    pub fn deadline(&self) -> u64 {
        self.claims.expires_at_us
    }
}

impl Peer {
    fn lease(&self, agent: &str, now: u64) -> Option<&Lease> {
        self.leases
            .get(agent)
            .filter(|l| l.expires >= now && self.has_badge(agent))
    }
    fn scope_valid(&self, scope: &Scope, now: u64) -> bool {
        let claims = &scope.claims;
        claims.owner_peer_id == self.summary.peer_id
            && now < claims.expires_at_us
            && claims.target_agent_ids.len() == scope.generations.len()
            && claims
                .target_agent_ids
                .iter()
                .zip(&scope.generations)
                .all(|(id, generation)| {
                    self.lease(id, now)
                        .is_some_and(|l| l.generation == *generation)
                })
    }
    pub fn authorize_earpiece(&self, agent: &str, epoch: ScopeEpoch, now: u64) -> Result<()> {
        if self.scope.as_ref().is_some_and(|s| {
            s.active
                && s.claims.scope_epoch == epoch
                && s.claims.target_agent_ids.iter().any(|id| id == agent)
                && self.scope_valid(s, now)
        }) {
            Ok(())
        } else {
            Err(Error::Forbidden("earpiece_scope_denied"))
        }
    }
    fn targets(&self, agent: &str) -> bool {
        self.scope
            .as_ref()
            .is_some_and(|s| s.claims.target_agent_ids.iter().any(|id| id == agent))
    }
}

impl<B: MediaBackend> Room<B> {
    /// Host registration creates time-limited leases. Badges are still required
    /// separately when requesting or activating a private scope.
    pub fn register_companions(&mut self, owner: &str, ids: &[String], now: u64) -> Result<()> {
        if ids.is_empty() || ids.len() > MAX_COMPANION_AGENTS_PER_OWNER {
            return Err(Error::Invalid("invalid_agents"));
        }
        let peer = self.peer(owner)?;
        let mut generations = Vec::with_capacity(ids.len());
        for (i, id) in ids.iter().enumerate() {
            if !valid_agent_id(id) || ids[..i].contains(id) {
                return Err(Error::Invalid("invalid_agents"));
            }
            generations.push(
                peer.leases
                    .get(id)
                    .map_or(Some(1), |l| l.generation.checked_add(1))
                    .ok_or(Error::Busy)?,
            );
        }
        let until = now.saturating_add(HOST_LEASE_US);
        for (agent, generation) in ids.iter().zip(generations) {
            self.register_lease(owner, agent, generation, until, now)?;
        }
        Ok(())
    }
    pub fn register_lease(
        &mut self,
        owner: &str,
        agent: &str,
        generation: u64,
        expires: u64,
        now: u64,
    ) -> Result<()> {
        if !valid_agent_id(agent) || expires < now {
            return Err(Error::Invalid("invalid_lease"));
        }
        let peer = self.peer(owner)?;
        if let Some(old) = peer.leases.get(agent) {
            if generation < old.generation
                || (generation == old.generation && (old.expires < now || expires < old.expires))
            {
                return Err(Error::Conflict("stale_generation"));
            }
            if (generation != old.generation || expires != old.expires) && peer.targets(agent) {
                self.revoke(owner);
            }
        }
        self.backend
            .lease(owner, agent, generation, Some(expires))?;
        self.peer(owner)?.leases.insert(
            agent.into(),
            Lease {
                generation,
                expires,
            },
        );
        Ok(())
    }

    pub fn revoke_lease(&mut self, owner: &str, agent: &str, generation: u64) -> Result<()> {
        let peer = self.peer(owner)?;
        let lease = peer
            .leases
            .get_mut(agent)
            .filter(|l| l.generation == generation)
            .ok_or(Error::Conflict("stale_generation"))?;
        // Keep the generation watermark so a delayed registration cannot resurrect it.
        lease.expires = 0;
        if peer.targets(agent) {
            self.revoke(owner);
        }
        self.backend.lease(owner, agent, generation, None)
    }

    pub fn request(
        &mut self,
        id: &str,
        msg: fluxrtc_proto::FluxClientMsg,
        signer: &WhisperGrantSigner,
        now: u64,
    ) -> Result<()> {
        let fluxrtc_proto::FluxClientMsg::RequestWhisperGrant {
            request_id,
            dedicated_mid: mid,
            target_agent_ids: targets,
            ttl_ms: ttl,
        } = msg
        else {
            return Err(Error::Invalid("invalid_grant_request"));
        };
        let peer = self.peer(id)?;
        if ttl == 0 {
            return Err(Error::Invalid("invalid_ttl"));
        }
        let invalid = Error::Forbidden("invalid_whisper_targets");
        if targets.is_empty() || targets.len() > MAX_COMPANION_AGENTS_PER_OWNER {
            return Err(invalid);
        }
        let mut expires_at_us = now + u64::from(ttl.min(MAX_TTL_MS)) * 1000;
        let mut generations = Vec::with_capacity(targets.len());
        for (i, agent) in targets.iter().enumerate() {
            if targets[..i].contains(agent) {
                return Err(invalid);
            }
            let lease = peer.lease(agent, now).ok_or(invalid)?;
            // Even an adapter checking only the signed deadline must stop
            // forwarding by the earliest target's lease expiry.
            expires_at_us = expires_at_us.min(lease.expires);
            generations.push(lease.generation);
        }
        self.reserve_private_mid(id, &mid)?;
        self.next_scope = self.next_scope.checked_add(1).ok_or(Error::Busy)?;
        let scope_epoch = ScopeEpoch(self.next_scope);
        let claims = WhisperGrantClaims {
            request_id,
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
        peer.scope = Some(Scope {
            claims,
            generations,
            active: false,
        });
        peer.send(Event::WhisperGrantIssued {
            request_id,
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
        request_id: u64,
        mid: &str,
        grant: &SignedWhisperGrant,
        signer: &WhisperGrantSigner,
        now: u64,
    ) -> Result<()> {
        let verified = signer
            .verify(grant, &self.id, self.epoch, id, mid, Tick(now))
            .map_err(|_| Error::Forbidden("invalid_grant"))?;
        if verified.claims().request_id != request_id {
            return Err(Error::Forbidden("invalid_grant"));
        }
        let scope_epoch = verified.claims().scope_epoch;
        let peer = self
            .peers
            .get_mut(id)
            .ok_or(Error::Missing("peer_missing"))?;
        let scope = peer
            .scope
            .as_ref()
            .filter(|s| &s.claims == verified.claims() && peer.scope_valid(s, now))
            .ok_or(Error::Forbidden("scope_revoked"))?;
        self.backend.activate(verified, &scope.generations)?;
        peer.scope.as_mut().expect("checked scope").active = true;
        peer.send(Event::WhisperTrackActivated {
            request_id,
            dedicated_mid: mid.into(),
            scope_epoch,
        })?;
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
            .filter(|(_, p)| p.scope.as_ref().is_some_and(|s| !p.scope_valid(s, now)))
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            self.revoke(&id);
        }
    }
}

fn valid_agent_id(agent: &str) -> bool {
    !agent.is_empty()
        && agent.trim() == agent
        && !agent.chars().any(char::is_control)
        && agent.chars().count() <= MAX_AGENT_ID_CHARS
}

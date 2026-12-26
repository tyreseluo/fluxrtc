//! The server clock determines expiry. Never trust a client-supplied decision
//! timestamp to extend a lease. Keep terminal receipts for the room lifetime.
use crate::{config::random_id, rooms::Room, Error, MediaBackend, Result};
use fluxrtc_proto::{
    ActionApprovalDecision, ActionProposal, ActionProposalStatus as Status, ActionReceipt,
    FluxServerMsg as Event,
};
use std::sync::atomic::Ordering;

const MAX_PROPOSALS: usize = 1024;
pub(crate) struct Entry {
    proposal: ActionProposal,
    receipt: Option<ActionReceipt>,
}

impl Entry {
    pub fn deadline(&self) -> Option<u64> {
        self.receipt
            .is_none()
            .then_some(self.proposal.expires_at_us)
    }
}

impl<B: MediaBackend> Room<B> {
    pub fn pending_actions(&self) -> usize {
        self.actions
            .values()
            .filter(|a| a.receipt.is_none())
            .count()
    }
    pub fn receipt(&self, id: &str) -> Result<Option<ActionReceipt>> {
        self.actions
            .get(id)
            .map(|a| a.receipt.clone())
            .ok_or(Error::Missing("proposal_missing"))
    }
    pub fn propose(&mut self, p: ActionProposal, now: u64) -> Result<()> {
        if p.room_id != self.id
            || p.proposal_id.trim().is_empty()
            || p.status != Status::Pending
            || p.expires_at_us <= now
            || p.payload_sha256 != ActionProposal::compute_payload_sha256(&p.payload_json)
            || serde_json::from_str::<serde_json::Value>(&p.payload_json).is_err()
        {
            return Err(Error::Invalid("invalid_proposal"));
        }
        if !self.peer(&p.owner_peer_id)?.has_badge(&p.agent_id) {
            return Err(Error::Forbidden("agent_not_active"));
        }
        if let Some(entry) = self.actions.get(&p.proposal_id) {
            let old = &entry.proposal;
            if old.status == Status::Approved
                || p.version <= old.version
                || old.owner_peer_id != p.owner_peer_id
                || old.agent_id != p.agent_id
            {
                return Err(Error::Conflict("proposal_exists"));
            }
        } else if self.actions.len() >= MAX_PROPOSALS {
            return Err(Error::Busy);
        }
        self.peer(&p.owner_peer_id)?.send(Event::ActionProposed {
            proposal: p.clone(),
        })?;
        self.schedule_sweep(p.expires_at_us);
        self.backend.proposed(&p);
        self.actions.insert(
            p.proposal_id.clone(),
            Entry {
                proposal: p,
                receipt: None,
            },
        );
        Ok(())
    }

    pub fn decide(&mut self, id: &str, d: ActionApprovalDecision) -> Result<()> {
        let entry = self
            .actions
            .get(&d.proposal_id)
            .ok_or(Error::Missing("proposal_missing"))?;
        let p = &entry.proposal;
        if p.owner_peer_id != id || d.approver_peer_id != id || d.room_id != self.id {
            return Err(Error::Forbidden("not_owner"));
        }
        if d.expected_version != p.version || d.expected_payload_sha256 != p.payload_sha256 {
            return Err(Error::Conflict("proposal_mismatch"));
        }
        if let Some(receipt) = entry.receipt.clone() {
            return self.peer(id)?.send(Event::ActionFinalized { receipt });
        }
        if d.decided_at_us >= p.expires_at_us {
            return Err(Error::Invalid("invalid_decision_time"));
        }
        self.finalize(
            &d.proposal_id,
            if d.approved {
                Status::Approved
            } else {
                Status::Dismissed
            },
        );
        Ok(())
    }

    fn finalize(&mut self, id: &str, status: Status) {
        let Some(entry) = self.actions.get_mut(id) else {
            return;
        };
        if entry.receipt.is_some() {
            return;
        }
        let dispatch_id = (status == Status::Approved).then(|| {
            self.counters.approved.fetch_add(1, Ordering::Relaxed);
            random_id()
        });
        let receipt = ActionReceipt {
            proposal_id: id.into(),
            version: entry.proposal.version,
            status,
            dispatch_id,
        };
        entry.proposal.status = status;
        entry.receipt = Some(receipt.clone());
        self.backend.finalized(&entry.proposal, &receipt);
        if let Some(owner) = self.peers.get_mut(&entry.proposal.owner_peer_id) {
            let _ = owner.send(Event::ActionFinalized { receipt });
        }
    }
    fn expire_where(&mut self, test: impl Fn(&Self, &ActionProposal) -> bool) {
        let ids: Vec<_> = self
            .actions
            .iter()
            .filter(|(_, a)| a.receipt.is_none() && test(self, &a.proposal))
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            self.finalize(&id, Status::Expired);
        }
    }
    pub fn expire_owner(&mut self, id: &str) {
        self.expire_where(|_, p| p.owner_peer_id == id);
    }
    pub fn expire_actions(&mut self, now: u64) {
        self.expire_where(|room, p| {
            p.expires_at_us <= now
                || !room
                    .peers
                    .get(&p.owner_peer_id)
                    .is_some_and(|owner| owner.has_badge(&p.agent_id))
        });
    }
}

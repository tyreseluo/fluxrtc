//! One control-plane ledger per trusted (room, owner, agent). Never place
//! the gate or dispatch sink in a model's input context.
use fluxrtc_proto::{
    ActionApprovalDecision, ActionProposal, ActionProposalStatus as Status, ActionReceipt,
    FluxClientMsg, Tick,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
};

/// Untrusted model output. No authority, digest, TTL or version fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionDraft {
    pub proposal_id: String,
    pub title: String,
    pub summary: String,
    pub action_kind: String,
    pub payload_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateError {
    InvalidDraft,
    UnknownProposal,
    WrongRoom,
    Unauthorized,
    WrongVersion,
    WrongDigest,
    Expired,
    Conflict,
    Busy,
    VersionExhausted,
    InvalidMessage,
    Dispatch(String),
}

/// The host routes only allow-listed action kinds. Use (room,owner,id,version)
/// as the durable idempotency key across restarts. The gate is in-memory.
pub trait ActionDispatchSink: Send + Sync {
    fn dispatch(&self, approved: &ActionProposal) -> Result<String, String>;
}
impl<F> ActionDispatchSink for F
where
    F: Fn(&ActionProposal) -> Result<String, String> + Send + Sync,
{
    fn dispatch(&self, approved: &ActionProposal) -> Result<String, String> {
        self(approved)
    }
}

#[derive(Clone)]
struct Entry {
    proposal: ActionProposal,
    dispatch: Arc<OnceLock<Result<String, String>>>,
}
impl Entry {
    fn expire(&mut self, now: Tick) {
        if self.proposal.status == Status::Pending && now.0 >= self.proposal.expires_at_us {
            self.proposal.status = Status::Expired;
        }
    }
}

pub struct ActionGate<S> {
    room: String,
    owner: String,
    agent: String,
    sink: S,
    ledger: Mutex<HashMap<String, Entry>>,
}
impl<S: ActionDispatchSink> ActionGate<S> {
    pub fn new(
        room: impl Into<String>,
        owner: impl Into<String>,
        agent: impl Into<String>,
        sink: S,
    ) -> Self {
        Self {
            room: room.into(),
            owner: owner.into(),
            agent: agent.into(),
            sink,
            ledger: Default::default(),
        }
    }

    /// The expiry is host policy. Any change to what is displayed or executed
    /// (including the expiry) requires a fresh version and human decision.
    pub fn propose(
        &self,
        draft: ActionDraft,
        expires_at: Tick,
        now: Tick,
    ) -> Result<ActionProposal, GateError> {
        if expires_at <= now {
            return Err(GateError::Expired);
        }
        if self.room.trim().is_empty()
            || self.owner.trim().is_empty()
            || self.agent.trim().is_empty()
            || draft.proposal_id.trim().is_empty()
            || draft.action_kind.trim().is_empty()
            || draft.title.trim().is_empty()
            || draft.payload_json.len() > 65_536
            || serde_json::from_str::<serde_json::Value>(&draft.payload_json).is_err()
        {
            return Err(GateError::InvalidDraft);
        }
        let mut proposal = ActionProposal {
            room_id: self.room.clone(),
            owner_peer_id: self.owner.clone(),
            agent_id: self.agent.clone(),
            proposal_id: draft.proposal_id,
            version: 1,
            title: draft.title,
            summary: draft.summary,
            action_kind: draft.action_kind,
            payload_sha256: ActionProposal::compute_payload_sha256(&draft.payload_json),
            payload_json: draft.payload_json,
            expires_at_us: expires_at.0,
            status: Status::Pending,
        };
        let mut ledger = self.ledger.lock().expect("action ledger poisoned");
        if let Some(entry) = ledger.get(&proposal.proposal_id) {
            let old = &entry.proposal;
            proposal.version = old.version;
            proposal.status = old.status;
            if old == &proposal {
                return Ok(old.clone());
            }
            if old.status == Status::Approved && entry.dispatch.get().is_none() {
                return Err(GateError::Busy);
            }
            proposal.version = old
                .version
                .checked_add(1)
                .ok_or(GateError::VersionExhausted)?;
            proposal.status = Status::Pending;
        }
        ledger.insert(
            proposal.proposal_id.clone(),
            Entry {
                proposal: proposal.clone(),
                dispatch: Default::default(),
            },
        );
        Ok(proposal)
    }

    pub fn inspect(&self, id: &str, now: Tick) -> Option<ActionProposal> {
        let mut ledger = self.ledger.lock().expect("action ledger poisoned");
        let entry = ledger.get_mut(id)?;
        entry.expire(now);
        Some(entry.proposal.clone())
    }

    pub fn handle(
        &self,
        authenticated_peer: &str,
        msg: &FluxClientMsg,
        now: Tick,
    ) -> Result<ActionReceipt, GateError> {
        let FluxClientMsg::DecideActionProposal { decision } = msg else {
            return Err(GateError::InvalidMessage);
        };
        self.decide(authenticated_peer, decision, now)
    }

    /// The authenticated peer comes from the connection, never the decision.
    /// Client-supplied decided_at_us is informational, not an expiry clock.
    pub fn decide(
        &self,
        authenticated_peer: &str,
        d: &ActionApprovalDecision,
        now: Tick,
    ) -> Result<ActionReceipt, GateError> {
        if d.room_id != self.room {
            return Err(GateError::WrongRoom);
        }
        if authenticated_peer != self.owner || d.approver_peer_id != self.owner {
            return Err(GateError::Unauthorized);
        }
        let desired = if d.approved {
            Status::Approved
        } else {
            Status::Dismissed
        };
        let entry = {
            let mut ledger = self.ledger.lock().expect("action ledger poisoned");
            let entry = ledger
                .get_mut(&d.proposal_id)
                .ok_or(GateError::UnknownProposal)?;
            entry.expire(now);
            let p = &mut entry.proposal;
            if p.version != d.expected_version {
                return Err(GateError::WrongVersion);
            }
            if p.payload_sha256 != d.expected_payload_sha256 {
                return Err(GateError::WrongDigest);
            }
            match p.status {
                Status::Expired => return Err(GateError::Expired),
                Status::Pending => p.status = desired,
                status if status != desired => return Err(GateError::Conflict),
                _ => {}
            }
            entry.clone()
        };
        // Release the ledger mutex before any downstream work. Concurrent
        // replays wait only on this version. Cache ambiguous failures too.
        let p = entry.proposal;
        let dispatch_id = if desired == Status::Approved {
            Some(
                entry
                    .dispatch
                    .get_or_init(|| self.sink.dispatch(&p))
                    .clone()
                    .map_err(GateError::Dispatch)?,
            )
        } else {
            None
        };
        Ok(ActionReceipt {
            proposal_id: p.proposal_id,
            version: p.version,
            status: desired,
            dispatch_id,
        })
    }
}

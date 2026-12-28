//! One statically dispatched adapter per room. Hooks run under the room shard
//! lock. Never call back into the room or wait for client I/O inside a hook.
use crate::{Error, Result};
use fluxrtc_proto::{
    ActionProposal, ActionReceipt, DegradeReason, FluxClientMsg, FluxServerMsg, LayerDemandNotice,
    MediaKind, ParticipantSummary, QualityLayer, ScopeEpoch, VerifiedWhisperGrant,
};
use std::collections::{HashMap, HashSet, VecDeque};

pub enum MediaEffect {
    Signal {
        peer_id: String,
        message: FluxServerMsg,
    },
    Demand(LayerDemandNotice),
    /// Synchronous SDP result. Invalidate even an issued, not yet activated grant.
    RetirePrivateMid {
        peer_id: String,
        mid: String,
    },
}

pub trait MediaBackend: Send + 'static {
    fn joined(&mut self, participant: &ParticipantSummary) -> Result<()>;
    fn lease(
        &mut self,
        _owner: &str,
        _agent: &str,
        _generation: u64,
        _until: Option<u64>,
    ) -> Result<()> {
        Ok(())
    }
    fn feedback(&mut self) -> Vec<MediaEffect> {
        Vec::new()
    }
    fn left(&mut self, peer_id: &str);
    fn companions_changed(&mut self, participant: &ParticipantSummary);
    /// Mark this audio MID private before handling SDP. Drop its media unless
    /// activated with a verified grant. Revocation must never make it public.
    fn reserve_private_mid(&mut self, peer_id: &str, mid: &str) -> Result<()>;
    /// SDP, ICE, media state, subscription and cancel-turn messages.
    fn signal(&mut self, peer_id: &str, message: FluxClientMsg) -> Result<Vec<MediaEffect>>;
    /// Enforce the verified expiry at packet time, even if control I/O stalls.
    fn activate(&mut self, grant: VerifiedWhisperGrant, generations: &[u64]) -> Result<()>;
    fn revoke(&mut self, peer_id: &str, epoch: ScopeEpoch);
    fn proposed(&mut self, proposal: &ActionProposal);
    /// Called exactly once per terminal transition, including expiry.
    fn finalized(&mut self, proposal: &ActionProposal, receipt: &ActionReceipt);
}

/// Standalone control plane. Keeps bounded SDP/ICE history for an embedder,
/// computes demand, and tracks verified private routes. Does no RTP or SDP synthesis.
#[derive(Default)]
pub struct InMemorySignalingMediaBackend {
    pub(crate) room_id: String,
    history: HashMap<String, VecDeque<FluxClientMsg>>,
    subscriptions: HashMap<(String, String, MediaKind), QualityLayer>,
    private_mids: HashMap<String, HashSet<String>>,
    routes: HashMap<String, VerifiedWhisperGrant>,
}

impl InMemorySignalingMediaBackend {
    pub fn new(id: &str) -> Self {
        Self {
            room_id: id.to_owned(),
            ..Self::default()
        }
    }
    pub fn signals(&self, peer: &str) -> impl Iterator<Item = &FluxClientMsg> {
        self.history.get(peer).into_iter().flatten()
    }
    pub fn is_private_mid(&self, peer: &str, mid: &str) -> bool {
        self.private_mids
            .get(peer)
            .is_some_and(|mids| mids.contains(mid))
    }
    pub fn private_route(&self, peer: &str) -> Option<&VerifiedWhisperGrant> {
        self.routes.get(peer)
    }
}

impl MediaBackend for InMemorySignalingMediaBackend {
    fn joined(&mut self, p: &ParticipantSummary) -> Result<()> {
        self.history.entry(p.peer_id.clone()).or_default();
        Ok(())
    }
    fn left(&mut self, peer: &str) {
        self.history.remove(peer);
        self.private_mids.remove(peer);
        self.routes.remove(peer);
        self.subscriptions
            .retain(|(source, target, _), _| source != peer && target != peer);
    }
    fn companions_changed(&mut self, _: &ParticipantSummary) {}
    fn reserve_private_mid(&mut self, peer_id: &str, mid: &str) -> Result<()> {
        self.private_mids
            .entry(peer_id.into())
            .or_default()
            .insert(mid.into());
        Ok(())
    }
    fn signal(&mut self, peer: &str, message: FluxClientMsg) -> Result<Vec<MediaEffect>> {
        if let FluxClientMsg::SetSubscription {
            publisher_id,
            kind,
            layer,
        } = message
        {
            if !self.history.contains_key(&publisher_id) {
                return Err(Error::Missing("publisher_missing"));
            }
            let key = (peer.to_owned(), publisher_id.clone(), kind);
            if let Some(layer) = layer {
                self.subscriptions.insert(key, layer);
            } else {
                self.subscriptions.remove(&key);
            }
            let mut active_layers: Vec<_> = self
                .subscriptions
                .iter()
                .filter_map(|((_, id, k), layer)| {
                    (id == &publisher_id && *k == kind).then_some(*layer)
                })
                .collect();
            active_layers.sort_unstable();
            active_layers.dedup();
            return Ok(vec![MediaEffect::Demand(LayerDemandNotice {
                room_id: self.room_id.clone(),
                publisher_id,
                kind,
                active_layers,
                degraded_reason: DegradeReason::SubscriberChoice,
            })]);
        }
        let queue = self
            .history
            .get_mut(peer)
            .ok_or(Error::Missing("peer_missing"))?;
        if queue.len() == 32 {
            queue.pop_front();
        }
        queue.push_back(message);
        Ok(Vec::new())
    }
    fn activate(&mut self, grant: VerifiedWhisperGrant, _: &[u64]) -> Result<()> {
        self.routes
            .insert(grant.claims().owner_peer_id.clone(), grant);
        Ok(())
    }
    fn revoke(&mut self, peer: &str, epoch: ScopeEpoch) {
        if self
            .routes
            .get(peer)
            .is_some_and(|g| g.claims().scope_epoch == epoch)
        {
            self.routes.remove(peer);
        }
    }
    fn proposed(&mut self, _: &ActionProposal) {}
    fn finalized(&mut self, proposal: &ActionProposal, receipt: &ActionReceipt) {
        debug_assert_eq!(proposal.status, receipt.status);
        debug_assert_eq!(proposal.version, receipt.version);
    }
}

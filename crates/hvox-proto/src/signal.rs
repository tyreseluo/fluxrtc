//! Versioned signaling wire messages and domain-separated HMAC session resume tickets.

use crate::{
    agent::{ActionApprovalDecision, ActionProposal, ActionReceipt, BargeInNotice},
    ids::{RoomEpoch, ScopeEpoch, Tick, PROTOCOL_VERSION},
    media::{LayerDemandNotice, MediaKind, QualityLayer},
    scope::{CompanionBadge, EntityKind, GrantError, SignedWhisperGrant},
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

// Keep the original v1 signature domain byte-for-byte across the HVox rename.
const RESUME_ADMITTED_DOMAIN: &[u8] = b"fluxrtc.resume.admitted.v1:";
const RESUME_WAITING_DOMAIN: &[u8] = b"fluxrtc.resume.waiting.v1:";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeTicketKind {
    AdmittedSession,
    WaitingLobby,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeTicketClaims {
    pub room_id: String,
    pub room_epoch: RoomEpoch,
    pub subject_fingerprint: String,
    pub display_name: String,
    pub issued_at_us: u64,
    pub expires_at_us: u64,
}

/// Domain-separated HMAC-SHA256 resume ticket codec. Admitted and waiting-lobby
/// tickets use distinct MAC domains and never carry host elevation privileges.
#[derive(Clone)]
pub struct ResumeTicketCodec {
    secret: Vec<u8>,
}

impl ResumeTicketCodec {
    pub fn new(secret: impl AsRef<[u8]>) -> Self {
        Self {
            secret: secret.as_ref().to_vec(),
        }
    }

    fn mac_for(&self, kind: ResumeTicketKind, payload_b64: &str) -> Vec<u8> {
        let mut mac = HmacSha256::new_from_slice(&self.secret).expect("HMAC accepts any key size");
        match kind {
            ResumeTicketKind::AdmittedSession => mac.update(RESUME_ADMITTED_DOMAIN),
            ResumeTicketKind::WaitingLobby => mac.update(RESUME_WAITING_DOMAIN),
        }
        mac.update(payload_b64.as_bytes());
        mac.finalize().into_bytes().to_vec()
    }

    pub fn encode(
        &self,
        kind: ResumeTicketKind,
        claims: &ResumeTicketClaims,
    ) -> Result<String, GrantError> {
        let bytes = serde_json::to_vec(claims).map_err(|_| GrantError::MalformedEncoding)?;
        let payload_b64 = URL_SAFE_NO_PAD.encode(bytes);
        let mac_b64 = URL_SAFE_NO_PAD.encode(self.mac_for(kind, &payload_b64));
        Ok(format!("{payload_b64}.{mac_b64}"))
    }

    pub fn decode_and_verify(
        &self,
        kind: ResumeTicketKind,
        token: &str,
        expected_room_id: &str,
        expected_room_epoch: RoomEpoch,
        now: Tick,
    ) -> Result<ResumeTicketClaims, GrantError> {
        let (payload_b64, mac_b64) = token.split_once('.').ok_or(GrantError::MalformedEncoding)?;
        let provided = URL_SAFE_NO_PAD
            .decode(mac_b64)
            .map_err(|_| GrantError::MalformedEncoding)?;
        let expected = self.mac_for(kind, payload_b64);
        if provided.ct_eq(&expected).unwrap_u8() != 1 {
            return Err(GrantError::InvalidSignature);
        }
        let raw = URL_SAFE_NO_PAD
            .decode(payload_b64)
            .map_err(|_| GrantError::MalformedEncoding)?;
        let claims: ResumeTicketClaims =
            serde_json::from_slice(&raw).map_err(|_| GrantError::MalformedEncoding)?;
        if claims.room_id != expected_room_id || claims.room_epoch != expected_room_epoch {
            return Err(GrantError::RoomMismatch);
        }
        if now.as_micros() > claims.expires_at_us {
            return Err(GrantError::Expired);
        }
        Ok(claims)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParticipantSummary {
    pub peer_id: String,
    pub display_name: String,
    pub entity: EntityKind,
    pub audio_muted: bool,
    pub video_muted: bool,
    pub screen_sharing: bool,
    pub companion_count: usize,
    pub companions: Vec<CompanionBadge>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinRoomRequest {
    #[serde(default = "default_protocol_version")]
    pub protocol_version: u16,
    pub display_name: String,
    pub passcode: Option<String>,
    pub resume_ticket: Option<String>,
    #[serde(default)]
    pub companions: Vec<CompanionBadge>,
}

const fn default_protocol_version() -> u16 {
    PROTOCOL_VERSION
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IceServerConfig {
    pub urls: Vec<String>,
    pub username: Option<String>,
    pub credential: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinRoomResponse {
    pub protocol_version: u16,
    pub room_id: String,
    pub room_epoch: RoomEpoch,
    pub peer_id: String,
    pub session_ticket: String,
    pub resume_ticket: String,
    pub ws_url: String,
    pub ice_servers: Vec<IceServerConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HvoxClientMsg {
    Auth {
        protocol_version: u16,
        session_ticket: String,
    },
    SdpOffer {
        sdp: String,
    },
    SdpAnswer {
        sdp: String,
    },
    IceCandidate {
        candidate: String,
        sdp_mid: Option<String>,
        sdp_mline_index: Option<u16>,
    },
    SetSubscription {
        publisher_id: String,
        kind: MediaKind,
        layer: Option<QualityLayer>,
    },
    UpdateMediaState {
        audio_muted: bool,
        video_muted: bool,
        screen_sharing: bool,
        #[serde(default)]
        presentation_mids: Vec<String>,
    },
    UpdateCompanions {
        companions: Vec<CompanionBadge>,
    },
    RequestWhisperGrant {
        #[serde(default)]
        request_id: u64,
        dedicated_mid: String,
        target_agent_ids: Vec<String>,
        ttl_ms: u32,
    },
    ActivateWhisperTrack {
        #[serde(default)]
        request_id: u64,
        dedicated_mid: String,
        grant: SignedWhisperGrant,
    },
    RevokeWhisperScope {
        scope_epoch: ScopeEpoch,
    },
    CancelAgentTurn {
        reason: String,
    },
    DecideActionProposal {
        decision: ActionApprovalDecision,
    },
    Ping {
        client_ts_us: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HvoxServerMsg {
    Welcome {
        protocol_version: u16,
        room_id: String,
        room_epoch: RoomEpoch,
        self_peer_id: String,
        participants: Vec<ParticipantSummary>,
    },
    SdpOffer {
        sdp: String,
    },
    SdpAnswer {
        sdp: String,
    },
    PeerJoined {
        participant: ParticipantSummary,
    },
    PeerLeft {
        peer_id: String,
    },
    PeerMediaUpdated {
        peer_id: String,
        audio_muted: bool,
        video_muted: bool,
        screen_sharing: bool,
    },
    DownlinkMapped {
        mid: String,
        publisher_id: String,
        kind: MediaKind,
        stream_id: String,
        generation: u64,
    },
    DownlinkUnmapped {
        mid: String,
        generation: u64,
    },
    AgentTurnCancelled {
        reason: String,
    },
    CompanionsUpdated {
        peer_id: String,
        companion_count: usize,
        companions: Vec<CompanionBadge>,
    },
    WhisperGrantIssued {
        #[serde(default)]
        request_id: u64,
        dedicated_mid: String,
        scope_epoch: ScopeEpoch,
        expires_at_us: u64,
        grant: SignedWhisperGrant,
    },
    WhisperTrackActivated {
        #[serde(default)]
        request_id: u64,
        dedicated_mid: String,
        scope_epoch: ScopeEpoch,
    },
    WhisperScopeRevoked {
        scope_epoch: ScopeEpoch,
    },
    LayerDemand {
        notice: LayerDemandNotice,
    },
    AgentBargeIn {
        notice: BargeInNotice,
    },
    AgentEarPieceText {
        agent_id: String,
        scope_epoch: ScopeEpoch,
        markdown: String,
    },
    ActionProposed {
        proposal: ActionProposal,
    },
    ActionFinalized {
        receipt: ActionReceipt,
    },
    Pong {
        client_ts_us: u64,
        server_ts_us: u64,
    },
    Error {
        code: String,
        message: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionEdgeInfo {
    pub id: String,
    pub label: String,
    pub api_base_url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionDirectoryResponse {
    pub canonical_base_url: String,
    pub current_node_id: String,
    pub current_node_label: String,
    pub edges: Vec<RegionEdgeInfo>,
}

/// Legacy names for the unchanged v1 envelopes.
pub type FluxClientMsg = HvoxClientMsg;
pub type FluxServerMsg = HvoxServerMsg;

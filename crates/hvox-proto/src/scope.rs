//! Universal Human-Agent Collaboration Entity Model & Cryptographically Verified
//! Dual-Plane Audio Scope (`Public` | `Whisper` | `EarPiece`).

use crate::ids::{RoomEpoch, ScopeEpoch, Tick};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

// Keep the original v1 signature domain byte-for-byte across the HVox rename.
const WHISPER_GRANT_DOMAIN: &[u8] = b"fluxrtc.whisper.grant.v1:";
pub const MAX_COMPANION_AGENTS_PER_OWNER: usize = 16;
pub const MAX_COMPANION_NAME_CHARS: usize = 48;
pub const MAX_AGENT_ID_CHARS: usize = 64;

/// Domain-agnostic participant taxonomy separating humans, autonomous room agents,
/// owner-bound companion agents (which attach as lightweight roster badges without
/// burning fake WebRTC PeerConnections), and consented room observer taps.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EntityKind {
    Human,
    RoomAgent {
        agent_id: String,
    },
    CompanionAgent {
        agent_id: String,
        owner_peer_id: String,
        lease_expires_at: Tick,
    },
    ObserverTap {
        observer_id: String,
        consent_token: String,
    },
}

/// Sanitized owner-attached companion presence badge shown on the owner's tile/roster.
/// Never treated as a routing authorization token on its own.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompanionBadge {
    pub agent_id: String,
    pub display_name: String,
    pub active: bool,
}

pub fn sanitize_companions(raw: &[CompanionBadge]) -> Vec<CompanionBadge> {
    let mut out = Vec::with_capacity(raw.len().min(MAX_COMPANION_AGENTS_PER_OWNER));
    for item in raw {
        if out.len() >= MAX_COMPANION_AGENTS_PER_OWNER {
            break;
        }
        let id: String = item
            .agent_id
            .trim()
            .chars()
            .filter(|c| !c.is_control())
            .take(MAX_AGENT_ID_CHARS)
            .collect();
        let name: String = item
            .display_name
            .trim()
            .chars()
            .filter(|c| !c.is_control())
            .take(MAX_COMPANION_NAME_CHARS)
            .collect();
        if id.is_empty() || name.is_empty() {
            continue;
        }
        if out
            .iter()
            .any(|existing: &CompanionBadge| existing.agent_id == id)
        {
            continue;
        }
        out.push(CompanionBadge {
            agent_id: id,
            display_name: name,
            active: item.active,
        });
    }
    out
}

/// Programmable audio routing scope enforced identically across SFU router,
/// recording/observer taps, and AI Voice Agent buses.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "scope", rename_all = "snake_case")]
pub enum VoiceScope {
    #[default]
    Public,
    Whisper {
        owner_peer_id: String,
        scope_epoch: ScopeEpoch,
        target_agent_ids: Vec<String>,
    },
    EarPiece {
        agent_id: String,
        owner_peer_id: String,
        owner_device_id: Option<String>,
        scope_epoch: ScopeEpoch,
    },
}

impl VoiceScope {
    #[inline]
    pub const fn is_private(&self) -> bool {
        !matches!(self, Self::Public)
    }

    /// Private scopes (`Whisper` and `EarPiece`) MUST NEVER be delivered to room
    /// recording taps, public transcripts, shared summaries, or audio-level broadcasts.
    #[inline]
    pub const fn permits_recording_or_global_tap(&self) -> bool {
        matches!(self, Self::Public)
    }

    /// Canonical recipient authorization predicate used by both `hvox-core` and
    /// `hvox-sim` property tests to prove zero unauthorized private audio leakage.
    pub fn permits_recipient(
        &self,
        publisher_peer_id: &str,
        recipient_peer_id: &str,
        recipient_entity: &EntityKind,
        recipient_device_id: Option<&str>,
        now: Tick,
    ) -> bool {
        match self {
            Self::Public => recipient_peer_id != publisher_peer_id,
            Self::Whisper {
                owner_peer_id,
                target_agent_ids,
                ..
            } => {
                if publisher_peer_id != owner_peer_id {
                    return false;
                }
                match recipient_entity {
                    EntityKind::CompanionAgent {
                        agent_id,
                        owner_peer_id: agent_owner,
                        lease_expires_at,
                    } => {
                        agent_owner == owner_peer_id
                            && now <= *lease_expires_at
                            && target_agent_ids.iter().any(|t| t == agent_id)
                    }
                    EntityKind::Human
                    | EntityKind::RoomAgent { .. }
                    | EntityKind::ObserverTap { .. } => false,
                }
            }
            Self::EarPiece {
                owner_peer_id,
                owner_device_id,
                ..
            } => {
                if recipient_peer_id != owner_peer_id
                    || !matches!(recipient_entity, EntityKind::Human)
                {
                    return false;
                }
                match (owner_device_id.as_deref(), recipient_device_id) {
                    (Some(expected), Some(actual)) => expected == actual,
                    (Some(_), None) => false,
                    (None, _) => true,
                }
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WhisperGrantClaims {
    #[serde(default)]
    pub request_id: u64,
    pub room_id: String,
    pub room_epoch: RoomEpoch,
    pub owner_peer_id: String,
    pub dedicated_mid: String,
    pub scope_epoch: ScopeEpoch,
    pub target_agent_ids: Vec<String>,
    pub issued_at_us: u64,
    pub expires_at_us: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedWhisperGrant {
    pub payload_b64: String,
    pub mac_b64: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GrantError {
    MalformedEncoding,
    InvalidSignature,
    Expired,
    RoomMismatch,
    OwnerMismatch,
    MidMismatch,
    EmptyTargets,
}

/// Unforgeable server-verified capability token required to register or route a
/// `VoiceScope::Whisper` track on a dedicated private MID. Private fields ensure
/// external crates cannot construct this type without passing `WhisperGrantSigner::verify`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedWhisperGrant {
    claims: WhisperGrantClaims,
}

impl VerifiedWhisperGrant {
    #[inline]
    pub fn claims(&self) -> &WhisperGrantClaims {
        &self.claims
    }

    pub fn to_voice_scope(&self) -> VoiceScope {
        VoiceScope::Whisper {
            owner_peer_id: self.claims.owner_peer_id.clone(),
            scope_epoch: self.claims.scope_epoch,
            target_agent_ids: self.claims.target_agent_ids.clone(),
        }
    }
}

#[derive(Clone)]
pub struct WhisperGrantSigner {
    secret: Vec<u8>,
}

impl WhisperGrantSigner {
    pub fn new(secret: impl AsRef<[u8]>) -> Self {
        Self {
            secret: secret.as_ref().to_vec(),
        }
    }

    fn compute_mac(&self, payload_b64: &str) -> Vec<u8> {
        let mut mac = HmacSha256::new_from_slice(&self.secret).expect("HMAC accepts any key size");
        mac.update(WHISPER_GRANT_DOMAIN);
        mac.update(payload_b64.as_bytes());
        mac.finalize().into_bytes().to_vec()
    }

    pub fn issue(&self, claims: &WhisperGrantClaims) -> Result<SignedWhisperGrant, GrantError> {
        if claims.target_agent_ids.is_empty() {
            return Err(GrantError::EmptyTargets);
        }
        let json = serde_json::to_vec(claims).map_err(|_| GrantError::MalformedEncoding)?;
        let payload_b64 = URL_SAFE_NO_PAD.encode(json);
        let mac_b64 = URL_SAFE_NO_PAD.encode(self.compute_mac(&payload_b64));
        Ok(SignedWhisperGrant {
            payload_b64,
            mac_b64,
        })
    }

    pub fn verify(
        &self,
        grant: &SignedWhisperGrant,
        expected_room_id: &str,
        expected_room_epoch: RoomEpoch,
        expected_owner_peer_id: &str,
        expected_dedicated_mid: &str,
        now: Tick,
    ) -> Result<VerifiedWhisperGrant, GrantError> {
        let provided_mac = URL_SAFE_NO_PAD
            .decode(&grant.mac_b64)
            .map_err(|_| GrantError::MalformedEncoding)?;
        let expected_mac = self.compute_mac(&grant.payload_b64);
        if provided_mac.ct_eq(&expected_mac).unwrap_u8() != 1 {
            return Err(GrantError::InvalidSignature);
        }
        let payload_bytes = URL_SAFE_NO_PAD
            .decode(&grant.payload_b64)
            .map_err(|_| GrantError::MalformedEncoding)?;
        let claims: WhisperGrantClaims =
            serde_json::from_slice(&payload_bytes).map_err(|_| GrantError::MalformedEncoding)?;
        if claims.target_agent_ids.is_empty() {
            return Err(GrantError::EmptyTargets);
        }
        if claims.room_id != expected_room_id || claims.room_epoch != expected_room_epoch {
            return Err(GrantError::RoomMismatch);
        }
        if claims.owner_peer_id != expected_owner_peer_id {
            return Err(GrantError::OwnerMismatch);
        }
        if claims.dedicated_mid != expected_dedicated_mid {
            return Err(GrantError::MidMismatch);
        }
        if now.as_micros() > claims.expires_at_us {
            return Err(GrantError::Expired);
        }
        Ok(VerifiedWhisperGrant { claims })
    }
}

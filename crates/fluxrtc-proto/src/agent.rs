//! AI Voice Agent full-duplex frame primitives, generation-tagged Barge-In notices,
//! and human-approved `ActionGate` proposal contracts.

use crate::{
    ids::{PeerKey, ScopeEpoch, Tick, TurnId},
    media::CodecKind,
    scope::VoiceScope,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const PCM_16K_10MS_SAMPLES: usize = 160;
pub const PRE_ROLL_FRAMES_300MS: usize = 30;
/// 150 ms capture-clock hangover gate at 48 kHz before public mic restoration.
pub const WHISPER_TAIL_GUARD_SAMPLES_48K: usize = 7_200;

/// Fixed 10 ms 16 kHz mono PCM frame (`320` sample bytes) passed over bounded
/// SPSC queues into the `fluxrtc-agent` voice runtime without heap allocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PcmFrame10ms {
    pub source_peer: PeerKey,
    pub scope_epoch: ScopeEpoch,
    pub turn_id: TurnId,
    pub pts_us: u64,
    pub is_private: bool,
    pub samples: [i16; PCM_16K_10MS_SAMPLES],
}

impl Default for PcmFrame10ms {
    fn default() -> Self {
        Self {
            source_peer: PeerKey::INVALID,
            scope_epoch: ScopeEpoch(0),
            turn_id: TurnId(0),
            pts_us: 0,
            is_private: false,
            samples: [0; PCM_16K_10MS_SAMPLES],
        }
    }
}

/// Outbound TTS / Realtime voice frame scheduled at absolute 20 ms clock steps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PacedAudioChunk {
    pub room_id: String,
    pub source_agent_id: String,
    pub target_scope: VoiceScope,
    pub turn_id: TurnId,
    pub codec: CodecKind,
    pub samples_per_frame: u32,
    pub payload: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BargeInReason {
    NearEndSpeechDetected,
    ExplicitUserCancel,
    ScopeRevoked,
    TurnTimeout,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BargeInNotice {
    pub room_id: String,
    pub owner_peer_id: String,
    pub cancelled_turn: TurnId,
    pub next_turn: TurnId,
    pub detected_at: Tick,
    pub reason: BargeInReason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionProposalStatus {
    Pending,
    Approved,
    Dismissed,
    Expired,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionProposal {
    pub proposal_id: String,
    pub room_id: String,
    pub owner_peer_id: String,
    pub agent_id: String,
    pub version: u32,
    pub title: String,
    pub summary: String,
    pub action_kind: String,
    pub payload_json: String,
    pub payload_sha256: String,
    pub expires_at_us: u64,
    pub status: ActionProposalStatus,
}

impl ActionProposal {
    pub fn compute_payload_sha256(payload_json: &str) -> String {
        let digest = Sha256::digest(payload_json.as_bytes());
        let mut hex = String::with_capacity(64);
        for b in digest {
            use core::fmt::Write;
            let _ = write!(&mut hex, "{b:02x}");
        }
        hex
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionApprovalDecision {
    pub proposal_id: String,
    pub room_id: String,
    pub approver_peer_id: String,
    pub expected_version: u32,
    pub expected_payload_sha256: String,
    pub approved: bool,
    pub decided_at_us: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionReceipt {
    pub proposal_id: String,
    pub version: u32,
    pub status: ActionProposalStatus,
    pub dispatch_id: Option<String>,
}

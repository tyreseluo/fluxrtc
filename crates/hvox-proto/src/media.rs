//! Media track taxonomy, simulcast/temporal quality tiers, and RTP rewrite descriptors.

use crate::ids::ScopeEpoch;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaKind {
    Audio,
    Camera,
    ScreenShare,
    /// System or tab audio on a dedicated, public presentation MID.
    ScreenAudio,
}

impl MediaKind {
    #[inline]
    pub const fn is_video(self) -> bool {
        matches!(self, Self::Camera | Self::ScreenShare)
    }
}

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum QualityLayer {
    AudioOnly = 0,
    Low = 1,
    Medium = 2,
    #[default]
    High = 3,
}

impl QualityLayer {
    #[inline]
    pub fn from_rid(rid: &str) -> Option<Self> {
        match rid {
            "q" | "low" => Some(Self::Low),
            "h" | "medium" => Some(Self::Medium),
            "f" | "high" => Some(Self::High),
            _ => None,
        }
    }

    #[inline]
    pub const fn conventional_rids(self) -> &'static [&'static str] {
        match self {
            Self::AudioOnly => &[],
            Self::Low => &["q", "low"],
            Self::Medium => &["h", "medium"],
            Self::High => &["f", "high"],
        }
    }

    #[inline]
    pub const fn step_down(self) -> Self {
        match self {
            Self::High => Self::Medium,
            Self::Medium => Self::Low,
            Self::Low | Self::AudioOnly => Self::AudioOnly,
        }
    }

    #[inline]
    pub const fn step_up(self) -> Self {
        match self {
            Self::AudioOnly => Self::Low,
            Self::Low => Self::Medium,
            Self::Medium | Self::High => Self::High,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CodecKind {
    Opus,
    G722,
    Pcmu,
    Pcma,
    H264,
    Vp8,
}

impl CodecKind {
    #[inline]
    pub const fn clock_rate(self) -> u32 {
        match self {
            Self::Opus => 48_000,
            Self::G722 | Self::Pcmu | Self::Pcma => 8_000,
            Self::H264 | Self::Vp8 => 90_000,
        }
    }
}

/// Explicit VP8/SVC temporal layer tag. Only drop higher layers when dependency
/// metadata is provably present (e.g., VP8 `tid`); never guess on opaque H.264.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TemporalLayer {
    Tl0 = 0,
    Tl1 = 1,
    Tl2 = 2,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VideoFrameMeta {
    pub is_keyframe: bool,
    pub config_complete: bool,
    pub temporal_layer: Option<TemporalLayer>,
    pub discardable: bool,
    pub frame_start: bool,
    pub frame_end: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RtpHeaderMeta {
    pub pt: u8,
    pub marker: bool,
    pub seq_no: u64,
    pub rtp_timestamp: u32,
    pub ssrc: u32,
    pub audio_level: Option<i8>,
    pub voice_activity: Option<bool>,
    pub video_orientation: Option<u8>,
    pub is_presentation: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacketRewrite {
    pub dst_pt: u8,
    pub dst_ssrc: u32,
    pub reset_seq_anchor: bool,
    pub layer: QualityLayer,
    pub scope_epoch: ScopeEpoch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyframeDemand {
    Pli,
    Fir,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DegradeReason {
    #[default]
    None,
    SubscriberChoice,
    BandwidthBudget,
    QueueDelayExceeded,
    PacketLossRecovery,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LayerDemandNotice {
    pub room_id: String,
    pub publisher_id: String,
    pub kind: MediaKind,
    pub active_layers: Vec<QualityLayer>,
    pub degraded_reason: DegradeReason,
}

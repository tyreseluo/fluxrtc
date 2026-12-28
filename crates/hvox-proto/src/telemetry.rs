//! Network quality telemetry, adaptive RED/BWE indicators, and slab arena counters.

use crate::media::{DegradeReason, QualityLayer};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NetworkGrade {
    #[default]
    Unknown,
    Excellent,
    Good,
    Fair,
    Poor,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportKind {
    #[default]
    UdpDirect,
    TurnUdp,
    IceTcp,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PeerNetworkSnapshot {
    pub grade: NetworkGrade,
    pub bars: u8,
    pub rtt_ms: u32,
    pub jitter_ms: u32,
    pub loss_up_pct: f32,
    pub loss_down_pct: f32,
    pub red_overhead_pct: f32,
    pub bitrate_up_kbps: u32,
    pub bitrate_down_kbps: u32,
    pub width: u32,
    pub height: u32,
    pub fps: u16,
    pub transport: TransportKind,
    pub active_layer: QualityLayer,
    pub degrade_reason: DegradeReason,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArenaStats {
    pub small_256_in_use: usize,
    pub standard_2048_in_use: usize,
    pub jumbo_bypass_count: u64,
    pub pool_exhausted_count: u64,
    pub cross_shard_active_leases: usize,
}

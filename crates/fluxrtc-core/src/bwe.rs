use fluxrtc_proto::{DegradeReason, QualityLayer, TemporalLayer, Tick, VideoFrameMeta};

const OVER_BUDGET_US: u64 = 200_000;
const RECOVERY_US: u64 = 3_000_000;
const MAX_DELAY_MS: u32 = 60;

/// Cost estimates include the audio reserve. A zero next cost disables upgrades.
#[derive(Clone, Copy, Debug)]
pub struct BandwidthSample {
    pub budget_kbps: u32,
    pub current_kbps: u32,
    pub next_kbps: u32,
    pub queue_delay_ms: u32,
}

#[derive(Debug)]
pub struct LayerController {
    ceiling: QualityLayer,
    layer: QualityLayer,
    over_since: Option<Tick>,
    spare_since: Option<Tick>,
}
impl LayerController {
    pub fn new(ceiling: QualityLayer) -> Self {
        Self {
            ceiling,
            layer: ceiling,
            over_since: None,
            spare_since: None,
        }
    }
    pub fn layer(&self) -> QualityLayer {
        self.layer
    }

    /// Return a reason exactly once per transition. Each step restarts both timers.
    pub fn update(&mut self, now: Tick, s: BandwidthSample) -> Option<DegradeReason> {
        let (next, reason) = if s.queue_delay_ms > MAX_DELAY_MS {
            (self.layer.step_down(), DegradeReason::QueueDelayExceeded)
        } else if s.current_kbps > s.budget_kbps {
            self.spare_since = None;
            if now.saturating_sub_us(*self.over_since.get_or_insert(now)) <= OVER_BUDGET_US {
                return None;
            }
            (self.layer.step_down(), DegradeReason::BandwidthBudget)
        } else {
            self.over_since = None;
            if self.layer >= self.ceiling
                || s.next_kbps == 0
                || u64::from(s.budget_kbps) * 10 < u64::from(s.next_kbps) * 13
            {
                self.spare_since = None;
                return None;
            }
            if now.saturating_sub_us(*self.spare_since.get_or_insert(now)) < RECOVERY_US {
                return None;
            }
            (self.layer.step_up(), DegradeReason::None)
        };
        self.over_since = None;
        self.spare_since = None;
        if next == self.layer {
            return None;
        }
        self.layer = next;
        Some(reason)
    }
}

/// Only explicit, independently discardable enhancement packets may be dropped.
pub fn temporal_allowed(meta: Option<VideoFrameMeta>, ceiling: TemporalLayer) -> bool {
    !matches!(meta,Some(m) if m.discardable && !m.is_keyframe && m.temporal_layer.is_some_and(|layer|layer>ceiling))
}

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

/// The first fragment decides the minimum receiver tier for the whole frame.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct FrameGate(Option<TemporalLayer>);

impl FrameGate {
    fn from_meta(meta: Option<VideoFrameMeta>) -> Self {
        Self(
            meta.filter(|m| m.discardable && !m.is_keyframe)
                .and_then(|m| m.temporal_layer),
        )
    }

    pub(crate) fn allows(self, ceiling: TemporalLayer) -> bool {
        self.0.is_none_or(|layer| layer <= ceiling)
    }
}

pub fn temporal_allowed(meta: Option<VideoFrameMeta>, ceiling: TemporalLayer) -> bool {
    FrameGate::from_meta(meta).allows(ceiling)
}

/// One ordered RTP stream per encoding. Reject orphaned continuations and
/// conflicting TIDs, including all remaining fragments of a conflicted frame.
pub(crate) struct FrameLatch {
    id: (u32, u32),
    tag: Option<TemporalLayer>,
    gate: Option<FrameGate>,
}
impl FrameLatch {
    pub(crate) fn observe(
        current: &mut Option<Self>,
        id: (u32, u32),
        meta: Option<VideoFrameMeta>,
    ) -> Option<FrameGate> {
        let tag = meta.and_then(|m| m.temporal_layer);
        if let Some(frame) = current.as_mut().filter(|f| f.id == id) {
            if let Some(tid) = tag {
                if *frame.tag.get_or_insert(tid) != tid {
                    frame.gate = None;
                }
            }
            return frame.gate;
        }
        if meta.is_some_and(|m| !m.frame_start) {
            return None;
        }
        let gate = Some(FrameGate::from_meta(meta));
        *current = Some(Self { id, tag, gate });
        gate
    }
}

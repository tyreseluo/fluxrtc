//! One preallocated rolling GOP per public video layer. Never expose a partial frame.
use crate::bwe::{FrameGate, FrameLatch};
use fluxrtc_proto::{IngressPacketRef, RtpHeaderMeta, Tick, VideoFrameMeta};

pub const MAX_PACKET_BYTES: usize = 1500;
pub const PLI_COOLDOWN_US: u64 = 300_000;

#[derive(Clone, Copy, Debug)]
pub struct CacheLimits {
    pub packets: usize,
    pub max_age_us: u64,
}
impl Default for CacheLimits {
    fn default() -> Self {
        Self {
            packets: 256,
            max_age_us: 1_500_000,
        }
    }
}

#[derive(Clone)]
pub(crate) struct CachedPacket {
    pub gate: FrameGate,
    pub header: RtpHeaderMeta,
    pub meta: VideoFrameMeta,
    pub arrival: Tick,
    bytes: [u8; MAX_PACKET_BYTES],
    len: usize,
}
impl CachedPacket {
    pub fn payload(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

/// All limits apply to the entire replay. Zero pacing rate means an immediate burst.
#[derive(Clone, Copy, Debug)]
pub struct ReplayBudget {
    pub max_bytes: usize,
    pub max_packets: usize,
    pub pace_bps: u64,
    pub max_duration_us: u64,
}
impl ReplayBudget {
    pub const fn burst(max_bytes: usize, max_packets: usize) -> Self {
        Self {
            max_bytes,
            max_packets,
            pace_bps: 0,
            max_duration_us: 0,
        }
    }
    pub(crate) fn offset(self, bytes: usize) -> u64 {
        if self.pace_bps == 0 {
            return 0;
        }
        ((bytes as u128 * 8_000_000).div_ceil(self.pace_bps as u128)).min(u64::MAX as u128) as u64
    }
}

pub(crate) struct GopCache {
    slots: Box<[CachedPacket]>,
    used: usize,
    frame: Option<FrameLatch>,
    pub(crate) pending_pli: bool,
    bytes: usize,
    limits: CacheLimits,
    pub(crate) config_epoch: u64,
    last_pli: Option<Tick>,
}

impl GopCache {
    pub(crate) fn new(limits: CacheLimits) -> Self {
        Self {
            slots: vec![
                CachedPacket {
                    gate: FrameGate::default(),
                    header: RtpHeaderMeta::default(),
                    meta: VideoFrameMeta::default(),
                    arrival: Tick::ZERO,
                    bytes: [0; MAX_PACKET_BYTES],
                    len: 0
                };
                limits.packets
            ]
            .into_boxed_slice(),
            used: 0,
            frame: None,
            pending_pli: false,
            bytes: 0,
            limits,
            config_epoch: 0,
            last_pli: None,
        }
    }
    pub(crate) fn invalidate(&mut self) {
        self.used = 0;
        self.bytes = 0;
    }
    pub(crate) fn configure(&mut self, epoch: u64) -> bool {
        if epoch <= self.config_epoch {
            return false;
        }
        self.invalidate();
        self.frame = None;
        self.config_epoch = epoch;
        true
    }
    pub(crate) fn request_pli(&mut self, now: Tick) -> bool {
        if self
            .last_pli
            .is_some_and(|last| now.saturating_sub_us(last) < PLI_COOLDOWN_US)
        {
            return false;
        }
        self.pending_pli = false;
        self.last_pli = Some(now);
        true
    }
    fn expire(&mut self, now: Tick) {
        if self.slots[..self.used]
            .first()
            .is_some_and(|first| now.saturating_sub_us(first.arrival) > self.limits.max_age_us)
        {
            self.invalidate();
        }
    }
    pub(crate) fn observe(&mut self, p: &IngressPacketRef<'_>) -> Option<FrameGate> {
        let id = (p.header.ssrc, p.header.rtp_timestamp);
        let Some(gate) = FrameLatch::observe(&mut self.frame, id, p.video_meta) else {
            self.invalidate();
            return None;
        };
        self.push(p, gate);
        Some(gate)
    }

    fn push(&mut self, p: &IngressPacketRef<'_>, gate: FrameGate) {
        self.expire(p.arrival);
        let Some(meta) = p.video_meta else {
            self.invalidate();
            return;
        };
        if meta.frame_start && meta.is_keyframe {
            self.invalidate();
            if !meta.config_complete {
                return;
            }
        } else {
            let Some(prev) = self.slots[..self.used].last() else {
                return;
            };
            if prev.header.seq_no.checked_add(1) != Some(p.header.seq_no)
                || prev.header.ssrc != p.header.ssrc
                || prev.arrival > p.arrival
                || prev.meta.frame_end != meta.frame_start
                || (!meta.frame_start && prev.header.rtp_timestamp != p.header.rtp_timestamp)
            {
                self.invalidate();
                return;
            }
        }
        // Losing the head would lose the decoder's keyframe. Drop the entire GOP.
        if self.used >= self.limits.packets
            || p.payload.is_empty()
            || p.payload.len() > MAX_PACKET_BYTES
        {
            self.invalidate();
            return;
        }
        let packet = &mut self.slots[self.used];
        packet.header = p.header;
        packet.meta = meta;
        packet.arrival = p.arrival;
        packet.gate = gate;
        packet.len = p.payload.len();
        packet.bytes[..packet.len].copy_from_slice(p.payload);
        self.used += 1;
        self.bytes += p.payload.len();
    }

    pub(crate) fn replay(
        &mut self,
        now: Tick,
        budget: ReplayBudget,
    ) -> Option<impl Iterator<Item = &CachedPacket>> {
        self.expire(now);
        let last = self.slots[..self.used].last()?;
        let duration = budget.offset(self.bytes);
        if !last.meta.frame_end
            || last.arrival > now
            || self.bytes > budget.max_bytes
            || self.used > budget.max_packets
            || duration > budget.max_duration_us
            || now.0.checked_add(duration).is_none()
        {
            return None;
        }
        Some(self.slots[..self.used].iter())
    }
}

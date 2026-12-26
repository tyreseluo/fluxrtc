use crate::{BargeInController, PacedAudioChunk, Tick, TurnId, TurnToken};
use crossbeam_queue::ArrayQueue;
use fluxrtc_proto::{BargeInNotice, BargeInReason, CodecKind, VoiceScope};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex, OnceLock,
};

pub const PACKET_US: u64 = 20_000;
pub const MAX_QUEUED_PACKETS: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AudioRoute {
    pub room_id: String,
    pub owner_peer_id: String,
    pub agent_id: String,
    pub target_scope: VoiceScope,
    pub codec: CodecKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaceError {
    InvalidRoute,
    InvalidCapacity,
    StaleTurn,
    WrongRoute,
    InvalidPacket,
    Full,
}

impl AudioRoute {
    fn valid(&self) -> bool {
        !self.room_id.is_empty()
            && !self.owner_peer_id.is_empty()
            && !self.agent_id.is_empty()
            && matches!(
                self.codec,
                CodecKind::Opus | CodecKind::G722 | CodecKind::Pcmu | CodecKind::Pcma
            )
            && match &self.target_scope {
                VoiceScope::Public => true,
                VoiceScope::EarPiece {
                    agent_id,
                    owner_peer_id,
                    ..
                } => agent_id == &self.agent_id && owner_peer_id == &self.owner_peer_id,
                VoiceScope::Whisper { .. } => false,
            }
    }
}

struct PacketQueue {
    frames: ArrayQueue<PacedAudioChunk>,
    published: AtomicU64,
}

impl PacketQueue {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            frames: ArrayQueue::new(capacity),
            published: AtomicU64::new(0),
        })
    }
}

/// A producer can only write into the queue it was originally given.
#[derive(Clone)]
pub struct PacedProducer {
    token: TurnToken,
    route: Arc<AudioRoute>,
    queue: Arc<PacketQueue>,
}
impl PacedProducer {
    pub fn try_push_chunk(&self, chunk: PacedAudioChunk) -> Result<(), PaceError> {
        if chunk.turn_id != self.token.id() || !self.token.is_current() {
            return Err(PaceError::StaleTurn);
        }
        let route = &self.route;
        if chunk.room_id != route.room_id
            || chunk.source_agent_id != route.agent_id
            || chunk.target_scope != route.target_scope
            || chunk.codec != route.codec
        {
            return Err(PaceError::WrongRoute);
        }
        // G.722 may describe 320 input samples despite its 8 kHz RTP clock.
        if chunk.payload.is_empty()
            || chunk.payload.len() > 65535
            || !(chunk.samples_per_frame == route.codec.clock_rate() / 50
                || (route.codec == CodecKind::G722 && chunk.samples_per_frame == 320))
        {
            return Err(PaceError::InvalidPacket);
        }
        self.queue.frames.push(chunk).map_err(|_| PaceError::Full)?;
        self.queue.published.fetch_add(1, Ordering::Release);
        if !self.token.is_current() {
            // The queue is detached. Never drain behind a stalled writer.
            return Err(PaceError::StaleTurn);
        }
        Ok(())
    }
}

/// Keep this envelope up to the final output callback. The callback must
/// query playback immediately before mixing, including on later subframes.
pub struct PlaybackPacket {
    pub scheduled_at: Tick,
    pub rtp_timestamp: u32,
    token: TurnToken,
    chunk: PacedAudioChunk,
}
impl PlaybackPacket {
    pub fn playback(&self) -> Option<(&PacedAudioChunk, f32)> {
        let gain = self.token.duck_gain();
        (gain > 0.).then_some((&self.chunk, gain))
    }
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacerMetrics {
    pub missed_slots: u64,
    pub late_drops: u64,
    pub purged: u64,
}

pub struct PacedAudioInjector {
    clock: BargeInController,
    tx: PacedProducer,
    standby: OnceLock<Arc<PacketQueue>>,
    retired: Mutex<Option<Arc<PacketQueue>>>,
    consumed: u64,
    idle: bool,
    origin: Tick,
    base: u32,
    next_slot: u64,
    earliest_send: Tick,
    metrics: PacerMetrics,
}
impl PacedAudioInjector {
    pub fn new(
        route: AudioRoute,
        origin: Tick,
        base_timestamp: u32,
        capacity: usize,
    ) -> Result<Self, PaceError> {
        if !route.valid() {
            return Err(PaceError::InvalidRoute);
        }
        if !(1..=MAX_QUEUED_PACKETS).contains(&capacity) {
            return Err(PaceError::InvalidCapacity);
        }
        let clock = BargeInController::new(&route.room_id, &route.owner_peer_id, TurnId(1));
        let tx = PacedProducer {
            token: clock.token(),
            route: Arc::new(route),
            queue: PacketQueue::new(capacity),
        };
        Ok(Self {
            clock,
            tx,
            standby: OnceLock::from(PacketQueue::new(capacity)),
            retired: Mutex::new(None),
            consumed: 0,
            idle: true,
            origin,
            base: base_timestamp,
            next_slot: 0,
            earliest_send: origin,
            metrics: Default::default(),
        })
    }
    pub fn route(&self) -> &AudioRoute {
        &self.tx.route
    }
    /// Recycle detached packets on the encoder/control side. May be called
    /// during idle time. Acquiring a producer also prepares the next spare.
    /// Never poll a queue a writer still owns.
    pub fn prepare_standby(&self) {
        self.standby.get_or_init(|| {
            let old = self.retired.lock().expect("retired queue poisoned").take();
            if let Some(mut queue) = old {
                if let Some(inner) = Arc::get_mut(&mut queue) {
                    while inner.frames.pop().is_some() {}
                    *inner.published.get_mut() = 0;
                    return queue;
                }
                // A lingering producer holds the old queue until it exits.
            }
            PacketQueue::new(self.tx.queue.frames.capacity())
        });
    }
    pub fn producer(&self) -> PacedProducer {
        self.prepare_standby();
        self.tx.clone()
    }
    pub fn token_ref(&self) -> &TurnToken {
        &self.tx.token
    }
    pub fn token(&self) -> TurnToken {
        self.clock.token()
    }
    pub fn turn_id(&self) -> TurnId {
        self.clock.turn_id()
    }
    pub fn metrics(&self) -> PacerMetrics {
        self.metrics
    }
    pub fn queued(&self) -> usize {
        self.tx.queue.frames.len()
    }
    pub fn set_ducked(&self, value: bool) {
        self.clock.set_ducked(value);
    }
    pub fn duck_gain(&self) -> f32 {
        self.clock.duck_gain()
    }
    pub fn try_push_chunk(&self, chunk: PacedAudioChunk) -> Result<(), PaceError> {
        self.prepare_standby();
        self.tx.try_push_chunk(chunk)
    }

    fn rotate_queue(&mut self) {
        // Every producer acquisition or direct push stages a spare first.
        // No spare means no producer has touched this empty generation.
        if let Some(next) = self.standby.take() {
            let old = std::mem::replace(&mut self.tx.queue, next);
            // Snapshot completed writes only. ArrayQueue::len may retry.
            self.metrics.purged += old
                .published
                .load(Ordering::Acquire)
                .saturating_sub(self.consumed);
            let retired = self.retired.get_mut().expect("exclusive retired slot");
            debug_assert!(retired.is_none());
            *retired = Some(old);
        }
        self.consumed = 0;
        self.idle = true;
        self.tx.token = self.clock.token();
    }

    pub fn finish_turn(&mut self) -> TurnId {
        let next = self.clock.advance(false);
        self.rotate_queue();
        next
    }
    pub fn interrupt(&mut self, reason: BargeInReason, now: Tick) -> BargeInNotice {
        let notice = self.clock.interrupt(reason, now);
        self.rotate_queue();
        notice
    }
    pub fn next_deadline(&self) -> Tick {
        self.origin
            .saturating_add_us(self.next_slot.saturating_mul(PACKET_US))
            .max(self.earliest_send)
    }
    pub fn poll(&mut self, now: Tick) -> Option<PlaybackPacket> {
        if now < self.earliest_send || !self.tx.token.is_current() {
            return None;
        }
        let mut slot = now.saturating_sub_us(self.origin) / PACKET_US;
        let missed = slot.checked_sub(self.next_slot)?;
        self.next_slot = slot + 1;
        let queue = &self.tx.queue.frames;
        // Clock slots elapsed in silence advance RTP, never the new response.
        if !self.idle {
            self.metrics.missed_slots += missed;
            if missed > 0 {
                let discard = missed.min(queue.len().saturating_sub(1) as u64);
                for _ in 0..discard {
                    queue.pop();
                    self.consumed += 1;
                    self.metrics.late_drops += 1;
                }
            }
        }
        let Some(chunk) = queue.pop() else {
            self.idle = true;
            return None;
        };
        self.consumed += 1;
        let resuming = self.idle && slot > 0;
        self.idle = queue.is_empty();
        if chunk.turn_id != self.turn_id() {
            return None;
        }
        // A late poll one microsecond before a boundary must not allow a
        // second packet one microsecond later. Preserve the absolute grid.
        self.earliest_send = now.saturating_add_us(PACKET_US);
        let rtp_timestamp = self
            .base
            .wrapping_add((slot as u32).wrapping_mul(self.tx.route.codec.clock_rate() / 50));
        if resuming {
            // Resume on a fresh phase. A late first poll must not make the
            // next packet appear a full slot overdue at the old boundary.
            self.origin = now;
            self.base = rtp_timestamp;
            self.next_slot = 1;
            slot = 0;
        }
        Some(PlaybackPacket {
            scheduled_at: self.origin.saturating_add_us(slot * PACKET_US),
            rtp_timestamp,
            token: self.token(),
            chunk,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotation_swaps_the_spare_and_defers_recycling_until_exclusive() {
        let route = AudioRoute {
            room_id: "r".into(),
            owner_peer_id: "alice".into(),
            agent_id: "bot".into(),
            target_scope: VoiceScope::Public,
            codec: CodecKind::Opus,
        };
        let mut p = PacedAudioInjector::new(route, Tick::ZERO, 0, 2).unwrap();
        let writer = p.producer();
        let spare = Arc::as_ptr(p.standby.get().unwrap());
        let packet = PacedAudioChunk {
            room_id: "r".into(),
            source_agent_id: "bot".into(),
            target_scope: VoiceScope::Public,
            turn_id: TurnId(1),
            codec: CodecKind::Opus,
            samples_per_frame: 960,
            payload: vec![1],
        };
        writer.try_push_chunk(packet.clone()).unwrap();
        p.interrupt(BargeInReason::NearEndSpeechDetected, Tick(10));
        assert_eq!(Arc::as_ptr(&p.tx.queue), spare);
        assert_eq!(writer.queue.frames.len(), 1);
        p.prepare_standby();
        // Simulate a writer paused after its token check, resuming only now.
        writer.queue.frames.push(packet).unwrap();
        assert_eq!(writer.queue.frames.len(), 2);
        assert_eq!(p.queued(), 0);
        assert!(!Arc::ptr_eq(p.standby.get().unwrap(), &writer.queue));

        // With no other owners the next retired buffer can be reused.
        p.finish_turn();
        p.prepare_standby();
        assert_eq!(Arc::as_ptr(p.standby.get().unwrap()), spare);
    }
}

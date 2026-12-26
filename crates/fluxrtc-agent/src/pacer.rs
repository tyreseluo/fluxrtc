use crate::{BargeInController, PacedAudioChunk, Tick, TurnId, TurnToken};
use crossbeam_queue::ArrayQueue;
use fluxrtc_proto::{BargeInNotice, BargeInReason, CodecKind, VoiceScope};
use std::sync::Arc;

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

/// A producer can only write into the queue it was originally given.
#[derive(Clone)]
pub struct PacedProducer {
    token: TurnToken,
    route: Arc<AudioRoute>,
    queue: Arc<ArrayQueue<PacedAudioChunk>>,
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
        self.queue.push(chunk).map_err(|_| PaceError::Full)?;
        if !self.token.is_current() {
            // A concurrent interrupt may have drained before this write.
            // The old queue is detached and can never contain a new turn.
            while self.queue.pop().is_some() {}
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
            queue: Arc::new(ArrayQueue::new(capacity)),
        };
        Ok(Self {
            clock,
            tx,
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
    pub fn producer(&self) -> PacedProducer {
        self.tx.clone()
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
        self.tx.queue.len()
    }
    pub fn set_ducked(&self, value: bool) {
        self.clock.set_ducked(value);
    }
    pub fn duck_gain(&self) -> f32 {
        self.clock.duck_gain()
    }
    pub fn try_push_chunk(&self, chunk: PacedAudioChunk) -> Result<(), PaceError> {
        self.tx.try_push_chunk(chunk)
    }
    pub fn interrupt(&mut self, reason: BargeInReason, now: Tick) -> BargeInNotice {
        let notice = self.clock.interrupt(reason, now);
        while self.tx.queue.pop().is_some() {
            self.metrics.purged += 1;
        }
        self.tx.queue = Arc::new(ArrayQueue::new(self.tx.queue.capacity()));
        self.tx.token = self.clock.token();
        // Do not charge elapsed slots from the old turn to the new queue.
        self.next_slot = self
            .next_slot
            .max(now.saturating_sub_us(self.origin) / PACKET_US);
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
        let slot = now.saturating_sub_us(self.origin) / PACKET_US;
        let missed = slot.checked_sub(self.next_slot)?;
        self.next_slot = slot + 1;
        self.metrics.missed_slots += missed;
        // A newly arrived response after idle silence should not be eaten
        // by old clock debt. Retain the newest packet and skip stale backlog.
        let discard = missed.min(self.queued().saturating_sub(1) as u64);
        for _ in 0..discard {
            self.tx.queue.pop();
            self.metrics.late_drops += 1;
        }
        let chunk = self.tx.queue.pop()?;
        if chunk.turn_id != self.turn_id() {
            return None;
        }
        // A late poll one microsecond before a boundary must not allow a
        // second packet one microsecond later. Preserve the absolute grid.
        self.earliest_send = now.saturating_add_us(PACKET_US / 2);
        let rtp_timestamp = self
            .base
            .wrapping_add((slot as u32).wrapping_mul(self.tx.route.codec.clock_rate() / 50));
        Some(PlaybackPacket {
            scheduled_at: self.origin.saturating_add_us(slot * PACKET_US),
            rtp_timestamp,
            token: self.token(),
            chunk,
        })
    }
}

//! One bounded queue per authorized source and plane. Neither endpoint
//! implements Clone and both operations require exclusive endpoint access.
use crate::{PcmFrame10ms, StreamKey, TurnId};
use crossbeam_queue::ArrayQueue;
use fluxrtc_proto::{
    IngressPacketRef, MediaKind, PeerKey, RoomKey, ScopedAudioTap, SendOutcome, VoiceScope,
};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};

struct Bus {
    frames: ArrayQueue<PcmFrame10ms>,
    key: StreamKey,
    turn: TurnId,
    revoked: AtomicBool,
    gaps: AtomicU64,
}
pub struct AudioProducer(Arc<Bus>);
pub struct AudioConsumer(Arc<Bus>);

/// Allocate on the control thread. A zero capacity is a configuration error.
pub fn audio_bus(key: StreamKey, turn: TurnId, capacity: usize) -> (AudioProducer, AudioConsumer) {
    let bus = Arc::new(Bus {
        frames: ArrayQueue::new(capacity),
        key,
        turn,
        revoked: AtomicBool::new(false),
        gaps: AtomicU64::new(0),
    });
    (AudioProducer(bus.clone()), AudioConsumer(bus))
}

impl AudioProducer {
    /// Drop incoming on overflow. No wait, heap allocation or retry loop.
    pub fn try_push_frame(&mut self, frame: PcmFrame10ms) -> SendOutcome {
        let b = &self.0;
        if !b.key.matches(&frame) || b.revoked.load(Ordering::Acquire) {
            return SendOutcome::ScopeRevoked;
        }
        if frame.turn_id != b.turn {
            return SendOutcome::Expired;
        }
        if b.frames.push(frame).is_err() {
            b.gaps.fetch_add(1, Ordering::Relaxed);
            return SendOutcome::QueueFull;
        }
        if b.revoked.load(Ordering::Acquire) {
            // Revoke may already have finished draining before this push.
            // No second producer can enqueue after the terminal flag.
            b.frames.pop();
            return SendOutcome::ScopeRevoked;
        }
        SendOutcome::Queued
    }
    pub fn gap_frames(&self) -> u64 {
        self.0.gaps.load(Ordering::Relaxed)
    }
}

impl AudioConsumer {
    pub fn gap_frames(&self) -> u64 {
        self.0.gaps.load(Ordering::Relaxed)
    }
    pub fn try_pop_frame(&mut self) -> Option<PcmFrame10ms> {
        let frame = self.0.frames.pop()?;
        (!self.0.revoked.load(Ordering::Acquire)).then_some(frame)
    }
    pub fn revoke(&mut self) {
        self.0.revoked.store(true, Ordering::Release);
        while self.0.frames.pop().is_some() {}
    }
}
impl Drop for AudioConsumer {
    fn drop(&mut self) {
        self.revoke();
    }
}

/// Adapter for a router-authorized tap. Decode is supplied by the codec
/// owner and must be allocation-free and nonblocking. Never interpret an
/// encoded RTP payload as raw PCM. Return e.g. a fixed two-frame array for
/// a 20 ms packet or an Option for 10 ms. Process at most 120 ms per call.
pub struct AudioTap<D> {
    producer: AudioProducer,
    room: RoomKey,
    recipient: PeerKey,
    scope: VoiceScope,
    decode: D,
}
impl<D, Frames> AudioTap<D>
where
    D: FnMut(&IngressPacketRef<'_>) -> Frames,
    Frames: IntoIterator<Item = PcmFrame10ms>,
{
    pub fn new(
        producer: AudioProducer,
        room: RoomKey,
        recipient: PeerKey,
        scope: VoiceScope,
        decode: D,
    ) -> Self {
        Self {
            producer,
            room,
            recipient,
            scope,
            decode,
        }
    }
}
impl<D, Frames> ScopedAudioTap for AudioTap<D>
where
    D: FnMut(&IngressPacketRef<'_>) -> Frames,
    Frames: IntoIterator<Item = PcmFrame10ms>,
{
    fn try_tap_audio(&mut self, target: PeerKey, p: &IngressPacketRef<'_>) -> SendOutcome {
        let bus = &self.producer.0;
        if p.room != self.room
            || target != self.recipient
            || p.publisher != bus.key.source
            || p.kind != MediaKind::Audio
            || p.scope != &self.scope
            || p.scope_epoch != bus.key.epoch
            || p.scope.is_private() != bus.key.private
            || bus.revoked.load(Ordering::Acquire)
            || !match p.scope {
                VoiceScope::Public => true,
                VoiceScope::Whisper { scope_epoch, .. } => *scope_epoch == p.scope_epoch,
                VoiceScope::EarPiece { .. } => false,
            }
        {
            return SendOutcome::ScopeRevoked;
        }
        let mut outcome = SendOutcome::Expired;
        for frame in (self.decode)(p).into_iter().take(12) {
            match self.producer.try_push_frame(frame) {
                SendOutcome::Queued if outcome == SendOutcome::QueueFull => {}
                SendOutcome::Queued => outcome = SendOutcome::Queued,
                // Continue to count each lost 10 ms block.
                SendOutcome::QueueFull => outcome = SendOutcome::QueueFull,
                error => return error,
            }
        }
        outcome
    }
}

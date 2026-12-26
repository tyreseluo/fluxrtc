//! One bounded queue per authorized source and plane. Neither endpoint
//! implements Clone and both operations require exclusive endpoint access.
use crate::{PcmFrame10ms, StreamKey, TurnId};
use fluxrtc_proto::PCM_16K_10MS_SAMPLES;
use fluxrtc_proto::{
    IngressPacketRef, MediaKind, PeerKey, RoomKey, ScopedAudioTap, SendOutcome, VoiceScope,
};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};

// The producer alone publishes ready=true and the consumer alone releases
// ready=false during normal operation. Acquire/release transfers ownership
// of all 40 words at once. There are no CAS retries, even at capacity one.
#[repr(align(128))]
struct Slot {
    ready: AtomicBool,
    pts: AtomicU64,
    words: [AtomicU64; PCM_16K_10MS_SAMPLES / 4],
}

impl Slot {
    fn new() -> Self {
        Self {
            ready: AtomicBool::new(false),
            pts: AtomicU64::new(0),
            words: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    fn clear(&self) {
        self.pts.store(0, Ordering::Relaxed);
        for word in &self.words {
            word.store(0, Ordering::Relaxed);
        }
        self.ready.store(false, Ordering::Release);
    }
}

struct Bus {
    slots: Box<[Slot]>,
    key: StreamKey,
    turn: TurnId,
    revoked: AtomicBool,
    gaps: AtomicU64,
}

pub struct AudioProducer {
    bus: Arc<Bus>,
    write: usize,
}
pub struct AudioConsumer {
    bus: Arc<Bus>,
    read: usize,
}

/// Allocate on the control thread. A zero capacity is a configuration error.
pub fn audio_bus(key: StreamKey, turn: TurnId, capacity: usize) -> (AudioProducer, AudioConsumer) {
    assert!(capacity > 0, "audio bus needs at least one slot");
    let bus = Arc::new(Bus {
        slots: (0..capacity).map(|_| Slot::new()).collect(),
        key,
        turn,
        revoked: AtomicBool::new(false),
        gaps: AtomicU64::new(0),
    });
    (
        AudioProducer {
            bus: bus.clone(),
            write: 0,
        },
        AudioConsumer { bus, read: 0 },
    )
}

impl AudioProducer {
    /// Drop incoming on overflow. Work is bounded by one fixed PCM block.
    pub fn try_push_frame(&mut self, frame: PcmFrame10ms) -> SendOutcome {
        let b = &self.bus;
        if !b.key.matches(&frame) || b.revoked.load(Ordering::Acquire) {
            return SendOutcome::ScopeRevoked;
        }
        if frame.turn_id != b.turn {
            return SendOutcome::Expired;
        }
        let slot = &b.slots[self.write];
        if slot.ready.load(Ordering::Acquire) {
            // Only this endpoint writes the counter.
            let n = b.gaps.load(Ordering::Relaxed);
            b.gaps.store(n.saturating_add(1), Ordering::Relaxed);
            return SendOutcome::QueueFull;
        }
        slot.pts.store(frame.pts_us, Ordering::Relaxed);
        for (word, &[a, b, c, d]) in slot.words.iter().zip(frame.samples.as_chunks::<4>().0) {
            let bits = u64::from(a as u16)
                | (u64::from(b as u16) << 16)
                | (u64::from(c as u16) << 32)
                | (u64::from(d as u16) << 48);
            word.store(bits, Ordering::Relaxed);
        }
        slot.ready.store(true, Ordering::Release);
        if b.revoked.load(Ordering::Acquire) {
            slot.clear();
            return SendOutcome::ScopeRevoked;
        }
        self.write += 1;
        if self.write == b.slots.len() {
            self.write = 0;
        }
        SendOutcome::Queued
    }
    pub fn gap_frames(&self) -> u64 {
        self.bus.gaps.load(Ordering::Relaxed)
    }
}

impl AudioConsumer {
    pub fn gap_frames(&self) -> u64 {
        self.bus.gaps.load(Ordering::Relaxed)
    }
    pub fn try_pop_frame(&mut self) -> Option<PcmFrame10ms> {
        let b = &self.bus;
        let slot = &b.slots[self.read];
        if b.revoked.load(Ordering::Acquire) || !slot.ready.load(Ordering::Acquire) {
            return None;
        }
        let mut frame = PcmFrame10ms {
            source_peer: b.key.source,
            scope_epoch: b.key.epoch,
            is_private: b.key.private,
            turn_id: b.turn,
            pts_us: slot.pts.load(Ordering::Relaxed),
            ..Default::default()
        };
        for (word, samples) in slot.words.iter().zip(frame.samples.as_chunks_mut::<4>().0) {
            let bits = word.load(Ordering::Relaxed);
            *samples = [
                bits as i16,
                (bits >> 16) as i16,
                (bits >> 32) as i16,
                (bits >> 48) as i16,
            ];
        }
        slot.ready.store(false, Ordering::Release);
        self.read += 1;
        if self.read == b.slots.len() {
            self.read = 0;
        }
        Some(frame)
    }
    pub fn revoke(&mut self) {
        if !self.bus.revoked.swap(true, Ordering::AcqRel) {
            for slot in &self.bus.slots {
                slot.clear();
            }
        }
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
        let bus = &self.producer.bus;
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

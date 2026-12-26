use crate::{PcmFrame10ms, TurnId};
use fluxrtc_proto::{PeerKey, ScopeEpoch, PCM_16K_10MS_SAMPLES, PRE_ROLL_FRAMES_300MS};

pub const PRE_ROLL_PCM_BYTES: usize =
    PRE_ROLL_FRAMES_300MS * PCM_16K_10MS_SAMPLES * size_of::<i16>();

/// Immutable capture binding. Even identical numeric epochs in different
/// planes must use different bindings. PeerKey includes the slab generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StreamKey {
    pub source: PeerKey,
    pub epoch: ScopeEpoch,
    pub private: bool,
}

impl StreamKey {
    pub fn matches(self, f: &PcmFrame10ms) -> bool {
        self.source == f.source_peer && self.epoch == f.scope_epoch && self.private == f.is_private
    }
}

/// Thirty raw sample blocks (9600 bytes) plus frame metadata and indices.
pub struct PreRollRing {
    key: Option<StreamKey>,
    turn: TurnId,
    frames: [PcmFrame10ms; PRE_ROLL_FRAMES_300MS],
    head: usize,
    len: usize,
}
impl PreRollRing {
    pub fn new(key: StreamKey, turn: TurnId) -> Self {
        Self {
            key: Some(key),
            turn,
            frames: [Default::default(); PRE_ROLL_FRAMES_300MS],
            head: 0,
            len: 0,
        }
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn reset(&mut self, key: StreamKey, turn: TurnId) {
        self.revoke();
        self.key = Some(key);
        self.turn = turn;
    }
    pub fn revoke(&mut self) {
        self.key = None;
        self.frames.fill(PcmFrame10ms::default());
        self.len = 0;
        self.head = 0;
    }
    /// A delayed frame cannot select a different binding or rewind an epoch.
    pub fn push(&mut self, frame: PcmFrame10ms) -> bool {
        if !self.key.is_some_and(|k| k.matches(&frame)) || frame.turn_id != self.turn {
            return false;
        }
        let cap = self.frames.len();
        self.frames[(self.head + self.len) % cap] = frame;
        if self.len == cap {
            self.head = (self.head + 1) % cap;
        } else {
            self.len += 1;
        }
        true
    }
    pub fn flush(&mut self, mut emit: impl FnMut(PcmFrame10ms)) {
        while self.len > 0 {
            let f = std::mem::take(&mut self.frames[self.head]);
            self.head = (self.head + 1) % self.frames.len();
            self.len -= 1;
            emit(f);
        }
        self.head = 0;
    }
}
impl Drop for PreRollRing {
    fn drop(&mut self) {
        self.revoke();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rebinding_clears_metadata_and_samples_in_every_slot() {
        let mut key = StreamKey {
            source: PeerKey::new(7, 3),
            epoch: ScopeEpoch(4),
            private: true,
        };
        let mut ring = PreRollRing::new(key, TurnId(2));
        for i in 0..45 {
            assert!(ring.push(PcmFrame10ms {
                source_peer: key.source,
                scope_epoch: key.epoch,
                turn_id: TurnId(2),
                pts_us: i * 10_000,
                is_private: true,
                samples: [100; PCM_16K_10MS_SAMPLES],
            }));
        }
        key.epoch = ScopeEpoch(5);
        ring.reset(key, TurnId(3));
        assert!(ring.is_empty());
        assert!(ring.frames.iter().all(|f| *f == PcmFrame10ms::default()));
        ring.revoke();
        assert!(ring.key.is_none());
    }
}

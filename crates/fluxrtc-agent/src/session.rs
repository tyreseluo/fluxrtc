use crate::{
    PacedAudioInjector, PcmFrame10ms, PreRollRing, StreamKey, Tick, TurnDetector, TurnError,
    TurnStep, TurnToken, VadEngine,
};
use fluxrtc_proto::{BargeInNotice, BargeInReason, VoiceScope};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AgentPresenceMode {
    #[default]
    ShadowListener,
    AwakenedAdvisor,
}

#[derive(Clone, Default)]
pub struct Presence(Arc<AtomicU64>);
impl Presence {
    pub fn mode(&self) -> AgentPresenceMode {
        if self.0.load(Ordering::Acquire) != 0 {
            AgentPresenceMode::AwakenedAdvisor
        } else {
            AgentPresenceMode::ShadowListener
        }
    }
    pub(crate) fn awaken(&self, turn: crate::TurnId) -> Result<AwakeGuard, TurnError> {
        self.0
            .compare_exchange(0, turn.0, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| TurnError::Full)?;
        Ok(AwakeGuard(self.0.clone(), turn.0))
    }
}
#[derive(Clone)]
pub(crate) struct AwakeGuard(Arc<AtomicU64>, u64);
impl Drop for AwakeGuard {
    fn drop(&mut self) {
        let _ = self
            .0
            .compare_exchange(self.1, 0, Ordering::AcqRel, Ordering::Acquire);
    }
}

#[derive(Debug)]
pub struct CaptureStep {
    pub step: TurnStep,
    pub notice: Option<BargeInNotice>,
}

/// One source and immutable authorized route. Changing peer, privacy or epoch
/// requires revoking and dropping this session and creating a fresh one.
pub struct AgentSession {
    key: StreamKey,
    ring: PreRollRing,
    vad: VadEngine,
    turns: TurnDetector,
    pacer: PacedAudioInjector,
    presence: Presence,
    candidate: Option<PcmFrame10ms>,
    response_started: bool,
}

impl AgentSession {
    pub fn new(key: StreamKey, pacer: PacedAudioInjector) -> Result<Self, TurnError> {
        match &pacer.route().target_scope {
            VoiceScope::Public if !key.private => {}
            VoiceScope::EarPiece { scope_epoch, .. }
                if key.private && key.epoch == *scope_epoch => {}
            _ => return Err(TurnError::WrongStream),
        }
        Ok(Self {
            key,
            ring: PreRollRing::new(key, pacer.turn_id()),
            vad: Default::default(),
            turns: Default::default(),
            pacer,
            presence: Default::default(),
            candidate: None,
            response_started: false,
        })
    }
    pub fn key(&self) -> StreamKey {
        self.key
    }
    pub fn presence(&self) -> Presence {
        self.presence.clone()
    }
    pub fn token(&self) -> TurnToken {
        self.pacer.token()
    }
    pub fn injector(&self) -> &PacedAudioInjector {
        &self.pacer
    }
    pub fn poll_audio(&mut self, now: Tick) -> Option<crate::PlaybackPacket> {
        self.pacer.poll(now)
    }
    pub fn set_tts_active(&mut self, active: bool) {
        self.turns.set_tts_active(active);
        if !active {
            self.candidate = None;
            self.pacer.set_ducked(false);
        }
    }
    /// Rotate even on normal completion. Call after the last playback
    /// packet, before attaching the capture bus for the following turn.
    pub fn finish_turn(&mut self) -> crate::TurnId {
        let next = self.pacer.finish_turn();
        self.reset_capture();
        next
    }

    fn reset_capture(&mut self) {
        self.presence.0.store(0, Ordering::Release);
        self.response_started = false;
        self.turns = TurnDetector::default();
        self.vad = VadEngine::default();
        self.candidate = None;
        if self.pacer.token_ref().is_current() {
            self.ring.reset(self.key, self.pacer.turn_id());
        } else {
            self.ring.revoke();
        }
    }

    pub(crate) fn begin_response(&mut self) -> Result<AwakeGuard, TurnError> {
        if !self.pacer.token_ref().is_current() {
            return Err(TurnError::Cancelled);
        }
        if self.presence.mode() == AgentPresenceMode::AwakenedAdvisor {
            return Err(TurnError::Full);
        }
        // A backend can finish independently, e.g. on a provider error.
        if self.response_started {
            self.finish_turn();
        }
        let guard = self.presence.awaken(self.pacer.turn_id())?;
        self.response_started = true;
        Ok(guard)
    }

    pub fn revoke(&mut self, now: Tick) -> BargeInNotice {
        self.cancel(BargeInReason::ScopeRevoked, now)
    }
    pub fn cancel(&mut self, reason: BargeInReason, now: Tick) -> BargeInNotice {
        let notice = self.pacer.interrupt(reason, now);
        self.reset_capture();
        notice
    }

    /// The callback is an ASR input only, never a public broadcast. It sees
    /// up to 30 prior blocks followed by the onset block exactly once.
    pub fn push_frame(
        &mut self,
        frame: PcmFrame10ms,
        partial: Option<&str>,
        now: Tick,
        mut emit: impl FnMut(PcmFrame10ms),
    ) -> Result<CaptureStep, TurnError> {
        if !self.key.matches(&frame) {
            return Err(TurnError::WrongStream);
        }
        let token = self.pacer.token_ref();
        if !token.is_current() || frame.turn_id != token.id() {
            return Err(TurnError::Cancelled);
        }
        let vad = self.vad.push(&frame);
        let pts = Tick(frame.pts_us);
        let step = self.turns.step(vad, partial, pts);
        if !vad.active {
            self.candidate = None;
        }
        if step != TurnStep::BargeInInterrupt {
            self.pacer.set_ducked(self.turns.duck_gain() < 1.);
        }
        let mut notice = None;
        match step {
            TurnStep::Idle => {
                self.ring.push(frame);
                self.candidate = vad.active.then_some(frame);
            }
            TurnStep::SpeechStart => {
                self.ring.flush(&mut emit);
                self.candidate = None;
                emit(frame);
            }
            TurnStep::SpeechContinue | TurnStep::TurnEnd => emit(frame),
            TurnStep::BargeInInterrupt => {
                let n = self
                    .pacer
                    .interrupt(BargeInReason::NearEndSpeechDetected, now);
                self.presence.0.store(0, Ordering::Release);
                self.response_started = false;
                self.ring.reset(self.key, n.next_turn);
                // Only the confirmed near-end utterance crosses this cut.
                // Never retag background history or model-produced audio.
                if let Some(first) = self
                    .candidate
                    .take()
                    .filter(|f| crate::turn::consecutive(Tick(f.pts_us), pts))
                {
                    emit(PcmFrame10ms {
                        turn_id: n.next_turn,
                        ..first
                    });
                }
                emit(PcmFrame10ms {
                    turn_id: n.next_turn,
                    ..frame
                });
                notice = Some(n);
            }
        }
        Ok(CaptureStep { step, notice })
    }
}

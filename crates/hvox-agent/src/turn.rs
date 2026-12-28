use crate::{Tick, VadDecision};

pub(crate) fn consecutive(previous: Tick, current: Tick) -> bool {
    current.saturating_sub_us(previous) == 10_000
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnStep {
    Idle,
    SpeechStart,
    SpeechContinue,
    TurnEnd,
    BargeInInterrupt,
}

#[derive(Default)]
pub struct TurnDetector {
    tts_active: bool,
    candidate: Option<Tick>,
    last_voice: Option<Tick>,
    endpoint: bool,
}
impl TurnDetector {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn set_tts_active(&mut self, active: bool) {
        self.tts_active = active;
        if !active {
            self.candidate = None;
        }
    }
    pub fn duck_gain(&self) -> f32 {
        if self.candidate.is_some() {
            0.15
        } else {
            1.
        }
    }
    /// Media time of the decoded 10 ms block, independent of arrival jitter.
    pub fn step(
        &mut self,
        vad: VadDecision,
        partial_transcript: Option<&str>,
        pts: Tick,
    ) -> TurnStep {
        let words = partial_transcript.map(str::trim).filter(|s| !s.is_empty());
        if let Some(text) = words {
            self.endpoint = text.ends_with(['.', '?', '!', '。', '？', '！']);
        }
        if self.tts_active && vad.active {
            let confirmed = self.candidate.is_some_and(|first| consecutive(first, pts));
            if !confirmed && words.is_none() {
                self.candidate = Some(pts);
                return TurnStep::Idle;
            }
            self.set_tts_active(false);
            self.last_voice = Some(pts);
            return TurnStep::BargeInInterrupt;
        }
        self.candidate = None;
        if vad.active {
            if self.last_voice.replace(pts).is_some() {
                TurnStep::SpeechContinue
            } else {
                TurnStep::SpeechStart
            }
        } else if let Some(last) = self.last_voice {
            let pause = if self.endpoint { 120_000 } else { 320_000 };
            if !vad.speech && pts.saturating_sub_us(last) >= pause {
                self.last_voice = None;
                self.endpoint = false;
                TurnStep::TurnEnd
            } else {
                TurnStep::SpeechContinue
            }
        } else {
            self.endpoint = false;
            TurnStep::Idle
        }
    }
}

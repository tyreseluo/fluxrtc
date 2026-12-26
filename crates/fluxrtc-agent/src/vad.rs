use crate::PcmFrame10ms;

/// RMS and floor in PCM units. Only raw activity can start or interrupt a
/// turn. The smoothed speech bit keeps short unvoiced gaps inside a turn.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct VadDecision {
    pub rms: f32,
    pub zero_crossings: u16,
    pub noise_floor: f32,
    pub active: bool,
    pub speech: bool,
}
pub struct VadEngine {
    floor: f32,
    hangover: u8,
}
impl Default for VadEngine {
    fn default() -> Self {
        Self {
            floor: 48.,
            hangover: 0,
        }
    }
}
impl VadEngine {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn push(&mut self, frame: &PcmFrame10ms) -> VadDecision {
        let mut energy = 0i64;
        let mut sum = 0i64;
        let mut crossings = 0;
        let mut previous = frame.samples[0];
        for &sample in &frame.samples {
            let x = i64::from(sample);
            sum += x;
            energy += x * x;
            crossings += u16::from((previous < 0) != (sample < 0));
            previous = sample;
        }
        let n = frame.samples.len() as f64;
        let rms = (energy as f64 / n - (sum as f64 / n).powi(2))
            .max(0.)
            .sqrt() as f32;
        // Reject DC, Nyquist clicks and high-crossing broadband hiss.
        let active = (1..=68).contains(&crossings) && rms > (self.floor * 2.6).max(150.);
        if active {
            self.hangover = 8;
        } else {
            self.hangover = self.hangover.saturating_sub(1);
            if self.hangover == 0 {
                let weight = if rms < self.floor { 0.15 } else { 0.035 };
                self.floor = (self.floor + (rms - self.floor) * weight).clamp(20., 2000.);
            }
        }
        VadDecision {
            rms,
            zero_crossings: crossings,
            noise_floor: self.floor,
            active,
            speech: active || self.hangover > 0,
        }
    }
}

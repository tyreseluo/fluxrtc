//! One bounded jitter buffer per SSRC, for 20 ms audio packets. RTP timestamps
//! identify media; sequence numbers distinguish reordered arrivals for timing.
use crate::{
    red_uplink::{unpack_blocks, Block, RedError},
    MAX_PAYLOAD,
};
use fluxrtc_proto::Tick;
use std::collections::VecDeque;

const WINDOW: usize = 64;
const FRAME_US: u64 = 20_000;
const CAPACITY: usize = 32;
const REBASE_AFTER: u8 = 5;

#[derive(Debug, PartialEq, Eq)]
pub enum Recovery {
    Primary,
    Red,
    Fec,
    Plc,
}

/// Return false on bad data or absent in-band FEC. For FEC the decoder must
/// leave the following packet available for normal decoding on the next call.
pub trait AudioDecoder {
    fn decode(&mut self, block: Block<'_>, fec: bool, out: &mut [f32]) -> bool;
}

// Keep one copy of each tier per timestamp. A corrupt primary must not
// displace an otherwise decodable redundant block.
#[derive(Default)]
struct Slot {
    index: Option<i64>,
    primary: Packet,
    red: Packet,
}
impl Slot {
    fn reset(&mut self, index: Option<i64>) {
        self.index = index;
        self.primary.data.clear();
        self.red.data.clear();
    }
    fn packet(&self, index: i64, primary: bool) -> Option<&Packet> {
        let p = if primary { &self.primary } else { &self.red };
        (self.index == Some(index) && !p.data.is_empty()).then_some(p)
    }
}
struct Packet {
    pt: u8,
    data: Vec<u8>,
}
impl Default for Packet {
    fn default() -> Self {
        Self {
            pt: 0,
            data: Vec::with_capacity(MAX_PAYLOAD),
        }
    }
}
impl Packet {
    fn block(&self, timestamp: u32) -> Block<'_> {
        Block {
            pt: self.pt,
            timestamp,
            payload: &self.data,
        }
    }
}
struct Timing {
    previous: Option<(u16, u32, Tick)>,
    deviations: [u32; WINDOW],
    count: usize,
    jitter_us: f64,
    target: u32,
}
impl Default for Timing {
    fn default() -> Self {
        Self {
            previous: None,
            deviations: [0; WINDOW],
            count: 0,
            jitter_us: 0.,
            target: 40,
        }
    }
}
impl Timing {
    fn observe(&mut self, seq: u16, ts: u32, now: Tick, rate: u32) {
        if let Some((old, stamp, at)) = self.previous {
            if (seq.wrapping_sub(old) as i16) <= 0 || now < at {
                return;
            }
            let ticks = ts.wrapping_sub(stamp);
            if (ticks as i32) <= 0 {
                return;
            }
            let expected = u64::from(ticks) * 1_000_000 / u64::from(rate);
            let deviation = now.saturating_sub_us(at).abs_diff(expected).min(1_000_000) as u32;
            self.jitter_us += (f64::from(deviation) - self.jitter_us) / 16.;
            self.deviations[self.count % WINDOW] = deviation;
            self.count = self.count.wrapping_add(1);
            let desired = (self.p95_us().div_ceil(1000) + 20).clamp(40, 160);
            self.target = desired.max(self.target - 1);
        }
        self.previous = Some((seq, ts, now));
    }
    fn p95_us(&self) -> u32 {
        let n = self.count.min(WINDOW);
        if n == 0 {
            return 0;
        }
        let mut copy = self.deviations;
        *copy[..n].select_nth_unstable((n * 95).div_ceil(100) - 1).1
    }
}

pub struct JitterBuffer {
    rate: u32,
    step: u32,
    timing: Timing,
    packets: [Slot; CAPACITY],
    // Unwrapped frame number of next, independent of the RTP clock origin.
    cursor: i64,
    late_run: u8,
    next: Option<(u32, Tick)>,
    started: bool,
    plc: PitchPlc,
}
impl JitterBuffer {
    /// For example, G.722 uses 8000 RTP ticks/s but 16000 decoded samples/s.
    pub fn new(rtp_hz: u32, pcm_hz: u32) -> Self {
        assert!((8000..=192000).contains(&rtp_hz) && rtp_hz.is_multiple_of(50));
        assert!((8000..=192000).contains(&pcm_hz) && pcm_hz.is_multiple_of(50));
        Self {
            rate: rtp_hz,
            step: rtp_hz / 50,
            timing: Timing::default(),
            packets: std::array::from_fn(|_| Slot::default()),
            cursor: 0,
            late_run: 0,
            next: None,
            started: false,
            plc: PitchPlc::new(pcm_hz as usize / 50),
        }
    }
    pub fn target_ms(&self) -> u32 {
        self.timing.target
    }
    pub fn p95_us(&self) -> u32 {
        self.timing.p95_us()
    }
    pub fn jitter_ms(&self) -> f64 {
        self.timing.jitter_us / 1000.
    }
    pub fn deadline(&self) -> Option<Tick> {
        self.next.map(|(_, t)| t)
    }
    pub fn push_red(
        &mut self,
        seq: u16,
        timestamp: u32,
        arrival: Tick,
        payload: &[u8],
    ) -> Result<bool, RedError> {
        let blocks = unpack_blocks(timestamp, payload)?;
        let (&primary, history) = blocks.as_slice().split_last().ok_or(RedError::Truncated)?;
        let accepted = self.push(seq, arrival, primary);
        for &block in history {
            self.insert(block, false);
        }
        Ok(accepted)
    }
    pub fn push(&mut self, seq: u16, arrival: Tick, b: Block<'_>) -> bool {
        if b.payload.is_empty() || b.payload.len() > MAX_PAYLOAD || b.pt >= 128 {
            return false;
        }
        let ts = b.timestamp;
        let (expected, due) = self.next.unwrap_or((ts, arrival.saturating_add_us(40_000)));
        let delta = ts.wrapping_sub(expected) as i32;
        let window = (self.step * CAPACITY as u32) as i32;
        if delta < window && delta % self.step as i32 != 0 {
            return false;
        }
        if delta < 0 && self.started {
            let advances = self.timing.previous.is_some_and(|(old, stamp, at)| {
                (seq.wrapping_sub(old) as i16) > 0
                    && (ts.wrapping_sub(stamp) as i32) > 0
                    && arrival >= at
            });
            if !advances {
                self.late_run = 0;
                return false;
            }
            // A single reordered packet cannot rewind playout. Require a
            // stream progressing in both RTP domains while we are concealing.
            if self.plc.missing > 0 {
                self.late_run += 1;
            }
            if self.late_run < REBASE_AFTER {
                self.observe(seq, ts, arrival);
                return false;
            }
            self.reanchor(ts, arrival);
        } else if delta >= window {
            self.reanchor(ts, arrival);
        } else if delta < 0 {
            if delta <= -window {
                return false;
            }
            self.cursor += i64::from(delta / self.step as i32);
            self.next = Some((ts, due));
            for slot in &mut self.packets {
                if slot
                    .index
                    .is_some_and(|index| index >= self.cursor + CAPACITY as i64)
                {
                    slot.reset(None);
                }
            }
        } else {
            self.next = Some((expected, due));
        }
        self.late_run = 0;
        if !self.insert(b, true) {
            return false;
        }
        self.observe(seq, ts, arrival);
        true
    }
    fn reanchor(&mut self, ts: u32, arrival: Tick) {
        for slot in &mut self.packets {
            slot.reset(None);
        }
        self.plc.reset();
        self.timing = Timing::default();
        // During rebuffering, retain the post-start guard against old packets.
        self.cursor = 0;
        self.next = Some((
            ts,
            arrival.saturating_add_us(u64::from(self.target_ms()) * 1000),
        ));
    }
    fn observe(&mut self, seq: u16, ts: u32, arrival: Tick) {
        let before = self.target_ms();
        self.timing.observe(seq, ts, arrival, self.rate);
        let shift = (i64::from(self.target_ms()) - i64::from(before)) * 1000;
        if let Some((_, at)) = &mut self.next {
            at.0 = at.0.saturating_add_signed(shift)
        }
    }
    fn insert(&mut self, b: Block<'_>, primary: bool) -> bool {
        let Some((expected, _)) = self.next else {
            return false;
        };
        let offset = b.timestamp.wrapping_sub(expected);
        if !offset.is_multiple_of(self.step) || offset / self.step >= CAPACITY as u32 {
            return false;
        }
        // Subtract before dividing, even across u32 wrap. A generation
        // tag prevents stale data aliasing after 32 frames.
        let index = self.cursor + i64::from(offset / self.step);
        let slot = &mut self.packets[index as usize % CAPACITY];
        if slot.index != Some(index) {
            slot.reset(Some(index))
        }
        let destination = if primary {
            &mut slot.primary
        } else {
            &mut slot.red
        };
        if !destination.data.is_empty() {
            return false;
        }
        destination.pt = b.pt;
        destination.data.extend_from_slice(b.payload);
        true
    }
    /// Render exactly one 20 ms frame when due. A None result leaves output
    /// untouched; use deadline() to drive the next call even during loss.
    pub fn render(
        &mut self,
        now: Tick,
        decoder: &mut impl AudioDecoder,
        out: &mut [f32],
    ) -> Option<Recovery> {
        let (ts, due) = self.next?;
        if now < due || out.len() != self.plc.frame {
            return None;
        }
        self.started = true;
        let next = ts.wrapping_add(self.step);
        self.next = Some((next, due.saturating_add_us(FRAME_US)));
        let index = self.cursor;
        self.cursor += 1;
        let slot = &self.packets[index as usize % CAPACITY];
        let fec = self.packets[self.cursor as usize % CAPACITY].packet(self.cursor, true);
        for (mode, timestamp, packet) in [
            (Recovery::Primary, ts, slot.packet(index, true)),
            (Recovery::Red, ts, slot.packet(index, false)),
            (Recovery::Fec, next, fec),
        ] {
            if packet
                .is_some_and(|p| decoder.decode(p.block(timestamp), mode == Recovery::Fec, out))
            {
                self.late_run = 0;
                self.plc.accept(out);
                return Some(mode);
            }
        }
        self.plc.conceal(out);
        Some(Recovery::Plc)
    }
}

// Estimate the best matching pitch period once per burst. Repeat that period,
// never the full packet. Continue phase across packet boundaries, crossfade
// both joins and reach silence with a raised cosine at 120 ms.
struct PitchPlc {
    history: VecDeque<f32>,
    frame: usize,
    lag: usize,
    missing: usize,
}
impl PitchPlc {
    fn new(frame: usize) -> Self {
        Self {
            history: VecDeque::with_capacity(2 * frame),
            frame,
            lag: 0,
            missing: 0,
        }
    }
    fn reset(&mut self) {
        self.history.clear();
        self.missing = 0;
        self.lag = 0;
    }
    fn accept(&mut self, out: &mut [f32]) {
        if self.missing > 0 {
            let n = self.frame / 4;
            for (i, s) in out.iter_mut().take(n).enumerate() {
                let w = i as f32 / n as f32;
                *s = w * *s + (1. - w) * self.predict(self.missing + i);
            }
            self.reset();
        }
        if self.history.len() == 2 * self.frame {
            self.history.drain(..self.frame);
        }
        self.history.extend(out.iter().copied());
    }
    fn period(&self) -> usize {
        let end = self.history.len();
        let mut best = (0.5, 0);
        // Compare the last 8 ms against candidate periods of 2.5–12 ms.
        let stride = (self.frame / 160).max(1);
        for lag in (self.frame / 8..=self.frame * 3 / 5).step_by(stride) {
            let mut energy = 1e-6;
            let mut dot = 0.;
            for i in (end - self.frame * 2 / 5..end).step_by(stride) {
                let (a, b) = (self.history[i], self.history[i - lag]);
                energy += a * a + b * b;
                dot += 2. * a * b;
            }
            let score = dot / energy;
            if score > best.0 {
                best = (score, lag)
            }
        }
        best.1
    }
    fn predict(&self, i: usize) -> f32 {
        if self.history.is_empty() || i >= 6 * self.frame {
            return 0.;
        }
        let last = self.history[self.history.len() - 1];
        let blend = (i as f32 / (self.frame / 10) as f32).min(1.);
        let pitch = if self.lag == 0 {
            0.
        } else {
            // Crossfade the last 2 ms toward the preceding cycle. At the
            // wrap the samples are adjacent even when pitch is approximate.
            let pos = i % self.lag;
            let index = self.history.len() - self.lag + pos;
            let overlap = self.frame / 10;
            let left = self.lag - pos;
            if left <= overlap {
                let w = (left - 1) as f32 / overlap as f32;
                w * self.history[index] + (1. - w) * self.history[index - self.lag]
            } else {
                self.history[index]
            }
        };
        let gain = 0.5 + 0.5 * (std::f32::consts::PI * i as f32 / (6 * self.frame) as f32).cos();
        (last + (pitch - last) * blend) * gain
    }
    fn conceal(&mut self, out: &mut [f32]) {
        if self.missing == 0 && !self.history.is_empty() {
            self.lag = self.period()
        }
        for (i, s) in out.iter_mut().enumerate() {
            *s = self.predict(self.missing + i)
        }
        self.missing = (self.missing + self.frame).min(6 * self.frame);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Decode(bool);
    impl AudioDecoder for Decode {
        fn decode(&mut self, b: Block<'_>, fec: bool, out: &mut [f32]) -> bool {
            out.fill(b.payload[0] as f32 / 100.);
            (!fec || self.0) && b.payload[0] != 0
        }
    }
    fn b(timestamp: u32) -> Block<'static> {
        Block {
            timestamp,
            pt: 9,
            payload: &[2],
        }
    }
    fn play(j: &mut JitterBuffer, fec: bool) -> Recovery {
        j.render(j.deadline().unwrap(), &mut Decode(fec), &mut [0.; 320])
            .unwrap()
    }
    #[test]
    fn sustained_200ms_delay_reanchors_instead_of_infinite_plc() {
        let mut j = JitterBuffer::new(8000, 16000);
        j.push(0, Tick::ZERO, b(0));
        let mut delivered = 0;
        let mut dropped = 0;
        for i in 1..=256u16 {
            let arrival = Tick::from_millis(u64::from(i) * 20 + 200);
            while j.deadline().unwrap() <= arrival {
                if play(&mut j, false) == Recovery::Primary {
                    delivered += 1
                }
            }
            if !j.push(i, arrival, b(u32::from(i) * 160)) {
                dropped += 1
            }
        }
        assert!(delivered > 240 && dropped < 10);
        assert_eq!(j.target_ms(), 40);
        assert_eq!(play(&mut j, false), Recovery::Primary);
    }
    #[test]
    fn reordered_packet_cannot_rewind_a_fresh_anchor() {
        let mut j = JitterBuffer::new(8000, 16000);
        j.push(0, Tick::ZERO, b(0));
        for _ in 0..12 {
            play(&mut j, false);
        }
        for i in 1..=5u16 {
            j.push(
                i,
                Tick::from_millis(300 + 20 * u64::from(i)),
                b(160 * u32::from(i)),
            );
        }
        let anchor = j.next;
        assert_eq!(anchor.unwrap().0, 800);
        assert!(!j.push(3, Tick::from_millis(401), b(480)));
        assert_eq!(j.next, anchor);
    }
    #[test]
    fn repeated_old_packets_do_not_rewind_the_clock() {
        let mut j = JitterBuffer::new(8000, 16000);
        j.push(10, Tick::ZERO, b(1600));
        for _ in 0..10 {
            play(&mut j, false);
        }
        let start = j.next.unwrap().0;
        for i in 0..10 {
            assert!(!j.push(11, Tick(250000 + i), b(1760)));
        }
        assert_eq!(j.next.unwrap().0, start);
        assert!(j.started);
    }
    #[test]
    fn ring_reuses_primary_and_red_across_timestamp_wrap_and_multiple_laps() {
        let mut j = JitterBuffer::new(48000, 16000);
        let storage = j
            .packets
            .each_ref()
            .map(|slot| (slot.primary.data.as_ptr(), slot.red.data.as_ptr()));
        let mut ts = u32::MAX - 1234;
        j.push(65534, Tick::ZERO, b(ts));
        for i in 1..=128u32 {
            let next = ts.wrapping_add(960);
            let red = crate::red_uplink::pack(b(next), &[b(ts)]).unwrap();
            j.push_red(
                65534u16.wrapping_add(i as u16),
                next,
                Tick(u64::from(i) * 20000),
                &red,
            )
            .unwrap();
            assert_eq!(play(&mut j, true), Recovery::Primary);
            ts = next;
        }
        assert_eq!(play(&mut j, true), Recovery::Primary);
        assert_eq!(play(&mut j, true), Recovery::Plc);
        assert_eq!(
            storage,
            j.packets
                .each_ref()
                .map(|slot| (slot.primary.data.as_ptr(), slot.red.data.as_ptr()))
        );
    }
    #[test]
    fn g722_prebuffer_and_reorder() {
        let mut j = JitterBuffer::new(8000, 16000);
        j.push(1, Tick::ZERO, b(160));
        j.push(0, Tick(500), b(0));
        assert_eq!(
            j.render(Tick(39999), &mut Decode(true), &mut [0.; 320]),
            None
        );
        assert_eq!(play(&mut j, false), Recovery::Primary);
        assert_eq!(play(&mut j, false), Recovery::Primary);
        assert!(!j.push(2, Tick(60000), b(160)));
    }
    #[test]
    fn primary_beats_red_and_timestamp_deduplicates() {
        let mut j = JitterBuffer::new(8000, 16000);
        j.push(0, Tick::ZERO, b(0));
        let red = crate::red_uplink::pack(b(320), &[b(0), b(160)]).unwrap();
        j.push_red(2, 320, Tick(40000), &red).unwrap();
        assert!(j.push(1, Tick(41000), b(160)));
        assert!(!j.push(1, Tick(42000), b(160)));
        for _ in 0..3 {
            assert_eq!(play(&mut j, true), Recovery::Primary)
        }
    }
    #[test]
    fn corrupt_primary_uses_one_redundant_copy() {
        let mut j = JitterBuffer::new(8000, 16000);
        j.push(
            0,
            Tick::ZERO,
            Block {
                payload: &[0],
                ..b(0)
            },
        );
        let red = crate::red_uplink::pack(b(160), &[b(0)]).unwrap();
        j.push_red(1, 160, Tick(20000), &red).unwrap();
        assert_eq!(play(&mut j, true), Recovery::Red);
        assert_eq!(play(&mut j, true), Recovery::Primary);
    }
    #[test]
    fn late_samples_increase_future_target() {
        let mut j = JitterBuffer::new(8000, 16000);
        j.push(0, Tick::ZERO, b(0));
        play(&mut j, false);
        play(&mut j, false);
        assert!(!j.push(1, Tick(100000), b(160)));
        assert_eq!(j.target_ms(), 100);
        assert_eq!(j.deadline(), Some(Tick(140000)));
    }
    #[test]
    fn two_missing_packets_recovered_before_fec() {
        let mut j = JitterBuffer::new(8000, 16000);
        j.push(0, Tick::ZERO, b(0));
        let red = crate::red_uplink::pack(b(480), &[b(160), b(320)]).unwrap();
        j.push_red(3, 480, Tick(60000), &red).unwrap();
        for expected in [
            Recovery::Primary,
            Recovery::Red,
            Recovery::Red,
            Recovery::Primary,
            Recovery::Plc,
        ] {
            assert_eq!(play(&mut j, true), expected);
        }
    }
    #[test]
    fn fec_does_not_consume_next_or_break_wrap() {
        let mut j = JitterBuffer::new(8000, 16000);
        j.push(65535, Tick::ZERO, b(0u32.wrapping_sub(320)));
        j.push(1, Tick(40000), b(0));
        for expected in [Recovery::Primary, Recovery::Fec, Recovery::Primary] {
            assert_eq!(play(&mut j, true), expected);
        }
        assert_eq!(j.jitter_ms(), 0.);
    }
    #[test]
    fn adaptive_guard_fast_rise_slow_decay() {
        let mut j = JitterBuffer::new(8000, 16000);
        j.push(0, Tick::ZERO, b(0));
        j.push(1, Tick(80000), b(160));
        assert_eq!((j.p95_us(), j.target_ms()), (60000, 80));
        j.push(2, Tick(300000), b(320));
        assert_eq!(j.target_ms(), 160);
        assert!(j.jitter_ms() > 0.);
        for i in 3..40 {
            j.push(
                i,
                Tick(260000 + 20000 * u64::from(i)),
                b(160 * u32::from(i)),
            );
            play(&mut j, false);
        }
        assert!((130..160).contains(&j.target_ms()));
        for i in 40..220 {
            j.push(
                i,
                Tick(260000 + 20000 * u64::from(i)),
                b(160 * u32::from(i)),
            );
            play(&mut j, false);
        }
        assert_eq!(j.target_ms(), 40);
    }
    #[test]
    fn pitch_and_phase_fade_across_burst() {
        let mut plc = PitchPlc::new(320);
        let mut frame =
            std::array::from_fn::<_, 320, _>(|i| (i as f32 * std::f32::consts::TAU / 80.).sin());
        plc.accept(&mut frame);
        let mut last = frame[319];
        let mut energy = 320.;
        for i in 0..7 {
            plc.conceal(&mut frame);
            assert_eq!(plc.lag, 80);
            assert!((last - frame[0]).abs() < 0.1);
            let power = frame.iter().map(|v| v * v).sum::<f32>();
            assert!(power < energy);
            if i == 3 {
                assert!(power > 1.)
            }
            last = frame[319];
            energy = power;
        }
        assert_eq!(energy, 0.);
        let mut next = [1.; 320];
        plc.accept(&mut next);
        assert_eq!((next[0], next[319]), (0., 1.));
    }
}

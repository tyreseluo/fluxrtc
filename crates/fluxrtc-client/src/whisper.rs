//! One controller per microphone, owned by the serial capture/encoding driver.
//! Keep consuming hardware capture while muted. Never synthesize samples to
//! advance the tail. For grant validation use ticks in the issuer's clock domain.
//! Send synchronously from dispatch/retransmit. Drain take_pending_revocation
//! after each driver tick (including poll during capture stalls) and signal any
//! epoch returned by it or end_whisper. Do not cache packets downstream.
use crate::red_uplink::{RedError, RedUplinkController, UplinkPacket};
use fluxrtc_proto::{
    RoomEpoch, ScopeEpoch, SignedWhisperGrant, Tick, WHISPER_TAIL_GUARD_SAMPLES_48K,
};
use std::{
    collections::VecDeque,
    f64::consts::{PI, SQRT_2},
};

const ACK_TIMEOUT_US: u64 = 3_000_000;
const LOCAL_SAMPLES: usize = 30 * 16_000;
const FRAME: usize = 960;
const MAX_QUEUED: usize = 15;
const MAX_RETRANSMIT: usize = 50;

#[derive(Clone, Debug)]
pub struct Binding {
    pub room_id: String,
    pub room_epoch: RoomEpoch,
    pub owner_peer_id: String,
    pub public_mid: String,
    pub dedicated_mid: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WhisperRequestId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    PublicActive,
    PublicMuted,
    AwaitingGrant,
    AwaitingActivation(ScopeEpoch),
    LocalOnly,
    Private(ScopeEpoch),
    Tail,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route<'a> {
    Public { mid: &'a str },
    Private { mid: &'a str, epoch: ScopeEpoch },
}

struct Encoded {
    seq: u16,
    timestamp: u32,
    packet: UplinkPacket,
}

/// E owns ALL stateful codec/FEC history and starts clean on Default.
/// Controller-owned PCM, encoded frames and RTX history share its lifetime.
struct Lane<E> {
    codec: E,
    pcm: VecDeque<i16>,
    red: RedUplinkController,
    primary_pt: Option<u8>,
    scratch: Vec<u8>,
    free: Vec<Vec<u8>>,
    ready: VecDeque<Encoded>,
    rtx: VecDeque<Encoded>,
}
impl<E: Default> Lane<E> {
    fn new() -> Self {
        Self {
            codec: E::default(),
            pcm: VecDeque::with_capacity(MAX_QUEUED * FRAME),
            red: Default::default(),
            primary_pt: None,
            scratch: Vec::new(),
            free: Vec::with_capacity(MAX_RETRANSMIT + MAX_QUEUED),
            ready: VecDeque::with_capacity(MAX_QUEUED),
            rtx: VecDeque::with_capacity(MAX_RETRANSMIT),
        }
    }
    fn purge(&mut self) {
        self.pcm.clear();
        self.reset_encoded();
    }
    fn reset_encoded(&mut self) {
        self.primary_pt = None;
        self.scratch.clear();
        for mut frame in self.ready.drain(..).chain(self.rtx.drain(..)) {
            frame.packet.payload.clear();
            self.free.push(frame.packet.payload);
        }
        self.red.reset();
        self.codec = E::default();
    }
}

pub struct WhisperUplinkController<E = ()> {
    binding: Binding,
    state: State,
    prior_public_mic_enabled: bool,
    host_force_muted: bool,
    pending_revocation: Option<ScopeEpoch>,
    request: WhisperRequestId,
    expires: Tick,
    public_red: Option<u8>,
    private_red: Option<u8>,
    requested: Tick,
    deadline: Tick,
    highest_epoch: Option<ScopeEpoch>,
    tail: usize,
    input_hz: u32,
    local: VecDeque<i16>,
    local_dsp: VoiceResampler,
    wire_dsp: VoiceResampler,
    lane: Lane<E>,
}
impl WhisperUplinkController {
    pub fn new(binding: Binding, input_hz: u32, enabled: bool) -> Self {
        Self::with_codec(binding, input_hz, enabled)
    }
}
impl<E: Default> WhisperUplinkController<E> {
    pub fn with_codec(binding: Binding, input_hz: u32, enabled: bool) -> Self {
        assert!(
            !binding.public_mid.is_empty()
                && !binding.dedicated_mid.is_empty()
                && binding.public_mid != binding.dedicated_mid,
            "distinct MIDs required"
        );
        Self {
            binding,
            input_hz,
            prior_public_mic_enabled: enabled,
            host_force_muted: false,
            state: if enabled {
                State::PublicActive
            } else {
                State::PublicMuted
            },
            pending_revocation: None,
            request: WhisperRequestId(0),
            expires: Tick::ZERO,
            public_red: None,
            private_red: None,
            requested: Tick::ZERO,
            deadline: Tick::ZERO,
            highest_epoch: None,
            tail: 0,
            local: VecDeque::new(),
            local_dsp: VoiceResampler::new(input_hz, 16_000),
            wire_dsp: VoiceResampler::new(input_hz, 48_000),
            lane: Lane::new(),
        }
    }
    pub fn state(&self) -> State {
        self.state
    }
    pub fn remaining_tail_samples(&self) -> usize {
        self.tail
    }
    fn purge_wire(&mut self) {
        self.lane.purge();
        self.wire_dsp.reset();
    }
    fn restore(&mut self) {
        self.state = if self.prior_public_mic_enabled && !self.host_force_muted {
            State::PublicActive
        } else {
            State::PublicMuted
        };
    }
    pub fn set_public_mic(&mut self, enabled: bool) {
        if !enabled {
            self.prior_public_mic_enabled = false;
            if self.state == State::PublicActive {
                self.state = State::PublicMuted;
                self.purge_wire();
            }
        } else if self.state == State::PublicMuted && !self.host_force_muted {
            self.prior_public_mic_enabled = true;
            self.restore();
        }
    }
    pub fn set_host_force_muted(&mut self, muted: bool) {
        self.host_force_muted = muted;
        if muted {
            self.set_public_mic(false)
        }
    }
    /// Returns None for nested begins. Echo the ID through authenticated
    /// signaling. A new private turn during a tail
    /// preserves the original public intent and starts a fresh guard on end.
    pub fn begin_whisper(&mut self, targets: Vec<String>, now: Tick) -> Option<WhisperRequestId> {
        match self.state {
            State::PublicActive => self.prior_public_mic_enabled = true,
            State::PublicMuted => self.prior_public_mic_enabled = false,
            State::Tail => self.tail = 0,
            _ => return None,
        }
        self.state = State::LocalOnly;
        self.purge_wire();
        self.lane
            .red
            .set_red_pt(self.private_red)
            .expect("validated PT");
        self.request = WhisperRequestId(self.request.0.checked_add(1)?);
        self.local.clear();
        self.local.reserve_exact(LOCAL_SAMPLES);
        self.local_dsp.reset();
        self.requested = now;
        self.deadline = now.saturating_add_us(ACK_TIMEOUT_US);
        if !targets.is_empty() {
            self.state = State::AwaitingGrant
        }
        Some(self.request)
    }

    /// Only accept a receipt from this session's authenticated signaling channel.
    /// Echo the returned opaque grant in ActivateWhisperTrack with the same
    /// request ID. Only the server verifies the MAC, owner and target bindings.
    /// Never substitute the current ID for a missing ID in a receipt.
    pub fn on_whisper_grant_issued(
        &mut self,
        request: WhisperRequestId,
        dedicated_mid: &str,
        epoch: ScopeEpoch,
        expires_at_us: u64,
        grant: SignedWhisperGrant,
        now: Tick,
    ) -> Option<SignedWhisperGrant> {
        self.poll(now);
        if request != self.request || self.state != State::AwaitingGrant {
            return None;
        }
        let expires = Tick(expires_at_us);
        if dedicated_mid != self.binding.dedicated_mid
            || now < self.requested
            || now >= expires
            || self.highest_epoch.is_some_and(|old| epoch <= old)
            || grant.payload_b64.is_empty()
            || grant.mac_b64.is_empty()
        {
            self.grant_failed(request);
            return None;
        }
        self.highest_epoch = Some(epoch);
        self.expires = expires;
        self.deadline = self.deadline.min(expires);
        self.requested = now;
        self.state = State::AwaitingActivation(epoch);
        Some(grant)
    }

    /// Call only for the server's authenticated track activation ACK.
    pub fn on_whisper_track_activated(
        &mut self,
        request: WhisperRequestId,
        epoch: ScopeEpoch,
        now: Tick,
    ) -> bool {
        self.poll(now);
        if self.request != request
            || self.state != State::AwaitingActivation(epoch)
            || now < self.requested
        {
            return false;
        }
        self.deadline = self.expires;
        self.state = State::Private(epoch);
        true
    }
    /// A server revocation consumes any matching local obligation, including
    /// when it crosses a timeout or a new press in flight.
    pub fn on_scope_revoked(&mut self, epoch: ScopeEpoch) {
        self.highest_epoch = self.highest_epoch.max(Some(epoch));
        if self.pending_revocation == Some(epoch) {
            self.pending_revocation = None;
        }
        if self.state == State::Private(epoch) || self.state == State::AwaitingActivation(epoch) {
            self.state = State::LocalOnly;
            self.purge_wire();
        }
    }
    pub fn scope_revoked(&mut self, epoch: ScopeEpoch) {
        self.on_scope_revoked(epoch);
    }
    pub fn grant_failed(&mut self, request: WhisperRequestId) {
        if request != self.request {
            return;
        }
        // An activation ACK can be lost after the server has installed the
        // scope. Only release can start another turn, and drains this slot.
        match self.state {
            State::AwaitingActivation(e) | State::Private(e) => self.pending_revocation = Some(e),
            State::AwaitingGrant => {}
            _ => return,
        }
        self.state = State::LocalOnly;
        self.purge_wire();
    }
    #[must_use = "signal RevokeWhisperScope for the returned epoch"]
    pub fn take_pending_revocation(&mut self) -> Option<ScopeEpoch> {
        self.pending_revocation.take()
    }
    pub fn poll(&mut self, now: Tick) {
        if now >= self.deadline {
            self.grant_failed(self.request);
        }
    }
    /// Take the local utterance before ending. Undrained private data is purged.
    pub fn take_local_pcm(&mut self) -> Vec<i16> {
        let mut out: Vec<_> = self.local.drain(..).collect();
        fade_out(&mut out, 16_000);
        out
    }
    #[must_use = "signal RevokeWhisperScope for the returned epoch"]
    pub fn end_whisper(&mut self) -> Option<ScopeEpoch> {
        let epoch = match self.state {
            State::Private(e) | State::AwaitingActivation(e) => Some(e),
            State::LocalOnly | State::AwaitingGrant => self.take_pending_revocation(),
            _ => return None,
        };
        self.state = State::Tail;
        self.tail = (u64::from(self.input_hz) * WHISPER_TAIL_GUARD_SAMPLES_48K as u64)
            .div_ceil(48_000) as usize;
        self.purge_wire();
        self.lane
            .red
            .set_red_pt(self.public_red)
            .expect("validated PT");
        self.local.clear();
        self.local_dsp.reset();
        epoch
    }
    /// Mono normalized hardware samples. Split straddling callbacks exactly
    /// at the guard boundary, before either filter or resampler sees the data.
    pub fn capture(&mut self, now: Tick, mut input: &[f32]) {
        self.poll(now);
        if self.state == State::Tail {
            let skip = self.tail.min(input.len());
            input = &input[skip..];
            self.tail -= skip;
            if self.tail != 0 {
                return;
            }
            self.restore();
        }
        if matches!(
            self.state,
            State::LocalOnly
                | State::AwaitingGrant
                | State::AwaitingActivation(_)
                | State::Private(_)
        ) {
            let buffer = &mut self.local;
            self.local_dsp.process(input, |s| {
                if buffer.len() == LOCAL_SAMPLES {
                    buffer.pop_front();
                }
                buffer.push_back(s);
            });
        }
        if matches!(self.state, State::PublicActive | State::Private(_)) {
            let pcm = &mut self.lane.pcm;
            self.wire_dsp.process(input, |s| {
                if pcm.len() == FRAME * MAX_QUEUED {
                    pcm.drain(..FRAME);
                }
                pcm.push_back(s);
            });
        }
    }
    pub fn observe_feedback(&mut self, late: u32, lost: u32, expected: u32) {
        self.lane.red.observe_feedback(late, lost, expected);
    }
    /// RED negotiation belongs to a specific MID. Re-negotiating the
    /// active MID invalidates all queued and retransmittable wire packets,
    /// including when a codec changes while reusing its previous numeric PT.
    pub fn set_red_pt(&mut self, mid: &str, pt: Option<u8>) -> Result<(), RedError> {
        if pt.is_some_and(|v| v >= 128) {
            return Err(RedError::InvalidBlock);
        }
        let private = mid == self.binding.dedicated_mid;
        if !private && mid != self.binding.public_mid {
            return Err(RedError::InvalidBlock);
        }
        if private {
            self.private_red = pt
        } else {
            self.public_red = pt
        }
        let using_public = matches!(
            self.state,
            State::PublicActive | State::PublicMuted | State::Tail
        );
        if private != using_public {
            self.lane.reset_encoded();
            self.lane.red.set_red_pt(pt)?;
        }
        Ok(())
    }

    /// Encode once per 20 ms of captured PCM. The callback must use only E
    /// for persistent codec state. RTP timestamp and PT refer to the primary.
    pub fn encode_next(
        &mut self,
        now: Tick,
        seq: u16,
        timestamp: u32,
        pt: u8,
        budget_bps: u32,
        encode: impl FnOnce(&mut E, &[i16; FRAME]) -> Vec<u8>,
    ) -> Result<bool, RedError> {
        self.encode_next_into(now, seq, timestamp, pt, budget_bps, |codec, pcm, out| {
            *out = encode(codec, pcm)
        })
    }

    /// Reusable output version for codecs that can write to caller storage.
    pub fn encode_next_into(
        &mut self,
        now: Tick,
        seq: u16,
        timestamp: u32,
        pt: u8,
        budget_bps: u32,
        encode: impl FnOnce(&mut E, &[i16; FRAME], &mut Vec<u8>),
    ) -> Result<bool, RedError> {
        self.poll(now);
        let lane = &mut self.lane;
        if pt >= 128 || lane.red.red_pt() == Some(pt) {
            return Err(RedError::InvalidBlock);
        }
        if lane.primary_pt.is_some_and(|old| old != pt) {
            lane.reset_encoded();
        }
        lane.primary_pt = Some(pt);
        if lane.pcm.len() < FRAME || lane.ready.len() >= MAX_QUEUED {
            return Ok(false);
        }
        let mut frame = [0; FRAME];
        for (s, x) in frame.iter_mut().zip(lane.pcm.drain(..FRAME)) {
            *s = x
        }
        lane.scratch.clear();
        encode(&mut lane.codec, &frame, &mut lane.scratch);
        let mut wire = lane
            .free
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(crate::MAX_PAYLOAD));
        let info = lane.red.encode_owned_into(
            pt,
            timestamp,
            &mut lane.scratch,
            20,
            budget_bps,
            &mut wire,
        )?;
        let packet = info.with_payload(wire);
        lane.ready.push_back(Encoded {
            seq,
            timestamp,
            packet,
        });
        Ok(true)
    }
    fn route(&self) -> Option<Route<'_>> {
        match self.state {
            State::PublicActive => Some(Route::Public {
                mid: &self.binding.public_mid,
            }),
            State::Private(epoch) => Some(Route::Private {
                mid: &self.binding.dedicated_mid,
                epoch,
            }),
            _ => None,
        }
    }
    pub fn dispatch(
        &mut self,
        now: Tick,
        send: impl FnOnce(Route<'_>, u16, u32, &UplinkPacket),
    ) -> bool {
        self.poll(now);
        let Some(p) = self.lane.ready.pop_front() else {
            return false;
        };
        let Some(route) = self.route() else {
            return false;
        };
        send(route, p.seq, p.timestamp, &p.packet);
        if self.lane.rtx.len() == MAX_RETRANSMIT {
            if let Some(mut old) = self.lane.rtx.pop_front() {
                old.packet.payload.clear();
                self.lane.free.push(old.packet.payload);
            }
        }
        self.lane.rtx.push_back(p);
        true
    }
    pub fn retransmit(
        &mut self,
        now: Tick,
        seq: u16,
        send: impl FnOnce(Route<'_>, u16, u32, &UplinkPacket),
    ) -> bool {
        self.poll(now);
        let Some(route) = self.route() else {
            return false;
        };
        let Some(p) = self.lane.rtx.iter().find(|p| p.seq == seq) else {
            return false;
        };
        send(route, seq, p.timestamp, &p.packet);
        true
    }
}

/// Bilinear-transform second-order Butterworth with a prewarped 80 Hz cutoff.
/// The optional low-pass precedes decimation. Integer phase carries across
/// callback boundaries; no output slot is padded with an artificial zero.
struct Biquad {
    b: [f64; 3],
    a: [f64; 2],
    z: [f64; 2],
}
impl Biquad {
    fn new(rate: u32, cut: f64, high: bool) -> Self {
        let k = (PI * cut / rate as f64).tan();
        let norm = 1. / (1. + SQRT_2 * k + k * k);
        let gain = if high { norm } else { k * k * norm };
        Self {
            b: [gain, if high { -2. * gain } else { 2. * gain }, gain],
            a: [2. * (k * k - 1.) * norm, (1. - SQRT_2 * k + k * k) * norm],
            z: [0.; 2],
        }
    }
    fn apply(&mut self, x: f64) -> f64 {
        let y = self.b[0] * x + self.z[0];
        self.z = [
            self.b[1] * x - self.a[0] * y + self.z[1],
            self.b[2] * x - self.a[1] * y,
        ];
        y
    }
}
pub struct VoiceResampler {
    input: u32,
    output: u32,
    phase: u32,
    previous: Option<f64>,
    high: Biquad,
    low: Option<Biquad>,
}
impl VoiceResampler {
    pub fn new(input: u32, output: u32) -> Self {
        assert!((8000..=384000).contains(&input) && (8000..=384000).contains(&output));
        Self {
            input,
            output,
            phase: 0,
            previous: None,
            high: Biquad::new(input, 80., true),
            low: (output < input).then(|| Biquad::new(input, 0.45 * output as f64, false)),
        }
    }
    pub fn reset(&mut self) {
        self.phase = 0;
        self.previous = None;
        self.high.z = [0.; 2];
        if let Some(low) = &mut self.low {
            low.z = [0.; 2]
        }
    }
    pub fn process(&mut self, src: &[f32], mut emit: impl FnMut(i16)) {
        let sanitize = |s: f32| {
            if s.is_finite() {
                s.clamp(-1., 1.) as f64
            } else {
                0.
            }
        };
        let quantize = |s: f64| (s * 32767.).round() as i16;
        if self.input == self.output {
            for &sample in src {
                emit(quantize(self.high.apply(sanitize(sample))))
            }
            return;
        }
        let scale = 1. / self.output as f64;
        for &sample in src {
            let mut x = self.high.apply(sanitize(sample));
            if let Some(low) = &mut self.low {
                x = low.apply(x)
            }
            let prev = self.previous.replace(x).unwrap_or(x);
            self.phase += self.output;
            while self.phase >= self.input {
                self.phase -= self.input;
                let y = x + (prev - x) * self.phase as f64 * scale;
                emit(quantize(y));
            }
        }
    }
}
/// Apply only on a final buffer, never at periodic device callback boundaries.
pub fn fade_out(samples: &mut [i16], rate: u32) {
    let n = samples.len().min((rate / 200) as usize);
    for (i, x) in samples.iter_mut().rev().take(n).enumerate() {
        let gain = 0.5 - 0.5 * (PI * i as f64 / n as f64).cos();
        *x = (*x as f64 * gain).round() as i16;
    }
}
pub fn encode_wav_16k_mono(samples: &[i16]) -> Vec<u8> {
    let len = u32::try_from(samples.len())
        .ok()
        .and_then(|n| n.checked_mul(2))
        .filter(|n| *n <= u32::MAX - 36)
        .expect("PCM exceeds RIFF size");
    let mut wav = Vec::with_capacity(44 + len as usize);
    wav.extend(b"RIFF");
    wav.extend((len + 36).to_le_bytes());
    wav.extend(b"WAVEfmt ");
    wav.extend(16u32.to_le_bytes());
    wav.extend([1, 0, 1, 0]);
    wav.extend(16000u32.to_le_bytes());
    wav.extend(32000u32.to_le_bytes());
    wav.extend([2, 0, 16, 0]);
    wav.extend(b"data");
    wav.extend(len.to_le_bytes());
    for x in samples {
        wav.extend(x.to_le_bytes())
    }
    wav
}

#[cfg(test)]
mod tests {
    use super::*;
    fn binding() -> Binding {
        Binding {
            room_id: "room".into(),
            room_epoch: RoomEpoch(1),
            owner_peer_id: "alice".into(),
            public_mid: "audio".into(),
            dedicated_mid: "private".into(),
        }
    }
    fn targets() -> Vec<String> {
        vec!["agent".into()]
    }
    fn opaque_grant() -> SignedWhisperGrant {
        SignedWhisperGrant {
            payload_b64: "b3BhcXVl".into(),
            mac_b64: "bWFj".into(),
        }
    }
    fn issue<E: Default>(
        c: &mut WhisperUplinkController<E>,
        request: WhisperRequestId,
        epoch: ScopeEpoch,
        now: Tick,
    ) -> bool {
        c.on_whisper_grant_issued(request, "private", epoch, 10_000_000, opaque_grant(), now)
            .is_some()
    }
    fn activate<E: Default>(
        c: &mut WhisperUplinkController<E>,
        epoch: ScopeEpoch,
        now: Tick,
    ) -> bool {
        let id = c.request;
        issue(c, id, epoch, now) && c.on_whisper_track_activated(id, epoch, now)
    }
    fn encode(c: &mut WhisperUplinkController<u8>, seq: u16) -> bool {
        c.encode_next(
            Tick(200),
            seq,
            u32::from(seq) * 960,
            111,
            200_000,
            |history, _| {
                *history += 1;
                vec![*history, seq as u8]
            },
        )
        .unwrap()
    }
    #[test]
    fn issuance_is_local_until_activation_and_does_not_extend_timeout() {
        let mut c = WhisperUplinkController::<u8>::with_codec(binding(), 48000, true);
        assert_eq!(c.local.capacity(), 0);
        let id = c.begin_whisper(targets(), Tick::ZERO).unwrap();
        assert!(c.local.capacity() >= LOCAL_SAMPLES);
        assert!(!c.on_whisper_track_activated(id, ScopeEpoch(3), Tick(1)));
        assert!(issue(&mut c, id, ScopeEpoch(3), Tick(120)));
        assert_eq!(c.state(), State::AwaitingActivation(ScopeEpoch(3)));
        c.capture(Tick(150), &[0.3; FRAME]);
        assert!(!encode(&mut c, 1));
        assert!(!c.dispatch(Tick(220), |_, _, _, _| panic!()));
        assert_eq!(c.take_local_pcm().len(), 320);
        assert!(!c.on_whisper_track_activated(id, ScopeEpoch(4), Tick(230)));
        assert!(!c.on_whisper_track_activated(id, ScopeEpoch(3), Tick(ACK_TIMEOUT_US)));
        assert_eq!(c.state(), State::LocalOnly);
        c.capture(Tick(ACK_TIMEOUT_US + 1), &[1.; FRAME]);
        assert!(c.lane.pcm.is_empty());
    }
    #[test]
    fn lost_ack_revocation_is_immediate_and_one_shot() {
        let mut c = WhisperUplinkController::new(binding(), 48000, true);
        let id = c.begin_whisper(targets(), Tick::ZERO).unwrap();
        let e = ScopeEpoch(9);
        assert!(issue(&mut c, id, e, Tick(100)));
        c.poll(Tick(ACK_TIMEOUT_US - 1));
        assert_eq!(c.take_pending_revocation(), None);
        c.poll(Tick(ACK_TIMEOUT_US));
        assert_eq!(c.state(), State::LocalOnly);
        assert_eq!(c.take_pending_revocation(), Some(e));
        assert!(!c.on_whisper_track_activated(id, e, Tick(ACK_TIMEOUT_US + 1)));
        assert_eq!(c.take_pending_revocation(), None);
        assert_eq!(c.end_whisper(), None);
    }
    #[test]
    fn release_drains_late_ack_revocation_and_old_revoke_spares_new_turn() {
        let mut c = WhisperUplinkController::new(binding(), 48000, true);
        let old = c.begin_whisper(targets(), Tick::ZERO).unwrap();
        let e = ScopeEpoch(9);
        assert!(issue(&mut c, old, e, Tick(100)));
        let now = Tick(ACK_TIMEOUT_US + 1);
        assert!(!c.on_whisper_track_activated(old, e, now));
        assert_eq!(c.end_whisper(), Some(e));
        let new = c.begin_whisper(targets(), now).unwrap();
        let next = ScopeEpoch(10);
        assert!(activate(&mut c, next, now));
        c.on_scope_revoked(e);
        c.grant_failed(old);
        assert!(!c.on_whisper_track_activated(old, e, now));
        assert_eq!(c.take_pending_revocation(), None);
        assert_eq!(c.state(), State::Private(next));
        assert_ne!(old, new);
        assert_eq!(c.end_whisper(), Some(next));
    }
    #[test]
    fn local_abort_queues_only_until_matching_server_revoke() {
        let mut c = WhisperUplinkController::new(binding(), 48000, true);
        let id = c.begin_whisper(targets(), Tick::ZERO).unwrap();
        let e = ScopeEpoch(9);
        assert!(issue(&mut c, id, e, Tick(100)));
        c.grant_failed(id);
        c.on_scope_revoked(ScopeEpoch(8));
        assert_eq!(c.pending_revocation, Some(e));
        c.on_scope_revoked(e);
        assert_eq!(c.take_pending_revocation(), None);
        assert_eq!(c.end_whisper(), None);
    }
    #[test]
    fn activation_at_exact_expiry_is_late_even_before_ack_timeout() {
        let mut c = WhisperUplinkController::new(binding(), 48000, true);
        let id = c.begin_whisper(targets(), Tick::ZERO).unwrap();
        let e = ScopeEpoch(9);
        assert!(c
            .on_whisper_grant_issued(id, "private", e, 200, opaque_grant(), Tick(100))
            .is_some());
        assert!(!c.on_whisper_track_activated(id, e, Tick(200)));
        assert_eq!(c.end_whisper(), Some(e));
    }
    #[test]
    fn identical_repress_never_accepts_stale_issued_or_activated() {
        let mut c = WhisperUplinkController::new(binding(), 48000, true);
        let old = c.begin_whisper(targets(), Tick(5)).unwrap();
        assert_eq!(c.end_whisper(), None);
        let new = c.begin_whisper(targets(), Tick(6)).unwrap();
        assert!(new.0 > old.0);
        // Both grants were issued after BOTH presses.
        assert!(!issue(&mut c, old, ScopeEpoch(7), Tick(100)));
        assert_eq!(c.state(), State::AwaitingGrant);
        assert!(issue(&mut c, new, ScopeEpoch(8), Tick(110)));
        c.grant_failed(old);
        assert!(!c.on_whisper_track_activated(old, ScopeEpoch(8), Tick(115)));
        assert!(!c.on_whisper_track_activated(new, ScopeEpoch(7), Tick(120)));
        assert_eq!(c.state(), State::AwaitingActivation(ScopeEpoch(8)));
        assert!(c.on_whisper_track_activated(new, ScopeEpoch(8), Tick(130)));
        assert_eq!(c.state(), State::Private(ScopeEpoch(8)));
    }
    #[test]
    fn revoke_before_ack_invalidates_pending_epoch() {
        let mut c = WhisperUplinkController::new(binding(), 48000, true);
        let id = c.begin_whisper(targets(), Tick::ZERO).unwrap();
        assert!(issue(&mut c, id, ScopeEpoch(8), Tick(100)));
        c.scope_revoked(ScopeEpoch(8));
        assert!(!c.on_whisper_track_activated(id, ScopeEpoch(8), Tick(110)));
        assert_eq!(c.state(), State::LocalOnly);
    }
    #[test]
    fn rtx_stores_wire_pt_and_negotiation_flushes_old_frames() {
        let mut c = WhisperUplinkController::with_codec(binding(), 48000, true);
        c.set_red_pt("audio", Some(112)).unwrap();
        c.observe_feedback(10, 0, 100);
        c.capture(Tick::ZERO, &[0.1; 6 * FRAME]);
        for i in 0..3 {
            assert!(encode(&mut c, i));
        }
        assert!(c.dispatch(Tick(220), |_, _, _, p| assert_eq!(p.pt, 111)));
        assert!(c.dispatch(Tick(220), |_, _, _, p| assert_eq!(p.pt, 112)));
        for _ in 0..5 {
            c.observe_feedback(0, 0, 100)
        }
        assert!(c.retransmit(Tick(230), 1, |_, _, _, p| assert_eq!(p.pt, 112)));
        c.set_red_pt("audio", None).unwrap();
        assert!(!c.dispatch(Tick(240), |_, _, _, _| panic!()));
        assert!(!c.retransmit(Tick(240), 1, |_, _, _, _| panic!()));
        assert!(encode(&mut c, 3) && encode(&mut c, 4));
        assert!(c.dispatch(Tick(250), |_, _, _, p| assert_eq!(p.pt, 111)));
        assert!(c
            .encode_next_into(Tick(260), 5, 4800, 9, 200000, |history, _, v| {
                assert_eq!(*history, 0);
                v.push(1)
            })
            .unwrap());
        assert!(!c.retransmit(Tick(260), 3, |_, _, _, _| panic!()));
        assert!(c.dispatch(Tick(270), |_, seq, _, p| assert_eq!((seq, p.pt), (5, 9))));
    }
    #[test]
    fn public_and_private_negotiations_are_independent() {
        let mut c = WhisperUplinkController::with_codec(binding(), 48000, true);
        c.set_red_pt("audio", Some(112)).unwrap();
        c.observe_feedback(10, 0, 100);
        c.begin_whisper(targets(), Tick::ZERO).unwrap();
        assert!(activate(&mut c, ScopeEpoch(1), Tick(110)));
        c.capture(Tick(120), &[0.; FRAME * 2]);
        assert!(encode(&mut c, 0) && encode(&mut c, 1));
        for _ in 0..2 {
            assert!(c.dispatch(Tick(250), |_, _, _, p| assert_eq!(p.pt, 111)))
        }
        assert_eq!(c.end_whisper(), Some(ScopeEpoch(1)));
        assert_eq!(c.lane.red.red_pt(), Some(112));
    }
    #[test]
    fn unity_rate_does_not_interpolate_or_skip_high_pass() {
        let mut r = VoiceResampler::new(48000, 48000);
        let mut out = Vec::new();
        r.process(&[0.5; 4800], |x| out.push(x));
        assert!(r.previous.is_none());
        assert_eq!(out.len(), 4800);
        assert!(out[0] > 15000);
        assert_eq!(out[4799], 0);
    }
    #[test]
    fn private_ack_cannot_replay_public_or_unacknowledged_samples() {
        let mut c = WhisperUplinkController::with_codec(binding(), 48000, true);
        c.observe_feedback(0, 10, 100);
        c.capture(Tick::ZERO, &[0.5; FRAME * 3]);
        assert!(encode(&mut c, 1) && encode(&mut c, 2));
        assert!(c.dispatch(Tick::ZERO, |route, _, _, _| assert_eq!(
            route,
            Route::Public { mid: "audio" }
        )));
        c.begin_whisper(targets(), Tick(50)).unwrap();
        c.capture(Tick(60), &[0.2; FRAME]);
        assert!(!c.dispatch(Tick(60), |_, _, _, _| panic!()));
        assert!(!c.retransmit(Tick(60), 1, |_, _, _, _| panic!()));
        assert!(!encode(&mut c, 3));
        let local = c.take_local_pcm();
        assert_eq!(local.len(), 320);
        assert!(local[0] > 0);
        assert_eq!(local[319], 0);
        assert!(activate(&mut c, ScopeEpoch(1), Tick(200)));
        assert!(!encode(&mut c, 3));
        c.capture(Tick(200), &[0.; FRAME]);
        assert!(encode(&mut c, 3));
        assert!(c.dispatch(Tick(201), |route, _, _, packet| {
            assert_eq!(
                route,
                Route::Private {
                    mid: "private",
                    epoch: ScopeEpoch(1)
                }
            );
            assert_eq!(packet.payload, [1, 3]);
            assert_eq!(packet.redundant_blocks, 0);
        }));
    }
    #[test]
    fn revocation_flushes_pcm_codec_red_and_retransmit() {
        let mut c = WhisperUplinkController::with_codec(binding(), 48000, true);
        c.set_red_pt("private", Some(112)).unwrap();
        c.observe_feedback(10, 0, 100);
        c.begin_whisper(targets(), Tick::ZERO);
        assert!(activate(&mut c, ScopeEpoch(1), Tick(100)));
        c.capture(Tick(110), &[0.8; FRAME * 4]);
        for i in 1..=3 {
            assert!(encode(&mut c, i))
        }
        assert!(c.dispatch(Tick(300), |_, _, _, _| {}));
        assert!(c.retransmit(Tick(300), 1, |_, _, _, _| {}));
        assert!(c.dispatch(Tick(300), |_, _, _, p| assert_eq!(p.redundant_blocks, 1)));
        assert_eq!(c.end_whisper(), Some(ScopeEpoch(1)));
        assert!(c.take_local_pcm().is_empty());
        assert!(!c.dispatch(Tick(301), |_, _, _, _| panic!()));
        c.capture(Tick(400), &[0.; 7200 + FRAME]);
        assert!(!c.retransmit(Tick(410), 1, |_, _, _, _| panic!()));
        assert!(c
            .encode_next(Tick(420), 4, 3840, 111, 200_000, |history, samples| {
                assert_eq!(*history, 0);
                assert!(samples.iter().all(|v| *v == 0));
                vec![4]
            })
            .unwrap());
        assert!(c.dispatch(Tick(430), |route, _, _, p| {
            assert!(matches!(route, Route::Public { .. }));
            assert_eq!(p.payload, [4]);
        }));
    }
    #[test]
    fn authenticated_receipt_echoes_opaque_grant_and_waits_for_ack() {
        let mut c = WhisperUplinkController::new(binding(), 48000, true);
        let id = c.begin_whisper(targets(), Tick(10)).unwrap();
        let e = ScopeEpoch(8);
        assert_eq!(
            c.on_whisper_grant_issued(id, "private", e, 200, opaque_grant(), Tick(110)),
            Some(opaque_grant())
        );
        assert_eq!(c.state(), State::AwaitingActivation(e));
        c.capture(Tick(115), &[0.1; FRAME]);
        assert!(c.lane.pcm.is_empty());
        assert!(c.on_whisper_track_activated(id, e, Tick(120)));
        c.capture(Tick(130), &[0.1; FRAME]);
        assert_eq!(c.lane.pcm.len(), FRAME);
        assert_eq!(c.end_whisper(), Some(e));
    }
    #[test]
    fn revoked_before_issuance_rejects_receipt() {
        let mut c = WhisperUplinkController::new(binding(), 48000, true);
        let id = c.begin_whisper(targets(), Tick(10)).unwrap();
        c.on_scope_revoked(ScopeEpoch(8));
        assert!(!issue(&mut c, id, ScopeEpoch(8), Tick(110)));
        assert_eq!(c.state(), State::LocalOnly);
        assert_eq!(c.end_whisper(), None);
    }
    #[test]
    fn revoke_is_epoch_specific() {
        let mut c = WhisperUplinkController::new(binding(), 48000, true);
        c.begin_whisper(targets(), Tick(10));
        assert!(activate(&mut c, ScopeEpoch(8), Tick(100)));
        c.scope_revoked(ScopeEpoch(7));
        assert_eq!(c.state(), State::Private(ScopeEpoch(8)));
        c.capture(Tick(101), &[0.2; FRAME]);
        c.scope_revoked(ScopeEpoch(8));
        assert!(c.lane.pcm.is_empty());
        assert_eq!(c.state(), State::LocalOnly);
    }
    #[test]
    fn wrong_mid_or_expired_receipt_stays_local() {
        for (mid, expiry) in [("audio", 200), ("private", 100), ("private", 99)] {
            let mut c = WhisperUplinkController::new(binding(), 48000, true);
            let id = c.begin_whisper(targets(), Tick::ZERO).unwrap();
            assert!(c
                .on_whisper_grant_issued(id, mid, ScopeEpoch(1), expiry, opaque_grant(), Tick(100))
                .is_none());
            assert_eq!(c.state(), State::LocalOnly);
            c.capture(Tick(120), &[0.2; 960]);
            assert!(c.lane.pcm.is_empty());
            assert_eq!(c.take_local_pcm().len(), 320);
        }
    }
    #[test]
    fn timeout_rejects_late_ack_without_public_fallback() {
        let mut c = WhisperUplinkController::new(binding(), 48000, true);
        c.begin_whisper(targets(), Tick::ZERO);
        c.poll(Tick::from_secs(3));
        assert!(!activate(&mut c, ScopeEpoch(1), Tick(3_000_001)));
        assert_eq!(c.state(), State::LocalOnly);
        c.set_public_mic(true);
        c.capture(Tick::from_secs(120), &[1.; FRAME]);
        assert!(c.lane.pcm.is_empty());
    }
    #[test]
    fn expiration_checked_again_at_egress() {
        let mut c = WhisperUplinkController::with_codec(binding(), 48000, true);
        c.begin_whisper(targets(), Tick::ZERO);
        assert!(activate(&mut c, ScopeEpoch(1), Tick(100)));
        c.capture(Tick(110), &[1.; FRAME]);
        assert!(encode(&mut c, 1));
        assert!(!c.dispatch(Tick::from_secs(10), |_, _, _, _| panic!()));
        assert_eq!(c.state(), State::LocalOnly);
    }
    #[test]
    fn revoked_epoch_cannot_reactivate() {
        let mut c = WhisperUplinkController::new(binding(), 48000, true);
        c.begin_whisper(targets(), Tick::ZERO);
        let epoch = ScopeEpoch(2);
        assert!(activate(&mut c, epoch, Tick(100)));
        assert_eq!(c.end_whisper(), Some(ScopeEpoch(2)));
        c.begin_whisper(targets(), Tick(100)).unwrap();
        assert!(!activate(&mut c, epoch, Tick(100)));
    }
    #[test]
    fn tail_count_comes_only_from_hardware_samples() {
        for (hz, tail) in [(48000, 7200), (44100, 6615), (16000, 2400), (11025, 1654)] {
            let mut c = WhisperUplinkController::new(binding(), hz, true);
            c.begin_whisper(Vec::new(), Tick::ZERO);
            assert_eq!(c.end_whisper(), None);
            c.poll(Tick::from_secs(1000));
            assert_eq!(c.remaining_tail_samples(), tail);
            for chunk in vec![1.; tail - 1].chunks(127) {
                c.capture(Tick::from_secs(1000), chunk)
            }
            assert_eq!(c.remaining_tail_samples(), 1);
            assert_eq!(c.state(), State::Tail);
            c.capture(Tick::from_secs(1001), &[1., 0., 0., 0.]);
            assert_eq!(c.state(), State::PublicActive);
            assert_eq!(c.lane.pcm.len(), 3 * 48000 / hz as usize);
            assert!(c.lane.pcm.iter().all(|v| *v == 0));
        }
    }
    #[test]
    fn host_and_prior_mute_override_tail() {
        for enabled in [false, true] {
            let mut c = WhisperUplinkController::new(binding(), 48000, enabled);
            c.begin_whisper(targets(), Tick::ZERO);
            assert_eq!(c.end_whisper(), None);
            c.set_public_mic(true);
            c.set_host_force_muted(enabled);
            c.capture(Tick(1), &[1.; 7201]);
            assert_eq!(c.state(), State::PublicMuted);
            assert!(c.lane.pcm.is_empty());
            c.set_host_force_muted(false);
            assert_eq!(c.state(), State::PublicMuted);
            c.set_public_mic(true);
            assert_eq!(c.state(), State::PublicActive);
        }
    }
    #[test]
    fn fractional_phase_is_invariant_to_callback_size() {
        let input: Vec<_> = (0..44100).map(|i| (i as f32 * 0.123).sin() * 0.5).collect();
        let mut a = Vec::new();
        VoiceResampler::new(44100, 48000).process(&input, |x| a.push(x));
        let mut b = Vec::new();
        let mut r = VoiceResampler::new(44100, 48000);
        for chunk in input.chunks(127) {
            r.process(chunk, |x| b.push(x))
        }
        assert_eq!(a.len(), 48000);
        assert_eq!(a, b);
        assert!(a.iter().filter(|&&x| x == 0).count() < 10);
    }
    #[test]
    fn butterworth_rejects_low_hum_and_preserves_voice() {
        let power = |hz: f32| {
            let mut r = VoiceResampler::new(16000, 16000);
            let input: Vec<_> = (0..16000)
                .map(|i| (i as f32 * hz * std::f32::consts::TAU / 16000.).sin() * 0.25)
                .collect();
            let mut samples = Vec::new();
            r.process(&input, |s| samples.push(s));
            samples[8000..]
                .iter()
                .map(|&s| (s as f64).powi(2))
                .sum::<f64>()
        };
        let reference = power(1000.);
        assert!(power(50.) / reference < 0.14);
        assert!((power(80.) / reference - 0.5).abs() < 0.01);
        assert!(power(300.) / reference > 0.99);
    }
    #[test]
    fn smooth_endpoint_and_wave_header() {
        let mut pcm = [12345; 160];
        fade_out(&mut pcm, 16000);
        assert_eq!((pcm[79], pcm[159]), (12345, 0));
        assert!(pcm.windows(2).all(|v| v[0] >= v[1]));
        let wav = encode_wav_16k_mono(&[-1, 256]);
        assert_eq!(&wav[..4], b"RIFF");
        assert_eq!(&wav[4..8], &40u32.to_le_bytes());
        assert_eq!(&wav[24..28], &16000u32.to_le_bytes());
        assert_eq!(&wav[36..40], b"data");
        assert_eq!(&wav[44..], &[255, 255, 0, 1]);
    }
}

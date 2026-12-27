//! RFC 6184 non-interleaved mode. One packetizer call per access unit,
//! one reassembler per SSRC. RTP omits Annex-B prefixes, so output uses
//! canonical four-byte start codes regardless of the source prefix length.
//! Adapted from Hagency RTC's rtp_h264, driven by protocol ticks.
pub use crate::MAX_PAYLOAD;
use fluxrtc_proto::Tick;
use std::collections::VecDeque;
pub const MTU: usize = MAX_PAYLOAD;
/// Standard Ethernet/WebRTC inbound RTP payload ceiling (browsers default to ~1200 B).
pub const MAX_RTP_PAYLOAD: usize = 1500;
const MAX_PARAM_SET_BYTES: usize = 4096;
const REORDER_LIMIT: u16 = 24;
const HOLD: u64 = 15_000;
const PLI_INTERVAL: u64 = 250_000;
const MAX_RETRY: u64 = 1_000_000;
pub const MAX_READY_BYTES: usize = 16 * 1024 * 1024;
const PREFIX: &[u8] = &[0, 0, 0, 1];
const MAX_FRAME: usize = 16 * 1024 * 1024;

fn annex_units(data: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut start = None;
    let mut zeros = 0;
    let mut bytes = data.iter().enumerate();
    std::iter::from_fn(move || {
        for (index, &b) in bytes.by_ref() {
            if b == 0 {
                zeros += 1;
                continue;
            }
            if b == 1 && zeros >= 2 {
                let end = index - zeros;
                zeros = 0;
                if let Some(old) = start.replace(index + 1) {
                    return Some(&data[old..end]);
                }
            }
            zeros = 0;
        }
        start.take().map(|i| &data[i..])
    })
}
pub fn split_annex_b(data: &[u8]) -> Vec<&[u8]> {
    annex_units(data).filter(|n| !n.is_empty()).collect()
}
fn valid(h: u8) -> bool {
    h & 0x80 == 0 && (1..=23).contains(&(h & 31))
}

/// Returns ordered RTP payloads. Set marker only on the last payload.
pub fn packetize(frame: &[u8]) -> Result<Vec<Vec<u8>>, &'static str> {
    let mut packets = Vec::new();
    packetize_into(frame, &mut Vec::new(), |p, _| packets.push(p.to_vec()))?;
    Ok(packets)
}

/// Emit borrowed RTP payloads synchronously, passing marker only on the last.
/// Single NAL units borrow input directly. FU-A and STAP-A reuse one MTU buffer.
pub fn packetize_into(
    frame: &[u8],
    scratch: &mut Vec<u8>,
    mut emit: impl FnMut(&[u8], bool),
) -> Result<(), &'static str> {
    if frame.len() > MAX_FRAME || !frame.starts_with(&[0, 0, 1]) && !frame.starts_with(PREFIX) {
        return Err("invalid access unit");
    }
    // Validate before emitting to avoid sending a prefix of an invalid AU.
    for (i, nal) in annex_units(frame).enumerate() {
        if i >= 65536 || nal.is_empty() || !valid(nal[0]) {
            return Err("invalid Annex-B");
        }
    }
    let mut units = annex_units(frame).peekable();
    while let Some(nal) = units.next() {
        let ty = nal[0] & 31;
        if ty == 7 {
            if let Some(&pps) = units.peek() {
                if pps[0] & 31 == 8 && 5 + nal.len() + pps.len() <= MTU {
                    scratch.clear();
                    scratch.reserve(MTU);
                    scratch.push(24 | (nal[0] & 0x60).max(pps[0] & 0x60));
                    for part in [nal, pps] {
                        scratch.extend((part.len() as u16).to_be_bytes());
                        scratch.extend_from_slice(part);
                    }
                    units.next();
                    emit(scratch, units.peek().is_none());
                    continue;
                }
            }
        }
        let marker = units.peek().is_none();
        if nal.len() <= MTU {
            emit(nal, marker);
            continue;
        }
        let chunks = nal[1..].chunks(MTU - 2);
        let last = chunks.len() - 1;
        scratch.clear();
        scratch.reserve(MTU);
        for (i, part) in chunks.enumerate() {
            scratch.clear();
            scratch.push(28 | (nal[0] & 0x60));
            scratch.push(
                ty | if i == 0 {
                    128
                } else if i == last {
                    64
                } else {
                    0
                },
            );
            scratch.extend_from_slice(part);
            emit(scratch, marker && i == last);
        }
    }
    Ok(())
}

struct Held {
    seq: u16,
    ts: u32,
    marker: bool,
    data: Vec<u8>,
    deadline: Tick,
}

#[derive(Default)]
pub struct Depacketizer {
    next: Option<u16>,
    timestamp: Option<u32>,
    fu: Option<u8>,
    frame: Vec<u8>,
    damaged: bool,
    held: Vec<Held>,
    free_fragments: Vec<Vec<u8>>,
    spare: Vec<u8>,
    ready_bytes: usize,
    partial_due: Option<Tick>,
    ready: VecDeque<(u32, Vec<u8>)>,
    recovering: bool,
    retry_due: Option<Tick>,
    retry_us: u64,
    last_pli: Option<Tick>,
    cached_sps: Vec<u8>,
    cached_pps: Vec<u8>,
}

pub fn is_refresh(annex_b: &[u8]) -> bool {
    let mut found = 0;
    for nal in annex_units(annex_b) {
        if nal.is_empty() {
            return false;
        }
        match nal[0] & 31 {
            7 => found |= 1,
            8 => found |= 2,
            5 if found == 3 => return true,
            _ => {}
        }
    }
    false
}

impl Depacketizer {
    /// Drive from deadline() even on a paused screen. True requests one PLI.
    pub fn poll(&mut self, now: Tick) -> bool {
        self.expire(now);
        if !self.retry_due.is_some_and(|due| now >= due) {
            return false;
        }
        self.last_pli = Some(now);
        self.retry_due = Some(now.saturating_add_us(self.retry_us));
        self.retry_us = (self.retry_us * 2).min(MAX_RETRY);
        true
    }
    pub fn take_pli_at(&mut self, now: Tick) -> bool {
        self.poll(now)
    }
    pub fn awaiting_refresh(&self) -> bool {
        self.recovering
    }
    pub fn request_recovery(&mut self) {
        if self.recovering {
            return;
        }
        self.recovering = true;
        self.retry_us = PLI_INTERVAL;
        self.retry_due = Some(
            self.last_pli
                .map_or(Tick::ZERO, |t| t.saturating_add_us(PLI_INTERVAL)),
        );
    }
    fn reset(&mut self) {
        self.frame.clear();
        self.fu = None;
        self.damaged = false;
        self.timestamp = None;
        self.partial_due = None;
    }
    pub fn deadline(&self) -> Option<Tick> {
        self.held
            .iter()
            .map(|p| p.deadline)
            .chain(self.partial_due)
            .chain(self.retry_due)
            .min()
    }
    pub fn expire(&mut self, now: Tick) {
        if self.partial_due.is_some_and(|deadline| deadline <= now) {
            self.reset();
            self.request_recovery();
        }
        while self.held.iter().any(|p| p.deadline <= now) {
            self.skip_gap(now)
        }
    }
    fn consume_held(&mut self, now: Tick) {
        let p = self.held.pop().expect("checked held packet");
        self.ordered(now, p.seq, p.ts, p.marker, &p.data);
        self.free_fragments.push(p.data);
    }
    fn skip_gap(&mut self, now: Tick) {
        self.reset();
        self.request_recovery();
        self.consume_held(now);
        self.drain_contiguous(now);
    }
    /// Returns one complete AU. A single repaired hole can release more than
    /// one AU. Drain those via pop_ready before accepting more packets.
    pub fn push(
        &mut self,
        now: Tick,
        seq: u16,
        ts: u32,
        marker: bool,
        data: &[u8],
    ) -> Option<Vec<u8>> {
        self.push_at(now, seq, ts, marker, data);
        self.pop_ready().map(|(_, frame)| frame)
    }
    pub fn pop_ready(&mut self) -> Option<(u32, Vec<u8>)> {
        let frame = self.ready.pop_front()?;
        self.ready_bytes -= frame.1.capacity();
        Some(frame)
    }
    /// Swap the previous output buffer back into assembly. Two buffers
    /// suffice for a sequential producer and consumer after warmup.
    pub fn pop_ready_into(&mut self, out: &mut Vec<u8>) -> Option<u32> {
        let (timestamp, frame) = self.pop_ready()?;
        let mut previous = std::mem::replace(out, frame);
        previous.clear();
        if previous.capacity() <= MAX_FRAME && previous.capacity() > self.spare.capacity() {
            self.spare = previous;
        }
        if self.frame.is_empty() && self.frame.capacity() < self.spare.capacity() {
            std::mem::swap(&mut self.frame, &mut self.spare);
        }
        Some(timestamp)
    }
    pub fn ready_bytes(&self) -> usize {
        self.ready_bytes
    }
    pub fn push_at(&mut self, now: Tick, seq: u16, ts: u32, marker: bool, data: &[u8]) {
        self.expire(now);
        let expected = self.next.unwrap_or(seq);
        let gap = seq.wrapping_sub(expected);
        if gap >= 32768 {
            return;
        }
        if data.is_empty() || data.len() > MAX_RTP_PAYLOAD {
            self.free_fragments
                .extend(self.held.drain(..).map(|p| p.data));
            self.reset();
            self.next = Some(seq.wrapping_add(1));
            self.request_recovery();
            return;
        }
        if gap > REORDER_LIMIT {
            while !self.held.is_empty() {
                self.skip_gap(now);
            }
            self.reset();
            self.request_recovery();
        } else if gap != 0 {
            // Descending modular distance, nearest packet last. Never copy the
            // normal in-order path, and never extend a previous hole's deadline.
            if let Err(i) = self
                .held
                .binary_search_by(|p| gap.cmp(&p.seq.wrapping_sub(expected)))
            {
                let mut buffer = self
                    .free_fragments
                    .pop()
                    .unwrap_or_else(|| Vec::with_capacity(MAX_RTP_PAYLOAD));
                buffer.clear();
                buffer.extend_from_slice(data);
                self.held.insert(
                    i,
                    Held {
                        seq,
                        ts,
                        marker,
                        data: buffer,
                        deadline: now.saturating_add_us(HOLD),
                    },
                );
            }
            return;
        }
        self.ordered(now, seq, ts, marker, data);
        self.drain_contiguous(now);
    }
    fn drain_contiguous(&mut self, now: Tick) {
        while self.held.last().is_some_and(|p| Some(p.seq) == self.next) {
            self.consume_held(now);
        }
    }
    fn ordered(&mut self, now: Tick, seq: u16, ts: u32, marker: bool, data: &[u8]) {
        self.next = Some(seq.wrapping_add(1));
        if self.timestamp.is_some_and(|old| old != ts) {
            self.request_recovery();
            self.reset();
        }
        self.timestamp = Some(ts);
        if !self.damaged && (!self.append(data) || (marker && self.fu.is_some())) {
            self.damaged = true;
            self.request_recovery();
        }
        if !marker {
            self.partial_due = Some(now.saturating_add_us(HOLD));
            return;
        }
        if !self.damaged {
            self.capture_parameter_sets_and_backfill_idr();
            let full = self.ready.len() > usize::from(REORDER_LIMIT)
                || self.ready_bytes + self.frame.capacity() > MAX_READY_BYTES;
            if (full || self.recovering) && !is_refresh(&self.frame) {
                self.request_recovery();
            } else {
                if full {
                    // A complete refresh supersedes every queued dependency.
                    self.ready.clear();
                    self.ready_bytes = 0;
                }
                self.recovering = false;
                self.retry_due = None;
                self.ready_bytes += self.frame.capacity();
                self.ready.push_back((ts, std::mem::take(&mut self.frame)));
                std::mem::swap(&mut self.frame, &mut self.spare);
            }
        }
        self.reset();
    }

    fn capture_parameter_sets_and_backfill_idr(&mut self) {
        let (mut has_sps, mut has_pps, mut has_idr) = (false, false, false);
        for nal in annex_units(&self.frame) {
            if nal.is_empty() {
                continue;
            }
            match nal[0] & 31 {
                7 => {
                    has_sps = true;
                    if nal.len() <= MAX_PARAM_SET_BYTES && self.cached_sps != nal {
                        self.cached_sps.clear();
                        self.cached_sps.extend_from_slice(nal);
                    }
                }
                8 => {
                    has_pps = true;
                    if nal.len() <= MAX_PARAM_SET_BYTES && self.cached_pps != nal {
                        self.cached_pps.clear();
                        self.cached_pps.extend_from_slice(nal);
                    }
                }
                5 => has_idr = true,
                _ => {}
            }
        }
        if has_idr
            && (!has_sps || !has_pps)
            && !self.cached_sps.is_empty()
            && !self.cached_pps.is_empty()
        {
            let extra = 2 * PREFIX.len() + self.cached_sps.len() + self.cached_pps.len();
            if self.frame.len() + extra <= MAX_FRAME {
                let mut combined = Vec::with_capacity(self.frame.len() + extra);
                combined.extend_from_slice(PREFIX);
                combined.extend_from_slice(&self.cached_sps);
                combined.extend_from_slice(PREFIX);
                combined.extend_from_slice(&self.cached_pps);
                combined.extend_from_slice(&self.frame);
                self.frame = combined;
            }
        }
    }

    fn fits(&mut self, extra: usize) -> bool {
        let needed = self.frame.len() + extra;
        if needed > MAX_FRAME {
            return false;
        }
        // Stop geometric growth from overshooting the retained byte cap.
        if needed > self.frame.capacity() && self.frame.capacity() > MAX_FRAME / 2 {
            self.frame.reserve_exact(MAX_FRAME - self.frame.len());
        }
        true
    }
    fn append(&mut self, data: &[u8]) -> bool {
        let Some((&h, mut body)) = data.split_first() else {
            return false;
        };
        if h & 128 != 0 {
            return false;
        }
        if h & 31 == 28 {
            let Some((&f, frag)) = body.split_first() else {
                return false;
            };
            let header = (h & 0x60) | (f & 31);
            // RFC 6184 §5.8: ignore R, permit empty fragmentation units.
            let prefix = if f & 128 != 0 { PREFIX.len() + 1 } else { 0 };
            if !valid(header) || f & 192 == 192 || !self.fits(prefix + frag.len()) {
                return false;
            }
            if f & 128 != 0 {
                if self.fu.is_some() {
                    return false;
                }
                self.frame.extend(PREFIX);
                self.frame.push(header);
                self.fu = Some(header);
            } else if self.fu != Some(header) {
                return false;
            }
            self.frame.extend(frag);
            if f & 64 != 0 {
                self.fu = None
            }
            return true;
        }
        if self.fu.is_some() {
            return false;
        }
        if valid(h) {
            if !self.fits(PREFIX.len() + data.len()) {
                return false;
            }
            self.frame.extend(PREFIX);
            self.frame.extend(data);
            return true;
        }
        if h & 31 != 24 || body.is_empty() {
            return false;
        }
        while !body.is_empty() {
            if body.len() < 3 {
                return false;
            }
            let n = u16::from_be_bytes([body[0], body[1]]) as usize;
            body = &body[2..];
            if n == 0 || n > body.len() || !valid(body[0]) || !self.fits(PREFIX.len() + n) {
                return false;
            }
            self.frame.extend(PREFIX);
            self.frame.extend(&body[..n]);
            body = &body[n..];
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn full_ready_queue_accepts_refresh_and_cancels_retry() {
        let mut d = Depacketizer::default();
        for seq in 0..=REORDER_LIMIT {
            d.push_at(Tick::ZERO, seq, u32::from(seq), true, &[1, 5]);
        }
        d.request_recovery();
        assert!(d.poll(Tick::ZERO));
        d.push_at(
            Tick(1),
            REORDER_LIMIT + 1,
            100,
            true,
            &[24, 0, 2, 7, 1, 0, 2, 8, 1, 0, 2, 5, 1],
        );
        assert!(!d.awaiting_refresh());
        assert_eq!(d.deadline(), None);
        assert_eq!(d.pop_ready().unwrap().0, 100);
        assert_eq!(d.ready_bytes(), 0);
    }
    #[test]
    fn static_fu_loss_requests_and_retries_until_complete_refresh() {
        let mut d = Depacketizer::default();
        d.push_at(Tick::ZERO, 1, 1, false, &[0x7c, 0x85, 7]);
        assert_eq!(d.deadline(), Some(Tick(15000)));
        d.push_at(Tick(10000), 2, 1, false, &[0x7c, 5, 7]);
        d.push_at(Tick(20000), 2, 1, false, &[0x7c, 5, 7]); // duplicate is not progress
        assert_eq!(d.deadline(), Some(Tick(25000)));
        assert!(!d.poll(Tick(24999)));
        for t in [25, 275, 775, 1775, 2775] {
            assert_eq!(d.deadline(), Some(Tick::from_millis(t)));
            assert!(!d.poll(Tick::from_millis(t - 1)));
            assert!(d.poll(Tick::from_millis(t)));
        }
        assert!(d.frame.is_empty());
        assert!(d.awaiting_refresh());
        d.push_at(
            Tick::from_millis(2800),
            3,
            2,
            false,
            &[24, 0, 2, 7, 1, 0, 2, 8, 1],
        );
        assert!(d.awaiting_refresh());
        d.push_at(Tick::from_millis(2801), 4, 2, true, &[0x65, 1]);
        assert!(is_refresh(&d.pop_ready().unwrap().1));
        assert_eq!(d.deadline(), None);
        assert!(!d.poll(Tick::from_secs(10)));
    }
    #[test]
    fn receive_empty_and_reserved_fu_headers() {
        let mut d = Depacketizer::default();
        for (i, payload) in [
            &[0x7c, 0xa5][..],
            &[0x7c, 0x25, 2, 3],
            &[0x7c, 0x05],
            &[0x7c, 0x65],
        ]
        .iter()
        .enumerate()
        {
            d.push_at(Tick::ZERO, i as u16, 7, i == 3, payload);
        }
        assert_eq!(d.pop_ready(), Some((7, vec![0, 0, 0, 1, 0x65, 2, 3])));
        assert!(!d.awaiting_refresh());
    }
    #[test]
    fn maximum_annex_b_round_trip_and_ready_byte_limit() {
        let mut frame = vec![0x44; MAX_FRAME];
        frame[..5].copy_from_slice(&[0, 0, 0, 1, 0x65]);
        let mut scratch = Vec::with_capacity(MTU);
        let ptr = scratch.as_ptr();
        let mut d = Depacketizer::default();
        let mut seq = 0;
        packetize_into(&frame, &mut scratch, |p, marker| {
            assert_eq!(p.as_ptr(), ptr);
            d.push_at(Tick::ZERO, seq, 1, marker, p);
            seq += 1;
        })
        .unwrap();
        assert_eq!(d.ready_bytes(), MAX_READY_BYTES);
        d.push_at(Tick::ZERO, seq, 2, true, &[1, 5]);
        assert!(d.awaiting_refresh());
        assert_eq!(d.ready_bytes(), MAX_READY_BYTES);
        assert_eq!(d.pop_ready(), Some((1, frame)));
        assert_eq!(d.ready_bytes(), 0);
        assert!(d.pop_ready().is_none());
    }
    #[test]
    fn au_and_held_buffers_reused_across_frames() {
        let mut d = Depacketizer::default();
        let mut out = Vec::with_capacity(512);
        let first = out.as_ptr();
        let mut held = std::ptr::null();
        for i in 0..8u16 {
            d.push_at(Tick::ZERO, i * 3, 1, false, &[0x7c, 0x81, 1]);
            d.push_at(Tick::ZERO, i * 3 + 2, 1, true, &[0x7c, 0x41, 3]);
            if i == 0 {
                held = d.held[0].data.as_ptr()
            }
            assert_eq!(held, d.held[0].data.as_ptr());
            d.push_at(Tick::ZERO, i * 3 + 1, 1, false, &[0x7c, 1, 2]);
            assert_eq!(d.pop_ready_into(&mut out), Some(1));
            assert_eq!(out, [0, 0, 0, 1, 0x61, 1, 2, 3]);
            if i % 2 == 1 {
                assert_eq!(first, out.as_ptr());
            }
        }
    }
    #[test]
    fn reject_oversize_final_fragment() {
        let mut d = Depacketizer::default();
        d.push_at(Tick::ZERO, 1, 1, false, &[0x7c, 0x85]);
        d.frame.resize(MAX_FRAME, 1);
        d.push_at(Tick::ZERO, 2, 1, true, &[0x7c, 0x45, 1]);
        assert!(d.poll(Tick::ZERO));
        assert!(d.pop_ready().is_none());
    }
    #[test]
    fn oversize_and_invalid_fragments_trigger_recovery() {
        for data in [
            vec![1; MAX_RTP_PAYLOAD + 1],
            vec![28, 193, 42],
            vec![28, 128],
        ] {
            let mut d = Depacketizer::default();
            d.push_at(Tick::ZERO, 0, 1, false, &data);
            assert!(d.take_pli_at(Tick::ZERO));
        }
    }
    #[test]
    fn browser_1200_byte_fragments_and_cached_parameter_set_idr_recover() {
        let mut d = Depacketizer::default();
        // Browser sends 1,200-byte FU-A fragments (> 1,140 B wire packetizer slice).
        let mut start = vec![0x7c, 0x85];
        start.extend([0xab; 1198]);
        assert_eq!(start.len(), 1200);
        let mut end = vec![0x7c, 0x45];
        end.extend([0xcd; 1198]);
        d.push_at(
            Tick::ZERO,
            10,
            9000,
            false,
            &[24, 0, 3, 0x67, 0x42, 0xe0, 0, 2, 0x68, 0xce],
        );
        d.push_at(Tick::ZERO, 11, 9000, false, &start);
        d.push_at(Tick::ZERO, 12, 9000, true, &end);
        let first = d.pop_ready().expect("1200B browser keyframe");
        assert!(is_refresh(&first.1));

        // Later loss (seq 13..19 lost) triggers recovery; browser responds with bare IDR
        // at seq 20..21 using cached SPS/PPS, released once the 15 ms reorder hold expires.
        d.request_recovery();
        assert!(d.awaiting_refresh());
        d.push_at(Tick::from_millis(300), 20, 18000, false, &start);
        d.push_at(Tick::from_millis(300), 21, 18000, true, &end);
        d.expire(Tick::from_millis(315));
        let recovered = d
            .pop_ready()
            .expect("bare IDR backfilled from cached SPS/PPS");
        assert!(!d.awaiting_refresh());
        assert!(is_refresh(&recovered.1));
    }
    #[test]
    fn independent_ssrc_cooldowns_require_config_before_idr() {
        let mut a = Depacketizer::default();
        let mut b = Depacketizer::default();
        a.request_recovery();
        b.request_recovery();
        assert!(a.take_pli_at(Tick::ZERO) && b.take_pli_at(Tick::ZERO));
        assert!(a.push(Tick::ZERO, 1, 0, true, &[0x65, 1]).is_none());
        assert!(!a.take_pli_at(Tick::from_millis(249)));
        assert!(a.take_pli_at(Tick::from_millis(250)));
        assert!(a.awaiting_refresh());
    }
    #[test]
    fn separate_holes_keep_independent_deadlines() {
        let mut d = Depacketizer::default();
        d.push_at(Tick::ZERO, 0, 1, false, &[1]);
        d.push_at(Tick::ZERO, 2, 1, true, &[1]);
        d.push_at(Tick(14000), 4, 2, true, &[0x65, 5]);
        assert!(d.poll(Tick(15000)));
        assert_eq!(d.deadline(), Some(Tick(29000)));
        d.push_at(Tick(16000), 3, 2, false, &[24, 0, 2, 7, 1, 0, 2, 8, 1]);
        assert!(is_refresh(&d.pop_ready().unwrap().1));
    }
    #[test]
    fn reject_empty_annex_units() {
        assert!(packetize(&[0, 0, 1, 0, 0, 1, 7]).is_err());
        assert!(packetize(&[0, 0, 1, 7, 0, 0, 1]).is_err());
    }
    fn sample() -> Vec<u8> {
        let mut b = vec![0, 0, 0, 1, 0x67, 42, 0, 0, 0, 1, 0x48, 9, 0, 0, 0, 1, 0x65];
        b.extend([12; 4100]);
        b
    }
    #[test]
    fn both_prefixes() {
        assert_eq!(
            split_annex_b(&[0, 0, 1, 7, 0, 0, 0, 1, 8]),
            vec![&[7], &[8]]
        )
    }
    #[test]
    fn roundtrip_wraps_sequence() {
        let p = packetize(&sample()).unwrap();
        assert_eq!(p[0][0], 0x78);
        assert_eq!(p[1][1], 0x85);
        assert_eq!(p[4][1], 0x45);
        let mut d = Depacketizer::default();
        for (i, payload) in p.iter().enumerate() {
            assert!(payload.len() <= MTU);
            let f = d.push(
                Tick::ZERO,
                65534u16.wrapping_add(i as u16),
                1,
                i == 4,
                payload,
            );
            assert_eq!(f, (i == 4).then(sample));
        }
        assert!(!d.take_pli_at(Tick::ZERO))
    }
    #[test]
    fn in_order_marker_never_waits() {
        let mut d = Depacketizer::default();
        assert_eq!(
            d.push(Tick::ZERO, 10, 1, true, &[1]),
            Some(vec![0, 0, 0, 1, 1])
        );
        assert!(d.deadline().is_none());
    }

    #[test]
    fn repair_swapped_fragments_and_release_following_marker() {
        let now = Tick::ZERO;
        let packets = packetize(&sample()).unwrap();
        let mut d = Depacketizer::default();
        for i in [0, 1, 3, 4, 3] {
            d.push_at(
                now,
                65534u16.wrapping_add(i),
                1,
                i == 4,
                &packets[i as usize],
            );
        }
        d.push_at(now, 3, 2, true, &[1]);
        assert!(d.pop_ready().is_none());
        let later = Tick::from_millis(14);
        d.push_at(later, 0, 1, false, &packets[2]);
        assert_eq!(d.pop_ready(), Some((1, sample())));
        assert_eq!(d.pop_ready(), Some((2, vec![0, 0, 0, 1, 1])));
        assert!(d.deadline().is_none());
        assert!(!d.take_pli_at(later));
    }

    #[test]
    fn gap_expires_without_more_rtp_and_blocks_broken_chain() {
        let p = packetize(&sample()).unwrap();
        let mut d = Depacketizer::default();
        let now = Tick::ZERO;
        for i in [0, 1, 3, 4] {
            d.push_at(now, i, 1, i == 4, &p[i as usize]);
        }
        assert_eq!(d.deadline(), Some(now.saturating_add_us(HOLD)));
        assert!(!d.take_pli_at(now));
        let expired = now.saturating_add_us(HOLD);
        d.expire(expired);
        assert!(d.take_pli_at(expired));
        d.push_at(expired, 2, 1, false, &p[2]);
        d.push_at(expired, 5, 2, true, &[1]);
        assert!(d.pop_ready().is_none());
        assert_eq!(d.deadline(), Some(expired.saturating_add_us(PLI_INTERVAL)));
        assert!(!d.take_pli_at(expired.saturating_add_us(249_000)));
        assert!(d.take_pli_at(expired.saturating_add_us(PLI_INTERVAL)));
        for (i, payload) in p.iter().enumerate() {
            d.push_at(
                expired.saturating_add_us(PLI_INTERVAL),
                6 + i as u16,
                3,
                i == 4,
                payload,
            );
        }
        assert_eq!(d.pop_ready(), Some((3, sample())));
    }

    #[test]
    fn reorder_window_is_bounded() {
        let mut d = Depacketizer::default();
        let now = Tick::ZERO;
        d.push_at(now, 0, 0, false, &[1]);
        for seq in 2..=25 {
            d.push_at(now, seq, 0, false, &[1]);
        }
        assert_eq!(d.held.len(), 24);
        d.push_at(now, 26, 0, true, &[1]);
        assert!(d.held.is_empty() && d.take_pli_at(now));
    }

    #[test]
    fn lost_marker_requires_refresh() {
        let mut d = Depacketizer::default();
        d.push(Tick::ZERO, 0, 0, false, &[1]);
        assert_eq!(d.push(Tick::ZERO, 1, 1, true, &[1]), None);
        assert!(d.take_pli_at(Tick::ZERO));
    }
    #[test]
    fn malformed_payloads() {
        for p in [
            &[][..],
            &[24],
            &[24, 0, 1, 24],
            &[24, 0, 3, 1],
            &[28, 193],
            &[28, 65, 9],
            &[128],
            &[28, 129, 1],
        ] {
            let mut d = Depacketizer::default();
            assert!(d.push(Tick::ZERO, 0, 1, true, p).is_none());
            assert!(d.take_pli_at(Tick::ZERO))
        }
    }
    #[test]
    fn exact_mtu_single() {
        let mut f = PREFIX.to_vec();
        f.extend([1; MTU]);
        assert_eq!(packetize(&f).unwrap(), vec![vec![1; MTU]]);
    }
    #[test]
    fn duplicate_fragment_ignored() {
        let mut d = Depacketizer::default();
        for _ in 0..2 {
            d.push(Tick::ZERO, 5, 1, false, &[28, 129, 2]);
        }
        assert_eq!(
            d.push(Tick::ZERO, 6, 1, true, &[28, 65, 3]),
            Some(vec![0, 0, 0, 1, 1, 2, 3])
        );
    }
}

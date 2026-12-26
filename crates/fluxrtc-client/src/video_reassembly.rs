//! RFC 6184 non-interleaved mode. One packetizer call per access unit,
//! one reassembler per SSRC. RTP omits Annex-B prefixes, so output uses
//! canonical four-byte start codes regardless of the source prefix length.
//! Adapted from Hagency RTC's rtp_h264, driven by protocol ticks.
pub use crate::MAX_PAYLOAD;
use fluxrtc_proto::Tick;
use std::collections::VecDeque;
pub const MTU: usize = MAX_PAYLOAD;
const REORDER_LIMIT: u16 = 24;
const HOLD: u64 = 15_000;
const PLI_INTERVAL: u64 = 250_000;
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
    if frame.len() > MAX_FRAME {
        return Err("H264 frame too large");
    }
    let units: Vec<_> = annex_units(frame).take(65_537).collect();
    if units.len() > 65536 || !frame.starts_with(&[0, 0, 1]) && !frame.starts_with(PREFIX) {
        return Err("invalid access unit");
    }
    if units.is_empty() || units.iter().any(|u| u.is_empty() || !valid(u[0])) {
        return Err("invalid Annex-B");
    }
    let mut units = units.into_iter().peekable();
    let mut packets = Vec::new();
    while let Some(nal) = units.next() {
        let ty = nal[0] & 31;
        if ty == 7 {
            if let Some(&pps) = units.peek() {
                if pps[0] & 31 == 8 && 5 + nal.len() + pps.len() <= MTU {
                    let mut stap = vec![24 | (nal[0] & 0x60).max(pps[0] & 0x60)];
                    for n in [nal, pps] {
                        stap.extend((n.len() as u16).to_be_bytes());
                        stap.extend(n);
                    }
                    packets.push(stap);
                    units.next();
                    continue;
                }
            }
        }
        if nal.len() <= MTU {
            packets.push(nal.to_vec());
            continue;
        }
        let chunks = nal[1..].chunks(MTU - 2);
        let last = chunks.len() - 1;
        for (i, part) in chunks.enumerate() {
            let mut fu = Vec::with_capacity(part.len() + 2);
            fu.push(28 | (nal[0] & 0x60));
            fu.push(
                ty | if i == 0 {
                    128
                } else if i == last {
                    64
                } else {
                    0
                },
            );
            fu.extend(part);
            packets.push(fu);
        }
    }
    Ok(packets)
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
    ready: VecDeque<(u32, Vec<u8>)>,
    recovering: bool,
    pli: bool,
    last_pli: Option<Tick>,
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
    pub fn take_pli_at(&mut self, now: Tick) -> bool {
        self.expire(now);
        if !self.pli
            || self
                .last_pli
                .is_some_and(|last| now.saturating_sub_us(last) < PLI_INTERVAL)
        {
            return false;
        }
        self.last_pli = Some(now);
        self.pli = false;
        true
    }
    pub fn awaiting_refresh(&self) -> bool {
        self.recovering
    }
    pub fn request_recovery(&mut self) {
        self.recovering = true;
        self.pli = true;
    }
    fn reset(&mut self) {
        self.frame.clear();
        self.fu = None;
        self.damaged = false;
        self.timestamp = None;
    }

    pub fn deadline(&self) -> Option<Tick> {
        // Requests made during cooldown must also reach a paused/static
        // screen, even if no further packet arrives to wake the receiver.
        let retry = self
            .last_pli
            .filter(|_| self.pli)
            .map(|last| last.saturating_add_us(PLI_INTERVAL));
        self.held.iter().map(|p| p.deadline).chain(retry).min()
    }
    pub fn expire(&mut self, now: Tick) {
        // Expire only holes whose own hold budget is spent.
        while self.held.iter().any(|p| p.deadline <= now) {
            self.skip_gap();
        }
    }
    // Discard the partial AU, but preserve any complete refresh in the burst.
    fn skip_gap(&mut self) {
        self.reset();
        self.request_recovery();
        if let Some(p) = self.held.pop() {
            self.ordered(p.seq, p.ts, p.marker, &p.data);
            self.drain_contiguous();
        }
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
        self.ready.pop_front()
    }
    pub fn push_at(&mut self, now: Tick, seq: u16, ts: u32, marker: bool, data: &[u8]) {
        self.expire(now);
        let expected = self.next.unwrap_or(seq);
        let gap = seq.wrapping_sub(expected);
        if gap >= 32768 {
            return;
        }
        if data.is_empty() || data.len() > MTU {
            self.held.clear();
            self.reset();
            self.next = Some(seq.wrapping_add(1));
            self.request_recovery();
            return;
        }
        if gap > REORDER_LIMIT {
            while !self.held.is_empty() {
                self.skip_gap();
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
                self.held.insert(
                    i,
                    Held {
                        seq,
                        ts,
                        marker,
                        data: data.to_vec(),
                        deadline: now.saturating_add_us(HOLD),
                    },
                );
            }
            return;
        }
        self.ordered(seq, ts, marker, data);
        self.drain_contiguous();
    }
    fn drain_contiguous(&mut self) {
        while self.held.last().is_some_and(|p| Some(p.seq) == self.next) {
            let p = self.held.pop().unwrap();
            self.ordered(p.seq, p.ts, p.marker, &p.data);
        }
    }
    fn ordered(&mut self, seq: u16, ts: u32, marker: bool, data: &[u8]) {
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
            return;
        }
        if !self.damaged {
            if self.ready.len() > usize::from(REORDER_LIMIT) {
                self.request_recovery();
            } else if self.recovering && !is_refresh(&self.frame) {
                self.pli = true;
            } else {
                self.recovering = false;
                self.pli = false;
                self.ready.push_back((ts, std::mem::take(&mut self.frame)));
            }
        }
        self.reset();
    }

    fn append(&mut self, data: &[u8]) -> bool {
        let Some((&h, mut body)) = data.split_first() else {
            return false;
        };
        if h & 128 != 0 || self.frame.len() + data.len() + 4 > MAX_FRAME {
            return false;
        }
        if h & 31 == 28 {
            let Some((&f, frag)) = body.split_first() else {
                return false;
            };
            let header = (h & 0x60) | (f & 31);
            if frag.is_empty() || !valid(header) || f & 32 != 0 || f & 192 == 192 {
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
            if n == 0 || n > body.len() || !valid(body[0]) || self.frame.len() + 4 + n > MAX_FRAME {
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
    fn oversize_and_reserved_fragments_trigger_recovery() {
        for data in [vec![1; MTU + 1], vec![28, 161, 42], vec![28, 129]] {
            let mut d = Depacketizer::default();
            d.push_at(Tick::ZERO, 0, 1, false, &data);
            assert!(d.take_pli_at(Tick::ZERO));
        }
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
        d.expire(Tick(15000));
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

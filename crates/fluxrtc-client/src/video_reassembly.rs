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
const MAX_RBSP_HEADER_BYTES: usize = 32;
const MAX_CACHED_PARAM_SETS: usize = 4;
const REORDER_LIMIT: u16 = 24;
const HOLD: u64 = 15_000;
/// str0m 0.26 paces bursts > 63 kB across ~17-40 ms intervals. Extend only
/// `partial_due` after an ordered contiguous FU-A run; held gaps stay at HOLD.
const MIN_PACED_FU_FRAGMENTS: u16 = 8;
const PACED_BURST_HOLD: u64 = 55_000;
const MAX_PARTIAL_SPAN: u64 = 120_000;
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

#[derive(Clone)]
struct CachedSps {
    sps_id: u8,
    generation: u64,
    bytes: Vec<u8>,
}

#[derive(Clone)]
struct CachedPps {
    pps_id: u8,
    sps_id: u8,
    sps_generation: u64,
    bytes: Vec<u8>,
}

struct RbspBits {
    buf: [u8; MAX_RBSP_HEADER_BYTES],
    bit_len: usize,
    bit_pos: usize,
}

impl RbspBits {
    fn from_nal_body(body: &[u8]) -> Option<Self> {
        if body.is_empty() {
            return None;
        }
        let mut buf = [0u8; MAX_RBSP_HEADER_BYTES];
        let mut len = 0usize;
        let mut zeros = 0usize;
        let mut i = 0usize;
        while i < body.len() && len < MAX_RBSP_HEADER_BYTES {
            let b = body[i];
            if zeros >= 2 && b == 3 {
                let next = *body.get(i + 1)?;
                if next > 3 {
                    return None;
                }
                zeros = 0;
                i += 1;
                continue;
            }
            if zeros >= 2 && b <= 2 {
                if b == 0 {
                    zeros += 1;
                } else {
                    return None;
                }
            } else if b == 0 {
                zeros += 1;
            } else {
                zeros = 0;
            }
            buf[len] = b;
            len += 1;
            i += 1;
        }
        if len == 0 {
            return None;
        }
        Some(Self {
            buf,
            bit_len: len * 8,
            bit_pos: 0,
        })
    }

    fn remaining_bits(&self) -> usize {
        self.bit_len.saturating_sub(self.bit_pos)
    }

    fn skip_bits(&mut self, count: usize) -> Option<()> {
        if self.remaining_bits() < count {
            return None;
        }
        self.bit_pos += count;
        Some(())
    }

    fn read_bit(&mut self) -> Option<u32> {
        if self.bit_pos >= self.bit_len {
            return None;
        }
        let byte = self.buf[self.bit_pos / 8];
        let shift = 7 - (self.bit_pos % 8);
        self.bit_pos += 1;
        Some(u32::from((byte >> shift) & 1))
    }

    fn read_ue(&mut self) -> Option<u32> {
        let mut leading_zeros = 0u32;
        loop {
            if self.read_bit()? == 1 {
                break;
            }
            leading_zeros += 1;
            if leading_zeros > 16 {
                return None;
            }
        }
        let mut suffix = 0u32;
        for _ in 0..leading_zeros {
            suffix = (suffix << 1) | self.read_bit()?;
        }
        Some(((1u32 << leading_zeros) - 1) + suffix)
    }
}

pub fn parse_sps_id(nal: &[u8]) -> Option<u8> {
    if !(6..=MAX_PARAM_SET_BYTES).contains(&nal.len()) {
        return None;
    }
    let h = nal[0];
    if (h & 0x80) != 0 || (h & 0x60) == 0 || (h & 31) != 7 {
        return None;
    }
    let mut bits = RbspBits::from_nal_body(&nal[1..])?;
    bits.skip_bits(24)?;
    let sps_id = bits.read_ue()?;
    let log2_max_frame_num_minus4 = bits.read_ue()?;
    if sps_id > 31 || log2_max_frame_num_minus4 > 12 {
        return None;
    }
    Some(sps_id as u8)
}

pub fn parse_pps_ids(nal: &[u8]) -> Option<(u8, u8)> {
    if !(4..=MAX_PARAM_SET_BYTES).contains(&nal.len()) {
        return None;
    }
    let h = nal[0];
    if (h & 0x80) != 0 || (h & 0x60) == 0 || (h & 31) != 8 {
        return None;
    }
    let mut bits = RbspBits::from_nal_body(&nal[1..])?;
    let pps_id = bits.read_ue()?;
    let sps_id = bits.read_ue()?;
    if pps_id > 255 || sps_id > 31 || bits.remaining_bits() < 8 {
        return None;
    }
    Some((pps_id as u8, sps_id as u8))
}

pub fn parse_idr_pps_id(nal: &[u8]) -> Option<u8> {
    if nal.len() < 4 {
        return None;
    }
    let h = nal[0];
    if (h & 0x80) != 0 || (h & 0x60) == 0 || (h & 31) != 5 {
        return None;
    }
    let mut bits = RbspBits::from_nal_body(&nal[1..])?;
    let _first_mb = bits.read_ue()?;
    let slice_type = bits.read_ue()?;
    if slice_type > 9 || (slice_type % 5 != 2 && slice_type % 5 != 4) {
        return None;
    }
    let pps_id = bits.read_ue()?;
    if pps_id > 255 {
        return None;
    }
    Some(pps_id as u8)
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
    au_started: Option<Tick>,
    ordered_fu_fragments: u16,
    ready: VecDeque<(u32, Vec<u8>)>,
    recovering: bool,
    retry_due: Option<Tick>,
    retry_us: u64,
    last_pli: Option<Tick>,
    param_generation: u64,
    sps_cache: Vec<CachedSps>,
    pps_cache: Vec<CachedPps>,
}

pub fn is_refresh(annex_b: &[u8]) -> bool {
    let mut generation = 0u64;
    let mut sps_list: Vec<CachedSps> = Vec::new();
    let mut pps_list: Vec<CachedPps> = Vec::new();
    let mut active_pps_id: Option<u8> = None;
    let mut saw_idr = false;
    for nal in annex_units(annex_b) {
        if nal.is_empty() || (nal[0] & 0x80) != 0 {
            return false;
        }
        match nal[0] & 31 {
            1..=4 => return false,
            7 => {
                if saw_idr {
                    return false;
                }
                let Some(sps_id) = parse_sps_id(nal) else {
                    return false;
                };
                let unchanged = sps_list
                    .iter()
                    .any(|entry| entry.sps_id == sps_id && entry.bytes == nal);
                if !unchanged {
                    generation = generation.wrapping_add(1);
                    sps_list.retain(|entry| entry.sps_id != sps_id);
                    pps_list.retain(|pps| pps.sps_id != sps_id);
                    sps_list.push(CachedSps {
                        sps_id,
                        generation,
                        bytes: nal.to_vec(),
                    });
                }
            }
            8 => {
                if saw_idr {
                    return false;
                }
                let Some((pps_id, sps_id)) = parse_pps_ids(nal) else {
                    return false;
                };
                pps_list.retain(|entry| entry.pps_id != pps_id);
                let Some(sps_gen) = sps_list
                    .iter()
                    .find(|entry| entry.sps_id == sps_id)
                    .map(|entry| entry.generation)
                else {
                    continue;
                };
                pps_list.push(CachedPps {
                    pps_id,
                    sps_id,
                    sps_generation: sps_gen,
                    bytes: nal.to_vec(),
                });
            }
            5 => {
                let Some(pps_id) = parse_idr_pps_id(nal) else {
                    return false;
                };
                if let Some(prev) = active_pps_id {
                    if prev != pps_id {
                        return false;
                    }
                } else {
                    active_pps_id = Some(pps_id);
                }
                let coherent = pps_list
                    .iter()
                    .find(|entry| entry.pps_id == pps_id)
                    .is_some_and(|pps| {
                        sps_list.iter().any(|sps| {
                            sps.sps_id == pps.sps_id && sps.generation == pps.sps_generation
                        })
                    });
                if !coherent {
                    return false;
                }
                saw_idr = true;
            }
            _ => {}
        }
    }
    saw_idr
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
        self.au_started = None;
        self.ordered_fu_fragments = 0;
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
        let start = *self.au_started.get_or_insert(now);
        let was_fu = self.fu.is_some();
        if !self.damaged && (!self.append(data) || (marker && self.fu.is_some())) {
            self.damaged = true;
            self.request_recovery();
        } else if !self.damaged && (was_fu || self.fu.is_some()) {
            self.ordered_fu_fragments = self.ordered_fu_fragments.saturating_add(1);
        }
        if !marker {
            let cap = start.saturating_add_us(MAX_PARTIAL_SPAN);
            if now >= cap {
                self.reset();
                self.request_recovery();
                return;
            }
            let window = if !self.damaged && self.ordered_fu_fragments >= MIN_PACED_FU_FRAGMENTS {
                PACED_BURST_HOLD
            } else {
                HOLD
            };
            self.partial_due = Some(now.saturating_add_us(window).min(cap));
            return;
        }
        if !self.damaged {
            let need_refresh = self.recovering
                || self.ready.len() > usize::from(REORDER_LIMIT)
                || self.ready_bytes + self.frame.capacity() > MAX_READY_BYTES;
            self.update_param_cache_and_backfill_recovery_idr(need_refresh);
            let full = self.ready.len() > usize::from(REORDER_LIMIT)
                || self.ready_bytes + self.frame.capacity() > MAX_READY_BYTES;
            if (full || self.recovering) && !is_refresh(&self.frame) {
                self.request_recovery();
            } else if self.frame.capacity() <= MAX_READY_BYTES {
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
            } else {
                self.request_recovery();
            }
        }
        self.reset();
    }

    fn update_param_cache_and_backfill_recovery_idr(&mut self, need_refresh: bool) {
        let (mut has_sps, mut has_pps, mut has_idr) = (false, false, false);
        let mut target_pps_id: Option<u8> = None;
        let mut idr_coherent = true;
        for nal in annex_units(&self.frame) {
            if nal.is_empty() {
                continue;
            }
            match nal[0] & 31 {
                7 => {
                    has_sps = true;
                    if let Some(sps_id) = parse_sps_id(nal) {
                        let unchanged = self
                            .sps_cache
                            .iter()
                            .any(|entry| entry.sps_id == sps_id && entry.bytes == nal);
                        if !unchanged {
                            self.param_generation = self.param_generation.wrapping_add(1);
                            let generation = self.param_generation;
                            self.sps_cache.retain(|entry| entry.sps_id != sps_id);
                            if self.sps_cache.len() >= MAX_CACHED_PARAM_SETS {
                                let evicted = self.sps_cache.remove(0);
                                self.pps_cache.retain(|pps| pps.sps_id != evicted.sps_id);
                            }
                            self.pps_cache.retain(|pps| pps.sps_id != sps_id);
                            self.sps_cache.push(CachedSps {
                                sps_id,
                                generation,
                                bytes: nal.to_vec(),
                            });
                        }
                    } else {
                        self.sps_cache.clear();
                        self.pps_cache.clear();
                    }
                }
                8 => {
                    has_pps = true;
                    if let Some((pps_id, sps_id)) = parse_pps_ids(nal) {
                        self.pps_cache.retain(|entry| entry.pps_id != pps_id);
                        if let Some(sps_gen) = self
                            .sps_cache
                            .iter()
                            .find(|entry| entry.sps_id == sps_id)
                            .map(|entry| entry.generation)
                        {
                            if self.pps_cache.len() >= MAX_CACHED_PARAM_SETS {
                                self.pps_cache.remove(0);
                            }
                            self.pps_cache.push(CachedPps {
                                pps_id,
                                sps_id,
                                sps_generation: sps_gen,
                                bytes: nal.to_vec(),
                            });
                        }
                    } else {
                        self.pps_cache.clear();
                    }
                }
                5 => {
                    has_idr = true;
                    if let Some(pps_id) = parse_idr_pps_id(nal) {
                        if let Some(prev) = target_pps_id {
                            if prev != pps_id {
                                idr_coherent = false;
                            }
                        } else {
                            target_pps_id = Some(pps_id);
                        }
                    } else {
                        idr_coherent = false;
                    }
                }
                _ => {}
            }
        }
        if !need_refresh || has_sps || has_pps || !has_idr || !idr_coherent {
            return;
        }
        let Some(pps_id) = target_pps_id else {
            return;
        };
        let Some(pps) = self.pps_cache.iter().find(|entry| entry.pps_id == pps_id) else {
            return;
        };
        let Some(sps) = self
            .sps_cache
            .iter()
            .find(|entry| entry.sps_id == pps.sps_id && entry.generation == pps.sps_generation)
        else {
            return;
        };
        let extra = 2 * PREFIX.len() + sps.bytes.len() + pps.bytes.len();
        if self.frame.len() + extra <= MAX_FRAME {
            let mut combined = Vec::with_capacity(self.frame.len() + extra);
            combined.extend_from_slice(PREFIX);
            combined.extend_from_slice(&sps.bytes);
            combined.extend_from_slice(PREFIX);
            combined.extend_from_slice(&pps.bytes);
            combined.extend_from_slice(&self.frame);
            self.frame = combined;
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
    fn test_sps0() -> [u8; 6] {
        [0x67, 0x42, 0xe0, 0x2a, 0xda, 0x79]
    }
    fn test_pps0() -> [u8; 4] {
        [0x68, 0xce, 0x3c, 0x80]
    }
    fn test_idr0() -> [u8; 4] {
        [0x65, 0x88, 0x84, 0x21]
    }

    fn valid_stap_sps_pps() -> Vec<u8> {
        let sps0 = test_sps0();
        let pps0 = test_pps0();
        let mut out = vec![24, 0, sps0.len() as u8];
        out.extend_from_slice(&sps0);
        out.extend_from_slice(&[0, pps0.len() as u8]);
        out.extend_from_slice(&pps0);
        out
    }

    fn valid_stap_refresh() -> Vec<u8> {
        let idr0 = test_idr0();
        let mut out = valid_stap_sps_pps();
        out.extend_from_slice(&[0, idr0.len() as u8]);
        out.extend_from_slice(&idr0);
        out
    }

    #[test]
    fn full_ready_queue_accepts_refresh_and_cancels_retry() {
        let mut d = Depacketizer::default();
        for seq in 0..=REORDER_LIMIT {
            d.push_at(Tick::ZERO, seq, u32::from(seq), true, &[1, 5]);
        }
        d.request_recovery();
        assert!(d.poll(Tick::ZERO));
        // Short truncated 2-byte parameter sets must NOT clear recovery or flush ready queue.
        d.push_at(
            Tick(1),
            REORDER_LIMIT + 1,
            99,
            true,
            &[24, 0, 2, 7, 1, 0, 2, 8, 1, 0, 2, 5, 1],
        );
        assert!(d.awaiting_refresh());
        assert!(d.deadline().is_some());
        d.push_at(Tick(2), REORDER_LIMIT + 2, 100, true, &valid_stap_refresh());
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
        d.push_at(Tick::from_millis(2800), 3, 2, false, &valid_stap_sps_pps());
        assert!(d.awaiting_refresh());
        d.push_at(Tick::from_millis(2801), 4, 2, true, &test_idr0());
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
    fn browser_1200_byte_fragments_and_coherent_cached_parameter_set_recovery() {
        let mut d = Depacketizer::default();
        // Valid Constrained Baseline Level 4.2 SPS (sps_id=0) + PPS (pps_id=0 -> sps_id=0).
        let sps0 = [0x67, 0x42, 0xe0, 0x2a, 0xda, 0x79];
        let pps0 = [0x68, 0xce, 0x3c, 0x80];
        // Browser sends 1,200-byte FU-A fragments (> 1,140 B wire packetizer slice) for IDR -> pps_id=0.
        let mut start0 = vec![0x7c, 0x85, 0x88, 0x84, 0x21];
        start0.extend([0xab; 1195]);
        assert_eq!(start0.len(), 1200);
        let mut end0 = vec![0x7c, 0x45];
        end0.extend([0xcd; 1198]);
        let mut stap0 = vec![24, 0, sps0.len() as u8];
        stap0.extend_from_slice(&sps0);
        stap0.extend_from_slice(&[0, pps0.len() as u8]);
        stap0.extend_from_slice(&pps0);
        d.push_at(Tick::ZERO, 10, 9000, false, &stap0);
        d.push_at(Tick::ZERO, 11, 9000, false, &start0);
        d.push_at(Tick::ZERO, 12, 9000, true, &end0);
        let first = d.pop_ready().expect("1200B browser keyframe");
        assert!(is_refresh(&first.1));

        // Normal (non-recovering) bare IDR must NOT be modified or prepended.
        let bare_idr0 = [0x65, 0x88, 0x84, 0x21, 0x99];
        d.push_at(Tick::from_millis(33), 13, 12000, true, &bare_idr0);
        let normal = d.pop_ready().expect("normal bare IDR");
        assert_eq!(normal.1, [0, 0, 0, 1, 0x65, 0x88, 0x84, 0x21, 0x99]);

        // Packet loss triggers recovery; browser responds with bare IDR(pps_id=0)
        // at seq 20..21 -> backfilled with exact SPS0 + PPS0 + IDR0 bytes.
        d.request_recovery();
        assert!(d.awaiting_refresh());
        d.push_at(Tick::from_millis(300), 20, 18000, false, &start0);
        d.push_at(Tick::from_millis(300), 21, 18000, true, &end0);
        d.expire(Tick::from_millis(315));
        let recovered = d
            .pop_ready()
            .expect("bare IDR backfilled from coherent cached SPS0/PPS0");
        assert!(!d.awaiting_refresh());
        assert_eq!(d.deadline(), None);
        assert!(is_refresh(&recovered.1));
        let mut expected = Vec::new();
        expected.extend_from_slice(PREFIX);
        expected.extend_from_slice(&sps0);
        expected.extend_from_slice(PREFIX);
        expected.extend_from_slice(&pps0);
        expected.extend_from_slice(PREFIX);
        expected.push(0x65);
        expected.extend_from_slice(&start0[2..]);
        expected.extend_from_slice(&end0[2..]);
        assert_eq!(recovered.1, expected);

        // Partial encoder switch: SPS1 (sps_id=1) + IDR(pps_id=1) WITHOUT PPS1 must NOT
        // mix stale PPS0 or duplicate SPS1, and must keep recovery/PLI retry active!
        let sps1 = [0x67, 0x42, 0xe0, 0x2a, 0x5a, 0x79]; // sps_id=1, log2_max_frame_num=0
        let idr1 = [0x65, 0x88, 0x44, 0x21, 0x77]; // first_mb=0, slice_type=7, pps_id=1
        d.request_recovery();
        assert!(d.poll(Tick::from_millis(320)));
        d.push_at(Tick::from_millis(330), 22, 21000, false, &sps1);
        d.push_at(Tick::from_millis(330), 23, 21000, true, &idr1);
        assert!(d.pop_ready().is_none());
        assert!(d.awaiting_refresh());
        assert!(d.deadline().is_some());

        // Once PPS1 (pps_id=1 -> sps_id=1) arrives and a bare recovery IDR(pps_id=1) follows,
        // backfill uses exact SPS1 + PPS1.
        let pps1 = [0x68, 0x4a, 0x3c, 0x80]; // 0b010_010_10: pps_id=1 (010), sps_id=1 (010)
        d.push_at(Tick::from_millis(340), 24, 24000, true, &pps1);
        assert!(d.pop_ready().is_none());
        assert!(d.awaiting_refresh());
        d.push_at(Tick::from_millis(350), 25, 27000, true, &idr1);
        let switched = d.pop_ready().expect("backfilled SPS1 + PPS1 + IDR1");
        assert!(!d.awaiting_refresh());
        assert_eq!(d.deadline(), None);
        let mut expected1 = Vec::new();
        expected1.extend_from_slice(PREFIX);
        expected1.extend_from_slice(&sps1);
        expected1.extend_from_slice(PREFIX);
        expected1.extend_from_slice(&pps1);
        expected1.extend_from_slice(PREFIX);
        expected1.extend_from_slice(&idr1);
        assert_eq!(switched.1, expected1);

        // Same-ID SPS replacement (sps_id=1 with new bytes) must invalidate old PPS1 generation
        // so bare IDR(pps_id=1) cannot mix SPS1_v2 with stale PPS1_v1.
        let sps1_v2 = [0x67, 0x42, 0xe0, 0x2a, 0x5a, 0x7b];
        d.request_recovery();
        d.push_at(Tick::from_millis(355), 26, 28500, false, &sps1_v2);
        d.push_at(Tick::from_millis(355), 27, 28500, true, &idr1);
        assert!(d.pop_ready().is_none());
        assert!(d.awaiting_refresh());

        // Malformed header-only 0x67/0x68 or oversized (>4096 B) SPS replacement must
        // invalidate cached parameter sets so stale entries are never reused.
        d.push_at(Tick::from_millis(360), 28, 30000, true, &[0x67]);
        d.request_recovery();
        d.push_at(Tick::from_millis(370), 29, 33000, true, &idr1);
        assert!(d.pop_ready().is_none());
        assert!(d.awaiting_refresh());

        // Re-populate SPS1/PPS1, then send >4096 B SPS via FU-A -> cache cleared again.
        let mut stap1 = vec![24, 0, sps1.len() as u8];
        stap1.extend_from_slice(&sps1);
        stap1.extend_from_slice(&[0, pps1.len() as u8]);
        stap1.extend_from_slice(&pps1);
        d.push_at(Tick::from_millis(380), 30, 36000, false, &stap1);
        d.push_at(Tick::from_millis(380), 31, 36000, true, &idr1);
        assert!(d.pop_ready().is_some());
        assert!(!d.awaiting_refresh());
        let mut big_sps_a = vec![0x7c, 0x87, 0x42, 0xe0, 0x2a, 0x5a];
        big_sps_a.extend([0x11; 1400]);
        let mut big_sps_b = vec![0x7c, 0x07];
        big_sps_b.extend([0x11; 1400]);
        let mut big_sps_c = vec![0x7c, 0x47];
        big_sps_c.extend([0x11; 1300]);
        d.push_at(Tick::from_millis(390), 32, 39000, false, &big_sps_a);
        d.push_at(Tick::from_millis(390), 33, 39000, false, &big_sps_b);
        d.push_at(Tick::from_millis(390), 34, 39000, true, &big_sps_c);
        let _ = d.pop_ready();
        d.request_recovery();
        d.push_at(Tick::from_millis(400), 35, 42000, true, &idr1);
        assert!(d.pop_ready().is_none());
        assert!(d.awaiting_refresh());
        assert!(!is_refresh(&[
            0, 0, 0, 1, 0x67, 0, 0, 0, 1, 0x68, 0, 0, 0, 1, 0x65
        ]));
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
    fn is_refresh_rejects_truncated_multi_slice_and_remapped_inband_sets() {
        let sps0 = test_sps0();
        let sps0_v2 = [0x67, 0x42, 0xe0, 0x2a, 0xda, 0x7b];
        let pps0_to_0 = test_pps0();
        let pps0_to_1 = [0x68, 0x94, 0x3c, 0x80]; // 0b1_010_0100: pps_id=0 (1), sps_id=1 (010)
        let idr0 = test_idr0();
        let idr1 = [0x65, 0x88, 0x44, 0x21];

        let build = |nals: &[&[u8]]| {
            let mut au = Vec::new();
            for nal in nals {
                au.extend_from_slice(PREFIX);
                au.extend_from_slice(nal);
            }
            au
        };
        assert!(is_refresh(&build(&[&sps0, &pps0_to_0, &idr0, &idr0])));
        // Truncated SPS/PPS/IDR rejected.
        assert!(!is_refresh(&build(&[
            &[0x67, 0x42],
            &[0x68, 0xce],
            &[0x65, 1]
        ])));
        // Second IDR slice malformed or referencing a different PPS ID rejected.
        assert!(!is_refresh(&build(&[&sps0, &pps0_to_0, &idr0, &[0x65, 1]])));
        assert!(!is_refresh(&build(&[&sps0, &pps0_to_0, &idr0, &idr1])));
        // Same-ID SPS replacement after PPS0 invalidates PPS0 until a fresh PPS0 arrives.
        assert!(!is_refresh(&build(&[&sps0, &pps0_to_0, &sps0_v2, &idr0])));
        assert!(is_refresh(&build(&[
            &sps0, &pps0_to_0, &sps0_v2, &pps0_to_0, &idr0
        ])));
        // PPS0 remapped to absent SPS1 clears old PPS0->SPS0 mapping.
        assert!(!is_refresh(&build(&[&sps0, &pps0_to_0, &pps0_to_1, &idr0])));
    }
    #[test]
    fn separate_holes_keep_independent_deadlines() {
        let mut d = Depacketizer::default();
        d.push_at(Tick::ZERO, 0, 1, false, &[1]);
        d.push_at(Tick::ZERO, 2, 1, true, &[1]);
        d.push_at(Tick(14000), 4, 2, true, &test_idr0());
        assert!(d.poll(Tick(15000)));
        assert_eq!(d.deadline(), Some(Tick(29000)));
        d.push_at(Tick(16000), 3, 2, false, &valid_stap_sps_pps());
        assert!(is_refresh(&d.pop_ready().unwrap().1));
    }
    #[test]
    fn reject_empty_annex_units() {
        assert!(packetize(&[0, 0, 1, 0, 0, 1, 7]).is_err());
        assert!(packetize(&[0, 0, 1, 7, 0, 0, 1]).is_err());
    }
    fn sample() -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(PREFIX);
        b.extend_from_slice(&test_sps0());
        b.extend_from_slice(PREFIX);
        b.extend_from_slice(&test_pps0());
        b.extend_from_slice(PREFIX);
        b.extend_from_slice(&test_idr0());
        b.extend([12; 4097]);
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

    #[test]
    fn paced_fu_burst_recovers_reordered_resume_without_extending_gaps_or_pli_retry() {
        let mut large_idr = Vec::new();
        large_idr.extend_from_slice(PREFIX);
        large_idr.extend_from_slice(&test_sps0());
        large_idr.extend_from_slice(PREFIX);
        large_idr.extend_from_slice(&test_pps0());
        large_idr.extend_from_slice(PREFIX);
        large_idr.extend_from_slice(&test_idr0());
        large_idr.resize(82_000, 0x5a);
        let packets = packetize(&large_idr).unwrap();
        assert!(packets.len() > 64);

        // 1) Burst 0..23 at t=0, reordered 25 at +40ms then 24 at +41ms + remaining packets.
        let mut d = Depacketizer::default();
        let t0 = Tick(1_000_000);
        for (i, pkt) in packets.iter().enumerate().take(24) {
            d.push_at(t0, i as u16, 90_000, false, pkt);
        }
        assert!(!d.take_pli_at(t0.saturating_add_us(40_000)));
        d.push_at(
            t0.saturating_add_us(40_000),
            25,
            90_000,
            false,
            &packets[25],
        );
        assert!(!d.take_pli_at(t0.saturating_add_us(40_500)));
        d.push_at(
            t0.saturating_add_us(41_000),
            24,
            90_000,
            false,
            &packets[24],
        );
        for (i, pkt) in packets.iter().enumerate().skip(26) {
            let last = i + 1 == packets.len();
            let now = if i >= 48 {
                t0.saturating_add_us(80_000)
            } else {
                t0.saturating_add_us(41_000)
            };
            d.push_at(now, i as u16, 90_000, last, pkt);
        }
        assert!(!d.take_pli_at(t0.saturating_add_us(80_000)));
        let (ts, assembled) = d.pop_ready().expect("reordered paced 2K IDR must assemble");
        assert_eq!(ts, 90_000);
        assert_eq!(assembled, large_idr);

        // 2) Missing seq 100 with FU start 101..=108 sitting in `held` must expire at exact 15 ms HOLD.
        let mut gapped = Depacketizer::default();
        gapped.push_at(t0, 99, 3_000, true, &test_sps0());
        assert_eq!(gapped.pop_ready().map(|(t, _)| t), Some(3_000));
        for (offset, pkt) in packets.iter().skip(1).take(8).enumerate() {
            gapped.push_at(t0, 101 + offset as u16, 6_000, false, pkt);
        }
        assert_eq!(gapped.deadline(), Some(t0.saturating_add_us(HOLD)));
        assert!(!gapped.take_pli_at(t0.saturating_add_us(HOLD - 1)));
        assert!(gapped.take_pli_at(t0.saturating_add_us(HOLD)));

        // 3) Pre-existing PLI retry stays on exact wall-clock 250 ms across a stalled paced AU.
        let mut retry = Depacketizer::default();
        retry.request_recovery();
        assert!(retry.take_pli_at(t0));
        let due_retry = t0.saturating_add_us(PLI_INTERVAL);
        for (i, pkt) in packets.iter().enumerate().take(20) {
            retry.push_at(t0.saturating_add_us(50_000), i as u16, 12_000, false, pkt);
        }
        assert!(!retry.take_pli_at(t0.saturating_add_us(90_000)));
        assert!(!retry.take_pli_at(t0.saturating_add_us(110_000)));
        assert!(!retry.take_pli_at(Tick(due_retry.0 - 1)));
        assert!(retry.take_pli_at(due_retry));
    }
}

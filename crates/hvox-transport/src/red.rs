//! RFC 2198: redundant headers precede the primary header, then all blocks
//! follow in header order. Keep independent recovery windows per inbound SSRC.
const MAX_RED_BLOCKS: usize = 17;
const HISTORY: usize = 64;
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Block<'a> {
    pub timestamp: u32,
    pub payload: &'a [u8],
    pub primary: bool,
}

pub fn pack(pt: u8, ts: u32, primary: &[u8], previous: Option<(u32, &[u8])>) -> Option<Vec<u8>> {
    if pt > 127 || primary.is_empty() {
        return None;
    }
    let prev = previous.filter(|(time, data)| {
        (1..=16383).contains(&ts.wrapping_sub(*time)) && (1..=1023).contains(&data.len())
    });
    let mut out = Vec::with_capacity(1 + primary.len() + prev.map_or(0, |(_, b)| 4 + b.len()));
    if let Some((time, data)) = prev {
        let word = (((pt | 128) as u32) << 24) | (ts.wrapping_sub(time) << 10) | data.len() as u32;
        out.extend_from_slice(&word.to_be_bytes());
    }
    out.push(pt);
    if let Some((_, data)) = prev {
        out.extend_from_slice(data)
    }
    out.extend_from_slice(primary);
    Some(out)
}

/// Up to 16 older blocks followed by exactly one primary. No heap storage.
pub struct Blocks<'a> {
    table: [Block<'a>; MAX_RED_BLOCKS],
    len: usize,
}
impl<'a> std::ops::Deref for Blocks<'a> {
    type Target = [Block<'a>];
    fn deref(&self) -> &Self::Target {
        &self.table[..self.len]
    }
}

/// Validate the negotiated primary PT and all lengths, including skipped codecs.
pub fn unpack(pt: u8, ts: u32, bytes: &[u8]) -> Option<Blocks<'_>> {
    let mut end = 0;
    while *bytes.get(end)? & 128 != 0 {
        end += 4;
        if end >= MAX_RED_BLOCKS * 4 {
            return None;
        }
    }
    if bytes[end] != pt {
        return None;
    }
    let mut body = &bytes[end + 1..];
    let mut blocks = Blocks {
        table: [Block {
            timestamp: ts,
            payload: &[],
            primary: true,
        }; MAX_RED_BLOCKS],
        len: 0,
    };
    for header in bytes[..end].as_chunks::<4>().0 {
        let word = u32::from_be_bytes(*header);
        let offset = (word >> 10) & 16383;
        let (payload, rest) = body.split_at_checked((word & 1023) as usize)?;
        body = rest;
        if header[0] & 127 == pt && offset != 0 && !payload.is_empty() {
            blocks.table[blocks.len] = Block {
                timestamp: ts.wrapping_sub(offset),
                payload,
                primary: false,
            };
            blocks.len += 1;
        }
    }
    if body.is_empty() {
        return None;
    }
    blocks.table[blocks.len].payload = body;
    blocks.len += 1;
    Some(blocks)
}

/// Extended sequence numbers come from str0m. RTP times wrap independently.
pub struct Recovery {
    slots: [Option<(u64, u32)>; HISTORY],
    highest: u64,
}
impl Default for Recovery {
    fn default() -> Self {
        Self {
            slots: [None; HISTORY],
            highest: 0,
        }
    }
}
impl Recovery {
    fn time(&self, seq: u64) -> Option<u32> {
        self.slots[seq as usize % HISTORY]
            .filter(|&(s, _)| s == seq && self.highest.saturating_sub(s) < HISTORY as u64)
            .map(|(_, t)| t)
    }
    pub fn record(&mut self, seq: u64, ts: u32) -> bool {
        let high = seq.max(self.highest);
        if high - seq >= HISTORY as u64
            || self.time(seq).is_some()
            || self
                .slots
                .iter()
                .flatten()
                .any(|&(s, t)| high - s < HISTORY as u64 && t == ts)
        {
            return false;
        }
        self.highest = high;
        self.slots[seq as usize % HISTORY] = Some((seq, ts));
        true
    }
    /// RED carries no sequence field. Only repair an isolated hole with a
    /// unique midpoint and consistent neighboring cadence. DTX and ambiguous
    /// multi-packet gaps intentionally fall back to primary-only delivery.
    pub fn repair(&mut self, carrier: u64, ts: u32) -> Option<u64> {
        // Normal one-frame redundancy is already present in order.
        if carrier.checked_sub(1).and_then(|seq| self.time(seq)) == Some(ts) {
            return None;
        }
        let mut candidate = None;
        for &(left, lt) in self.slots.iter().flatten() {
            let Some(right) = left.checked_add(2).filter(|r| *r <= carrier) else {
                continue;
            };
            if self.highest - left >= HISTORY as u64 || self.time(left + 1).is_some() {
                continue;
            }
            let Some(rt) = self.time(right) else { continue };
            let step = ts.wrapping_sub(lt);
            if !(1..=16383).contains(&step) || rt.wrapping_sub(ts) != step {
                continue;
            }
            if left
                .checked_sub(1)
                .and_then(|s| self.time(s))
                .is_some_and(|t| lt.wrapping_sub(t) != step)
                || right
                    .checked_add(1)
                    .and_then(|s| self.time(s))
                    .is_some_and(|t| t.wrapping_sub(rt) != step)
            {
                continue;
            }
            if candidate.replace(left + 1).is_some() {
                return None;
            }
        }
        let seq = candidate?;
        self.record(seq, ts).then_some(seq)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn timestamp_wrap_and_header() {
        let wire = pack(111, 100, b"b", Some((100u32.wrapping_sub(960), b"a"))).unwrap();
        assert_eq!(&wire, [239, 15, 0, 1, 111, 97, 98].as_slice());
        let blocks = unpack(111, 100, &wire).unwrap();
        assert_eq!(blocks[0].timestamp, 100u32.wrapping_sub(960));
        assert_eq!(blocks[1].payload, b"b");
    }
    #[test]
    fn dedup_and_primary_only() {
        let mut seen = Recovery::default();
        assert!(seen.record(99, 0));
        let wire = pack(111, 960, b"next", Some((0, b"first"))).unwrap();
        let received = unpack(111, 960, &wire).unwrap();
        assert!(seen.record(100, received[1].timestamp));
        assert_eq!(seen.repair(100, received[0].timestamp), None);
        assert_eq!(pack(111, 20000, b"b", Some((0, b"a"))).unwrap(), [111, 98]);
    }
    #[test]
    fn rejects_malformed_blocks() {
        for b in [&[239, 0][..], &[111], &[239, 15, 0, 12, 111, 1], &[112, 1]] {
            assert!(unpack(111, 10, b).is_none())
        }
    }

    #[test]
    fn red_103_repairs_101_not_102() {
        let mut window = Recovery::default();
        assert!(window.record(100, 0));
        assert!(window.record(102, 1920));
        let wire = pack(111, 2880, b"103", Some((960, b"101"))).unwrap();
        let blocks = unpack(111, 2880, &wire).unwrap();
        assert!(window.record(103, blocks[1].timestamp));
        assert_eq!(window.repair(103, blocks[0].timestamp), Some(101));
        assert!(!window.record(101, 960));
        assert_eq!(window.repair(103, 960), None);
    }
    #[test]
    fn ambiguous_or_inconsistent_gaps_are_not_guessed() {
        let mut window = Recovery::default();
        window.record(100, 0);
        window.record(103, 2880);
        assert_eq!(window.repair(103, 960), None);
        window.record(102, 2040);
        assert_eq!(window.repair(103, 1020), None);
        assert_eq!(window.repair(103, 960), None);
    }

    #[test]
    fn stack_table_bounds_and_skipped_payloads() {
        let mut wire = Vec::new();
        for i in 1..MAX_RED_BLOCKS {
            let header = ((if i == 1 { 238u32 } else { 239u32 }) << 24) | (960 << 10) | 1;
            wire.extend_from_slice(&header.to_be_bytes());
        }
        wire.push(111);
        wire.extend(0..MAX_RED_BLOCKS as u8);
        let frames = unpack(111, 1920, &wire).unwrap();
        assert_eq!(frames.len(), MAX_RED_BLOCKS - 1);
        assert_eq!(frames[0].payload, [1]);
        assert!(frames.last().unwrap().primary);
        wire.splice(0..0, [239, 15, 0, 1]);
        wire.push(255);
        assert!(unpack(111, 1920, &wire).is_none());
    }
}

//! RFC 2198: redundant headers precede the primary header, then all blocks
//! follow in header order. Keep independent recovery windows per inbound SSRC.
use std::collections::VecDeque;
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

/// Validate all lengths and the negotiated primary PT before exposing data.
/// Unrelated redundant codecs are skipped, never handed to the Opus decoder.
pub fn unpack(pt: u8, ts: u32, mut bytes: &[u8]) -> Option<Vec<Block<'_>>> {
    let mut headers = Vec::new();
    while *bytes.first()? & 128 != 0 {
        if headers.len() >= 16 {
            return None;
        }
        let word = u32::from_be_bytes(bytes.get(..4)?.try_into().ok()?);
        headers.push((bytes[0] & 127, (word >> 10) & 16383, (word & 1023) as usize));
        bytes = &bytes[4..];
    }
    if *bytes.first()? != pt {
        return None;
    }
    bytes = &bytes[1..];
    let mut blocks = Vec::with_capacity(headers.len() + 1);
    for (codec, offset, len) in headers {
        let (payload, rest) = bytes.split_at_checked(len)?;
        if codec == pt && offset != 0 && len != 0 {
            blocks.push(Block {
                timestamp: ts.wrapping_sub(offset),
                payload,
                primary: false,
            })
        }
        bytes = rest;
    }
    if bytes.is_empty() {
        return None;
    }
    blocks.push(Block {
        timestamp: ts,
        payload: bytes,
        primary: true,
    });
    Some(blocks)
}

#[derive(Default)]
pub struct Recovery {
    seen: VecDeque<u32>,
}
impl Recovery {
    pub fn accept(&mut self, timestamp: u32) -> bool {
        if self.seen.contains(&timestamp) {
            return false;
        }
        if self.seen.len() == 64 {
            self.seen.pop_front();
        }
        self.seen.push_back(timestamp);
        true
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
        assert!(seen.accept(0));
        let wire = pack(111, 960, b"next", Some((0, b"first"))).unwrap();
        let mut received = unpack(111, 960, &wire).unwrap();
        received.retain(|b| seen.accept(b.timestamp));
        assert_eq!(received.len(), 1);
        assert!(received[0].primary);
        assert_eq!(pack(111, 20000, b"b", Some((0, b"a"))).unwrap(), [111, 98]);
    }
    #[test]
    fn rejects_malformed_blocks() {
        for b in [&[239, 0][..], &[111], &[239, 15, 0, 12, 111, 1], &[112, 1]] {
            assert!(unpack(111, 10, b).is_none())
        }
    }
}

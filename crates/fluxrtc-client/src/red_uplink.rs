//! RFC 2198 with at most two previous frames. All timestamps use the codec's
//! RTP clock (8 kHz even for wideband G.722). Reset on scope or codec changes.
use crate::MAX_PAYLOAD;
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Block<'a> {
    pub pt: u8,
    pub timestamp: u32,
    pub payload: &'a [u8],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RedError {
    InvalidBlock,
    TooLarge,
    InvalidOffset,
    Truncated,
}

fn valid(b: Block<'_>) -> bool {
    b.pt < 128 && !b.payload.is_empty()
}

/// Oldest redundant block first. The final one-byte header names the primary.
pub fn pack(primary: Block<'_>, history: &[Block<'_>]) -> Result<Vec<u8>, RedError> {
    if !valid(primary) || history.len() > 2 {
        return Err(RedError::InvalidBlock);
    }
    if primary.payload.len() >= MAX_PAYLOAD {
        return Err(RedError::TooLarge);
    }
    let mut out = Vec::with_capacity(MAX_PAYLOAD);
    let mut last = 16384;
    let mut size = primary.payload.len() + 1;
    for &b in history {
        if !valid(b) || b.payload.len() > 1023 {
            return Err(RedError::InvalidBlock);
        }
        let offset = primary.timestamp.wrapping_sub(b.timestamp);
        if offset == 0 || offset >= last {
            return Err(RedError::InvalidOffset);
        }
        last = offset;
        size += 4 + b.payload.len();
        if size > MAX_PAYLOAD {
            return Err(RedError::TooLarge);
        }
        let header = ((128 | b.pt as u32) << 24) | (offset << 10) | b.payload.len() as u32;
        out.extend(header.to_be_bytes());
    }
    out.push(primary.pt);
    for b in history {
        out.extend_from_slice(b.payload)
    }
    out.extend_from_slice(primary.payload);
    Ok(out)
}

/// Borrow packet contents without copying. The primary is always last.
pub fn unpack(timestamp: u32, mut data: &[u8]) -> Result<Vec<Block<'_>>, RedError> {
    if data.len() > MAX_PAYLOAD {
        return Err(RedError::TooLarge);
    }
    let mut headers = [(0, 0, 0); 2];
    let mut count = 0;
    let mut last = 16384;
    while data.first().is_some_and(|pt| pt & 128 != 0) {
        if count == 2 {
            return Err(RedError::InvalidBlock);
        }
        let (header, rest) = data.split_first_chunk::<4>().ok_or(RedError::Truncated)?;
        let bits = u32::from_be_bytes(*header);
        let offset = (bits >> 10) & 16383;
        let len = (bits & 1023) as usize;
        if offset == 0 || offset >= last {
            return Err(RedError::InvalidOffset);
        }
        if len == 0 {
            return Err(RedError::InvalidBlock);
        }
        last = offset;
        headers[count] = (header[0] & 127, timestamp.wrapping_sub(offset), len);
        count += 1;
        data = rest;
    }
    let (&pt, mut body) = data.split_first().ok_or(RedError::Truncated)?;
    let mut blocks = Vec::with_capacity(count + 1);
    for &(pt, timestamp, len) in &headers[..count] {
        let (payload, rest) = body.split_at_checked(len).ok_or(RedError::Truncated)?;
        blocks.push(Block {
            pt,
            timestamp,
            payload,
        });
        body = rest;
    }
    if body.is_empty() {
        return Err(RedError::Truncated);
    }
    blocks.push(Block {
        pt,
        timestamp,
        payload: body,
    });
    Ok(blocks)
}

struct History {
    timestamp: u32,
    payload: Vec<u8>,
}
#[derive(Default)]
pub struct RedUplinkController {
    loss_pct: Option<f64>,
    history: VecDeque<History>,
    pt: Option<u8>,
}
#[derive(Debug)]
pub struct UplinkPacket {
    /// Use the negotiated RED payload type only when redundant_blocks > 0.
    pub payload: Vec<u8>,
    pub redundant_blocks: usize,
    pub overhead_bytes: usize,
    /// Residual budget after reserving this audio frame including RED.
    pub video_budget_bps: u32,
}
impl RedUplinkController {
    /// Counts are disjoint deltas for one feedback interval.
    pub fn observe_feedback(&mut self, late: u32, lost: u32, expected: u32) {
        if expected == 0 {
            return;
        }
        let sample =
            100. * f64::from(late.saturating_add(lost).min(expected)) / f64::from(expected);
        self.loss_pct = Some(
            self.loss_pct
                .map_or(sample, |old| old + 0.35 * (sample - old)),
        );
    }
    pub fn depth(&self) -> usize {
        match self.loss_pct.unwrap_or_default() {
            x if x >= 8. => 2,
            x if x >= 3. => 1,
            _ => 0,
        }
    }
    pub fn reset(&mut self) {
        self.history.clear();
        self.pt = None;
    }
    /// Budget is total available payload bitrate before video allocation.
    /// Always preserve the primary even if it alone exhausts the budget.
    pub fn encode(
        &mut self,
        frame: Block<'_>,
        duration_ms: u32,
        budget_bps: u32,
    ) -> Result<UplinkPacket, RedError> {
        if duration_ms == 0 || !valid(frame) {
            return Err(RedError::InvalidBlock);
        }
        if frame.payload.len() > MAX_PAYLOAD {
            return Err(RedError::TooLarge);
        }
        if self.pt != Some(frame.pt) {
            self.reset();
            self.pt = Some(frame.pt)
        }
        let rate = |bytes: usize| (bytes as u32 * 8000).div_ceil(duration_ms);
        let mut depth = 0;
        let mut size = frame.payload.len() + 1;
        let mut prev = frame.timestamp;
        for h in self.history.iter().rev().take(self.depth()) {
            size += 4 + h.payload.len();
            if h.payload.len() > 1023
                || frame.timestamp.wrapping_sub(h.timestamp) > 16383
                || !(1..=16383).contains(&prev.wrapping_sub(h.timestamp))
                || size > MAX_PAYLOAD
                || rate(size) > budget_bps
            {
                break;
            }
            depth += 1;
            prev = h.timestamp;
        }
        let payload = if depth == 0 {
            frame.payload.to_vec()
        } else {
            let mut blocks = [frame; 2];
            for (dst, h) in blocks
                .iter_mut()
                .zip(self.history.iter().skip(self.history.len() - depth))
            {
                *dst = Block {
                    pt: frame.pt,
                    timestamp: h.timestamp,
                    payload: &h.payload,
                };
            }
            pack(frame, &blocks[..depth])?
        };
        if self.history.len() == 2 {
            self.history.pop_front();
        }
        self.history.push_back(History {
            timestamp: frame.timestamp,
            payload: frame.payload.to_vec(),
        });
        Ok(UplinkPacket {
            video_budget_bps: budget_bps.saturating_sub(rate(payload.len())),
            redundant_blocks: depth,
            overhead_bytes: payload.len() - frame.payload.len(),
            payload,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn audio(timestamp: u32, payload: &[u8]) -> Block<'_> {
        Block {
            pt: 111,
            timestamp,
            payload,
        }
    }
    #[test]
    fn exact_wire_bytes_and_wrap() {
        let a = audio(u32::MAX - 159, &[1, 2]);
        let b = audio(0, &[3, 4]);
        let p = pack(b, &[a]).unwrap();
        assert_eq!(p, [239, 2, 128, 2, 111, 1, 2, 3, 4]);
        assert_eq!(unpack(0, &p).unwrap(), [a, b]);
    }
    #[test]
    fn two_blocks_and_long_length() {
        let bytes = [9; 512];
        let a = audio(0, &bytes);
        let b = audio(960, &[2]);
        let c = audio(1920, &[3]);
        assert_eq!(unpack(1920, &pack(c, &[a, b]).unwrap()).unwrap(), [a, b, c]);
    }
    #[test]
    fn malformed_and_duplicate_offsets() {
        for data in [
            &[][..],
            &[128],
            &[1],
            &[129, 0, 4, 3, 1, 4],
            &[129, 0, 0, 1, 2, 3, 4],
        ] {
            assert!(unpack(1, data).is_err())
        }
        let a = audio(1, &[1]);
        assert_eq!(pack(a, &[a]), Err(RedError::InvalidOffset));
        assert!(pack(audio(16385, &[2]), &[a]).is_err());
    }
    #[test]
    fn threshold_and_smoothing() {
        for (lost, depth) in [(1, 0), (2, 1), (6, 1), (7, 2)] {
            let mut c = RedUplinkController::default();
            c.observe_feedback(1, lost, 100);
            assert_eq!(c.depth(), depth);
        }
        let mut c = RedUplinkController::default();
        c.observe_feedback(0, 10, 100);
        c.observe_feedback(0, 0, 100);
        assert_eq!(c.depth(), 1);
    }
    #[test]
    fn budget_sheds_video_then_oldest_red() {
        let mut c = RedUplinkController::default();
        c.observe_feedback(0, 10, 100);
        for (i, budget, depth, video) in [
            (0, 130000, 0, 90000),
            (1, 130000, 1, 48000),
            (2, 130000, 2, 6400),
            (3, 82000, 1, 0),
            (4, 1000, 0, 0),
        ] {
            let p = c.encode(audio(i * 960, &[1; 100]), 20, budget).unwrap();
            assert_eq!((p.redundant_blocks, p.video_budget_bps), (depth, video));
        }
    }
    #[test]
    fn mtu_and_scope_reset() {
        let mut c = RedUplinkController::default();
        c.observe_feedback(0, 10, 100);
        for i in 0..3 {
            let p = c.encode(audio(i * 960, &[1; 500]), 20, u32::MAX).unwrap();
            assert!(p.payload.len() <= 1140 && p.redundant_blocks <= 1);
        }
        c.reset();
        assert_eq!(
            c.encode(audio(3000, &[1]), 20, u32::MAX)
                .unwrap()
                .overhead_bytes,
            0
        );
    }
}

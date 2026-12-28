//! RFC 2198 with at most two previous frames. All timestamps use the codec's
//! RTP clock (8 kHz even for wideband G.722). Reset on scope or codec changes.
use crate::MAX_PAYLOAD;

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
    let mut out = Vec::new();
    pack_into(primary, history, &mut out)?;
    Ok(out)
}
fn pack_into(primary: Block<'_>, history: &[Block<'_>], out: &mut Vec<u8>) -> Result<(), RedError> {
    out.clear();
    if !valid(primary) || history.len() > 2 {
        return Err(RedError::InvalidBlock);
    }
    if primary.payload.len() >= MAX_PAYLOAD {
        return Err(RedError::TooLarge);
    }
    out.reserve(MAX_PAYLOAD);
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
    Ok(())
}

/// Borrow packet contents without copying. The primary is always last.
pub fn unpack(timestamp: u32, data: &[u8]) -> Result<Vec<Block<'_>>, RedError> {
    let blocks = unpack_blocks(timestamp, data)?;
    Ok(blocks.as_slice().to_vec())
}

/// Fixed-size descriptors for the playout path. No heap allocation or payload copies.
pub struct RedBlocks<'a> {
    blocks: [Block<'a>; 3],
    len: usize,
}
impl<'a> RedBlocks<'a> {
    pub fn as_slice(&self) -> &[Block<'a>] {
        &self.blocks[..self.len]
    }
}
pub fn unpack_blocks(timestamp: u32, mut data: &[u8]) -> Result<RedBlocks<'_>, RedError> {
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
    let mut blocks = [Block {
        pt,
        timestamp,
        payload: &[],
    }; 3];
    for (dst, &(pt, timestamp, len)) in blocks.iter_mut().zip(&headers[..count]) {
        let (payload, rest) = body.split_at_checked(len).ok_or(RedError::Truncated)?;
        *dst = Block {
            pt,
            timestamp,
            payload,
        };
        body = rest;
    }
    if body.is_empty() {
        return Err(RedError::Truncated);
    }
    blocks[count].payload = body;
    Ok(RedBlocks {
        blocks,
        len: count + 1,
    })
}

#[derive(Default)]
struct History {
    timestamp: u32,
    payload: Vec<u8>,
}
#[derive(Default)]
pub struct RedUplinkController {
    loss_pct: Option<f64>,
    // Newest first. Rotate descriptors only.
    history: [History; 2],
    pt: Option<u8>,
    red_pt: Option<u8>,
}
#[derive(Debug)]
pub struct UplinkPacket {
    /// Actual RTP payload type, including when retransmitted after loss changes.
    pub pt: u8,
    pub payload: Vec<u8>,
    pub redundant_blocks: usize,
    pub overhead_bytes: usize,
    /// Residual budget after reserving this audio frame including RED.
    pub video_budget_bps: u32,
}
#[derive(Debug, Clone, Copy)]
pub struct PacketInfo {
    pub pt: u8,
    pub redundant_blocks: usize,
    pub overhead_bytes: usize,
    pub video_budget_bps: u32,
}
impl PacketInfo {
    pub(crate) fn with_payload(self, payload: Vec<u8>) -> UplinkPacket {
        UplinkPacket {
            pt: self.pt,
            payload,
            redundant_blocks: self.redundant_blocks,
            overhead_bytes: self.overhead_bytes,
            video_budget_bps: self.video_budget_bps,
        }
    }
}
impl RedUplinkController {
    /// Apply SDP negotiation. None is the default and disables RED entirely.
    pub fn set_red_pt(&mut self, pt: Option<u8>) -> Result<(), RedError> {
        if pt.is_some_and(|p| p >= 128 || Some(p) == self.pt) {
            return Err(RedError::InvalidBlock);
        }
        if pt != self.red_pt {
            self.reset();
            self.red_pt = pt;
        }
        Ok(())
    }
    pub fn red_pt(&self) -> Option<u8> {
        self.red_pt
    }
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
        if self.red_pt.is_none() {
            return 0;
        }
        match self.loss_pct.unwrap_or_default() {
            x if x >= 8. => 2,
            x if x >= 3. => 1,
            _ => 0,
        }
    }
    pub fn reset(&mut self) {
        for h in &mut self.history {
            h.payload.clear()
        }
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
        let mut out = Vec::new();
        Ok(self
            .encode_into(frame, duration_ms, budget_bps, &mut out)?
            .with_payload(out))
    }
    /// Reuse caller storage. The resulting metadata applies to exactly these bytes.
    pub fn encode_into(
        &mut self,
        frame: Block<'_>,
        duration_ms: u32,
        budget_bps: u32,
        out: &mut Vec<u8>,
    ) -> Result<PacketInfo, RedError> {
        let info = self.write_wire(frame, duration_ms, budget_bps, out)?;
        if self.red_pt.is_some() {
            self.history.swap(0, 1);
            let newest = &mut self.history[0];
            newest.timestamp = frame.timestamp;
            newest.payload.clear();
            newest.payload.reserve(MAX_PAYLOAD);
            newest.payload.extend_from_slice(frame.payload);
        }
        Ok(info)
    }

    /// Swap owned encoder storage into history. The oldest allocation is
    /// returned empty in primary, ready for the next codec call.
    pub fn encode_owned_into(
        &mut self,
        pt: u8,
        timestamp: u32,
        primary: &mut Vec<u8>,
        duration_ms: u32,
        budget_bps: u32,
        out: &mut Vec<u8>,
    ) -> Result<PacketInfo, RedError> {
        let info = self.write_wire(
            Block {
                pt,
                timestamp,
                payload: primary,
            },
            duration_ms,
            budget_bps,
            out,
        )?;
        if self.red_pt.is_some() {
            self.history.swap(0, 1);
            self.history[0].timestamp = timestamp;
            std::mem::swap(primary, &mut self.history[0].payload);
        }
        primary.clear();
        Ok(info)
    }

    fn write_wire(
        &mut self,
        frame: Block<'_>,
        duration_ms: u32,
        budget_bps: u32,
        out: &mut Vec<u8>,
    ) -> Result<PacketInfo, RedError> {
        out.clear();
        if duration_ms == 0 || !valid(frame) || self.red_pt == Some(frame.pt) {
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
        for h in self.history.iter().take(self.depth()) {
            size += 4 + h.payload.len();
            if h.payload.is_empty()
                || h.payload.len() > 1023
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
        let pt = if depth == 0 {
            out.extend_from_slice(frame.payload);
            frame.pt
        } else {
            let mut blocks = [frame; 2];
            for (dst, h) in blocks.iter_mut().zip(self.history[..depth].iter().rev()) {
                *dst = Block {
                    pt: frame.pt,
                    timestamp: h.timestamp,
                    payload: &h.payload,
                };
            }
            pack_into(frame, &blocks[..depth], out)?;
            self.red_pt.ok_or(RedError::InvalidBlock)?
        };
        Ok(PacketInfo {
            pt,
            video_budget_bps: budget_bps.saturating_sub(rate(out.len())),
            redundant_blocks: depth,
            overhead_bytes: out.len() - frame.payload.len(),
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
    fn red_requires_negotiated_pt_and_resets_history() {
        let mut c = RedUplinkController::default();
        c.observe_feedback(0, 20, 100);
        assert_eq!(c.depth(), 0);
        for i in 0..3 {
            let p = c.encode(audio(i * 960, &[42]), 20, 200000).unwrap();
            assert_eq!((p.pt, p.payload.as_slice()), (111, &[42][..]));
        }
        assert!(c.set_red_pt(Some(128)).is_err());
        c.set_red_pt(Some(112)).unwrap();
        assert_eq!(c.encode(audio(2880, &[4]), 20, 200000).unwrap().pt, 111);
        assert_eq!(c.encode(audio(3840, &[5]), 20, 200000).unwrap().pt, 112);
        c.set_red_pt(Some(113)).unwrap();
        assert_eq!(c.encode(audio(4800, &[6]), 20, 200000).unwrap().pt, 111);
        c.set_red_pt(None).unwrap();
        assert_eq!(c.depth(), 0);
    }
    #[test]
    fn owned_codec_buffers_move_into_history_without_a_clone() {
        let mut c = RedUplinkController::default();
        c.set_red_pt(Some(112)).unwrap();
        c.observe_feedback(1, 9, 100);
        let mut scratch = Vec::new();
        let mut wire = Vec::new();
        let mut initial = std::ptr::null();
        for i in 0..4 {
            scratch.extend([i as u8 + 1; 50]);
            let ptr = scratch.as_ptr();
            if i == 0 {
                initial = ptr;
            }
            if i == 3 {
                assert_eq!(ptr, initial);
            }
            let info = c
                .encode_owned_into(111, i * 960, &mut scratch, 20, 200000, &mut wire)
                .unwrap();
            assert_eq!(c.history[0].payload.as_ptr(), ptr);
            assert!(scratch.is_empty());
            assert_eq!(info.redundant_blocks, (i as usize).min(2));
        }
    }
    #[test]
    fn reuse_wire_and_history_allocations() {
        let mut c = RedUplinkController::default();
        c.set_red_pt(Some(112)).unwrap();
        c.observe_feedback(0, 10, 100);
        let mut out = Vec::with_capacity(MAX_PAYLOAD);
        for i in 0..2 {
            c.encode_into(audio(i * 960, &[1]), 20, 200000, &mut out)
                .unwrap();
        }
        let ptrs = c.history.each_ref().map(|h| h.payload.as_ptr());
        let wire = out.as_ptr();
        for i in 2..102 {
            let info = c
                .encode_into(audio(i * 960, &[1; 100]), 20, 200000, &mut out)
                .unwrap();
            assert_eq!(info.pt, 112);
            assert_eq!(unpack_blocks(i * 960, &out).unwrap().as_slice().len(), 3);
            assert_eq!(wire, out.as_ptr());
            assert_eq!(ptrs[1 - i as usize % 2], c.history[0].payload.as_ptr());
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
            c.set_red_pt(Some(112)).unwrap();
            c.observe_feedback(1, lost, 100);
            assert_eq!(c.depth(), depth);
        }
        let mut c = RedUplinkController::default();
        c.set_red_pt(Some(112)).unwrap();
        c.observe_feedback(0, 10, 100);
        c.observe_feedback(0, 0, 100);
        assert_eq!(c.depth(), 1);
    }
    #[test]
    fn budget_sheds_video_then_oldest_red() {
        let mut c = RedUplinkController::default();
        c.set_red_pt(Some(112)).unwrap();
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
        c.set_red_pt(Some(112)).unwrap();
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

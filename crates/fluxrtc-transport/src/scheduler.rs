use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};
use str0m::net::Transmit;
pub const BURST: usize = 64;
pub(crate) const LIMIT: usize = 1024;
pub(crate) const BYTES: usize = 2 * 1024 * 1024;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Priority {
    Control,
    Audio,
    Video,
}

pub(crate) fn preferred(phase: usize) -> usize {
    [0, 1, 0, 2][phase % 4]
}

struct Item {
    tx: Transmit,
    expires: Instant,
}
#[derive(Default)]
pub struct SendQueue {
    lanes: [VecDeque<Item>; 3],
    bytes: usize,
    phase: usize,
    pub dropped: u64,
}
impl SendQueue {
    fn remove(&mut self, i: usize) -> Option<Transmit> {
        let item = self.lanes[i].pop_front()?;
        self.bytes -= item.tx.contents.len();
        Some(item.tx)
    }
    fn expire(&mut self, now: Instant) {
        for i in 0..3 {
            while self.lanes[i].front().is_some_and(|p| p.expires <= now) {
                self.remove(i);
                self.dropped += 1;
            }
        }
    }
    pub fn is_empty(&self) -> bool {
        self.lanes.iter().all(VecDeque::is_empty)
    }
    pub fn push(&mut self, tx: Transmit, p: Priority, now: Instant) {
        self.expire(now);
        let i = p as usize;
        let len = tx.contents.len();
        if len > 65535 {
            self.dropped += 1;
            return;
        }
        while self.bytes + len > BYTES
            || self.lanes.iter().map(VecDeque::len).sum::<usize>() >= LIMIT
        {
            self.dropped += 1;
            if !(i..3).rev().any(|j| self.remove(j).is_some()) {
                return;
            }
        }
        self.bytes += len;
        self.lanes[i].push_back(Item {
            tx,
            expires: now + Duration::from_millis([1000, 100, 250][i]),
        });
    }
    pub fn pop(&mut self, now: Instant) -> Option<Transmit> {
        self.expire(now);
        // Reserve every fourth slot for video and every other odd slot for voice.
        let preferred = preferred(self.phase);
        self.phase = self.phase.wrapping_add(1);
        self.remove(preferred)
            .or_else(|| (0..3).find_map(|i| self.remove(i)))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use str0m::net::Protocol;
    fn packet(code: u8, len: usize) -> Transmit {
        let addr = "127.0.0.1:8888".parse().unwrap();
        Transmit {
            proto: Protocol::Udp,
            source: addr,
            destination: addr,
            contents: vec![code; len].into(),
        }
    }
    #[test]
    fn fair_burst() {
        let mut q = SendQueue::default();
        let now = Instant::now();
        for _ in 0..BURST {
            for p in [Priority::Video, Priority::Audio, Priority::Control] {
                q.push(packet(p as u8, 1), p, now)
            }
        }
        let mut counts = [0; 3];
        for _ in 0..BURST {
            counts[q.pop(now).unwrap().contents[0] as usize] += 1
        }
        assert_eq!(counts, [32, 16, 16]);
    }
    #[test]
    fn eviction_by_age_count_and_bytes() {
        let now = Instant::now();
        let mut q = SendQueue::default();
        for _ in 0..LIMIT {
            q.push(packet(2, 8), Priority::Video, now)
        }
        q.push(packet(1, 8), Priority::Audio, now);
        assert_eq!(q.dropped, 1);
        assert_eq!(q.pop(now).unwrap().contents[0], 1);
        assert!(q.pop(now + Duration::from_millis(251)).is_none());
        for _ in 0..64 {
            q.push(packet(0, 65535), Priority::Control, now)
        }
        assert!(q.bytes <= BYTES);
        assert_eq!(q.lanes[0].len(), 32);
    }
}

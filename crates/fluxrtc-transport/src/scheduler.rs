use fluxrtc_proto::SendOutcome;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};
use str0m::net::Transmit;

/// Revocation is one-way. Rebinding the same SSRC allocates a distinct grant.
#[derive(Clone)]
pub(crate) struct Grant(Arc<AtomicBool>);
impl Grant {
    pub fn new() -> Self {
        Self(Arc::new(AtomicBool::new(true)))
    }
    pub fn revoke(&self) {
        self.0.store(false, Ordering::Release)
    }
    pub fn valid(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}
pub(crate) struct Pending {
    pub tx: Transmit,
    pub grant: Option<Grant>,
}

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
    pending: Pending,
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
    fn remove(&mut self, i: usize) -> Option<Pending> {
        let item = self.lanes[i].pop_front()?;
        self.bytes -= item.pending.tx.contents.len();
        Some(item.pending)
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
    pub fn push(&mut self, tx: Transmit, p: Priority, now: Instant) -> SendOutcome {
        self.admit(tx, p, now, None)
    }
    pub(crate) fn purge(&mut self) {
        for lane in &mut self.lanes {
            lane.retain(|item| {
                if item.pending.grant.as_ref().is_some_and(|g| !g.valid()) {
                    self.bytes -= item.pending.tx.contents.len();
                    self.dropped += 1;
                    return false;
                }
                true
            });
        }
    }
    pub(crate) fn admit(
        &mut self,
        tx: Transmit,
        p: Priority,
        now: Instant,
        grant: Option<Grant>,
    ) -> SendOutcome {
        if grant.as_ref().is_some_and(|g| !g.valid()) {
            return SendOutcome::ScopeRevoked;
        }
        self.expire(now);
        let i = p as usize;
        let len = tx.contents.len();
        if len > 65535 {
            self.dropped += 1;
            return SendOutcome::QueueFull;
        }
        while self.bytes + len > BYTES
            || self.lanes.iter().map(VecDeque::len).sum::<usize>() >= LIMIT
        {
            self.dropped += 1;
            if !(i..3).rev().any(|j| self.remove(j).is_some()) {
                return SendOutcome::QueueFull;
            }
        }
        self.bytes += len;
        self.lanes[i].push_back(Item {
            pending: Pending { tx, grant },
            expires: now + Duration::from_millis([1000, 100, 250][i]),
        });
        SendOutcome::Queued
    }
    pub fn pop(&mut self, now: Instant) -> Option<Transmit> {
        self.next(now).map(|it| it.tx)
    }
    pub(crate) fn next(&mut self, now: Instant) -> Option<Pending> {
        self.expire(now);
        loop {
            // Reserve every fourth slot for video and every other odd slot for voice.
            let preferred = preferred(self.phase);
            self.phase = self.phase.wrapping_add(1);
            let item = self
                .remove(preferred)
                .or_else(|| (0..3).find_map(|i| self.remove(i)))?;
            if item.grant.as_ref().is_none_or(Grant::valid) {
                return Some(item);
            }
            self.dropped += 1;
        }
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
                q.push(packet(p as u8, 1), p, now);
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
            q.push(packet(2, 8), Priority::Video, now);
        }
        assert_eq!(
            q.push(packet(1, 8), Priority::Audio, now),
            SendOutcome::Queued
        );
        assert_eq!(q.dropped, 1);
        assert_eq!(q.pop(now).unwrap().contents[0], 1);
        assert!(q.pop(now + Duration::from_millis(251)).is_none());
        for _ in 0..64 {
            q.push(packet(0, 65535), Priority::Control, now);
        }
        assert!(q.bytes <= BYTES);
        assert_eq!(q.lanes[0].len(), 32);
    }
}

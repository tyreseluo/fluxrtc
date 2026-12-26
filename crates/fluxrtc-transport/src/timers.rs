//! One mutable deadline per peer. Keep the generation after a pop so that a
//! late update from a retired owner cannot overwrite a new peer's deadline.
use fluxrtc_proto::PeerKey;
use std::{collections::HashMap, time::Instant};

#[derive(Default)]
pub struct Timers {
    heap: Vec<(Instant, PeerKey)>,
    index: HashMap<u32, (u32, Option<usize>)>,
    retired: HashMap<u32, u32>,
}

impl Timers {
    pub fn deadline(&self) -> Option<Instant> {
        self.heap.first().map(|x| x.0)
    }
    pub fn update(&mut self, key: PeerKey, at: Instant) -> bool {
        if key == PeerKey::INVALID
            || self
                .retired
                .get(&key.slot)
                .is_some_and(|&gen| key.gen <= gen)
        {
            return false;
        }
        let slot = self.index.entry(key.slot).or_insert((key.gen, None));
        if key.gen < slot.0 {
            return false;
        }
        slot.0 = key.gen;
        let i = *slot.1.get_or_insert_with(|| {
            self.heap.push((at, key));
            self.heap.len() - 1
        });
        self.heap[i] = (at, key);
        self.fix(i);
        true
    }
    pub fn remove(&mut self, key: PeerKey) -> bool {
        let Some((generation, index)) = self.index.get_mut(&key.slot) else {
            return false;
        };
        if key.gen != *generation {
            return false;
        }
        let Some(i) = index.take() else { return false };
        self.heap.swap_remove(i);
        if i < self.heap.len() {
            self.mark(i);
            self.fix(i)
        }
        true
    }
    /// Leaving permanently retires the slot generation, even after pop_due.
    pub fn retire(&mut self, key: PeerKey) {
        if self.index.get(&key.slot).is_some_and(|s| s.0 == key.gen) {
            self.remove(key);
            self.retired.insert(key.slot, key.gen);
        }
    }
    pub fn pop_due(&mut self, now: Instant) -> Option<PeerKey> {
        let &(at, key) = self.heap.first()?;
        if at > now {
            return None;
        }
        self.remove(key);
        Some(key)
    }
    fn mark(&mut self, i: usize) {
        self.index.get_mut(&self.heap[i].1.slot).unwrap().1 = Some(i)
    }
    fn exchange(&mut self, i: usize, j: usize) {
        self.heap.swap(i, j);
        self.mark(i);
        self.mark(j)
    }
    fn fix(&mut self, mut i: usize) {
        while i > 0 {
            let parent = (i - 1) / 2;
            if self.heap[parent] <= self.heap[i] {
                break;
            }
            self.exchange(parent, i);
            i = parent;
        }
        while 2 * i + 1 < self.heap.len() {
            let mut child = 2 * i + 1;
            if child + 1 < self.heap.len() && self.heap[child + 1] < self.heap[child] {
                child += 1
            }
            if self.heap[i] <= self.heap[child] {
                break;
            }
            self.exchange(i, child);
            i = child;
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    #[test]
    fn updates_both_directions() {
        let mut t = Timers::default();
        let now = Instant::now();
        for i in 0..128 {
            t.update(PeerKey::new(i, 1), now + Duration::from_micros(i.into()));
        }
        for i in 0..128 {
            t.update(
                PeerKey::new(i, 1),
                now + Duration::from_micros((128 - i).into()),
            );
        }
        assert_eq!(t.pop_due(now), None);
        for i in (0..128).rev() {
            assert_eq!(
                t.pop_due(now + Duration::from_secs(1)),
                Some(PeerKey::new(i, 1))
            )
        }
        assert!(t.deadline().is_none());
    }
    #[test]
    fn stale_generation_cannot_cancel_or_rearm() {
        let mut t = Timers::default();
        let now = Instant::now();
        let old = PeerKey::new(7, 2);
        let new = PeerKey::new(7, 3);
        assert!(t.update(old, now));
        assert!(t.update(new, now));
        assert!(!t.remove(old));
        assert_eq!(t.pop_due(now), Some(new));
        assert!(!t.update(old, now));
        assert!(t.update(new, now));
        t.retire(new);
        assert!(!t.update(new, now));
        assert!(t.update(PeerKey::new(7, 4), now));
    }
}

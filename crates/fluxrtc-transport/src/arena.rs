//! Per-shard packet buffers. The final reader returns ownership to its home
//! shard via a bounded MPSC ring, even if fanout finishes on another thread.
use crate::spsc::Padded;
use crossbeam_queue::ArrayQueue;
use fluxrtc_proto::ArenaStats;
use std::{
    ops::Deref,
    sync::{
        atomic::{
            AtomicUsize,
            Ordering::{AcqRel, Relaxed},
        },
        Arc,
    },
};

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum ArenaError {
    TooLarge,
    Exhausted,
}
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct LeaseId {
    pub slot: usize,
    pub generation: u64,
}

struct Block {
    id: LeaseId,
    len: usize,
    bytes: Box<[u8]>,
}
struct Home {
    returns: ArrayQueue<LeaseId>,
    readers: Box<[AtomicUsize]>,
    active: Padded<AtomicUsize>,
}
/// No allocation on checkout or fanout for small and standard datagrams.
/// The owning shard keeps one Arc per slot, including while it is leased.
pub struct PacketLease {
    block: Option<Arc<Block>>,
    home: Arc<Home>,
}
impl PacketLease {
    pub fn id(&self) -> LeaseId {
        self.block.as_ref().unwrap().id
    }
}
impl Clone for PacketLease {
    fn clone(&self) -> Self {
        self.home.readers[self.id().slot].fetch_add(1, Relaxed);
        Self {
            block: self.block.clone(),
            home: self.home.clone(),
        }
    }
}
impl Drop for PacketLease {
    fn drop(&mut self) {
        let id = self.id();
        // Decrement only after releasing our Arc. The last return therefore
        // guarantees that get_mut on the shard observes exclusive ownership.
        drop(self.block.take());
        if self.home.readers[id.slot].fetch_sub(1, AcqRel) == 1 {
            self.home.active.0.fetch_sub(1, Relaxed);
            let result = self.home.returns.push(id);
            debug_assert!(result.is_ok());
        }
    }
}
impl Deref for PacketLease {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        let b = self.block.as_ref().unwrap();
        &b.bytes[..b.len]
    }
}

pub struct PacketArena {
    home: Arc<Home>,
    free: [Vec<usize>; 3],
    blocks: Vec<Arc<Block>>,
    limits: [usize; 3],
    counters: Padded<ArenaStats>,
}
impl PacketArena {
    pub fn new(small: usize, standard: usize, jumbo: usize) -> Self {
        let limits = [small, standard, jumbo];
        let total = small + standard + jumbo;
        let mut blocks = Vec::with_capacity(total);
        let free = std::array::from_fn(|tier| {
            (0..limits[tier])
                .map(|_| {
                    let slot = blocks.len();
                    blocks.push(Arc::new(Block {
                        id: LeaseId {
                            slot,
                            generation: 0,
                        },
                        len: 0,
                        bytes: vec![0; [256, 2048, 0][tier]].into_boxed_slice(),
                    }));
                    slot
                })
                .collect()
        });
        Self {
            home: Arc::new(Home {
                returns: ArrayQueue::new(total.max(1)),
                readers: (0..total).map(|_| AtomicUsize::new(0)).collect(),
                active: Padded::default(),
            }),
            free,
            blocks,
            limits,
            counters: Padded::default(),
        }
    }
    pub fn reclaim(&mut self) {
        while let Some(id) = self.home.returns.pop() {
            let slot = id.slot;
            if self.blocks[slot].id != id {
                continue;
            }
            let tier = if slot < self.limits[0] {
                0
            } else if slot < self.limits[0] + self.limits[1] {
                1
            } else {
                2
            };
            if tier == 2 {
                Arc::get_mut(&mut self.blocks[slot]).unwrap().bytes = Box::default()
            }
            self.free[tier].push(slot);
        }
    }
    pub fn stats(&mut self) -> ArenaStats {
        self.reclaim();
        ArenaStats {
            small_256_in_use: self.limits[0] - self.free[0].len(),
            standard_2048_in_use: self.limits[1] - self.free[1].len(),
            cross_shard_active_leases: self.home.active.0.load(Relaxed),
            ..self.counters.0
        }
    }
    pub fn store(&mut self, data: &[u8]) -> Result<PacketLease, ArenaError> {
        let tier = match data.len() {
            0..=256 => 0,
            257..=2048 => 1,
            2049..=65535 => 2,
            _ => return Err(ArenaError::TooLarge),
        };
        if self.free[tier].is_empty() {
            self.reclaim()
        }
        let Some(slot) = self.free[tier].pop() else {
            self.counters.0.pool_exhausted_count += 1;
            return Err(ArenaError::Exhausted);
        };
        let block =
            Arc::get_mut(&mut self.blocks[slot]).expect("slot returned with outstanding readers");
        if tier == 2 {
            self.counters.0.jumbo_bypass_count += 1;
            block.bytes = data.into()
        } else {
            block.bytes[..data.len()].copy_from_slice(data)
        }
        block.id.generation = block.id.generation.wrapping_add(1);
        block.len = data.len();
        self.home.readers[slot].store(1, Relaxed);
        self.home.active.0.fetch_add(1, Relaxed);
        Ok(PacketLease {
            block: Some(self.blocks[slot].clone()),
            home: self.home.clone(),
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn last_reader_recycles() {
        let mut a = PacketArena::new(1, 1, 0);
        let x = a.store(b"stun").unwrap();
        let id = x.id();
        let ptr = x.as_ptr();
        let other = x.clone();
        assert_eq!(x.as_ptr(), other.as_ptr());
        drop(x);
        assert!(matches!(a.store(b"x"), Err(ArenaError::Exhausted)));
        std::thread::spawn(move || drop(other)).join().unwrap();
        let y = a.store(b"rtcp").unwrap();
        assert_ne!(id, y.id());
        assert_eq!(ptr, y.as_ptr());
        assert_eq!(a.stats().pool_exhausted_count, 1);
    }
    #[test]
    fn simultaneous_returns_release_one_generation() {
        let mut arena = PacketArena::new(1, 0, 0);
        for i in 1..=20 {
            let lease = arena.store(&[i]).unwrap();
            assert_eq!(lease.id().generation, u64::from(i));
            std::thread::scope(|scope| {
                for _ in 0..4 {
                    let copy = lease.clone();
                    scope.spawn(move || assert_eq!(&*copy, &[i]));
                }
                drop(lease);
            });
            assert_eq!(arena.stats(), ArenaStats::default());
        }
    }

    #[test]
    fn exact_tiers() {
        let mut a = PacketArena::new(1, 1, 1);
        let x = a.store(&[1; 256]).unwrap();
        let y = a.store(&[2; 2048]).unwrap();
        assert_eq!(a.stats().standard_2048_in_use, 1);
        assert_eq!(a.stats().small_256_in_use, 1);
        drop((x, y));
        assert_eq!(a.stats(), ArenaStats::default());
    }
    #[test]
    fn jumbo_is_bounded_and_complete() {
        let mut a = PacketArena::new(0, 0, 1);
        let bytes = vec![9; 65535];
        let p = a.store(&bytes).unwrap();
        assert_eq!(&*p, bytes);
        assert!(a.store(&bytes).is_err());
        drop(p);
        assert!(a.store(&vec![0; 65536]).is_err());
        assert_eq!(a.stats().jumbo_bypass_count, 1);
    }
}

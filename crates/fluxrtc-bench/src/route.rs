use fluxrtc_proto::{DownlinkKey, ForwardEdge, PeerKey, QualityLayer, ScopeEpoch};
use std::{collections::HashMap, hint::black_box, sync::Mutex};

pub trait RouteTarget {
    fn route(&mut self, seq: u64, packet: &[u8]) -> u64;
    fn counters(&self) -> (u64, u64, usize);
}
fn edge(i: usize) -> ForwardEdge {
    ForwardEdge {
        downlink: DownlinkKey::new(PeerKey::new(i as u32, 1), 0, 1),
        dst_pt: 111,
        dst_ssrc: i as u32 + 1000,
        target_layer: QualityLayer::AudioOnly,
        scope_epoch: ScopeEpoch(1),
    }
}
#[inline]
fn consume(seq: u64, e: &ForwardEdge, p: &[u8]) -> u64 {
    let data = black_box(p);
    black_box(
        (seq.wrapping_add(e.downlink.peer.slot as u64) & 65535)
            ^ ((e.dst_ssrc as u64) << 16)
            ^ (e.dst_pt as u64)
            ^ data[seq as usize % data.len()] as u64,
    )
}
pub struct Dense {
    arena: Vec<[u8; 2048]>,
    free: Vec<usize>,
    edges: Vec<ForwardEdge>,
    generations: Vec<u32>,
    queue: Vec<(usize, usize)>,
    sent: u64,
    dropped: u64,
}
impl Dense {
    pub fn new(n: usize) -> Self {
        Self {
            arena: vec![[0; 2048]; 32],
            free: (0..32).collect(),
            edges: (0..n).map(edge).collect(),
            generations: vec![1; n],
            queue: Vec::with_capacity(n),
            sent: 0,
            dropped: 0,
        }
    }
}
impl RouteTarget for Dense {
    fn route(&mut self, seq: u64, p: &[u8]) -> u64 {
        if p.len() > 2048 || p.is_empty() || self.free.is_empty() {
            self.dropped += self.edges.len() as u64;
            return 0;
        }
        let slot = self.free.pop().unwrap();
        self.arena[slot][..p.len()].copy_from_slice(p);
        for (index, e) in self.edges.iter().enumerate() {
            if e.downlink.peer.gen == self.generations[e.downlink.peer.index()]
                && e.scope_epoch == ScopeEpoch(1)
            {
                self.queue.push((index, slot));
            } else {
                self.dropped += 1;
            }
        }
        let mut sum = 0;
        for (index, slot) in self.queue.drain(..) {
            sum += consume(seq, &self.edges[index], &self.arena[slot][..p.len()]);
            self.sent += 1;
        }
        self.free.push(slot);
        sum
    }
    fn counters(&self) -> (u64, u64, usize) {
        (self.sent, self.dropped, self.arena.len() - self.free.len())
    }
}
pub struct Naive {
    peers: Mutex<HashMap<String, ForwardEdge>>,
    queue: Vec<(ForwardEdge, Vec<u8>)>,
    sent: u64,
}
impl Naive {
    pub fn new(n: usize) -> Self {
        Self {
            peers: Mutex::new((0..n).map(|i| (format!("peer-{i}"), edge(i))).collect()),
            queue: Vec::with_capacity(n),
            sent: 0,
        }
    }
}
impl RouteTarget for Naive {
    fn route(&mut self, seq: u64, p: &[u8]) -> u64 {
        let peers = self.peers.lock().unwrap();
        for i in 0..peers.len() {
            self.queue.push((peers[&format!("peer-{i}")], p.to_vec()));
        }
        drop(peers);
        let mut sum = 0;
        for (e, p) in self.queue.drain(..) {
            sum += consume(seq, &e, &p);
            self.sent += 1;
        }
        sum
    }
    fn counters(&self) -> (u64, u64, usize) {
        (self.sent, 0, self.queue.len())
    }
}
pub fn run(r: &mut impl RouteTarget, count: u64) -> u64 {
    let mut digest = 0u64;
    let data = [0x5a; 1200];
    for seq in 0..count {
        digest = digest.wrapping_add(r.route(black_box(seq), black_box(&data)));
    }
    black_box(digest)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn identical_work() {
        for n in [1, 8, 32, 128] {
            let mut r = Dense::new(n);
            assert_eq!(run(&mut r, 400), run(&mut Naive::new(n), 400));
            assert_eq!(r.counters(), (n as u64 * 400, 0, 0));
        }
    }
    #[test]
    fn stale_and_jumbo() {
        let mut r = Dense::new(2);
        r.generations[0] += 1;
        r.route(0, &[42]);
        r.route(0, &[1; 2049]);
        assert_eq!(r.counters(), (1, 3, 0));
    }
}

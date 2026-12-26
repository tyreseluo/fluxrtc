use crossbeam_queue::ArrayQueue;
use fluxrtc_core::{Router, SubscriptionOptions};
use fluxrtc_proto::*;
use fluxrtc_transport::{PacketArena, PacketLease};
use std::{collections::HashMap, hint::black_box, sync::Mutex};

pub trait RouteTarget {
    fn route(&mut self, seq: u64, p: &[u8]) -> u64;
    fn counters(&mut self) -> (u64, u64, usize);
}

pub struct NoTap;
impl ScopedAudioTap for NoTap {
    fn try_tap_audio(&mut self, _: PeerKey, _: &IngressPacketRef<'_>) -> SendOutcome {
        panic!("unexpected tap")
    }
}
pub fn options(pt: u8, ssrc: u32) -> SubscriptionOptions {
    SubscriptionOptions {
        dst_pt: pt,
        dst_ssrc: ssrc,
        layer: QualityLayer::AudioOnly,
        temporal: TemporalLayer::Tl1,
    }
}
pub fn header(seq: u64) -> RtpHeaderMeta {
    RtpHeaderMeta {
        seq_no: seq,
        marker: seq.is_multiple_of(50),
        rtp_timestamp: (seq as u32).wrapping_mul(960),
        pt: 111,
        ssrc: 777,
        ..Default::default()
    }
}
struct Entry {
    lease: PacketLease,
    edge: ForwardEdge,
    rewrite: PacketRewrite,
    header: RtpHeaderMeta,
}
struct Sink<'a>(&'a PacketLease, &'a ArrayQueue<Entry>);
impl EgressSink for Sink<'_> {
    fn try_send(
        &mut self,
        e: &ForwardEdge,
        p: &IngressPacketRef<'_>,
        r: PacketRewrite,
    ) -> SendOutcome {
        assert!(std::ptr::eq(p.payload, &**self.0));
        if self
            .1
            .push(Entry {
                lease: self.0.clone(),
                edge: *e,
                rewrite: r,
                header: p.header,
            })
            .is_ok()
        {
            SendOutcome::Queued
        } else {
            SendOutcome::QueueFull
        }
    }
}
pub struct Production {
    router: Router,
    room: RoomKey,
    owner: PeerKey,
    track: TrackKey,
    epoch: ScopeEpoch,
    arena: PacketArena,
    queue: ArrayQueue<Entry>,
    links: Vec<DownlinkKey>,
    digests: Vec<u64>,
    sent: u64,
}
fn destination(i: usize) -> (u8, u32) {
    (110 + (i % 2) as u8, i as u32 + 1000)
}
fn digest(h: RtpHeaderMeta, p: &[u8], pt: u8, ssrc: u32) -> u64 {
    black_box(
        h.seq_no
            ^ (h.rtp_timestamp as u64).rotate_left(17)
            ^ ((h.marker as u64) << 63)
            ^ u64::from_be_bytes(p[..8].try_into().unwrap()).rotate_left(11)
            ^ (ssrc as u64) << 24
            ^ pt as u64,
    )
}
impl Production {
    pub fn new(n: usize) -> Self {
        let mut router = Router::new();
        let room = router.create_room("bench", RoomEpoch(1)).unwrap();
        let owner = router
            .add_peer(room, "pub", None, EntityKind::Human)
            .unwrap();
        let track = router
            .publish_public(owner, "a", MediaKind::Audio, CodecKind::Opus, &[])
            .unwrap();
        let epoch = router.scope(track).unwrap().1;
        let links = (0..n)
            .map(|i| {
                let key = router
                    .add_peer(room, &format!("peer-{i}"), None, EntityKind::Human)
                    .unwrap();
                let (pt, ssrc) = destination(i);
                router
                    .subscribe(track, key, options(pt, ssrc), Tick::ZERO, &mut Vec::new())
                    .unwrap()
            })
            .collect();
        Self {
            router,
            room,
            owner,
            track,
            epoch,
            arena: PacketArena::new(0, 32, 0),
            queue: ArrayQueue::new(n),
            links,
            digests: vec![0; n],
            sent: 0,
        }
    }
    pub fn checksums(&self) -> &[u64] {
        &self.digests
    }
}
impl RouteTarget for Production {
    fn route(&mut self, seq: u64, p: &[u8]) -> u64 {
        let lease = self.arena.store(p).unwrap();
        let pkt = IngressPacketRef {
            room: self.room,
            publisher: self.owner,
            track: self.track,
            scope: &VoiceScope::Public,
            scope_epoch: self.epoch,
            kind: MediaKind::Audio,
            codec: CodecKind::Opus,
            layer: None,
            header: header(seq),
            video_meta: None,
            payload: &lease,
            arrival: Tick(seq),
        };
        assert_eq!(
            self.router
                .route(&pkt, &mut Sink(&lease, &self.queue), &mut NoTap),
            SendOutcome::Queued
        );
        let id = lease.id();
        drop(lease);
        let mut sum = 0u64;
        for (i, &link) in self.links.iter().enumerate() {
            let e = self.queue.pop().unwrap();
            assert_eq!(e.edge.downlink, link);
            assert_eq!(e.lease.id(), id);
            assert_eq!(e.rewrite.reset_seq_anchor, self.sent == 0);
            assert_eq!(e.rewrite.scope_epoch, self.epoch);
            assert_eq!((e.rewrite.dst_pt, e.rewrite.dst_ssrc), destination(i));
            let value = digest(e.header, &e.lease, e.rewrite.dst_pt, e.rewrite.dst_ssrc);
            self.digests[i] = self.digests[i].wrapping_add(value);
            sum = sum.wrapping_add(value);
        }
        self.sent += self.links.len() as u64;
        self.arena.reclaim();
        sum
    }
    fn counters(&mut self) -> (u64, u64, usize) {
        let stats = self.arena.stats();
        assert_eq!(stats.cross_shard_active_leases, 0);
        (self.sent, 0, stats.standard_2048_in_use + self.queue.len())
    }
}
pub struct Naive {
    peers: Mutex<HashMap<String, (u8, u32)>>,
    queue: Vec<((u8, u32), Vec<u8>)>,
    sent: u64,
}
impl Naive {
    pub fn new(n: usize) -> Self {
        Self {
            peers: Mutex::new(
                (0..n)
                    .map(|i| (format!("peer-{i}"), destination(i)))
                    .collect(),
            ),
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
        let mut sum = 0u64;
        for ((pt, ssrc), p) in self.queue.drain(..) {
            sum = sum.wrapping_add(digest(header(seq), &p, pt, ssrc));
            self.sent += 1;
        }
        sum
    }
    fn counters(&mut self) -> (u64, u64, usize) {
        (self.sent, 0, self.queue.len())
    }
}
pub fn run(r: &mut impl RouteTarget, count: u64) -> u64 {
    let mut total = 0u64;
    let mut p = [0x5a; 1200];
    for seq in 0..count {
        p[..8].copy_from_slice(&seq.to_be_bytes());
        total = total.wrapping_add(r.route(black_box(seq), black_box(&p)));
    }
    black_box(total)
}
pub fn verify_egress(before: &[u64], after: &[u64], count: u64) {
    for (i, &end) in after.iter().enumerate() {
        let expected = (0..count).fold(0u64, |acc, x| {
            acc.wrapping_add(
                x ^ ((x * 960) & 0xffff_ffff) << 17
                    ^ (u64::from(x % 50 == 0) << 63)
                    ^ x.rotate_left(11)
                    ^ ((1000 + i as u64) << 24)
                    ^ (110 + i as u64 % 2),
            )
        });
        assert_eq!(end.wrapping_sub(before[i]), expected);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn identical_work() {
        for n in [1, 8, 32, 128] {
            let mut r = Production::new(n);
            assert_eq!(run(&mut r, 400), run(&mut Naive::new(n), 400));
            verify_egress(&vec![0; n], r.checksums(), 400);
            assert_eq!(r.counters(), (n as u64 * 400, 0, 0));
        }
    }
}

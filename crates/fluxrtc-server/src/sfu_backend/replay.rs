//! A replay runs inside one shard turn. Nothing can drain the peer's encrypted
//! queue between the first write and the last write (or rollback).
use super::{video::VideoState, *};
use fluxrtc_core::{CacheLimits, ReplayBudget, ReplaySink};
use fluxrtc_transport::{str0m::media::Mid, Peer};

const BUDGET: ReplayBudget = ReplayBudget::burst(96 * 1024, 96);

struct Cached {
    room: RoomKey,
    header: RtpHeaderMeta,
    meta: Option<VideoFrameMeta>,
    payload: std::ops::Range<usize>,
    rewrite: PacketRewrite,
    track: TrackKey,
    publisher: PeerKey,
    codec: CodecKind,
    kind: MediaKind,
    arrival: Tick,
}

// Unbinding revokes the output grant, purges its queued datagrams, and
// flushes the MID's str0m pacer and RTX history before reauthorization.
trait Destination: EgressSink {
    fn drops(&self) -> u64;
    fn rollback(&mut self, edge: &ForwardEdge, mid: Mid, codec: CodecKind);
}
impl Destination for Peer {
    fn drops(&self) -> u64 {
        self.dropped_transmits()
    }
    fn rollback(&mut self, edge: &ForwardEdge, mid: Mid, codec: CodecKind) {
        self.unbind(edge.downlink);
        if !self
            .bind(edge.downlink, mid, None, codec, edge.scope_epoch)
            .is_ok_and(|b| b.pt == edge.dst_pt && b.ssrc == edge.dst_ssrc)
        {
            self.unbind(edge.downlink);
        }
    }
}

struct Transaction<'a, D> {
    dst: &'a mut D,
    mid: Mid,
    edge: ForwardEdge,
    config: u64,
    clock: Clock,
    staged: Vec<Cached>,
    bytes: Vec<u8>,
}
impl<D: Destination> ReplaySink for Transaction<'_, D> {
    fn stage(
        &mut self,
        config: u64,
        _: Tick,
        edge: &ForwardEdge,
        p: &IngressPacketRef<'_>,
        rewrite: PacketRewrite,
    ) -> SendOutcome {
        if *edge != self.edge || config != self.config {
            return SendOutcome::Expired;
        }
        if self.staged.len() >= BUDGET.max_packets
            || p.payload.len() > BUDGET.max_bytes - self.bytes.len()
            || (self.staged.is_empty()
                && (self.staged.try_reserve_exact(BUDGET.max_packets).is_err()
                    || self.bytes.try_reserve_exact(BUDGET.max_bytes).is_err()))
        {
            return SendOutcome::QueueFull;
        }
        let start = self.bytes.len();
        self.bytes.extend_from_slice(p.payload);
        self.staged.push(Cached {
            room: p.room,
            header: p.header,
            meta: p.video_meta,
            payload: start..self.bytes.len(),
            rewrite,
            track: p.track,
            publisher: p.publisher,
            codec: p.codec,
            kind: p.kind,
            arrival: p.arrival,
        });
        SendOutcome::Queued
    }

    fn commit(&mut self) -> SendOutcome {
        let Some(first) = self.staged.first() else {
            return SendOutcome::Expired;
        };
        let expires = first
            .arrival
            .saturating_add_us(CacheLimits::default().max_age_us);
        if self.clock.now() > expires {
            return SendOutcome::Expired;
        }
        let drops = self.dst.drops();
        for c in &self.staged {
            let packet = IngressPacketRef {
                room: c.room,
                publisher: c.publisher,
                track: c.track,
                kind: c.kind,
                codec: c.codec,
                layer: Some(self.edge.target_layer),
                scope: &VoiceScope::Public,
                scope_epoch: self.edge.scope_epoch,
                header: c.header,
                video_meta: c.meta,
                payload: &self.bytes[c.payload.clone()],
                arrival: c.arrival,
            };
            let outcome = self.dst.try_send(&self.edge, &packet, c.rewrite);
            // A full encrypted queue can evict a previous video packet and
            // still report Queued for the current packet. Reject either case.
            if outcome != SendOutcome::Queued
                || self.dst.drops() != drops
                || self.clock.now() > expires
            {
                self.dst.rollback(&self.edge, self.mid, first.codec);
                return if outcome == SendOutcome::Queued {
                    SendOutcome::QueueFull
                } else {
                    outcome
                };
            }
        }
        SendOutcome::Queued
    }
    fn abort(&mut self) {
        self.staged.clear();
        self.bytes.clear();
    }
}

pub(super) struct Target<'a> {
    pub track: TrackKey,
    pub video: &'a HashMap<QualityLayer, VideoState>,
    pub mid: Mid,
    pub link: DownlinkKey,
}

pub(super) fn catch_up(
    router: &mut Router,
    shard: &mut Shard,
    target: Target<'_>,
    clock: Clock,
    effects: &mut Vec<RouterEffect>,
) {
    let Target {
        track,
        video,
        mid,
        link,
    } = target;
    let Some(reader) = router.reader(track) else {
        return;
    };
    let snapshot = reader.load();
    let Some(edge) = snapshot.edges.iter().find(|e| e.downlink == link).copied() else {
        return;
    };
    let config = video.get(&edge.target_layer).map_or(0, |v| v.config);
    let _ = shard.with_peer(link.peer, |dst| {
        // The router is single-writer. Recheck the generational edge and
        // configuration in this turn, then require each staged item to match.
        let now = clock.now();
        if !router.downlink_valid(track, &edge, now)
            || !router.replay_valid(link, edge.target_layer, config, now)
        {
            return Ok(());
        }
        let mut tx = Transaction {
            dst,
            mid,
            edge,
            config,
            clock,
            staged: Vec::new(),
            bytes: Vec::new(),
        };
        let _ = router.catch_up(link, now, BUDGET, &mut tx, effects);
        Ok(())
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sfu_backend::agent::EdgeTap;
    use fluxrtc_core::SubscriptionOptions;

    #[derive(Default)]
    struct RejectSecond {
        queued: Vec<u64>,
        rejected: bool,
    }
    impl EgressSink for RejectSecond {
        fn try_send(
            &mut self,
            _: &ForwardEdge,
            packet: &IngressPacketRef<'_>,
            _: PacketRewrite,
        ) -> SendOutcome {
            if self.queued.len() == 1 && !self.rejected {
                self.rejected = true;
                return SendOutcome::QueueFull;
            }
            self.queued.push(packet.header.seq_no);
            SendOutcome::Queued
        }
    }
    impl Destination for RejectSecond {
        fn drops(&self) -> u64 {
            0
        }
        fn rollback(&mut self, _: &ForwardEdge, _: Mid, _: CodecKind) {
            self.queued.clear();
        }
    }
    #[test]
    fn second_packet_refusal_rolls_back_and_blocks_deltas_until_next_idr() {
        let mut r = Router::new();
        let room = r.create_room("test", RoomEpoch(1)).unwrap();
        let publisher = r.add_peer(room, "a", None, EntityKind::Human).unwrap();
        let viewer = r.add_peer(room, "b", None, EntityKind::Human).unwrap();
        let layer = QualityLayer::High;
        let track = r
            .publish_public(
                publisher,
                "cam",
                MediaKind::Camera,
                CodecKind::H264,
                &[layer],
            )
            .unwrap();
        let clock = Clock {
            origin: Instant::now(),
            base: 1,
        };
        let mut dst = RejectSecond::default();
        let mut tap = EdgeTap::default();
        let pkt = |seq_no, key, start, end| IngressPacketRef {
            room,
            publisher,
            track,
            kind: MediaKind::Camera,
            codec: CodecKind::H264,
            layer: Some(layer),
            scope: &VoiceScope::Public,
            scope_epoch: ScopeEpoch(0),
            header: RtpHeaderMeta {
                seq_no,
                rtp_timestamp: (seq_no as u32).max(2),
                marker: end,
                ..Default::default()
            },
            video_meta: Some(VideoFrameMeta {
                is_keyframe: key,
                config_complete: key,
                frame_start: start,
                frame_end: end,
                ..Default::default()
            }),
            payload: &[1, 2],
            arrival: clock.now(),
        };
        r.route(&pkt(1, true, true, false), &mut dst, &mut tap);
        r.route(&pkt(2, false, false, true), &mut dst, &mut tap);
        let mut effects = Vec::new();
        let link = r
            .subscribe(
                track,
                viewer,
                SubscriptionOptions {
                    dst_ssrc: 7,
                    dst_pt: 99,
                    layer,
                    temporal: TemporalLayer::Tl2,
                },
                clock.now(),
                &mut effects,
            )
            .unwrap();
        let edge = r.reader(track).unwrap().load().edges[0];
        let mut tx = Transaction {
            dst: &mut dst,
            mid: Mid::from("cam"),
            edge,
            config: 0,
            clock,
            staged: vec![],
            bytes: Vec::new(),
        };
        assert_eq!(
            r.catch_up(link, clock.now(), BUDGET, &mut tx, &mut effects)
                .unwrap(),
            0
        );
        assert!(tx.staged.is_empty());
        assert!(dst.rejected && dst.queued.is_empty());
        assert!(effects
            .iter()
            .any(|e| matches!(e, RouterEffect::RequestKeyframe { .. })));
        r.route(&pkt(3, false, true, true), &mut dst, &mut tap);
        assert!(dst.queued.is_empty());
        r.route(&pkt(4, true, true, true), &mut dst, &mut tap);
        assert_eq!(dst.queued, [4]);
    }
}

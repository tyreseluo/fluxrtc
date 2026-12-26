use super::*;
use fluxrtc_core::{ReplayBudget, ReplaySink};

#[derive(Default)]
pub(super) struct VideoState {
    frame: Option<(u32, u32)>,
    sps: Vec<u8>,
    pps: Vec<u8>,
    pub config: u64,
}
impl VideoState {
    pub fn parse(
        &mut self,
        codec: CodecKind,
        h: RtpHeaderMeta,
        p: &[u8],
    ) -> Option<VideoFrameMeta> {
        let mut meta = VideoFrameMeta {
            frame_start: self.frame != Some((h.ssrc, h.rtp_timestamp)),
            frame_end: h.marker,
            ..Default::default()
        };
        match codec {
            CodecKind::H264 => {
                let mut idr = false;
                match p.first()? & 31 {
                    24 => {
                        let mut rest = &p[1..];
                        while !rest.is_empty() {
                            let n = u16::from_be_bytes(rest.get(..2)?.try_into().ok()?) as usize;
                            let nal = rest.get(2..2 + n)?;
                            idr |= self.nal(nal)?;
                            rest = &rest[2 + n..];
                        }
                    }
                    28 => {
                        let fu = *p.get(1)?;
                        meta.frame_start &= fu & 128 != 0;
                        idr = fu & 31 == 5 && fu & 128 != 0;
                    }
                    _ => idr = self.nal(p)?,
                }
                meta.is_keyframe = idr;
                meta.config_complete = !self.sps.is_empty() && !self.pps.is_empty();
            }
            CodecKind::Vp8 => {
                let b = *p.first()?;
                let mut pos = 1;
                meta.frame_start = b & 0x1f == 0x10;
                meta.discardable = b & 0x20 != 0;
                if b & 128 != 0 {
                    let x = *p.get(pos)?;
                    pos += 1;
                    if x & 128 != 0 {
                        pos += 1 + usize::from(*p.get(pos)? & 128 != 0);
                    }
                    if x & 64 != 0 {
                        pos += 1;
                    }
                    if x & 32 != 0 {
                        meta.temporal_layer = match p.get(pos)? >> 6 {
                            0 => Some(TemporalLayer::Tl0),
                            1 => Some(TemporalLayer::Tl1),
                            2 => Some(TemporalLayer::Tl2),
                            _ => None,
                        };
                    }
                    if x & 48 != 0 {
                        pos += 1;
                    }
                }
                meta.is_keyframe = meta.frame_start && *p.get(pos)? & 1 == 0;
                meta.config_complete = p.get(pos + 3..pos + 6) == Some(&[0x9d, 0x01, 0x2a]);
            }
            _ => return None,
        }
        self.frame = (!h.marker).then_some((h.ssrc, h.rtp_timestamp));
        Some(meta)
    }
    fn nal(&mut self, p: &[u8]) -> Option<bool> {
        let cfg = match p.first()? & 31 {
            7 => &mut self.sps,
            8 => &mut self.pps,
            5 => return Some(true),
            _ => return Some(false),
        };
        if cfg != p {
            cfg.clear();
            cfg.extend_from_slice(p);
            self.config += 1;
        }
        Some(false)
    }
}

struct Cached {
    edge: ForwardEdge,
    config: u64,
    header: RtpHeaderMeta,
    meta: Option<VideoFrameMeta>,
    payload: Arc<[u8]>,
    rewrite: PacketRewrite,
    track: TrackKey,
    publisher: PeerKey,
    codec: CodecKind,
    kind: MediaKind,
}
#[derive(Default)]
struct Transaction {
    staged: Vec<Cached>,
    committed: bool,
}
impl ReplaySink for Transaction {
    fn stage(
        &mut self,
        config: u64,
        _: Tick,
        edge: &ForwardEdge,
        p: &IngressPacketRef<'_>,
        rewrite: PacketRewrite,
    ) -> SendOutcome {
        self.staged.push(Cached {
            edge: *edge,
            config,
            header: p.header,
            meta: p.video_meta,
            payload: p.payload.into(),
            rewrite,
            track: p.track,
            publisher: p.publisher,
            codec: p.codec,
            kind: p.kind,
        });
        SendOutcome::Queued
    }
    fn commit(&mut self) -> SendOutcome {
        self.committed = true;
        SendOutcome::Queued
    }
    fn abort(&mut self) {
        self.committed = false;
        self.staged.clear();
    }
}

pub(super) fn catch_up(
    router: &mut Router,
    shard: &mut Shard,
    room: RoomKey,
    link: DownlinkKey,
    now: Tick,
    effects: &mut Vec<RouterEffect>,
) {
    let mut tx = Transaction::default();
    let budget = ReplayBudget::burst(96 * 1024, 96);
    if router
        .catch_up(link, now, budget, &mut tx, effects)
        .is_err()
        || !tx.committed
    {
        return;
    }
    for cached in tx.staged {
        let layer = cached.edge.target_layer;
        if !router.replay_valid(link, layer, cached.config, now) {
            break;
        }
        let pkt = IngressPacketRef {
            room,
            publisher: cached.publisher,
            track: cached.track,
            kind: cached.kind,
            codec: cached.codec,
            layer: Some(layer),
            scope: &VoiceScope::Public,
            scope_epoch: ScopeEpoch(0),
            header: cached.header,
            video_meta: cached.meta,
            payload: &cached.payload,
            arrival: now,
        };
        if shard
            .fanout(&cached.payload)
            .try_send(&cached.edge, &pkt, cached.rewrite)
            != SendOutcome::Queued
        {
            let _ = router.request_keyframe(cached.track, layer, now, effects);
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn h264_parameter_sets_and_fu_boundaries() {
        let mut state = VideoState::default();
        let mut h = RtpHeaderMeta {
            ssrc: 77,
            ..Default::default()
        };
        assert!(
            !state
                .parse(CodecKind::H264, h, &[0x65, 1])
                .unwrap()
                .config_complete
        );
        state.parse(CodecKind::H264, h, &[0x67, 1]).unwrap();
        state.parse(CodecKind::H264, h, &[0x68, 1]).unwrap();
        h.rtp_timestamp += 3000;
        let first = state.parse(CodecKind::H264, h, &[0x7c, 0x85, 1]).unwrap();
        assert!(
            first.is_keyframe && first.frame_start && first.config_complete && !first.frame_end
        );
        h.marker = true;
        let last = state.parse(CodecKind::H264, h, &[0x7c, 0x45, 2]).unwrap();
        assert!(last.frame_end && !last.frame_start && !last.is_keyframe);
        assert!(state.parse(CodecKind::H264, h, &[24, 0, 8, 1]).is_none());
    }
    #[test]
    fn vp8_temporal_id_and_truncation() {
        let mut state = VideoState::default();
        let h = RtpHeaderMeta {
            marker: true,
            ..Default::default()
        };
        let meta = state
            .parse(
                CodecKind::Vp8,
                h,
                &[0x90, 0x20, 0x80, 0, 0, 0, 0x9d, 1, 0x2a],
            )
            .unwrap();
        assert_eq!(meta.temporal_layer, Some(TemporalLayer::Tl2));
        assert!(meta.frame_start && meta.frame_end && meta.is_keyframe && meta.config_complete);
        assert!(state.parse(CodecKind::Vp8, h, &[0x90, 0x80]).is_none());
    }
}

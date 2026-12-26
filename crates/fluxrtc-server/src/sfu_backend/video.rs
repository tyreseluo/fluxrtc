use super::*;

const MAX_PREFIX: usize = 16;

#[derive(Default)]
pub(super) struct VideoState {
    frame: Option<(u32, u32)>,
    // Delay only the non-VCL prefix until we can classify the access unit.
    prefix: Vec<(RtpHeaderMeta, Arc<[u8]>)>,
    present: u8,
    started: bool,
    sps: Vec<u8>,
    pps: Vec<u8>,
    pub config: u64,
    pub rid: Option<fluxrtc_transport::str0m::media::Rid>,
}
impl VideoState {
    pub fn parse(
        &mut self,
        codec: CodecKind,
        h: RtpHeaderMeta,
        p: &[u8],
    ) -> Option<VideoFrameMeta> {
        let id = (h.ssrc, h.rtp_timestamp);
        if self.frame != Some(id) {
            self.prefix.clear();
            self.present = 0;
            self.started = false;
        }
        self.frame = (!h.marker).then_some(id);
        let mut meta = VideoFrameMeta {
            frame_start: !self.started,
            frame_end: h.marker,
            ..Default::default()
        };
        match codec {
            CodecKind::H264 => {
                if p.len() > fluxrtc_core::MAX_PACKET_BYTES {
                    return None;
                }
                let mut vcl = None;
                match p.first()? & 31 {
                    24 => {
                        let mut rest = &p[1..];
                        while !rest.is_empty() {
                            let n = u16::from_be_bytes(rest.get(..2)?.try_into().ok()?) as usize;
                            let nal = rest.get(2..2 + n)?;
                            if vcl.is_none() {
                                vcl = self.nal(nal)?;
                            }
                            rest = &rest[2 + n..];
                        }
                    }
                    28 => {
                        let fu = *p.get(1)?;
                        p.get(2)?;
                        if fu & 128 == 0 && !self.started {
                            return None;
                        }
                        vcl = Some(fu & 31 == 5 && fu & 128 != 0);
                    }
                    _ => vcl = self.nal(p)?,
                }
                if self
                    .prefix
                    .last()
                    .is_some_and(|(prev, _)| prev.seq_no.checked_add(1) != Some(h.seq_no))
                {
                    self.prefix.clear();
                    self.present = 0;
                    self.config += 1;
                    return None;
                }
                if vcl.is_none() && !self.started {
                    if self.prefix.len() >= MAX_PREFIX || h.marker {
                        self.prefix.clear();
                        self.present = 0;
                    } else {
                        self.prefix.push((h, p.into()));
                    }
                    return None;
                }
                meta.is_keyframe = meta.frame_start && vcl == Some(true);
                // Only configuration included in this AU can seed a replay.
                meta.config_complete = self.present == 3;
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
        self.started = true;
        Some(meta)
    }
    pub fn dispatch(
        &mut self,
        h: RtpHeaderMeta,
        payload: &Arc<[u8]>,
        mut meta: VideoFrameMeta,
        mut send: impl FnMut(RtpHeaderMeta, &Arc<[u8]>, VideoFrameMeta),
    ) {
        for (header, data) in self.prefix.drain(..) {
            send(
                header,
                &data,
                VideoFrameMeta {
                    frame_end: false,
                    ..meta
                },
            );
            meta.frame_start = false;
            meta.is_keyframe = false;
        }
        send(h, payload, meta);
    }
    fn nal(&mut self, p: &[u8]) -> Option<Option<bool>> {
        let cfg = match p.first()? & 31 {
            7 => {
                self.present |= 1;
                &mut self.sps
            }
            8 => {
                self.present |= 2;
                &mut self.pps
            }
            1..=5 => return Some(Some(p[0] & 31 == 5)),
            _ => return Some(None),
        };
        if cfg != p {
            cfg.clear();
            cfg.extend_from_slice(p);
            self.config += 1;
        }
        Some(None)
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
        h.rtp_timestamp += 3000;
        for nal in [[0x67, 1], [0x68, 1]] {
            h.seq_no += 1;
            assert!(state.parse(CodecKind::H264, h, &nal).is_none());
        }
        h.seq_no += 1;
        let payload = Arc::from([0x7c, 0x85, 1]);
        let first = state.parse(CodecKind::H264, h, &payload).unwrap();
        let mut seen = vec![];
        state.dispatch(h, &payload, first, |header, _, meta| {
            seen.push((header.seq_no, meta))
        });
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[0].0, 1);
        assert!(seen[0].1.is_keyframe && seen[0].1.config_complete && seen[0].1.frame_start);
        assert!(seen[1..]
            .iter()
            .all(|(_, m)| !m.frame_start && !m.is_keyframe && !m.frame_end));
        h.marker = true;
        let last = state.parse(CodecKind::H264, h, &[0x7c, 0x45, 2]).unwrap();
        assert!(last.frame_end && !last.frame_start && !last.is_keyframe);
        h.rtp_timestamp += 3000;
        assert!(
            !state
                .parse(CodecKind::H264, h, &[0x65, 1])
                .unwrap()
                .config_complete
        );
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

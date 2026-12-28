use super::*;
use fluxrtc_agent::{AgentSession, AudioRoute, PacedAudioInjector, StreamKey};
use fluxrtc_core::ScopedEdgeTap;

/// Cumulative counts per agent generation. Encoded payloads never leave the shard.
#[derive(Clone, Copy, Default, Debug)]
pub struct TapStats {
    pub authorized_packets: u64,
    pub pcm_frames: u64,
    pub cancelled_turns: u64,
    pub last_epoch: ScopeEpoch,
    pub last_downlink: Option<DownlinkKey>,
}

/// The router holds a mutable borrow until route() returns. Stage only the
/// original immutable edges and revalidate them in the same driver turn.
#[derive(Default)]
pub(super) struct EdgeTap(pub Vec<ForwardEdge>);
impl ScopedEdgeTap for EdgeTap {
    fn try_tap_edge(&mut self, edge: &ForwardEdge, _: &IngressPacketRef<'_>) -> SendOutcome {
        if self.0.len() >= MAX_COMPANION_AGENTS_PER_OWNER {
            return SendOutcome::QueueFull;
        }
        self.0.push(*edge);
        SendOutcome::Queued
    }
}

pub(super) struct Agent {
    pub key: PeerKey,
    pub generation: u64,
    pub until: u64,
    pub stats: TapStats,
    pub session: Option<AgentSession>,
    pub public_track: Option<TrackKey>,
}
impl Agent {
    pub fn new(key: PeerKey, generation: u64, until: u64) -> Self {
        Self {
            key,
            generation,
            until,
            stats: TapStats::default(),
            session: None,
            public_track: None,
        }
    }
    pub fn start(
        &mut self,
        room: &str,
        owner: &str,
        agent: &str,
        source: PeerKey,
        epoch: ScopeEpoch,
        now: Tick,
    ) -> Result<()> {
        let route = AudioRoute {
            room_id: room.into(),
            owner_peer_id: owner.into(),
            agent_id: agent.into(),
            target_scope: if epoch == ScopeEpoch(0) {
                VoiceScope::Public
            } else {
                VoiceScope::EarPiece {
                    agent_id: agent.into(),
                    owner_peer_id: owner.into(),
                    owner_device_id: None,
                    scope_epoch: epoch,
                }
            },
            codec: CodecKind::Opus,
        };
        let injector =
            PacedAudioInjector::new(route, now, 0, 8).map_err(|_| Error::Invalid("agent_route"))?;
        let stream = StreamKey {
            source,
            epoch,
            private: epoch != ScopeEpoch(0),
        };
        self.session =
            Some(AgentSession::new(stream, injector).map_err(|_| Error::Invalid("agent_session"))?);
        Ok(())
    }
    pub fn cancel(&mut self, now: Tick) {
        if let Some(session) = &mut self.session {
            session.cancel(BargeInReason::ExplicitUserCancel, now);
            self.stats.cancelled_turns += 1;
        }
    }
    pub fn stop(&mut self, epoch: ScopeEpoch, now: Tick) {
        if self
            .session
            .as_ref()
            .is_some_and(|s| s.key().epoch == epoch)
        {
            if let Some(mut session) = self.session.take() {
                session.revoke(now);
            }
        }
    }
    pub fn deliver(&mut self, edge: &ForwardEdge, pkt: &IngressPacketRef<'_>, now: Tick) {
        let Some(session) = self.session.as_mut() else {
            return;
        };
        if self.key != edge.downlink.peer
            || self.until < now.0
            || session.key().source != pkt.publisher
            || session.key().epoch != edge.scope_epoch
        {
            return;
        }
        self.stats.authorized_packets += 1;
        self.stats.last_epoch = edge.scope_epoch;
        self.stats.last_downlink = Some(edge.downlink);
        if !matches!(pkt.codec, CodecKind::Pcmu | CodecKind::Pcma) {
            return;
        }
        // G.711 is 8 kHz mono. Convert each complete 10 ms block to the
        // agent's 16 kHz clock. Never reinterpret a compressed packet as PCM.
        let mut last = None;
        for (i, block) in pkt.payload.as_chunks::<80>().0.iter().take(12).enumerate() {
            let mut frame = PcmFrame10ms {
                source_peer: pkt.publisher,
                scope_epoch: edge.scope_epoch,
                is_private: pkt.scope.is_private(),
                turn_id: session.injector().turn_id(),
                pts_us: u64::from(pkt.header.rtp_timestamp) * 125 + i as u64 * 10_000,
                ..Default::default()
            };
            for (out, &sample) in frame.samples.as_chunks_mut::<2>().0.iter_mut().zip(block) {
                let value = g711(pkt.codec, sample);
                out[0] = ((i32::from(last.unwrap_or(value)) + i32::from(value)) / 2) as i16;
                out[1] = value;
                last = Some(value);
            }
            if session.push_frame(frame, None, now, |_| {}).is_ok() {
                self.stats.pcm_frames += 1;
            }
        }
    }
}

fn g711(codec: CodecKind, byte: u8) -> i16 {
    let a = codec == CodecKind::Pcma;
    let x = if a { byte ^ 0x55 } else { !byte };
    let exp = (x >> 4) & 7;
    let frac = i32::from(x & 15);
    let val = if !a {
        ((frac * 8 + 132) << exp) - 132
    } else if exp == 0 {
        frac * 16 + 8
    } else {
        (frac * 16 + 264) << (exp - 1)
    };
    if (x & 128 != 0) == a {
        val as i16
    } else {
        -val as i16
    }
}

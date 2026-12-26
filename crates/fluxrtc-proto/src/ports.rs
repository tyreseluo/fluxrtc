//! Zero-allocation Sans-I/O port contracts connecting `fluxrtc-core`,
//! `fluxrtc-transport`, `fluxrtc-agent`, and `fluxrtc-sim`.

use crate::{
    ids::{DownlinkKey, PeerKey, RoomKey, ScopeEpoch, Tick, TrackKey},
    media::{
        CodecKind, KeyframeDemand, LayerDemandNotice, MediaKind, PacketRewrite, QualityLayer,
        RtpHeaderMeta, VideoFrameMeta,
    },
    scope::VoiceScope,
    signal::FluxServerMsg,
};

/// Contiguous L1-friendly forwarding edge stored in per-track flat slices.
/// Mutable sequence/timestamp rewrite state lives on the destination peer slot
/// rather than inside the shared edge table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForwardEdge {
    pub downlink: DownlinkKey,
    pub dst_pt: u8,
    pub dst_ssrc: u32,
    pub target_layer: QualityLayer,
    pub scope_epoch: ScopeEpoch,
}

/// Borrowed ingress RTP packet view passed into `fluxrtc-core` without heap allocation.
#[derive(Clone, Copy, Debug)]
pub struct IngressPacketRef<'a> {
    pub room: RoomKey,
    pub publisher: PeerKey,
    pub track: TrackKey,
    pub kind: MediaKind,
    pub codec: CodecKind,
    pub layer: Option<QualityLayer>,
    pub scope: &'a VoiceScope,
    pub scope_epoch: ScopeEpoch,
    pub header: RtpHeaderMeta,
    pub video_meta: Option<VideoFrameMeta>,
    pub payload: &'a [u8],
    pub arrival: Tick,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendOutcome {
    Queued,
    Expired,
    QueueFull,
    ScopeRevoked,
    PeerMissing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouterEffect {
    SendSignal {
        peer: PeerKey,
        msg: FluxServerMsg,
    },
    RequestKeyframe {
        publisher: PeerKey,
        track: TrackKey,
        layer: Option<QualityLayer>,
        kind: KeyframeDemand,
    },
    LayerDemandChanged(LayerDemandNotice),
    ScopeViolationBlocked {
        track: TrackKey,
        attempted_sink: PeerKey,
        reason: &'static str,
    },
}

/// Non-blocking egress sink implemented by `fluxrtc-transport` and `fluxrtc-sim`.
pub trait EgressSink {
    fn try_send(
        &mut self,
        edge: &ForwardEdge,
        packet: &IngressPacketRef<'_>,
        rewrite: PacketRewrite,
    ) -> SendOutcome;
}

/// Non-blocking scoped audio tap sink implemented by `fluxrtc-agent` and `fluxrtc-sim`.
/// Implementations MUST remain lock-free / bounded (`try_push`) on the RTP thread.
pub trait ScopedAudioTap {
    fn try_tap_audio(
        &mut self,
        target_peer: PeerKey,
        packet: &IngressPacketRef<'_>,
    ) -> SendOutcome;
}

/// Sans-I/O effect collector passed during control/topology mutations.
pub trait EffectSink {
    fn emit(&mut self, effect: RouterEffect);
}

impl EffectSink for Vec<RouterEffect> {
    #[inline]
    fn emit(&mut self, effect: RouterEffect) {
        self.push(effect);
    }
}

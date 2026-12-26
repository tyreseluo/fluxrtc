//! Single owner of str0m. Mutations end at an Output::Timeout. Never invoke
//! the router from inside poll_output: events and transmits are staged separately.
use crate::{invalid, red, Priority, SendQueue};
use fluxrtc_proto::{
    CodecKind, DownlinkKey, EgressSink, ForwardEdge, IngressPacketRef, NetworkGrade, PacketRewrite,
    PeerKey, PeerNetworkSnapshot, RtpHeaderMeta, ScopeEpoch, SendOutcome, TransportKind,
};
use std::{
    collections::{HashMap, VecDeque},
    io,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use str0m::{
    bwe::{Bitrate, BweKind},
    change::{SdpAnswer, SdpOffer, SdpPendingOffer},
    format::Codec,
    ice::{StunMessage, TransId},
    media::{Direction, ExtensionValues, MediaKind, Mid, Rid},
    net::{Protocol, Receive, TcpType},
    rtp::{Extension, RtpPacket, RtpWrite, Ssrc},
    Candidate, Event, Input, Output, Rtc,
};

#[cfg(not(any(feature = "hw-crypto", feature = "pure-rust")))]
compile_error!("choose hw-crypto or pure-rust");

#[derive(Default)]
pub struct SequenceMapper {
    anchor: Option<(u64, u64)>,
    highest: u64,
    last_ts: u32,
    offset: u32,
}
impl SequenceMapper {
    /// Preserve loss holes for NACK. A new source continues at the next
    /// sequence and one nominal frame after the last timestamp, including wrap.
    pub fn map(&mut self, seq: u64, ts: u32, reset: bool, frame_ticks: u32) -> Option<(u64, u32)> {
        if self.anchor.is_none() || reset {
            self.anchor = Some((seq, self.highest.checked_add(1)?));
            if self.highest != 0 {
                self.offset = self.last_ts.wrapping_add(frame_ticks).wrapping_sub(ts)
            }
        }
        let (input, output) = self.anchor?;
        let mapped = output.checked_add(seq.checked_sub(input)?)?;
        let timestamp = ts.wrapping_add(self.offset);
        if mapped > self.highest {
            self.highest = mapped;
            self.last_ts = timestamp
        }
        Some((mapped, timestamp))
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Binding {
    pub ssrc: u32,
    pub pt: u8,
    pub red_pt: Option<u8>,
    pub audio_level: Option<u8>,
    pub orientation: Option<u8>,
    pub content: Option<u8>,
}
struct Downlink {
    key: DownlinkKey,
    scope: ScopeEpoch,
    mid: Mid,
    rid: Option<Rid>,
    codec: CodecKind,
    binding: Binding,
    seq: SequenceMapper,
    previous: Option<(u32, Arc<[u8]>)>,
}
pub struct Inbound {
    pub mid: Mid,
    pub rid: Option<Rid>,
    pub codec: CodecKind,
    pub header: RtpHeaderMeta,
    pub payload: Arc<[u8]>,
    pub recovered: bool,
    pub arrival: Instant,
}
pub enum PeerEvent {
    Media(Inbound),
    Rtc(Box<Event>),
}

fn kind(codec: Codec) -> Option<CodecKind> {
    Some(match codec {
        Codec::Opus => CodecKind::Opus,
        Codec::G722 => CodecKind::G722,
        Codec::PCMA => CodecKind::Pcma,
        Codec::PCMU => CodecKind::Pcmu,
        Codec::H264 => CodecKind::H264,
        Codec::Vp8 => CodecKind::Vp8,
        _ => return None,
    })
}

#[derive(Default)]
pub struct Network {
    pub snapshot: PeerNetworkSnapshot,
    pub available_bps: Option<u64>,
    pub can_probe: bool,
    previous: Option<(Instant, u64, u64)>,
    red_bytes: usize,
    audio_bytes: usize,
}
impl Network {
    fn stats(&mut self, s: &str0m::stats::PeerStats) {
        let n = &mut self.snapshot;
        if let Some((time, rx, tx)) = self.previous.replace((s.timestamp, s.bytes_rx, s.bytes_tx)) {
            let secs = s.timestamp.saturating_duration_since(time).as_secs_f64();
            if secs > 0. {
                n.bitrate_up_kbps = (s.bytes_rx.saturating_sub(rx) as f64 * 0.008 / secs) as u32;
                n.bitrate_down_kbps = (s.bytes_tx.saturating_sub(tx) as f64 * 0.008 / secs) as u32;
            }
        }
        if let Some(b) = s.bwe_tx {
            self.available_bps = Some(b.as_u64())
        }
        n.loss_up_pct = s.ingress_loss_fraction.unwrap_or_default().clamp(0., 1.) * 100.;
        n.loss_down_pct = s.egress_loss_fraction.unwrap_or_default().clamp(0., 1.) * 100.;
        n.red_overhead_pct = self.red_bytes as f32 * 100. / self.audio_bytes.max(1) as f32;
        self.audio_bytes = 0;
        self.red_bytes = 0;
        let pair = s.selected_candidate_pair.as_ref();
        if let Some(p) = pair {
            n.transport = if p.protocol == Protocol::Tcp {
                TransportKind::IceTcp
            } else {
                TransportKind::UdpDirect
            }
        }
        let rtt = pair.and_then(|p| p.current_round_trip_time).or(s.rtt);
        n.rtt_ms = rtt.map_or(0, |v| v.as_millis() as u32);
        let loss = n.loss_up_pct.max(n.loss_down_pct);
        (n.bars, n.grade) = if pair.is_none() && rtt.is_none() {
            (0, NetworkGrade::Unknown)
        } else if n.rtt_ms <= 80 && loss <= 1. {
            (4, NetworkGrade::Excellent)
        } else if n.rtt_ms <= 150 && loss <= 3. {
            (3, NetworkGrade::Good)
        } else if n.rtt_ms <= 300 && loss <= 8. {
            (2, NetworkGrade::Fair)
        } else {
            (1, NetworkGrade::Poor)
        };
    }
}

pub struct Peer {
    key: PeerKey,
    rtc: Rtc,
    pending: Option<SdpPendingOffer>,
    outputs: HashMap<u16, Downlink>,
    // Keep sequence continuity when the same SSRC survives renegotiation.
    saved: HashMap<u32, SequenceMapper>,
    events: VecDeque<PeerEvent>,
    queue: SendQueue,
    deadline: Instant,
    network: Network,
    recovery: HashMap<Ssrc, red::Recovery>,
    audio_pt: [bool; 128],
    clocks: HashMap<Mid, u32>,
    pub dropped_events: u64,
}
impl Peer {
    pub fn new(key: PeerKey, ice_lite: bool, opus_red: bool, now: Instant) -> io::Result<Self> {
        #[cfg(feature = "hw-crypto")]
        let provider = str0m::crypto::from_feature_flags();
        #[cfg(all(not(feature = "hw-crypto"), feature = "pure-rust"))]
        let provider = rind_str0m::default_provider();
        let second = Duration::from_secs(1);
        let mut builder = Rtc::builder()
            .set_crypto_provider(Arc::new(provider))
            .set_ice_lite(ice_lite)
            .set_rtp_mode(true)
            .enable_bwe(Some(Bitrate::kbps(1500)))
            .set_stats_interval(Some(second))
            .set_rtcp_report_interval_audio(second)
            .set_rtcp_report_interval_video(second)
            .clear_codecs()
            .enable_opus(true, opus_red)
            .enable_g722(true, false)
            .enable_pcmu(true, false)
            .enable_pcma(true, false)
            .enable_vp8(true);
        builder
            .codec_config()
            .add_h264(108.into(), Some(109.into()), true, 0x42e01f);
        let mut peer = Self {
            key,
            rtc: builder.build(now),
            pending: None,
            outputs: HashMap::new(),
            saved: HashMap::new(),
            events: VecDeque::new(),
            queue: SendQueue::default(),
            deadline: now,
            network: Network::default(),
            recovery: HashMap::new(),
            audio_pt: [false; 128],
            clocks: HashMap::new(),
            dropped_events: 0,
        };
        peer.drain(now, None)?;
        Ok(peer)
    }
    pub fn key(&self) -> PeerKey {
        self.key
    }
    pub fn ufrag(&mut self) -> String {
        self.rtc.direct_api().local_ice_credentials().ufrag
    }
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
    pub fn network(&self) -> &Network {
        &self.network
    }
    pub(crate) fn priority(&self, bytes: &[u8]) -> Priority {
        if bytes.len() < 2 || bytes[0] >> 6 != 2 || (192..=223).contains(&bytes[1]) {
            Priority::Control
        } else if self.audio_pt[(bytes[1] & 127) as usize] {
            Priority::Audio
        } else {
            Priority::Video
        }
    }
    /// TWCC probing target in bits/second. The minimum is padding demand,
    /// not an allocation guarantee.
    pub fn bandwidth_target(&mut self, minimum: u64, desired: u64) -> io::Result<()> {
        self.rtc
            .bwe()
            .set_bitrate(Bitrate::bps(minimum), Bitrate::bps(desired));
        self.drain(Instant::now(), None).map(|_| ())
    }
    pub fn connected(&self) -> bool {
        self.rtc.is_connected()
    }
    pub fn event(&mut self) -> Option<PeerEvent> {
        self.events.pop_front()
    }
    pub(crate) fn has_pending(&self) -> bool {
        !self.queue.is_empty() || !self.events.is_empty()
    }
    pub fn dropped_transmits(&self) -> u64 {
        self.queue.dropped
    }
    pub fn transmit(&mut self, now: Instant) -> Option<str0m::net::Transmit> {
        self.queue.pop(now)
    }
    pub fn add_host(&mut self, addr: SocketAddr, tcp: bool) -> io::Result<()> {
        let candidate = if tcp {
            Candidate::builder()
                .tcp()
                .host(addr)
                .tcptype(TcpType::Passive)
                .build()
                .map_err(invalid)?
        } else {
            Candidate::host(addr, "udp").map_err(invalid)?
        };
        self.rtc.add_local_candidate(candidate);
        self.drain(Instant::now(), None).map(|_| ())
    }
    pub fn remote_candidate(&mut self, candidate: Candidate) -> io::Result<()> {
        self.rtc.add_remote_candidate(candidate);
        self.drain(Instant::now(), None).map(|_| ())
    }
    pub fn offer(
        &mut self,
        kind: MediaKind,
        dir: Direction,
        stream: String,
    ) -> io::Result<(Mid, String)> {
        if self.pending.is_some() {
            return Err(invalid("pending offer"));
        }
        let mut change = self.rtc.sdp_api();
        let mid = change.add_media(kind, dir, Some(stream), None, None);
        let result = change.apply();
        self.drain(Instant::now(), None)?;
        let (sdp, pending) = result.ok_or_else(|| invalid("no media change"))?;
        self.pending = Some(pending);
        Ok((mid, sdp.to_sdp_string()))
    }
    pub fn answer(&mut self, sdp: &str) -> io::Result<String> {
        if self.pending.is_some() {
            return Err(invalid("pending offer"));
        }
        let offer = SdpOffer::from_sdp_string(sdp).map_err(invalid)?;
        let answer = self.rtc.sdp_api().accept_offer(offer);
        self.renegotiated()?;
        Ok(answer.map_err(invalid)?.to_sdp_string())
    }
    pub fn accept(&mut self, sdp: &str) -> io::Result<()> {
        let answer = SdpAnswer::from_sdp_string(sdp).map_err(invalid)?;
        let pending = self.pending.take().ok_or_else(|| invalid("no offer"))?;
        let result = self.rtc.sdp_api().accept_answer(pending, answer);
        self.renegotiated()?;
        result.map_err(invalid)
    }
    fn renegotiated(&mut self) -> io::Result<()> {
        self.clocks.clear();
        self.saved.clear();
        for (_, d) in self.outputs.drain() {
            self.saved.insert(d.binding.ssrc, d.seq);
        }
        self.audio_pt.fill(false);
        for p in self
            .rtc
            .codec_config()
            .params()
            .iter()
            .filter(|p| p.spec().codec.is_audio())
        {
            self.audio_pt[*p.pt() as usize] = true;
            if let Some(red) = p.red() {
                self.audio_pt[*red as usize] = true;
            }
        }
        self.drain(Instant::now(), None).map(|_| ())
    }

    /// Bind after each completed negotiation. Only this cold path scans by MID.
    pub fn bind(
        &mut self,
        key: DownlinkKey,
        mid: Mid,
        rid: Option<Rid>,
        codec: CodecKind,
        scope: ScopeEpoch,
    ) -> io::Result<Binding> {
        if key.peer != self.key {
            return Err(invalid("wrong owner"));
        }
        let media = self
            .rtc
            .media(mid)
            .filter(|m| !m.disabled() && m.direction().is_sending())
            .ok_or_else(|| invalid("inactive media"))?;
        let params = self
            .rtc
            .codec_config()
            .params()
            .iter()
            .find(|p| kind(p.spec().codec) == Some(codec) && media.remote_pts().contains(&p.pt()))
            .ok_or_else(|| invalid("codec not negotiated"))?;
        let ext = media.remote_extmap();
        let mut binding = Binding {
            ssrc: 0,
            pt: *params.pt(),
            red_pt: params.red().map(|p| *p),
            audio_level: ext.id_of(Extension::AudioLevel),
            orientation: ext.id_of(Extension::VideoOrientation),
            content: ext.id_of(Extension::VideoContentType),
        };
        let ssrc = self
            .rtc
            .direct_api()
            .stream_tx_by_mid(mid, rid)
            .map(|tx| *tx.ssrc());
        self.drain(Instant::now(), None)?;
        binding.ssrc = ssrc.ok_or_else(|| invalid("no negotiated SSRC"))?;
        if self
            .outputs
            .iter()
            .any(|(&slot, d)| slot != key.out_idx && d.binding.ssrc == binding.ssrc)
        {
            return Err(invalid("SSRC already bound"));
        }
        self.unbind_slot(key.out_idx);
        let seq = self.saved.remove(&binding.ssrc).unwrap_or_default();
        self.clocks.insert(mid, codec.clock_rate());
        self.outputs.insert(
            key.out_idx,
            Downlink {
                key,
                scope,
                mid,
                rid,
                codec,
                binding,
                seq,
                previous: None,
            },
        );
        Ok(binding)
    }
    fn unbind_slot(&mut self, slot: u16) {
        if let Some(d) = self.outputs.remove(&slot) {
            self.saved.insert(d.binding.ssrc, d.seq);
        }
    }
    pub fn unbind(&mut self, key: DownlinkKey) {
        if self.outputs.get(&key.out_idx).is_some_and(|d| d.key == key) {
            self.unbind_slot(key.out_idx)
        }
    }
    pub fn reset_ssrc(
        &mut self,
        key: DownlinkKey,
        ssrc: u32,
        rtx: Option<u32>,
    ) -> io::Result<Binding> {
        let d = self
            .outputs
            .get(&key.out_idx)
            .filter(|d| d.key == key)
            .ok_or_else(|| invalid("unknown slot"))?;
        let (old, mid, rid, codec, scope) = (d.binding.ssrc, d.mid, d.rid, d.codec, d.scope);
        if ssrc == 0
            || rtx == Some(ssrc)
            || rtx == Some(0)
            || self.outputs.values().any(|d| Some(d.binding.ssrc) == rtx)
        {
            return Err(invalid("invalid SSRC"));
        }
        // str0m 0.26 reset_stream_tx changes the value without rekeying its map.
        let exists = self.rtc.direct_api().stream_tx(&ssrc.into()).is_some();
        self.drain(Instant::now(), None)?;
        if exists {
            return Err(invalid("SSRC already in use"));
        }
        self.unbind(key);
        self.rtc.direct_api().remove_stream_tx(old.into());
        self.drain(Instant::now(), None)?;
        self.rtc
            .direct_api()
            .declare_stream_tx(ssrc.into(), rtx.map(Into::into), mid, rid);
        self.drain(Instant::now(), None)?;
        self.bind(key, mid, rid, codec, scope)
    }
    pub fn timeout(&mut self, now: Instant) -> io::Result<()> {
        let result = self.rtc.handle_input(Input::Timeout(now));
        self.drain(now, None)?;
        result.map_err(invalid)
    }

    /// Returns Some(nominated) only for a matching successful ICE binding
    /// response produced by the authenticated str0m agent for this source.
    pub fn receive(
        &mut self,
        now: Instant,
        proto: Protocol,
        source: SocketAddr,
        destination: SocketAddr,
        bytes: &[u8],
    ) -> io::Result<Option<bool>> {
        let check = if bytes.starts_with(&[0, 1]) {
            let msg = StunMessage::parse(bytes).map_err(invalid)?;
            Some((msg.trans_id(), msg.use_candidate()))
        } else {
            None
        };
        let input = Input::Receive(
            now,
            Receive {
                proto,
                source,
                destination,
                contents: bytes.try_into().map_err(invalid)?,
            },
        );
        if check.is_some() && !self.rtc.accepts(&input) {
            return Ok(None);
        }
        let result = self.rtc.handle_input(input);
        let success = self.drain(now, check.map(|(id, _)| (id, proto, source)))?;
        result.map_err(invalid)?;
        Ok(check.filter(|_| success).map(|(_, nominated)| nominated))
    }
    fn drain(
        &mut self,
        now: Instant,
        request: Option<(TransId, Protocol, SocketAddr)>,
    ) -> io::Result<bool> {
        let mut accepted = false;
        let mut immediate = 0;
        loop {
            match self.rtc.poll_output().map_err(invalid)? {
                Output::Timeout(at) => {
                    self.deadline = at;
                    if at > now || immediate >= 8 {
                        return Ok(accepted);
                    }
                    immediate += 1;
                    self.rtc
                        .handle_input(Input::Timeout(now))
                        .map_err(invalid)?;
                }
                Output::Event(Event::PeerStats(s)) => {
                    self.network.stats(&s);
                    self.network.snapshot.jitter_ms = 0;
                }
                Output::Event(Event::MediaIngressStats(s)) => self.jitter(s.mid, s.jitter),
                Output::Event(Event::MediaEgressStats(s)) => {
                    if let Some(remote) = s.remote {
                        self.jitter(s.mid, remote.jitter)
                    }
                }
                Output::Event(Event::EgressBitrateEstimate(BweKind::Twcc {
                    estimate,
                    can_probe,
                })) => {
                    self.network.available_bps = Some(estimate.as_u64());
                    self.network.can_probe = can_probe;
                }
                Output::Event(Event::RtpPacket(p)) => self.ingress(p),
                Output::Event(e) => self.emit(PeerEvent::Rtc(Box::new(e))),
                Output::Transmit(tx) => {
                    let bytes = &tx.contents;
                    let priority = self.priority(bytes);
                    if let Some((id, proto, source)) = request {
                        if tx.destination == source
                            && tx.proto == proto
                            && bytes.starts_with(&[1, 1])
                            && StunMessage::parse(bytes).is_ok_and(|m| m.trans_id() == id)
                        {
                            accepted = true;
                        }
                    }
                    self.queue.push(tx, priority, now);
                }
            }
        }
    }
    fn jitter(&mut self, mid: Mid, units: u32) {
        if let Some(&hz) = self.clocks.get(&mid) {
            let millis = (u64::from(units) * 1000 / u64::from(hz)) as u32;
            let snapshot = &mut self.network.snapshot;
            snapshot.jitter_ms = snapshot.jitter_ms.max(millis);
            let (bars, grade) = match millis {
                0..=15 => return,
                16..=30 => (3, NetworkGrade::Good),
                31..=60 => (2, NetworkGrade::Fair),
                _ => (1, NetworkGrade::Poor),
            };
            if snapshot.bars > bars {
                snapshot.bars = bars;
                snapshot.grade = grade
            }
        }
    }
    fn emit(&mut self, event: PeerEvent) {
        if self.events.len() < 1024 {
            self.events.push_back(event)
        } else {
            self.dropped_events += 1
        }
    }
    fn ingress(&mut self, p: RtpPacket) {
        let h = p.header;
        let Some(params) = self
            .rtc
            .codec_config()
            .params()
            .iter()
            .find(|v| v.pt() == h.payload_type || v.red() == Some(h.payload_type))
        else {
            return;
        };
        let Some(codec) = kind(params.spec().codec) else {
            return;
        };
        let pt = *params.pt();
        let Some((mid, rid)) = self
            .rtc
            .direct_api()
            .stream_rx(&h.ssrc)
            .map(|s| (s.mid(), s.rid()))
        else {
            return;
        };
        self.clocks.insert(mid, codec.clock_rate());
        let header = RtpHeaderMeta {
            pt,
            ssrc: *h.ssrc,
            seq_no: *p.seq_no,
            rtp_timestamp: h.timestamp,
            marker: h.marker,
            audio_level: h.ext_vals.audio_level,
            voice_activity: h.ext_vals.voice_activity,
            video_orientation: h.ext_vals.video_orientation.map(|v| v as u8),
            is_presentation: h.ext_vals.video_content_type == Some(1),
        };
        if codec == CodecKind::Opus {
            if !self.recovery.contains_key(&h.ssrc) && self.recovery.len() >= 256 {
                return;
            }
            if pt != *h.payload_type {
                let Some(blocks) = red::unpack(pt, h.timestamp, &p.payload) else {
                    return;
                };
                let count = blocks.len();
                for (i, block) in blocks.into_iter().enumerate() {
                    let Some(seq) = header.seq_no.checked_sub((count - 1 - i) as u64) else {
                        continue;
                    };
                    if !self
                        .recovery
                        .entry(h.ssrc)
                        .or_default()
                        .accept(block.timestamp)
                    {
                        continue;
                    }
                    let meta = if block.primary {
                        header
                    } else {
                        RtpHeaderMeta {
                            pt,
                            ssrc: header.ssrc,
                            seq_no: seq,
                            rtp_timestamp: block.timestamp,
                            ..Default::default()
                        }
                    };
                    self.emit(PeerEvent::Media(Inbound {
                        mid,
                        rid,
                        codec,
                        header: meta,
                        payload: block.payload.into(),
                        recovered: !block.primary,
                        arrival: p.timestamp,
                    }));
                }
                return;
            }
            if !self.recovery.entry(h.ssrc).or_default().accept(h.timestamp) {
                return;
            }
        }
        self.emit(PeerEvent::Media(Inbound {
            mid,
            rid,
            codec,
            header,
            payload: p.payload,
            recovered: false,
            arrival: p.timestamp,
        }));
    }

    pub(crate) fn forward(
        &mut self,
        edge: &ForwardEdge,
        packet: &IngressPacketRef<'_>,
        rewrite: PacketRewrite,
        payload: Arc<[u8]>,
    ) -> SendOutcome {
        let Some(d) = self
            .outputs
            .get_mut(&edge.downlink.out_idx)
            .filter(|d| d.key == edge.downlink)
        else {
            return SendOutcome::PeerMissing;
        };
        if [edge.scope_epoch, packet.scope_epoch, rewrite.scope_epoch]
            .iter()
            .any(|&e| e != d.scope)
        {
            return SendOutcome::ScopeRevoked;
        }
        let b = d.binding;
        if packet.codec != d.codec
            || rewrite.dst_ssrc != b.ssrc
            || edge.dst_ssrc != b.ssrc
            || rewrite.dst_pt != b.pt
            || edge.dst_pt != b.pt
        {
            return SendOutcome::PeerMissing;
        }
        if !self.rtc.is_connected() || payload.is_empty() {
            return SendOutcome::Expired;
        }
        let now = Instant::now();
        let mut direct = self.rtc.direct_api();
        let Some(tx) = direct
            .stream_tx(&b.ssrc.into())
            .filter(|tx| tx.mid() == d.mid && tx.rid() == d.rid && *tx.ssrc() == b.ssrc)
        else {
            self.unbind_slot(edge.downlink.out_idx);
            let _ = self.drain(now, None);
            return SendOutcome::PeerMissing;
        };
        // Bound str0m's internal pre-pacer backlog as well as encrypted
        // datagrams already staged for the socket. Avoid growing stale video.
        if tx.queue_info().is_some_and(|q| {
            q.packet_count() >= crate::scheduler::LIMIT
                || q.byte_size().saturating_add(payload.len()) > crate::scheduler::BYTES
                || q.first_unsent().is_some_and(|at| {
                    now.saturating_duration_since(at) > Duration::from_millis(250)
                })
        }) {
            let _ = self.drain(now, None);
            return SendOutcome::QueueFull;
        }
        let h = packet.header;
        let video = packet.kind.is_video();
        let ticks = if video {
            3000
        } else {
            d.codec.clock_rate() / 50
        };
        let Some((seq, ts)) = d
            .seq
            .map(h.seq_no, h.rtp_timestamp, rewrite.reset_seq_anchor, ticks)
        else {
            let _ = self.drain(now, None);
            return SendOutcome::Expired;
        };
        let ext = ExtensionValues {
            audio_level: b.audio_level.and(h.audio_level),
            voice_activity: b.audio_level.and(h.voice_activity),
            video_orientation: b.orientation.and(h.video_orientation).map(Into::into),
            video_content_type: b.content.map(|_| h.is_presentation as u8),
            ..Default::default()
        };
        let (pt, wire) = if let Some(red) = b.red_pt {
            if rewrite.reset_seq_anchor || h.marker {
                d.previous = None
            }
            let prev = d
                .previous
                .as_ref()
                .filter(|(_, v)| v.len() + payload.len() + 5 <= 1140)
                .map(|(t, v)| (*t, v.as_ref()));
            let Some(bytes) = red::pack(b.pt, ts, &payload, prev) else {
                let _ = self.drain(now, None);
                return SendOutcome::Expired;
            };
            self.network.red_bytes += bytes.len() - payload.len();
            self.network.audio_bytes += bytes.len();
            d.previous = Some((ts, payload));
            (red, Arc::from(bytes))
        } else {
            (b.pt, payload)
        };
        tx.write_rtp(
            RtpWrite::new(pt.into(), seq.into(), ts, now, wire)
                .marker(h.marker)
                .ext_vals(ext)
                .nackable(video),
        );
        let drops = self.queue.dropped;
        if self.drain(now, None).is_err() {
            SendOutcome::PeerMissing
        } else if drops != self.queue.dropped {
            SendOutcome::QueueFull
        } else {
            SendOutcome::Queued
        }
    }
}
impl EgressSink for Peer {
    fn try_send(
        &mut self,
        edge: &ForwardEdge,
        packet: &IngressPacketRef<'_>,
        rewrite: PacketRewrite,
    ) -> SendOutcome {
        self.forward(edge, packet, rewrite, packet.payload.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn media_stats_use_the_remote_endpoint_perspective() {
        let mut net = Network::default();
        let mut stats = str0m::stats::PeerStats {
            bytes_tx: 0,
            bytes_rx: 0,
            peer_bytes_tx: 0,
            peer_bytes_rx: 0,
            timestamp: Instant::now(),
            bwe_tx: Some(Bitrate::kbps(3600)),
            egress_loss_fraction: Some(0.02),
            ingress_loss_fraction: Some(0.01),
            rtt: Some(Duration::from_millis(65)),
            selected_candidate_pair: None,
        };
        net.stats(&stats);
        stats.timestamp += Duration::from_secs(1);
        stats.bytes_tx = 50_000;
        stats.bytes_rx = 25_000;
        net.stats(&stats);
        assert_eq!(net.available_bps, Some(3_600_000));
        let s = net.snapshot;
        assert_eq!((s.bitrate_up_kbps, s.bitrate_down_kbps), (200, 400));
        assert_eq!((s.loss_up_pct, s.loss_down_pct), (1., 2.));
        assert_eq!((s.rtt_ms, s.bars), (65, 3));
    }
}

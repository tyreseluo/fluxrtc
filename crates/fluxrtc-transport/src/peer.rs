//! Single owner of str0m. Mutations end at an Output::Timeout. Never invoke
//! the router from inside poll_output: events and transmits are staged separately.
use crate::{
    invalid, red,
    scheduler::{Grant, Pending},
    Priority, SendQueue,
};
use fluxrtc_proto::{
    CodecKind, DownlinkKey, EgressSink, ForwardEdge, IngressPacketRef, KeyframeDemand,
    NetworkGrade, PacketRewrite, PeerKey, PeerNetworkSnapshot, RtpHeaderMeta, ScopeEpoch,
    SendOutcome, TransportKind, VoiceScope,
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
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
    media::{Direction, ExtensionValues, KeyframeRequestKind, MediaKind, Mid, Rid},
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
    /// Input is an extended u64 from str0m, never a bare 16-bit wire sequence.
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Binding {
    pub ssrc: u32,
    pub pt: u8,
    pub red_pt: Option<u8>,
    pub audio_level: Option<u8>,
    pub orientation: Option<u8>,
    pub content: Option<u8>,
    /// Remote receiver's declared H.264 `level_idc` (e.g. `0x1f` = 3.1, `0x2a` = 4.2, `0x33` = 5.1).
    pub h264_level_idc: Option<u8>,
    /// True when the remote SDP advertised `level-asymmetry-allowed=1` on the negotiated H.264 PT.
    pub h264_level_asymmetry: bool,
}
struct Downlink {
    key: DownlinkKey,
    scope: ScopeEpoch,
    mid: Mid,
    rid: Option<Rid>,
    codec: CodecKind,
    binding: Binding,
    seq: SequenceMapper,
    previous: Option<(u64, u32, Arc<[u8]>)>,
    grant: Grant,
    rtx: Option<u32>,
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

fn signaled_ssrcs(sdp: &str) -> HashSet<u32> {
    let mut ids = HashSet::new();
    for line in sdp.lines() {
        if let Some(id) = line
            .strip_prefix("a=ssrc:")
            .and_then(|v| v.split_ascii_whitespace().next())
            .and_then(|v| v.parse::<u32>().ok())
        {
            ids.insert(id);
        }
        if let Some(group) = line.strip_prefix("a=ssrc-group:") {
            ids.extend(
                group
                    .split_ascii_whitespace()
                    .skip(1)
                    .filter_map(|v| v.parse::<u32>().ok()),
            );
        }
    }
    ids
}

const LOCAL_H264_LEVEL_IDC: u8 = 0x33;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RemoteH264Cap {
    level_idc: u8,
    asymmetry_allowed: bool,
}

fn parse_h264_fmtp(params: &str) -> (u8, u8, u8, u8, bool) {
    // RFC 6184 §8.1 defaults: profile-level-id = 420010, packetization-mode = 0,
    // level-asymmetry-allowed = 0.
    let (mut profile, mut iop, mut level) = (0x42u8, 0x00u8, 0x10u8);
    let mut mode = 0u8;
    let mut asym = false;
    for item in params.split(';') {
        let Some((k, v)) = item.trim().split_once('=') else {
            continue;
        };
        let (k, v) = (k.trim(), v.trim());
        if k.eq_ignore_ascii_case("profile-level-id") && v.len() == 6 {
            if let Ok(raw) = u32::from_str_radix(v, 16) {
                profile = ((raw >> 16) & 0xff) as u8;
                iop = ((raw >> 8) & 0xff) as u8;
                level = (raw & 0xff) as u8;
            }
        } else if k.eq_ignore_ascii_case("packetization-mode") {
            if let Ok(m) = v.parse::<u8>() {
                mode = m;
            }
        } else if k.eq_ignore_ascii_case("level-asymmetry-allowed") {
            asym = v == "1";
        }
    }
    (profile, iop, level, mode, asym)
}

fn is_constrained_baseline_profile(profile: u8, iop: u8) -> bool {
    // Match str0m H264ProfileLevel::PROFILES for ConstrainedBaseline (RFC 6184 Table 5):
    // 0x42 with x1xx0000, 0x4d with 1xxx0000, or 0x58 with 11xx0000.
    (profile == 0x42 && (iop & 0b0100_1111) == 0b0100_0000)
        || (profile == 0x4d && (iop & 0b1000_1111) == 0b1000_0000)
        || (profile == 0x58 && (iop & 0b1100_1111) == 0b1100_0000)
}

/// Extract per-(MID, PT) remote Constrained Baseline mode-1 H.264 capability from SDP.
fn parse_remote_h264_caps(sdp: &str) -> (HashSet<Mid>, HashMap<(Mid, u8), RemoteH264Cap>) {
    let mut video_mids = HashSet::new();
    let mut out = HashMap::new();
    let mut in_video = false;
    let mut mid: Option<Mid> = None;
    let mut m_pts: Vec<u8> = Vec::new();
    let mut h264_pts: HashSet<u8> = HashSet::new();
    let mut fmtps: HashMap<u8, String> = HashMap::new();
    let flush = |video_mids: &mut HashSet<Mid>,
                 out: &mut HashMap<(Mid, u8), RemoteH264Cap>,
                 in_video: bool,
                 mid: Option<Mid>,
                 m_pts: &[u8],
                 h264_pts: &HashSet<u8>,
                 fmtps: &HashMap<u8, String>| {
        if !in_video {
            return;
        }
        let Some(mid) = mid else { return };
        video_mids.insert(mid);
        for &pt in m_pts {
            if !h264_pts.contains(&pt) {
                continue;
            }
            let raw = fmtps.get(&pt).map(String::as_str).unwrap_or("");
            let (profile, iop, level_idc, mode, asymmetry_allowed) = parse_h264_fmtp(raw);
            if !is_constrained_baseline_profile(profile, iop) || mode != 1 {
                continue;
            }
            out.insert(
                (mid, pt),
                RemoteH264Cap {
                    level_idc,
                    asymmetry_allowed,
                },
            );
        }
    };
    for line in sdp.lines() {
        let trimmed = line.trim_end_matches('\r');
        if let Some(rest) = trimmed.strip_prefix("m=") {
            flush(
                &mut video_mids,
                &mut out,
                in_video,
                mid.take(),
                &m_pts,
                &h264_pts,
                &fmtps,
            );
            m_pts.clear();
            h264_pts.clear();
            fmtps.clear();
            in_video = rest.starts_with("video ");
            if in_video {
                m_pts.extend(
                    rest.split_ascii_whitespace()
                        .skip(3)
                        .filter_map(|t| t.parse::<u8>().ok()),
                );
            }
        } else if in_video {
            if let Some(m) = trimmed.strip_prefix("a=mid:") {
                mid = Some(Mid::from(m.trim()));
            } else if let Some(r) = trimmed.strip_prefix("a=rtpmap:") {
                let mut parts = r.split_ascii_whitespace();
                if let (Some(pt_s), Some(enc)) = (parts.next(), parts.next()) {
                    if let Ok(pt) = pt_s.parse::<u8>() {
                        if enc
                            .split('/')
                            .next()
                            .is_some_and(|name| name.eq_ignore_ascii_case("H264"))
                        {
                            h264_pts.insert(pt);
                        }
                    }
                }
            } else if let Some(f) = trimmed.strip_prefix("a=fmtp:") {
                if let Some((pt_s, params)) = f.split_once(char::is_whitespace) {
                    if let Ok(pt) = pt_s.parse::<u8>() {
                        fmtps.insert(pt, params.trim().to_owned());
                    }
                }
            }
        }
    }
    flush(
        &mut video_mids,
        &mut out,
        in_video,
        mid,
        &m_pts,
        &h264_pts,
        &fmtps,
    );
    (video_mids, out)
}

/// str0m 0.26 does not narrow H.264 answer levels when `level-asymmetry-allowed`
/// is omitted or 0 (RFC 6184 §8.2.2). Narrow each answered `(MID, PT)` fmtp line.
fn narrow_symmetric_h264_answer(answer: &str, caps: &HashMap<(Mid, u8), RemoteH264Cap>) -> String {
    if !caps.values().any(|c| !c.asymmetry_allowed) {
        return answer.to_owned();
    }
    let crlf = answer.contains("\r\n");
    let sep = if crlf { "\r\n" } else { "\n" };
    let mut sections: Vec<Vec<String>> = Vec::new();
    for line in answer.lines() {
        let clean = line.trim_end_matches('\r').to_owned();
        if clean.starts_with("m=") || sections.is_empty() {
            sections.push(vec![clean]);
        } else if let Some(last) = sections.last_mut() {
            last.push(clean);
        }
    }
    for sec in &mut sections {
        if !sec.first().is_some_and(|l| l.starts_with("m=video ")) {
            continue;
        }
        let Some(mid) = sec
            .iter()
            .find_map(|l| l.strip_prefix("a=mid:"))
            .map(|m| Mid::from(m.trim()))
        else {
            continue;
        };
        let h264_pts: HashSet<u8> = sec
            .iter()
            .filter_map(|l| l.strip_prefix("a=rtpmap:"))
            .filter_map(|r| {
                let mut p = r.split_ascii_whitespace();
                let pt = p.next()?.parse::<u8>().ok()?;
                let name = p.next()?.split('/').next()?;
                name.eq_ignore_ascii_case("H264").then_some(pt)
            })
            .collect();
        for line in sec.iter_mut() {
            let Some(rest) = line.strip_prefix("a=fmtp:") else {
                continue;
            };
            let Some((pt_s, params)) = rest.split_once(char::is_whitespace) else {
                continue;
            };
            let Ok(pt) = pt_s.parse::<u8>() else {
                continue;
            };
            if !h264_pts.contains(&pt) {
                continue;
            }
            let Some(cap) = caps
                .get(&(mid, pt))
                .copied()
                .filter(|c| !c.asymmetry_allowed)
            else {
                continue;
            };
            let negotiated = cap.level_idc.min(LOCAL_H264_LEVEL_IDC);
            let (profile, iop, _, mode, _) = parse_h264_fmtp(params);
            if is_constrained_baseline_profile(profile, iop) && mode == 1 {
                let kept: Vec<String> = params
                    .split(';')
                    .map(str::trim)
                    .filter(|item| !item.is_empty())
                    .filter_map(|item| {
                        let (k, _) = item.split_once('=').unwrap_or((item, ""));
                        let k = k.trim();
                        if k.eq_ignore_ascii_case("level-asymmetry-allowed") {
                            None
                        } else if k.eq_ignore_ascii_case("profile-level-id") {
                            Some(format!(
                                "profile-level-id={profile:02x}{iop:02x}{negotiated:02x}"
                            ))
                        } else {
                            Some(item.to_owned())
                        }
                    })
                    .collect();
                *line = format!("a=fmtp:{pt} {}", kept.join(";"));
            }
        }
    }
    let mut out = sections.into_iter().flatten().collect::<Vec<_>>().join(sep);
    if answer.ends_with('\n') {
        out.push_str(sep);
    }
    out
}

pub(crate) type Check = (TransId, bool);

pub struct Peer {
    key: PeerKey,
    rtc: Rtc,
    pending: Option<SdpPendingOffer>,
    outputs: Vec<Option<Downlink>>,
    grants: HashMap<u32, Grant>,
    reserved: HashSet<u32>,
    offered: HashSet<u32>,
    negotiated: Vec<(Mid, Option<Rid>)>,
    // Receipt for the current write. Deferred pacer admissions are Queued.
    receipt: Option<(u32, u16, SendOutcome)>,
    // Keep sequence continuity when the same SSRC survives renegotiation.
    saved: HashMap<u32, SequenceMapper>,
    // str0m resets send queues per MID, including all associated RIDs.
    pending_tx_flush: HashSet<Mid>,
    events: VecDeque<PeerEvent>,
    queue: SendQueue,
    deadline: Instant,
    network: Network,
    recovery: HashMap<Ssrc, red::Recovery>,
    audio_pt: [bool; 128],
    clocks: HashMap<Mid, u32>,
    remote_h264: HashMap<(Mid, u8), RemoteH264Cap>,
    pub dropped_events: u64,
}
impl Drop for Peer {
    fn drop(&mut self) {
        for grant in self.grants.values() {
            grant.revoke()
        }
    }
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
            .enable_raw_packets(cfg!(test))
            .enable_bwe(Some(Bitrate::kbps(8000)))
            .set_stats_interval(Some(second))
            .set_rtcp_report_interval_audio(second)
            .set_rtcp_report_interval_video(second)
            .clear_codecs()
            .enable_opus(true, opus_red)
            .enable_g722(true, false)
            .enable_pcmu(true, false)
            .enable_pcma(true, false);
        // Register Constrained Baseline H.264 Level 5.1 (2K/1440p60 & 4K30, level-asymmetry-allowed=1)
        // on non-colliding PTs 108/109 (avoiding Opus PT 111) before VP8 so mixed native
        // and browser rooms negotiate zero-transcode hardware H.264 up to 2K60 without
        // cross-profile Baseline -> Constrained-Baseline mislabeling.
        builder
            .codec_config()
            .add_h264(108.into(), Some(109.into()), true, 0x42e033);
        let builder = builder.enable_vp8(true);
        let mut peer = Self {
            key,
            rtc: builder.build(now),
            pending: None,
            outputs: Vec::new(),
            grants: HashMap::new(),
            reserved: HashSet::new(),
            offered: HashSet::new(),
            negotiated: Vec::new(),
            receipt: None,
            saved: HashMap::new(),
            pending_tx_flush: HashSet::new(),
            events: VecDeque::new(),
            queue: SendQueue::default(),
            deadline: now,
            network: Network::default(),
            recovery: HashMap::new(),
            audio_pt: [false; 128],
            clocks: HashMap::new(),
            remote_h264: HashMap::new(),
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
    /// Ask a publisher for a keyframe. Returns false if this encoding has
    /// no receive stream yet. The caller drives the usual transmit loop.
    pub fn request_keyframe(
        &mut self,
        mid: Mid,
        rid: Option<Rid>,
        kind: KeyframeDemand,
    ) -> io::Result<bool> {
        let mut api = self.rtc.direct_api();
        let Some(stream) = api.stream_rx_by_mid(mid, rid) else {
            return Ok(false);
        };
        stream.request_keyframe(match kind {
            KeyframeDemand::Pli => KeyframeRequestKind::Pli,
            KeyframeDemand::Fir => KeyframeRequestKind::Fir,
        });
        self.drain(Instant::now(), None)?;
        Ok(true)
    }
    pub fn connected(&self) -> bool {
        self.rtc.is_connected()
    }
    pub fn event(&mut self) -> Option<PeerEvent> {
        self.events.pop_front()
    }
    pub(crate) fn queue_empty(&self) -> bool {
        self.queue.is_empty()
    }
    pub(crate) fn has_pending(&self) -> bool {
        !self.queue.is_empty() || !self.events.is_empty()
    }
    pub fn dropped_transmits(&self) -> u64 {
        self.queue.dropped
    }
    pub(crate) fn next_pending(&mut self, now: Instant) -> Option<Pending> {
        self.queue.next(now)
    }
    /// Immediate handoff to a caller-owned socket. Do not buffer the returned
    /// datagram externally. Use Mux for revocable, backpressured network I/O.
    pub fn transmit(&mut self, now: Instant) -> Option<str0m::net::Transmit> {
        self.queue.pop(now)
    }
    pub fn add_host(&mut self, addr: SocketAddr, tcp: bool) -> io::Result<()> {
        if tcp {
            return self.add_tcp_host(addr, TcpType::Passive);
        }
        self.rtc
            .add_local_candidate(Candidate::host(addr, "udp").map_err(invalid)?);
        self.drain(Instant::now(), None).map(|_| ())
    }

    pub(crate) fn add_tcp_host(&mut self, addr: SocketAddr, role: TcpType) -> io::Result<()> {
        let candidate = Candidate::builder()
            .tcp()
            .host(addr)
            .tcptype(role)
            .build()
            .map_err(invalid)?;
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
        let sdp = sdp.to_sdp_string();
        self.offered = signaled_ssrcs(&sdp);
        Ok((mid, sdp))
    }
    #[cfg(test)]
    pub(crate) fn direction_offer(&mut self, mid: Mid, dir: Direction) -> String {
        let mut edit = self.rtc.sdp_api();
        edit.set_direction(mid, dir);
        let (offer, pending) = edit.apply().unwrap();
        self.drain(Instant::now(), None).unwrap();
        self.pending = Some(pending);
        let sdp = offer.to_sdp_string();
        self.offered = signaled_ssrcs(&sdp);
        sdp
    }
    fn update_remote_h264(
        &mut self,
        video_mids: &HashSet<Mid>,
        caps: HashMap<(Mid, u8), RemoteH264Cap>,
    ) {
        self.remote_h264
            .retain(|(mid, _), _| !video_mids.contains(mid));
        self.remote_h264.extend(caps);
        self.remote_h264
            .retain(|(mid, _), _| self.rtc.media(*mid).is_some_and(|m| !m.stopped()));
    }
    pub fn answer(&mut self, sdp: &str) -> io::Result<String> {
        if self.pending.is_some() {
            return Err(invalid("pending offer"));
        }
        let (video_mids, remote_caps) = parse_remote_h264_caps(sdp);
        let offer = SdpOffer::from_sdp_string(sdp).map_err(invalid)?;
        let answer = self.rtc.sdp_api().accept_offer(offer);
        self.drain(Instant::now(), None)?;
        let answer = answer.map_err(|e| self.failed_sdp(e))?.to_sdp_string();
        let answer = narrow_symmetric_h264_answer(&answer, &remote_caps);
        self.update_remote_h264(&video_mids, remote_caps);
        self.reserved = signaled_ssrcs(&answer);
        self.reserved.extend(signaled_ssrcs(sdp));
        self.renegotiated(&answer)?;
        Ok(answer)
    }
    pub fn accept(&mut self, sdp: &str) -> io::Result<()> {
        let (video_mids, remote_caps) = parse_remote_h264_caps(sdp);
        let answer = SdpAnswer::from_sdp_string(sdp).map_err(invalid)?;
        let pending = self.pending.take().ok_or_else(|| invalid("no offer"))?;
        let result = self.rtc.sdp_api().accept_answer(pending, answer);
        self.drain(Instant::now(), None)?;
        result.map_err(|e| self.failed_sdp(e))?;
        self.update_remote_h264(&video_mids, remote_caps);
        self.reserved = std::mem::take(&mut self.offered);
        self.reserved.extend(signaled_ssrcs(sdp));
        self.renegotiated(sdp)
    }
    fn failed_sdp(&mut self, err: impl ToString) -> io::Error {
        // apply may have partially changed str0m. Fail closed, retaining
        // sequence state for inspection rather than reusing a half-applied SDP.
        for grant in self.grants.values() {
            grant.revoke()
        }
        self.queue.purge();
        self.rtc.disconnect();
        let _ = self.drain(Instant::now(), None);
        invalid(err)
    }
    fn renegotiated(&mut self, answer: &str) -> io::Result<()> {
        // Also retain the negotiated stream identities for RTX learned later
        // through MID/RID extensions (no signaled FID group).
        self.negotiated.clear();
        for mid in answer
            .lines()
            .filter_map(|l| l.strip_prefix("a=mid:"))
            .map(Mid::from)
        {
            let Some(media) = self.rtc.media(mid) else {
                continue;
            };
            self.negotiated.push((mid, None));
            for ids in [media.rids_tx(), media.rids_rx()] {
                if let str0m::media::Rids::Specific(ids) = ids {
                    self.negotiated
                        .extend(ids.iter().map(|&rid| (mid, Some(rid))));
                }
            }
        }
        self.clocks.clear();
        for i in 0..self.outputs.len() {
            self.unbind_slot(i as u16)?;
        }
        self.pending_tx_flush
            .retain(|&mid| self.rtc.media(mid).is_some_and(|m| !m.stopped()));
        self.saved
            .retain(|ssrc, _| self.rtc.direct_api().stream_tx(&(*ssrc).into()).is_some());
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

    /// Inspect the remote's first supported codec without allocating a slot
    /// or changing grants. The mutable borrow is required by str0m's lookup.
    /// For a known publisher codec, use [Self::preview_binding_for].
    pub fn preview_binding(&mut self, mid: Mid, rid: Option<Rid>) -> io::Result<Binding> {
        self.resolve_binding(mid, rid, None).map(|(b, _)| b)
    }

    /// Obtain the destination PT and SSRC for Router::subscribe. Call
    /// [Self::bind] with the returned key, and preview again after any SDP change.
    pub fn preview_binding_for(
        &mut self,
        mid: Mid,
        rid: Option<Rid>,
        codec: CodecKind,
    ) -> io::Result<Binding> {
        self.resolve_binding(mid, rid, Some(codec)).map(|(b, _)| b)
    }

    fn resolve_binding(
        &mut self,
        mid: Mid,
        rid: Option<Rid>,
        codec: Option<CodecKind>,
    ) -> io::Result<(Binding, Option<u32>)> {
        let media = self
            .rtc
            .media(mid)
            .filter(|m| !m.disabled() && m.direction().is_sending())
            .ok_or_else(|| invalid("inactive media"))?;
        let codecs = self.rtc.codec_config().params();
        let params = media
            .remote_pts()
            .iter()
            .find_map(|&pt| {
                codecs.iter().find(|p| {
                    p.pt() == pt
                        && kind(p.spec().codec)
                            .is_some_and(|k| codec.is_none_or(|wanted| wanted == k))
                })
            })
            .ok_or_else(|| invalid("codec not negotiated"))?;
        let ext = media.remote_extmap();
        let negotiated_pt = *params.pt();
        let h264_cap = (kind(params.spec().codec) == Some(CodecKind::H264))
            .then(|| self.remote_h264.get(&(mid, negotiated_pt)).copied())
            .flatten();
        let mut binding = Binding {
            ssrc: 0,
            pt: negotiated_pt,
            red_pt: params.red().map(|p| *p),
            audio_level: ext.id_of(Extension::AudioLevel),
            orientation: ext.id_of(Extension::VideoOrientation),
            content: ext.id_of(Extension::VideoContentType),
            h264_level_idc: h264_cap.map(|c| {
                if c.asymmetry_allowed {
                    c.level_idc
                } else {
                    c.level_idc.min(LOCAL_H264_LEVEL_IDC)
                }
            }),
            h264_level_asymmetry: h264_cap.is_some_and(|c| c.asymmetry_allowed),
        };
        let ids = self
            .rtc
            .direct_api()
            .stream_tx_by_mid(mid, rid)
            .filter(|tx| tx.rid() == rid)
            .map(|tx| (*tx.ssrc(), tx.rtx().map(|r| *r)));
        self.drain(Instant::now(), None)?;
        let (ssrc, rtx) = ids.ok_or_else(|| invalid("no negotiated SSRC"))?;
        binding.ssrc = ssrc;
        Ok((binding, rtx))
    }

    /// Bind after subscription using the same codec and negotiation as the preview.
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
        let (binding, rtx) = self.resolve_binding(mid, rid, Some(codec))?;
        let ssrc = binding.ssrc;
        if self
            .outputs
            .iter()
            .flatten()
            .any(|d| d.key.out_idx != key.out_idx && d.binding.ssrc == ssrc)
        {
            return Err(invalid("SSRC already bound"));
        }
        self.unbind_slot(key.out_idx)?;
        // Remote SDP can pause a sender without resetting its RTX cache.
        // Flush before publishing either the primary or RTX grant.
        if self.pending_tx_flush.contains(&mid) {
            self.flush_tx(mid)?;
        }
        let seq = self.saved.remove(&ssrc).unwrap_or_default();
        self.clocks.insert(mid, codec.clock_rate());
        let grant = Grant::new();
        self.grants.insert(ssrc, grant.clone());
        if let Some(r) = rtx {
            self.grants.insert(r, grant.clone());
        }
        let index = usize::from(key.out_idx);
        if self.outputs.len() <= index {
            self.outputs.resize_with(index + 1, || None);
        }
        self.outputs[index] = Some(Downlink {
            key,
            scope,
            mid,
            rid,
            codec,
            binding,
            seq,
            previous: None,
            grant,
            rtx,
        });
        Ok(binding)
    }
    fn unbind_slot(&mut self, slot: u16) -> io::Result<()> {
        let Some(d) = self
            .outputs
            .get_mut(usize::from(slot))
            .and_then(Option::take)
        else {
            return Ok(());
        };
        d.grant.revoke();
        let id = d.binding.ssrc;
        self.grants.remove(&id);
        if let Some(r) = d.rtx {
            self.grants.remove(&r);
        }
        self.queue.purge();
        let written = d.seq.highest != 0;
        self.saved.insert(id, d.seq);
        if !written {
            return Ok(());
        }
        self.pending_tx_flush.insert(d.mid);
        if self
            .rtc
            .media(d.mid)
            .is_some_and(|m| m.direction().is_sending())
        {
            self.flush_tx(d.mid)?;
        }
        Ok(())
    }

    fn flush_tx(&mut self, mid: Mid) -> io::Result<()> {
        let dir = self
            .rtc
            .media(mid)
            .map(|m| m.direction())
            .filter(|dir| dir.is_sending())
            .ok_or_else(|| invalid("inactive media"))?;
        // Disabling send in str0m 0.26 synchronously clears the MID's pacer,
        // pending resends and RTX history but preserves StreamTx.seq_no_rtx.
        // Restore the direction in the same local edit without pausing RX.
        let paused = if dir.is_receiving() {
            Direction::RecvOnly
        } else {
            Direction::Inactive
        };
        {
            let mut edit = self.rtc.sdp_api();
            edit.set_direction(mid, paused);
            edit.set_direction(mid, dir);
        }
        let before = self.events.len();
        self.drain(Instant::now(), None)?;
        // Suppress only the no-op MediaChanged generated by the local edit.
        if let Some(offset) = self.events.iter().skip(before).position(|event| {
            let PeerEvent::Rtc(e) = event else {
                return false;
            };
            matches!(e.as_ref(), Event::MediaChanged(m) if m.mid == mid && m.direction == dir)
        }) {
            self.events.remove(before + offset);
        }
        self.pending_tx_flush.remove(&mid);
        Ok(())
    }
    pub fn unbind(&mut self, key: DownlinkKey) {
        if self
            .outputs
            .get(usize::from(key.out_idx))
            .and_then(Option::as_ref)
            .is_some_and(|d| d.key == key)
            && self.unbind_slot(key.out_idx).is_err()
        {
            self.rtc.disconnect();
            let _ = self.drain(Instant::now(), None);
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
            .get(usize::from(key.out_idx))
            .and_then(Option::as_ref)
            .filter(|d| d.key == key)
            .ok_or_else(|| invalid("unknown slot"))?;
        let (old, mid, rid, codec, scope) = (d.binding.ssrc, d.mid, d.rid, d.codec, d.scope);
        if ssrc == 0
            || rtx == Some(ssrc)
            || rtx == Some(0)
            || [Some(ssrc), rtx].into_iter().flatten().any(|v| {
                self.reserved.contains(&v)
                    || self.offered.contains(&v)
                    || self.grants.contains_key(&v)
            })
        {
            return Err(invalid("invalid SSRC"));
        }
        // str0m 0.26 reset_stream_tx changes the value without rekeying its map.
        let mut api = self.rtc.direct_api();
        let candidates = [Some(ssrc), rtx];
        let collides = |id: Ssrc| candidates.contains(&Some(*id));
        let exists =
            candidates.into_iter().flatten().any(|id| {
                api.stream_tx(&id.into()).is_some() || api.stream_rx(&id.into()).is_some()
            }) || self.negotiated.iter().any(|&(mid, rid)| {
                api.stream_tx_by_mid(mid, rid)
                    .and_then(|tx| tx.rtx())
                    .is_some_and(collides)
                    || api
                        .stream_rx_by_mid(mid, rid)
                        .and_then(|rx| rx.rtx())
                        .is_some_and(collides)
            });
        self.drain(Instant::now(), None)?;
        if exists {
            return Err(invalid("SSRC already in use"));
        }
        self.unbind_slot(key.out_idx)?;
        self.saved.remove(&old);
        self.reserved.insert(ssrc);
        self.reserved.extend(rtx);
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
        self.receive_routed(now, proto, source, destination, bytes, check)
    }
    pub(crate) fn receive_routed(
        &mut self,
        now: Instant,
        proto: Protocol,
        source: SocketAddr,
        destination: SocketAddr,
        bytes: &[u8],
        check: Option<Check>,
    ) -> io::Result<Option<bool>> {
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
                    if priority == Priority::Control {
                        self.queue.push(tx, priority, now);
                    } else if bytes.len() >= 12 {
                        // The fixed RTP header is readable on SRTP. Attribute
                        // delayed pacer and RTX outputs by wire SSRC, not by
                        // whichever input happened to drive poll_output.
                        let ssrc = u32::from_be_bytes(bytes[8..12].try_into().unwrap());
                        let seq = u16::from_be_bytes([bytes[2], bytes[3]]);
                        // str0m uses the reserved SSRC 0 for pure BWE padding.
                        if ssrc == 0 && bytes[0] & 0x20 != 0 {
                            self.queue.push(tx, priority, now);
                            continue;
                        }
                        let Some(grant) = self.grants.get(&ssrc) else {
                            continue;
                        };
                        let outcome = self.queue.admit(tx, priority, now, Some(grant.clone()));
                        if let Some((id, n, status)) = &mut self.receipt {
                            if *id == ssrc && *n == seq {
                                *status = outcome;
                            }
                        }
                    }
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
                let history = self.recovery.entry(h.ssrc).or_default();
                if !history.record(header.seq_no, h.timestamp) {
                    return;
                }
                for block in blocks.iter() {
                    let seq = if block.primary {
                        header.seq_no
                    } else {
                        let Some(seq) = self
                            .recovery
                            .get_mut(&h.ssrc)
                            .unwrap()
                            .repair(header.seq_no, block.timestamp)
                        else {
                            continue;
                        };
                        seq
                    };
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
            if !self
                .recovery
                .entry(h.ssrc)
                .or_default()
                .record(header.seq_no, h.timestamp)
            {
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
            .get_mut(usize::from(edge.downlink.out_idx))
            .and_then(Option::as_mut)
            .filter(|d| d.key == edge.downlink)
        else {
            return SendOutcome::PeerMissing;
        };
        if matches!(packet.scope, VoiceScope::Whisper{scope_epoch,..} | VoiceScope::EarPiece{scope_epoch,..} if *scope_epoch!=d.scope)
            || [edge.scope_epoch, packet.scope_epoch, rewrite.scope_epoch]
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
            let _ = self.drain(now, None);
            let _ = self.unbind_slot(edge.downlink.out_idx);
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
            if rewrite.reset_seq_anchor || (h.marker && seq == d.seq.highest) {
                d.previous = None
            }
            let prev = d
                .previous
                .as_ref()
                .filter(|(n, _, v)| {
                    n.checked_add(1) == Some(seq) && v.len() + payload.len() + 5 <= 1140
                })
                .map(|(_, t, v)| (*t, v.as_ref()));
            let Some(bytes) = red::pack(b.pt, ts, &payload, prev) else {
                let _ = self.drain(now, None);
                return SendOutcome::Expired;
            };
            self.network.red_bytes += bytes.len() - payload.len();
            self.network.audio_bytes += bytes.len();
            if seq == d.seq.highest {
                d.previous = Some((seq, ts, payload));
            }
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
        self.receipt = Some((b.ssrc, seq as u16, SendOutcome::Queued));
        let result = self.drain(now, None);
        let (_, _, outcome) = self.receipt.take().unwrap();
        if result.is_err() {
            SendOutcome::PeerMissing
        } else {
            outcome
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

    #[test]
    fn encrypted_audio_receipt_is_independent_of_other_evictions() {
        use crate::tests::{address, connected_pair, edge, forward_scoped};
        use str0m::net::Transmit;
        let (mut peer, _remote, mid) = connected_pair(false);
        let (e, r, _) = edge(&mut peer, mid);
        for (priority, i, expected) in [
            (Priority::Video, 1, SendOutcome::Queued),
            (Priority::Control, 2, SendOutcome::QueueFull),
        ] {
            let now = Instant::now();
            peer.queue = SendQueue::default();
            for _ in 0..crate::scheduler::LIMIT {
                let tx = Transmit {
                    proto: Protocol::Udp,
                    source: address(1),
                    destination: address(2),
                    contents: vec![0; 32].into(),
                };
                assert_eq!(peer.queue.push(tx, priority, now), SendOutcome::Queued);
            }
            assert_eq!(
                forward_scoped(&mut peer, &e, r, i, &VoiceScope::Public),
                expected
            );
            assert!(peer.dropped_transmits() > 0);
        }
    }

    #[test]
    fn bundle_pts_unique_and_h264_42e033_negotiates_with_42e01f_and_42e02a_without_cross_profile_leak(
    ) {
        use str0m::media::{Direction, MediaKind};
        let now = Instant::now();
        let peer = Peer::new(PeerKey::new(1, 1), true, true, now).unwrap();
        let mut seen = HashSet::new();
        for p in peer.rtc.codec_config().params() {
            assert!(seen.insert(*p.pt()), "duplicate primary PT {}", *p.pt());
            if let Some(rtx) = p.resend() {
                assert!(seen.insert(*rtx), "duplicate RTX PT {}", *rtx);
            }
            if let Some(red) = p.red() {
                assert!(seen.insert(*red), "duplicate RED PT {}", *red);
            }
        }
        // Verify BUNDLE PT uniqueness and apt mapping in both audio-first and video-first offers.
        for audio_first in [true, false] {
            let mut offerer = Peer::new(PeerKey::new(2, 1), false, true, now).unwrap();
            let mut change = offerer.rtc.sdp_api();
            if audio_first {
                change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
                change.add_media(MediaKind::Video, Direction::SendRecv, None, None, None);
            } else {
                change.add_media(MediaKind::Video, Direction::SendRecv, None, None, None);
                change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
            }
            let (offer, _) = change.apply().unwrap();
            let sdp = offer.to_sdp_string();
            assert!(sdp.contains("a=rtpmap:108 H264/90000"));
            assert!(sdp.contains("a=rtpmap:109 rtx/90000"));
            assert!(sdp.contains("a=fmtp:109 apt=108"));
            assert!(sdp.contains("profile-level-id=42e033"));
            let mut rtpmap_pts = HashSet::new();
            for line in sdp.lines() {
                if let Some(rest) = line.strip_prefix("a=rtpmap:") {
                    let pt: u8 = rest
                        .split_ascii_whitespace()
                        .next()
                        .unwrap()
                        .parse()
                        .unwrap();
                    assert!(
                        rtpmap_pts.insert(pt),
                        "duplicate SDP rtpmap PT {pt} in:\n{sdp}"
                    );
                }
            }
        }
        // Endpoints offering Constrained Baseline Level 3.1 (0x42e01f) or Level 4.2 (0x42e02a)
        // negotiate H.264 cleanly with Peer (0x42e033) via level-asymmetry-allowed=1.
        let build_rtc = |profile: u32, pt: u8, rtx: u8, with_vp8: bool| {
            #[cfg(feature = "hw-crypto")]
            let provider = str0m::crypto::from_feature_flags();
            #[cfg(all(not(feature = "hw-crypto"), feature = "pure-rust"))]
            let provider = rind_str0m::default_provider();
            let mut b = Rtc::builder()
                .set_crypto_provider(Arc::new(provider))
                .clear_codecs()
                .enable_vp8(with_vp8);
            b.codec_config()
                .add_h264(pt.into(), Some(rtx.into()), true, profile);
            b.build(now)
        };
        for (idx, profile) in [(4, 0x42e01f), (5, 0x42e02a)] {
            let mut browser_cb = build_rtc(profile, 102, 103, true);
            let mut change = browser_cb.sdp_api();
            let mid_cb = change.add_media(
                MediaKind::Video,
                Direction::SendRecv,
                Some("cam".into()),
                None,
                None,
            );
            let (offer_cb, pending_cb) = change.apply().unwrap();
            let mut sfu_cb = Peer::new(PeerKey::new(idx, 1), true, true, now).unwrap();
            let answer_cb = sfu_cb.answer(&offer_cb.to_sdp_string()).unwrap();
            browser_cb
                .sdp_api()
                .accept_answer(pending_cb, SdpAnswer::from_sdp_string(&answer_cb).unwrap())
                .unwrap();
            let binding = sfu_cb
                .preview_binding_for(mid_cb, None, CodecKind::H264)
                .unwrap();
            assert_eq!(binding.h264_level_idc, Some((profile & 0xff) as u8));
            assert!(binding.h264_level_asymmetry);
            assert!(answer_cb.contains("profile-level-id=42e033"));
        }

        // Strict symmetric RFC 6184 §8.2.2 offer (no level-asymmetry-allowed or =0)
        // narrows the SDP answer level to min(local, remote) and marks asymmetry=false.
        for suffix in ["", ";level-asymmetry-allowed=0"] {
            let mut sym_peer = build_rtc(0x42e01f, 102, 103, false);
            let mut change = sym_peer.sdp_api();
            let mid_sym = change.add_media(
                MediaKind::Video,
                Direction::SendRecv,
                Some("cam".into()),
                None,
                None,
            );
            let (offer_sym, _) = change.apply().unwrap();
            let offer_sdp = offer_sym
                .to_sdp_string()
                .replace(";level-asymmetry-allowed=1", suffix)
                .replace("level-asymmetry-allowed=1;", "");
            let mut sfu_sym = Peer::new(PeerKey::new(9, 1), true, true, now).unwrap();
            let answer_sym = sfu_sym.answer(&offer_sdp).unwrap();
            assert!(
                answer_sym.contains("profile-level-id=42e01f"),
                "expected narrowed 42e01f in:\n{answer_sym}"
            );
            assert!(
                !answer_sym.contains("level-asymmetry-allowed=1"),
                "unexpected asymmetry=1 in:\n{answer_sym}"
            );
            let binding = sfu_sym
                .preview_binding_for(mid_sym, None, CodecKind::H264)
                .unwrap();
            assert_eq!(binding.h264_level_idc, Some(0x1f));
            assert!(!binding.h264_level_asymmetry);
        }

        // Tied-distance PTs (PT 102 = 42e034 asym=1 vs PT 104 = 42e032 asym=0, both 1 ordinal step
        // from Level 5.1 0x33) must use str0m's exact chosen PT (104), narrowing 104 symmetrically.
        let mut tied = {
            #[cfg(feature = "hw-crypto")]
            let provider = str0m::crypto::from_feature_flags();
            #[cfg(all(not(feature = "hw-crypto"), feature = "pure-rust"))]
            let provider = rind_str0m::default_provider();
            let mut b = Rtc::builder()
                .set_crypto_provider(Arc::new(provider))
                .clear_codecs();
            b.codec_config()
                .add_h264(102.into(), Some(103.into()), true, 0x42e034);
            b.codec_config()
                .add_h264(104.into(), Some(105.into()), true, 0x42e032);
            b.build(now)
        };
        let mut change = tied.sdp_api();
        let mid_tied = change.add_media(
            MediaKind::Video,
            Direction::SendRecv,
            Some("cam".into()),
            None,
            None,
        );
        let (offer_tied, _) = change.apply().unwrap();
        let tied_sdp = offer_tied.to_sdp_string().replace(
            "a=fmtp:104 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e032",
            "a=fmtp:104 level-asymmetry-allowed=0;packetization-mode=1;profile-level-id=42e032",
        );
        let mut sfu_tied = Peer::new(PeerKey::new(10, 1), true, true, now).unwrap();
        let ans_tied = sfu_tied.answer(&tied_sdp).unwrap();
        let binding_tied = sfu_tied
            .preview_binding_for(mid_tied, None, CodecKind::H264)
            .unwrap();
        assert_eq!(binding_tied.pt, 104);
        assert_eq!(binding_tied.h264_level_idc, Some(0x32));
        assert!(!binding_tied.h264_level_asymmetry);
        assert!(
            ans_tied.contains("a=fmtp:104 packetization-mode=1;profile-level-id=42e032"),
            "expected narrowed PT 104 in:\n{ans_tied}"
        );

        // Locked PT 102 (42e01f symmetric) followed by a reoffer adding PT 104 (42e033 asym=1)
        // must keep PT 102's symmetric 0x1f capability rather than borrowing PT 104's cap.
        let mut reoffer_peer = build_rtc(0x42e01f, 102, 103, false);
        let mut change = reoffer_peer.sdp_api();
        let mid_lock = change.add_media(
            MediaKind::Video,
            Direction::SendRecv,
            Some("cam".into()),
            None,
            None,
        );
        let (offer1, pending1) = change.apply().unwrap();
        let offer1_sdp = offer1
            .to_sdp_string()
            .replace("level-asymmetry-allowed=1;", "")
            .replace(";level-asymmetry-allowed=1", "");
        let mut sfu_lock = Peer::new(PeerKey::new(11, 1), true, true, now).unwrap();
        let ans1 = sfu_lock.answer(&offer1_sdp).unwrap();
        reoffer_peer
            .sdp_api()
            .accept_answer(pending1, SdpAnswer::from_sdp_string(&ans1).unwrap())
            .unwrap();
        let mut change2 = reoffer_peer.sdp_api();
        change2.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
        let (offer2, _) = change2.apply().unwrap();
        let offer2_sdp = offer2
            .to_sdp_string()
            .replace("level-asymmetry-allowed=1;", "")
            .replace(";level-asymmetry-allowed=1", "")
            .replace(
                "m=video 9 UDP/TLS/RTP/SAVPF 102 103",
                "m=video 9 UDP/TLS/RTP/SAVPF 102 103 104",
            )
            .replace(
                "a=fmtp:103 apt=102",
                "a=fmtp:103 apt=102\r\na=rtpmap:104 H264/90000\r\na=fmtp:104 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e033",
            );
        let ans2 = sfu_lock.answer(&offer2_sdp).unwrap();
        let binding_lock = sfu_lock
            .preview_binding_for(mid_lock, None, CodecKind::H264)
            .unwrap();
        assert_eq!(binding_lock.pt, 102);
        assert_eq!(binding_lock.h264_level_idc, Some(0x1f));
        assert!(!binding_lock.h264_level_asymmetry);
        assert!(ans2.contains("a=fmtp:102 packetization-mode=1;profile-level-id=42e01f"));

        // RFC 6184 Table 5 Constrained Baseline aliases 4d801f and 58c01f accepted by str0m.
        for (idx, alias) in [(12, 0x4d801f), (13, 0x58c01f)] {
            let mut alias_peer = build_rtc(alias, 102, 103, false);
            let mut change = alias_peer.sdp_api();
            let mid_alias = change.add_media(
                MediaKind::Video,
                Direction::SendRecv,
                Some("cam".into()),
                None,
                None,
            );
            let (offer_a, _) = change.apply().unwrap();
            let offer_a_sdp = offer_a
                .to_sdp_string()
                .replace("level-asymmetry-allowed=1;", "")
                .replace(";level-asymmetry-allowed=1", "");
            let mut sfu_a = Peer::new(PeerKey::new(idx, 1), true, true, now).unwrap();
            let ans_a = sfu_a.answer(&offer_a_sdp).unwrap();
            let b_a = sfu_a
                .preview_binding_for(mid_alias, None, CodecKind::H264)
                .unwrap();
            assert_eq!(b_a.h264_level_idc, Some(0x1f));
            assert!(!b_a.h264_level_asymmetry);
            assert!(!ans_a.contains("level-asymmetry-allowed=1"));
        }

        // Unconstrained-Baseline-only peer (0x42001f) must NOT be mislabeled onto Constrained Baseline.
        let mut legacy_b = build_rtc(0x42001f, 127, 121, false);
        let mut change = legacy_b.sdp_api();
        let mid_b = change.add_media(
            MediaKind::Video,
            Direction::SendRecv,
            Some("cam".into()),
            None,
            None,
        );
        let (offer_b, _) = change.apply().unwrap();
        let mut sfu_b = Peer::new(PeerKey::new(6, 1), true, true, now).unwrap();
        let _ = sfu_b.answer(&offer_b.to_sdp_string()).unwrap();
        assert!(sfu_b
            .preview_binding_for(mid_b, None, CodecKind::H264)
            .is_err());
    }
}

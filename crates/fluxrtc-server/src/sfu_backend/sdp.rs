use super::*;
use fluxrtc_transport::str0m::media::Mid;
use std::collections::HashSet;
pub(super) struct Leg {
    pub mid: Mid,
    pub video: bool,
    pub receiving: bool,
    pub sending: bool,
    pub codecs: Vec<CodecKind>,
}
pub(super) fn legs(sdp: &str) -> Result<Vec<Leg>> {
    let mut result = Vec::new();
    for part in sdp.split("\nm=").skip(1) {
        let mut lines = part.lines();
        let mut fields = lines.next().unwrap_or("").split_ascii_whitespace();
        let kind = fields.next();
        if !matches!(kind, Some("audio" | "video")) || fields.next() == Some("0") {
            continue;
        }
        let payloads: Vec<_> = fields.skip(1).collect();
        let mut mid = None;
        let (mut sending, mut receiving) = (true, true);
        let mut codecs = Vec::new();
        for line in lines {
            if let Some(s) = line.strip_prefix("a=mid:") {
                let m = Mid::from(s);
                // str0m canonicalizes invalid or oversized identifiers. Reject
                // aliases rather than letting a private section change identity.
                if &*m != s {
                    return Err(Error::Invalid("noncanonical_mid"));
                }
                mid = Some(m);
            }
            if let Some(name) = line
                .strip_prefix("a=rtpmap:")
                .and_then(|v| v.split_once(' '))
                .filter(|(pt, _)| payloads.contains(pt))
                .and_then(|(_, spec)| spec.split('/').next())
            {
                match name.to_ascii_lowercase().as_str() {
                    "opus" => codecs.push(CodecKind::Opus),
                    "pcmu" => codecs.push(CodecKind::Pcmu),
                    "pcma" => codecs.push(CodecKind::Pcma),
                    "g722" => codecs.push(CodecKind::G722),
                    "h264" => codecs.push(CodecKind::H264),
                    "vp8" => codecs.push(CodecKind::Vp8),
                    _ => {}
                }
            }
            match line {
                "a=sendonly" => receiving = false,
                "a=recvonly" => sending = false,
                "a=inactive" => {
                    sending = false;
                    receiving = false;
                }
                _ => {}
            }
        }
        result.push(Leg {
            mid: mid.ok_or(Error::Invalid("missing_mid"))?,
            video: kind == Some("video"),
            sending,
            receiving,
            codecs,
        });
    }
    Ok(result)
}
/// Keep public negotiations intact. On a private audio section, prefer a
/// codec with a built-in PCM decoder when the sender offers one.
pub(super) fn capture_offer(sdp: String, reserved: &HashSet<String>) -> String {
    if reserved.is_empty() {
        return sdp;
    }
    let mut out = String::with_capacity(sdp.len());
    let mut sections = sdp.split("\nm=");
    out.push_str(sections.next().unwrap_or_default());
    for section in sections {
        out.push_str("\nm=");
        let mut lines = section.lines();
        let m = lines.next().unwrap_or_default();
        let mid = lines.clone().find_map(|l| l.strip_prefix("a=mid:"));
        let codec = lines
            .clone()
            .filter_map(|l| l.strip_prefix("a=rtpmap:")?.split_once(' '))
            .find(|(pt, name)| {
                m.split_ascii_whitespace().skip(3).any(|v| v == *pt)
                    && matches!(name.split('/').next(), Some("PCMU" | "PCMA"))
            });
        if !m.starts_with("audio ")
            || !mid.is_some_and(|id| reserved.contains(id))
            || codec.is_none()
        {
            out.push_str(section);
            continue;
        }
        let (pt, _) = codec.unwrap();
        for field in m.split_ascii_whitespace().take(3) {
            out.push_str(field);
            out.push(' ');
        }
        out.push_str(pt);
        out.push_str("\r\n");
        for line in lines {
            if ["a=rtpmap:", "a=fmtp:", "a=rtcp-fb:"].iter().any(|prefix| {
                line.strip_prefix(prefix)
                    .and_then(|v| v.split_once(' '))
                    .is_some_and(|(v, _)| v != pt && v != "*")
            }) {
                continue;
            }
            out.push_str(line);
            out.push_str("\r\n");
        }
        if !section.ends_with('\n') {
            out.pop();
        }
    }
    out
}

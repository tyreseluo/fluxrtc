//! Classify whole media sections before mutating the peer or forwarding SDP.
//! A whisper MID stays private for the lifetime of its peer connection.
use crate::{rooms::Room, Error, MediaBackend, Result};
use std::collections::HashSet;

pub(crate) const MAX_MIDS: usize = 128;

#[derive(Default)]
struct Section<'a> {
    audio: bool,
    mid: Option<&'a str>,
    whisper: bool,
}

pub(crate) fn valid_mid(mid: &str) -> bool {
    !mid.is_empty() && mid.len() <= 64 && mid.bytes().all(|b| b.is_ascii_graphic())
}

fn whisper_msid(line: &str) -> bool {
    let msid = line.strip_prefix("a=msid:").or_else(|| {
        line.strip_prefix("a=ssrc:")?
            .split_once(" msid:")
            .map(|(_, value)| value)
    });
    msid.is_some_and(|ids| {
        ids.split_ascii_whitespace()
            .any(|s| s.ends_with("-whisper"))
    })
}

impl<B: MediaBackend> Room<B> {
    pub fn register_sdp(&mut self, id: &str, sdp: &str) -> Result<()> {
        // Some adapters also pass a fragment containing only public MID attributes.
        let peer = self.peer(id)?;
        let mut sections = vec![Section::default()];
        for line in sdp.lines().map(str::trim) {
            if let Some(m) = line.strip_prefix("m=") {
                if sections.len() > MAX_MIDS {
                    return Err(Error::Busy);
                }
                sections.push(Section {
                    audio: m.split_ascii_whitespace().next() == Some("audio"),
                    ..Default::default()
                });
                continue;
            }
            let section = sections.last_mut().expect("initial section");
            if let Some(mid) = line.strip_prefix("a=mid:") {
                if section.mid.replace(mid.trim()).is_some() {
                    return Err(Error::Invalid("duplicate_mid"));
                }
            } else if whisper_msid(line) {
                section.whisper = true;
            }
        }
        let mut public = HashSet::new();
        let mut private = HashSet::new();
        for section in sections {
            let Some(mid) = section.mid else {
                if section.whisper {
                    return Err(Error::Invalid("missing_whisper_mid"));
                }
                continue;
            };
            if !valid_mid(mid) || public.contains(mid) || private.contains(mid) {
                return Err(Error::Invalid("invalid_mid"));
            }
            if section.whisper || peer.private_mids.contains(mid) {
                if !section.audio || peer.public_mids.contains(mid) {
                    return Err(Error::Invalid("invalid_private_mid"));
                }
                private.insert(mid);
            } else {
                public.insert(mid);
            }
        }
        if peer.private_mids.len()
            + private
                .iter()
                .filter(|m| !peer.private_mids.contains(**m))
                .count()
            > MAX_MIDS
            || peer.public_mids.len()
                + public
                    .iter()
                    .filter(|m| !peer.public_mids.contains(**m))
                    .count()
                > MAX_MIDS
        {
            return Err(Error::Busy);
        }
        peer.public_mids
            .extend(public.into_iter().map(str::to_owned));
        for mid in private {
            self.reserve_private_mid(id, mid)?;
        }
        Ok(())
    }

    pub fn register_public_mid(&mut self, id: &str, mid: &str) -> Result<()> {
        let peer = self.peer(id)?;
        if !valid_mid(mid) || peer.private_mids.contains(mid) {
            return Err(Error::Invalid("invalid_public_mid"));
        }
        if peer.public_mids.len() >= MAX_MIDS && !peer.public_mids.contains(mid) {
            return Err(Error::Busy);
        }
        peer.public_mids.insert(mid.into());
        Ok(())
    }

    pub fn reserve_private_mid(&mut self, id: &str, mid: &str) -> Result<()> {
        let peer = self.peer(id)?;
        if !valid_mid(mid) || peer.public_mids.contains(mid) {
            return Err(Error::Invalid("dedicated_mid_required"));
        }
        if !peer.private_mids.contains(mid) {
            if peer.private_mids.len() >= MAX_MIDS {
                return Err(Error::Busy);
            }
            self.backend.reserve_private_mid(id, mid)?;
            self.peer(id)?.private_mids.insert(mid.into());
        }
        Ok(())
    }
}

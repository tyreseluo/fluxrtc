//! Analytical payload sizes and simulated deadlines. No PLC samples are deliveries.
use crate::channel::{Link, Profile};
use fluxrtc_proto::Tick;
use serde::Serialize;
#[derive(Serialize, Debug, Clone, Copy)]
pub enum Direction {
    Up,
    Down,
    Both,
}
#[derive(Serialize, Debug)]
pub struct Audio {
    pub playable_pct: f64,
    pub gap_pct: f64,
    pub repaired_pct: f64,
    pub actual_loss_pct: f64,
    pub overhead_pct: f64,
    pub late_pct: f64,
    pub received: usize,
    pub repaired: usize,
    pub frames: usize,
    pub wire_bytes: usize,
}
/// Each RED block repeats an 80-byte 20ms payload. Count 4 bytes per
/// redundant header, one primary PT and 40 bytes IPv4/UDP/RTP overhead.
pub fn audio(profile: Profile, seed: u64, dir: Direction, copies: usize, frames: usize) -> Audio {
    assert!((1..=3).contains(&copies) && frames > 0);
    let (mut up, mut down) = Link::<()>::pair(profile, seed);
    let mut arrivals = Vec::new();
    let mut bytes = 0;
    for i in 0..frames {
        let n = copies.min(i + 1);
        let size = 120 + usize::from(copies > 1) + (n - 1) * 84;
        bytes += size;
        let t = Tick::from_millis(i as u64 * 20);
        let arrival = if matches!(dir, Direction::Down) {
            Some(t)
        } else {
            up.transmit(t, size)
        };
        if let Some(at) = arrival {
            arrivals.push((at, i, size));
        }
    }
    arrivals.sort_unstable();
    let mut got = vec![false; frames];
    let mut primary = vec![false; frames];
    let mut late = 0;
    let mut delivered = 0;
    let mut receive = |at: Tick, i: usize| {
        delivered += 1;
        if at.0 > i as u64 * 20000 + 100000 {
            late += 1;
            return;
        }
        primary[i] = true;
        for (j, g) in got
            .iter_mut()
            .enumerate()
            .take(i + 1)
            .skip((i + 1).saturating_sub(copies))
        {
            if at.0 <= j as u64 * 20000 + 100000 {
                *g = true;
            }
        }
    };
    let legs = frames
        + if matches!(dir, Direction::Both) {
            arrivals.len()
        } else {
            0
        };
    for (at, i, size) in arrivals {
        if matches!(dir, Direction::Both) {
            bytes += size;
        }
        let arrival = if matches!(dir, Direction::Up) {
            Some(at)
        } else {
            down.transmit(at, size)
        };
        if let Some(at) = arrival {
            receive(at, i);
        }
    }
    let received = got.iter().filter(|&&x| x).count();
    let repaired = received - primary.iter().filter(|&&x| x).count();
    let pct = |n: usize| n as f64 * 100. / frames as f64;
    Audio {
        playable_pct: pct(received),
        gap_pct: pct(frames - received),
        repaired_pct: pct(repaired),
        actual_loss_pct: pct(frames - delivered),
        overhead_pct: (bytes - 120 * legs) as f64 * 100. / (120 * legs) as f64,
        late_pct: pct(late),
        received,
        repaired,
        frames,
        wire_bytes: bytes,
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub enum Cache {
    Hit,
    Missing,
    Expired,
    Denied,
}
#[derive(Debug, Serialize)]
pub struct Recovery {
    pub phase_ms: u32,
    pub cache: Cache,
    pub pli: bool,
    pub join_pli_count: u32,
    pub freeze_pli_count: u32,
    pub first_ms: Option<u64>,
    pub freeze_ms: Option<u64>,
    pub catchup_ms: Option<u64>,
}
/// 30 fps, 2s GOP. Cache hits replay at twice real time. A lost IDR
/// requires a new PLI (300ms minimum spacing). Model at frame granularity.
pub fn video(p: Profile, seed: u64, phase_ms: u32, cache: Cache) -> Recovery {
    assert!(phase_ms < 2000);
    let (first, live, pli) = recover(p, seed, phase_ms, cache, false);
    let (freeze, _, freeze_pli_count) = recover(p, seed, phase_ms, cache, true);
    Recovery {
        phase_ms,
        cache,
        pli: pli > 0,
        join_pli_count: pli,
        freeze_pli_count,
        first_ms: first,
        freeze_ms: freeze,
        catchup_ms: live,
    }
}

// A Markov step represents a frame, not a retry. Predictive traffic
// still traverses the link while a decoder waits for a refresh.
fn advance_media(link: &mut Link<()>, next: &mut Tick, until: Tick) {
    while *next < until {
        link.transmit(*next, 3000);
        *next = next.saturating_add_us(33333);
    }
    *next = until.saturating_add_us(33333);
}

fn recover(
    p: Profile,
    seed: u64,
    phase_ms: u32,
    cache: Cache,
    freeze: bool,
) -> (Option<u64>, Option<u64>, u32) {
    let (mut up, mut down) = Link::<()>::pair(p, seed);
    if freeze {
        down.after_loss();
    }
    let hit = matches!(cache, Cache::Hit);
    let mut first = None;
    let mut live = None;
    let mut pli = 0;
    let mut next_up = Tick::from_micros(33333);
    let mut next_down = next_up;
    // Detect a live gap one frame after the dropped marker. An edge
    // request then races the next scheduled IDR on the original GOP.
    let mut now = Tick::from_millis(if freeze { 33 } else { 0 });
    let mut next_idr = Tick::from_millis(u64::from(2000 - phase_ms));
    for attempt in 0..24 {
        let replay = hit && attempt == 0;
        let ready = if replay {
            Some(now)
        } else {
            pli += 1;
            while next_idr < now {
                next_idr = next_idr.saturating_add_us(2_000_000);
            }
            let requested = now.saturating_add_us(u64::from(p.rtt_ms) * 500);
            let send = requested.min(next_idr);
            advance_media(&mut up, &mut next_up, send);
            up.transmit(send, 6000)
        };
        let mut end = now;
        if let Some(at) = ready {
            advance_media(&mut down, &mut next_down, at);
            // At 2x replay the live edge advances by one frame for every two sent.
            let count = if replay { phase_ms * 60 / 1000 } else { 0 };
            for i in 0..=count {
                let sent = at.saturating_add_us(u64::from(i) * 16667);
                end = end.max(sent);
                next_down = sent.saturating_add_us(33333);
                let Some(arrival) = down.transmit(sent, if i == 0 { 6000 } else { 3000 }) else {
                    break;
                };
                end = end.max(arrival);
                if i == 0 {
                    first.get_or_insert(arrival.as_millis());
                }
                if i == count {
                    live = Some(end.as_millis());
                }
            }
        }
        if live.is_some() {
            break;
        }
        now = now.saturating_add_us(300000).max(end);
    }
    (first, live, pli)
}
#[cfg(test)]
mod tests {
    use super::*;
    fn p() -> Profile {
        Profile {
            loss: 0.,
            burst: 8,
            rtt_ms: 80,
            jitter_ms: 0,
            bps: 100_000_000,
        }
    }
    #[test]
    fn deadlines_and_red() {
        let mut profile = p();
        let clean = audio(profile, 42, Direction::Both, 1, 500);
        assert_eq!(clean.received, 500);
        profile.loss = 0.3;
        let a = audio(profile, 42, Direction::Down, 1, 10000);
        let b = audio(profile, 42, Direction::Down, 3, 10000);
        assert_eq!(a.received + b.repaired, b.received);
        assert!(b.repaired > 0 && b.gap_pct > 15. && b.overhead_pct > 130.);
        profile.rtt_ms = 200;
        assert_eq!(audio(profile, 42, Direction::Both, 3, 1000).received, 0);
    }
    #[test]
    fn post_loss_burst_is_not_a_stationary_join() {
        let profile = Profile { loss: 0.3, ..p() };
        let cases: Vec<_> = (0..300)
            .map(|seed| video(profile, seed, 400, Cache::Hit))
            .collect();
        let fast_join = cases
            .iter()
            .filter(|r| r.first_ms.is_some_and(|t| t < 100))
            .count();
        let fast_repair = cases
            .iter()
            .filter(|r| r.freeze_ms.is_some_and(|t| t < 100))
            .count();
        assert!(fast_join > fast_repair * 2);
    }
    #[test]
    fn cache_and_pli() {
        let a = video(p(), 31, 300, Cache::Hit);
        assert_eq!(a.first_ms, Some(40));
        assert!(a.catchup_ms > a.first_ms);
        for kind in [Cache::Missing, Cache::Expired, Cache::Denied] {
            let b = video(p(), 31, 300, kind);
            assert!(b.pli);
            assert_eq!(b.first_ms, Some(120));
        }
    }
}

#[test]
fn both_counts_only_forwarded_datagrams() {
    let p = Profile {
        loss: 0.,
        burst: 8,
        rtt_ms: 20,
        jitter_ms: 0,
        bps: 10_000_000,
    };
    for copies in 1..=3 {
        let a = audio(p, 42, Direction::Both, copies, 100);
        let b = audio(p, 42, Direction::Down, copies, 100);
        assert_eq!(a.wire_bytes, b.wire_bytes * 2);
        assert_eq!(a.overhead_pct, b.overhead_pct);
    }
}

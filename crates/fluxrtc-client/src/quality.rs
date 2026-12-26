//! Single-writer cumulative media counters. Readers can keep a coherent snapshot
//! across frames without sharing locks with the transport thread.
use arc_swap::ArcSwap;
use fluxrtc_proto::{
    DegradeReason, NetworkGrade, PeerNetworkSnapshot, QualityLayer, Tick, TransportKind,
};
use std::sync::Arc;

#[derive(Default, Clone, Copy)]
pub struct Counters {
    pub bytes: u64,
    /// Expected packets including losses.
    pub packets: u64,
    pub lost: u64,
}

#[derive(Default, Clone, Copy)]
pub struct NetworkSample {
    pub at: Tick,
    pub up: Counters,
    pub down: Counters,
    /// Cumulative extra bytes spent on audio RED, including its headers.
    pub red_bytes: u64,
    /// Cumulative audio payload bytes, including RED.
    pub audio_bytes: u64,
    pub rtt_ms: Option<u32>,
    pub jitter_ms: Option<u32>,
    pub width: u32,
    pub height: u32,
    pub fps: u16,
    pub transport: TransportKind,
    pub active_layer: QualityLayer,
    pub degrade_reason: DegradeReason,
}

fn percentage(n: u64, d: u64) -> Option<f32> {
    (d != 0).then(|| 100.0 * n.min(d) as f32 / d as f32)
}
impl Counters {
    fn delta(self, old: Self, us: u64) -> (u32, Option<f32>) {
        let bits = u128::from(self.bytes.saturating_sub(old.bytes)) * 8000;
        let rate = (bits / u128::from(us)).min(u128::from(u32::MAX)) as u32;
        (
            rate,
            percentage(
                self.lost.saturating_sub(old.lost),
                self.packets.saturating_sub(old.packets),
            ),
        )
    }
}
#[derive(Default)]
pub struct NetworkQuality {
    previous: Option<NetworkSample>,
    smooth: [Option<f32>; 3],
    latest: Arc<ArcSwap<PeerNetworkSnapshot>>,
}
impl NetworkQuality {
    pub fn reader(&self) -> Arc<ArcSwap<PeerNetworkSnapshot>> {
        self.latest.clone()
    }
    /// The first sample seeds the window. Early or reordered polls never move its start.
    pub fn observe(&mut self, s: NetworkSample) -> bool {
        let Some(prev) = self.previous else {
            self.previous = Some(s);
            return false;
        };
        let us = s.at.saturating_sub_us(prev.at);
        if us < 1_000_000 {
            return false;
        }
        self.previous = Some(s);
        let (bitrate_up_kbps, up) = s.up.delta(prev.up, us);
        let (bitrate_down_kbps, down) = s.down.delta(prev.down, us);
        let loss = up.into_iter().chain(down).reduce(f32::max);
        for (old, value) in self.smooth.iter_mut().zip([
            s.rtt_ms.map(|v| v as f32),
            s.jitter_ms.map(|v| v as f32),
            loss,
        ]) {
            *old = value.map(|v| old.map_or(v, |p| 0.65 * p + 0.35 * v));
        }
        let [r, j, l] = self.smooth;
        let fits = |a, b, c| {
            r.unwrap_or_default() <= a && j.unwrap_or_default() <= b && l.unwrap_or_default() <= c
        };
        let (bars, grade) = if self.smooth.iter().all(Option::is_none) {
            (0, NetworkGrade::Unknown)
        } else if fits(80., 15., 1.) {
            (4, NetworkGrade::Excellent)
        } else if fits(150., 30., 3.) {
            (3, NetworkGrade::Good)
        } else if fits(300., 60., 8.) {
            (2, NetworkGrade::Fair)
        } else {
            (1, NetworkGrade::Poor)
        };
        self.latest.store(Arc::new(PeerNetworkSnapshot {
            grade,
            bars,
            bitrate_up_kbps,
            bitrate_down_kbps,
            loss_up_pct: up.unwrap_or_default(),
            loss_down_pct: down.unwrap_or_default(),
            red_overhead_pct: percentage(
                s.red_bytes.saturating_sub(prev.red_bytes),
                s.audio_bytes.saturating_sub(prev.audio_bytes),
            )
            .unwrap_or_default(),
            rtt_ms: s.rtt_ms.unwrap_or_default(),
            jitter_ms: s.jitter_ms.unwrap_or_default(),
            width: s.width,
            height: s.height,
            fps: s.fps,
            transport: s.transport,
            active_layer: s.active_layer,
            degrade_reason: s.degrade_reason,
        }));
        true
    }
    pub fn reset(&mut self) {
        self.previous = None;
        self.smooth = [None; 3];
        self.latest.store(Arc::default());
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn independent_reader_nonoverlap() {
        let mut q = NetworkQuality::default();
        let r = q.reader();
        let initial = r.load_full();
        assert!(!q.observe(NetworkSample::default()));
        let mut s = NetworkSample {
            at: Tick::from_millis(999),
            up: Counters {
                bytes: 125000,
                packets: 100,
                lost: 1,
            },
            down: Counters {
                bytes: 250000,
                packets: 200,
                lost: 6,
            },
            audio_bytes: 1000,
            red_bytes: 250,
            width: 1280,
            height: 720,
            fps: 30,
            ..Default::default()
        };
        assert!(!q.observe(s));
        s.at = Tick::from_secs(1);
        assert!(q.observe(s));
        let snap = r.load_full();
        assert_eq!((snap.bitrate_up_kbps, snap.bitrate_down_kbps), (1000, 2000));
        assert_eq!(
            (snap.loss_up_pct, snap.loss_down_pct, snap.red_overhead_pct),
            (1., 3., 25.)
        );
        assert_eq!(
            (snap.width, snap.height, snap.fps, snap.bars),
            (1280, 720, 30, 3)
        );
        assert_eq!(initial.bars, 0);
        q.reset();
        assert_eq!(r.load().bars, 0);
    }
    #[test]
    fn grades_and_unknown() {
        for (r, b) in [
            (None, 0),
            (Some(80), 4),
            (Some(150), 3),
            (Some(300), 2),
            (Some(301), 1),
        ] {
            let mut q = NetworkQuality::default();
            q.observe(NetworkSample::default());
            q.observe(NetworkSample {
                at: Tick::from_secs(1),
                rtt_ms: r,
                ..Default::default()
            });
            assert_eq!(q.reader().load().bars, b);
        }
    }
    #[test]
    fn smoothing_does_not_hide_raw_spikes() {
        let mut q = NetworkQuality::default();
        for (t, r) in [(0, 0), (1, 30), (2, 310)] {
            q.observe(NetworkSample {
                at: Tick::from_secs(t),
                rtt_ms: Some(r),
                ..Default::default()
            });
        }
        assert_eq!((q.reader().load().rtt_ms, q.reader().load().bars), (310, 3));
    }
    #[test]
    fn reset_counters_never_underflow() {
        let mut q = NetworkQuality::default();
        q.observe(NetworkSample {
            up: Counters {
                bytes: 42,
                packets: 10,
                lost: 5,
            },
            ..Default::default()
        });
        q.observe(NetworkSample {
            at: Tick::from_secs(1),
            ..Default::default()
        });
        assert_eq!(*q.reader().load_full(), PeerNetworkSnapshot::default());
    }
}

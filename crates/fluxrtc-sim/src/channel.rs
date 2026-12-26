//! A FIFO serializer followed by independent propagation jitter and burst loss.
//! All times use the caller's microsecond clock. Dropped frames still consume bandwidth.
use fluxrtc_proto::Tick;
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::{collections::BTreeMap, net::SocketAddr};

#[derive(Clone, Copy, Debug, serde::Serialize)]
pub struct Profile {
    pub loss: f64,
    pub burst: u32,
    pub rtt_ms: u32,
    pub jitter_ms: u32,
    pub bps: u64,
}
impl Profile {
    pub fn transitions(self) -> (f64, f64) {
        assert!((0.0..1.0).contains(&self.loss) && self.burst > 0 && self.bps > 0);
        let bg = 1. / self.burst as f64;
        let gb = self.loss * bg / (1. - self.loss);
        assert!(gb <= 1.);
        (gb, bg)
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event<T> {
    Packet {
        payload: T,
        source: Option<SocketAddr>,
    },
    Rebind(SocketAddr),
    Roam(SocketAddr),
}
pub struct Link<T> {
    profile: Profile,
    loss: StdRng,
    jitter: StdRng,
    bad: bool,
    now: Tick,
    free: Tick,
    source: Option<SocketAddr>,
    queue: BTreeMap<(Tick, u64), Event<T>>,
    serial: u64,
    pub sent: u64,
    pub lost: u64,
}
impl<T> Link<T> {
    pub fn pair(profile: Profile, seed: u64) -> (Self, Self) {
        (
            Self::new(profile, seed),
            Self::new(profile, seed ^ 0x9e3779b97f4a7c15),
        )
    }
    pub fn new(profile: Profile, seed: u64) -> Self {
        profile.transitions();
        let mut loss = StdRng::seed_from_u64(seed);
        let bad = loss.random_bool(profile.loss);
        Self {
            profile,
            loss,
            bad,
            jitter: StdRng::seed_from_u64(seed ^ 0xa0761d6478bd642f),
            now: Tick::ZERO,
            free: Tick::ZERO,
            source: None,
            queue: BTreeMap::new(),
            serial: 0,
            sent: 0,
            lost: 0,
        }
    }
    /// Conditional experiment: start immediately after a known loss.
    /// At zero configured loss the injected event is a single isolated drop.
    pub(crate) fn after_loss(&mut self) {
        self.bad = self.profile.loss > 0. && !self.loss.random_bool(self.profile.transitions().1);
    }
    fn schedule(&mut self, at: Tick, event: Event<T>) {
        assert!(at >= self.now);
        self.serial += 1;
        self.queue.insert((at, self.serial), event);
    }
    pub fn migrate(&mut self, at: Tick, addr: SocketAddr, roam: bool) {
        self.schedule(
            at,
            if roam {
                Event::Roam(addr)
            } else {
                Event::Rebind(addr)
            },
        );
    }
    pub fn deadline(&self) -> Option<Tick> {
        self.queue.first_key_value().map(|(k, _)| k.0)
    }
    /// Call before sending at a new tick. In-flight packets retain their old source.
    pub fn advance(&mut self, to: Tick) -> Vec<(Tick, Event<T>)> {
        assert!(to >= self.now);
        let mut events = Vec::new();
        while self.deadline().is_some_and(|t| t <= to) {
            let ((at, _), event) = self.queue.pop_first().unwrap();
            if let Event::Rebind(a) | Event::Roam(a) = &event {
                self.source = Some(*a);
            }
            events.push((at, event));
        }
        self.now = to;
        events
    }
    pub fn send(&mut self, bytes: usize, payload: T) -> bool {
        if let Some(arrival) = self.transmit(self.now, bytes) {
            self.schedule(
                arrival,
                Event::Packet {
                    payload,
                    source: self.source,
                },
            );
            true
        } else {
            false
        }
    }
    /// Queue-free driver for evaluators that collect delivery times themselves.
    pub fn transmit(&mut self, at: Tick, bytes: usize) -> Option<Tick> {
        assert!(at >= self.now);
        self.now = at;
        let p = self.profile;
        let (gb, bg) = p.transitions();
        self.sent += 1;
        self.free = self
            .now
            .max(self.free)
            .saturating_add_us((bytes as u64).saturating_mul(8_000_000).div_ceil(p.bps));
        let drop = self.bad;
        self.bad ^= self.loss.random_bool(if drop { bg } else { gb });
        if drop {
            self.lost += 1;
            return None;
        }
        let jitter = i64::from(p.jitter_ms) * 1000;
        let delay = (i64::from(p.rtt_ms) * 500 + self.jitter.random_range(-jitter..=jitter)).max(0);
        Some(self.free.saturating_add_us(delay as u64))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn profile() -> Profile {
        Profile {
            loss: 0.,
            burst: 8,
            rtt_ms: 80,
            jitter_ms: 0,
            bps: 8000,
        }
    }
    #[test]
    fn stationary_and_bursts() {
        for p in [0., 0.1, 0.3, 0.4] {
            for burst in [3, 8, 20] {
                let profile = Profile {
                    loss: p,
                    burst,
                    ..profile()
                };
                let (gb, bg) = profile.transitions();
                assert!((gb / (gb + bg) - p).abs() < 1e-12);
                let mut l = Link::new(profile, 42);
                let (mut runs, mut last) = (0, false);
                for i in 0..100_000 {
                    l.advance(Tick::from_millis(i));
                    let lost = !l.send(1, i);
                    if lost && !last {
                        runs += 1;
                    }
                    last = lost;
                }
                assert!((l.lost as f64 / 100000. - p).abs() < 0.025);
                if p > 0. {
                    assert!((l.lost as f64 / runs as f64 / burst as f64 - 1.).abs() < 0.17);
                }
            }
        }
    }
    #[test]
    fn mobility_and_bandwidth() {
        let mut l = Link::new(profile(), 42);
        let a = "127.0.0.1:30".parse().unwrap();
        let b = "127.0.0.2:50".parse().unwrap();
        l.migrate(Tick(2), a, false);
        l.migrate(Tick(3), b, true);
        l.advance(Tick(2));
        l.send(20, 1);
        l.advance(Tick(3));
        l.send(20, 2);
        assert_eq!(
            l.advance(Tick(90000)),
            [
                (
                    Tick(60002),
                    Event::Packet {
                        payload: 1,
                        source: Some(a)
                    }
                ),
                (
                    Tick(80002),
                    Event::Packet {
                        payload: 2,
                        source: Some(b)
                    }
                )
            ]
        );
    }
    #[test]
    fn jitter_reorders_reproducibly() {
        let run = || {
            let (mut a, mut b) = Link::pair(
                Profile {
                    jitter_ms: 20,
                    ..profile()
                },
                7,
            );
            for i in 0..40 {
                a.send(0, i);
                b.send(0, i);
            }
            (a.advance(Tick(90000)), b.advance(Tick(90000)))
        };
        let pair = run();
        assert_eq!(pair, run());
        assert_ne!(pair.0, pair.1);
        assert!(pair
            .0
            .iter()
            .enumerate()
            .any(|(i, (_, e))| matches!(e,Event::Packet{payload,..} if *payload!=i)));
    }
}

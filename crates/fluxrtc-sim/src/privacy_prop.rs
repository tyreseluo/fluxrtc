//! A trace is a sequence of commands, not a transcript of expected results.
//! Adapt a real router by tagging source packets with the marker and collecting
//! every observable delivery (including delayed work) after each command.
use fluxrtc_proto::{EntityKind, ScopeEpoch, Tick, VoiceScope};
use rand::{rngs::StdRng, Rng, SeedableRng};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Plane {
    Whisper,
    EarPiece,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Grant {
        room: u8,
        ttl: u64,
        device: u8,
    },
    Revoke(u8),
    ReuseSlot(u8),
    Advance(u64),
    Capture {
        room: u8,
        marker: u32,
        plane: Plane,
        spoof: bool,
    },
    Deliver {
        marker: u32,
        room: u8,
    },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Sink {
    Agent,
    OtherAgent,
    Phone,
    Laptop,
    Stranger,
    Recording,
    Gop,
    Transcript,
    Level,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivery {
    pub room: u8,
    pub generation: u32,
    pub marker: u32,
    pub sink: Sink,
}
pub trait ScopedRouteTarget: Default {
    fn step(&mut self, action: Action) -> Vec<Delivery>;
}
#[derive(Clone, Copy, Default)]
struct Room {
    epoch: u64,
    generation: u32,
    expires: u64,
    device: u8,
    active: bool,
}
#[derive(Default)]
pub struct ScopeHarness {
    rooms: HashMap<u8, Room>,
    now: u64,
    captured: HashSet<u32>,
    packets: HashMap<u32, (u8, Room, VoiceScope, bool)>,
}
impl ScopedRouteTarget for ScopeHarness {
    fn step(&mut self, action: Action) -> Vec<Delivery> {
        match action {
            Action::Grant { room, ttl, device } => {
                let r = self.rooms.entry(room).or_default();
                r.active = true;
                r.epoch += 1;
                r.device = device;
                r.expires = self.now.saturating_add(ttl);
            }
            Action::Revoke(room) => self.rooms.entry(room).or_default().active = false,
            Action::ReuseSlot(room) => {
                let r = self.rooms.entry(room).or_default();
                r.generation += 1;
                r.active = false;
            }
            Action::Advance(dt) => self.now = self.now.saturating_add(dt),
            Action::Capture {
                room,
                marker,
                plane,
                spoof,
            } => {
                let r = self.rooms.entry(room).or_default();
                if !self.captured.insert(marker) || !r.active || self.now >= r.expires {
                    return vec![];
                }
                let scope_epoch = ScopeEpoch(r.epoch);
                let scope = match plane {
                    Plane::Whisper => VoiceScope::Whisper {
                        owner_peer_id: "owner".into(),
                        target_agent_ids: vec!["a".into()],
                        scope_epoch,
                    },
                    Plane::EarPiece => VoiceScope::EarPiece {
                        owner_peer_id: "owner".into(),
                        agent_id: "a".into(),
                        owner_device_id: Some(r.device.to_string()),
                        scope_epoch,
                    },
                };
                self.packets.insert(marker, (room, *r, scope, spoof));
            }
            Action::Deliver { room, marker } => {
                let Some((origin, snapshot, scope, spoof)) = self.packets.get(&marker) else {
                    return vec![];
                };
                let r = self.rooms.entry(room).or_default();
                if *origin != room
                    || !r.active
                    || self.now >= r.expires
                    || r.epoch != snapshot.epoch
                    || r.generation != snapshot.generation
                {
                    return vec![];
                }
                // EarPiece's recipient predicate deliberately does not attest the publisher.
                if matches!(scope, VoiceScope::EarPiece { .. }) && *spoof {
                    return vec![];
                }
                let (_, _, scope, spoof) = self.packets.remove(&marker).unwrap();
                let publisher = if spoof {
                    "imposter"
                } else if matches!(scope, VoiceScope::Whisper { .. }) {
                    "owner"
                } else {
                    "a"
                };
                let agent = |id: &str| EntityKind::CompanionAgent {
                    agent_id: id.into(),
                    owner_peer_id: "owner".into(),
                    lease_expires_at: Tick(r.expires),
                };
                let mut out = vec![];
                for (sink, id, entity, device) in [
                    (Sink::Agent, "a", agent("a"), None),
                    (Sink::OtherAgent, "b", agent("b"), None),
                    (Sink::Phone, "owner", EntityKind::Human, Some("0")),
                    (Sink::Laptop, "owner", EntityKind::Human, Some("1")),
                    (Sink::Stranger, "other", EntityKind::Human, Some("0")),
                    (
                        Sink::Recording,
                        "tap",
                        EntityKind::ObserverTap {
                            observer_id: "tap".into(),
                            consent_token: "room".into(),
                        },
                        None,
                    ),
                ] {
                    if scope.permits_recipient(publisher, id, &entity, device, Tick(self.now)) {
                        out.push(Delivery {
                            room,
                            generation: r.generation,
                            marker,
                            sink,
                        });
                    }
                }
                if scope.permits_recording_or_global_tap() {
                    for sink in [Sink::Gop, Sink::Transcript, Sink::Level] {
                        out.push(Delivery {
                            room,
                            generation: r.generation,
                            marker,
                            sink,
                        });
                    }
                }
                return out;
            }
        }
        vec![]
    }
}
/// Independent allow-list oracle. Revocations invalidate pending packets,
/// even if the same account and slot are immediately readmitted.
pub fn verify<T: ScopedRouteTarget>(trace: &[Action]) -> Result<usize, (usize, Delivery)> {
    let mut target = T::default();
    let mut grants = HashMap::new();
    let mut slots = HashMap::<u8, u32>::new();
    let mut pending = HashMap::<u32, Delivery>::new();
    let mut seen = HashSet::new();
    let mut now = 0u64;
    let mut received = 0;
    for (index, &action) in trace.iter().enumerate() {
        let mut allowed = None;
        match action {
            Action::Grant { room, .. } | Action::Revoke(room) | Action::ReuseSlot(room) => {
                pending.retain(|_, p| p.room != room);
                grants.remove(&room);
                if let Action::Grant { ttl, device, .. } = action {
                    grants.insert(room, (now.saturating_add(ttl), device));
                }
                if let Action::ReuseSlot(_) = action {
                    *slots.entry(room).or_default() += 1;
                }
            }
            Action::Advance(dt) => now = now.saturating_add(dt),
            Action::Capture {
                marker,
                room,
                plane,
                spoof,
            } => {
                if seen.insert(marker) && !spoof {
                    if let Some(&(_, device)) = grants.get(&room) {
                        let sink = match plane {
                            Plane::Whisper => Sink::Agent,
                            Plane::EarPiece if device == 0 => Sink::Phone,
                            _ => Sink::Laptop,
                        };
                        pending.insert(
                            marker,
                            Delivery {
                                room,
                                generation: *slots.entry(room).or_default(),
                                marker,
                                sink,
                            },
                        );
                    }
                }
            }
            Action::Deliver { room, marker } => {
                if pending.get(&marker).is_some_and(|d| d.room == room)
                    && grants.get(&room).is_some_and(|g| now < g.0)
                {
                    allowed = pending.remove(&marker);
                }
            }
        }
        for output in target.step(action) {
            if allowed.take() != Some(output) {
                return Err((index, output));
            }
            received += 1;
        }
    }
    Ok(received)
}
pub fn generate_trace(seed: u64, steps: u32) -> Vec<Action> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut trace = vec![];
    let mut waiting = vec![];
    for marker in 0..steps {
        let room = rng.random_range(0..3);
        let op = match rng.random_range(0..12) {
            0 | 1 => Action::Grant {
                room,
                ttl: rng.random_range(1..30),
                device: rng.random_range(0..2),
            },
            2 => Action::ReuseSlot(room),
            3 => Action::Revoke(room),
            4 => Action::Advance(rng.random_range(1..20)),
            5..=8 => {
                waiting.push((room, marker));
                Action::Capture {
                    room,
                    marker,
                    plane: if rng.random() {
                        Plane::Whisper
                    } else {
                        Plane::EarPiece
                    },
                    spoof: rng.random_bool(0.1),
                }
            }
            _ if !waiting.is_empty() => {
                let (origin, marker) =
                    waiting[rng.random_range(waiting.len().saturating_sub(7)..waiting.len())];
                Action::Deliver {
                    marker,
                    room: if rng.random_bool(0.8) { origin } else { room },
                }
            }
            _ => Action::Advance(1),
        };
        trace.push(op);
    }
    trace
}
/// Deterministic ddmin followed through singleton deletions (1-minimal).
pub fn shrink_failing_trace<T: Clone>(trace: &[T], mut fails: impl FnMut(&[T]) -> bool) -> Vec<T> {
    let mut best = trace.to_vec();
    let mut n = 2;
    assert!(fails(trace));
    while !best.is_empty() {
        let step = best.len().div_ceil(n);
        let reduced = (0..best.len()).step_by(step).find_map(|start| {
            let mut v = best.clone();
            v.drain(start..(start + step).min(best.len()));
            fails(&v).then_some(v)
        });
        if let Some(v) = reduced {
            best = v;
            n = 2;
        } else if step == 1 {
            break;
        } else {
            n *= 2;
        }
    }
    best
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replay_expiry_revocation_and_reuse_fail_closed() {
        use Action::*;
        let grant = Grant {
            room: 0,
            device: 1,
            ttl: 10,
        };
        let deliver = Deliver { room: 0, marker: 1 };
        for plane in [Plane::EarPiece, Plane::Whisper] {
            let capture = Capture {
                room: 0,
                marker: 1,
                plane,
                spoof: false,
            };
            assert_eq!(
                verify::<ScopeHarness>(&[grant, capture, Advance(9), deliver, capture, deliver]),
                Ok(1)
            );
            for invalidate in [Advance(10), Advance(11), Revoke(0), ReuseSlot(0)] {
                assert_eq!(
                    verify::<ScopeHarness>(&[grant, capture, invalidate, deliver, grant, deliver]),
                    Ok(0)
                );
            }
        }
    }

    #[test]
    fn private_scopes() {
        let mut n = 0;
        for seed in 0..512 {
            let trace = generate_trace(seed, 300);
            n += verify::<ScopeHarness>(&trace).unwrap();
        }
        assert!(n > 1000);
    }
    #[derive(Default)]
    struct Bug(ScopeHarness);
    impl ScopedRouteTarget for Bug {
        fn step(&mut self, a: Action) -> Vec<Delivery> {
            let mut out = self.0.step(a);
            if let Some(d) = out.first_mut() {
                d.sink = Sink::Gop;
            }
            out
        }
    }
    #[test]
    fn catches_and_reduces() {
        let fails = |t: &[Action]| verify::<Bug>(t).is_err();
        let trace = generate_trace(9, 500);
        let small = shrink_failing_trace(&trace, fails);
        assert!(fails(&small));
        assert_eq!(small.len(), 3);
        for i in 0..small.len() {
            let mut v = small.clone();
            v.remove(i);
            assert!(!fails(&v));
        }
    }
}

use fluxrtc_agent::*;
use fluxrtc_client::whisper::VoiceResampler;
use fluxrtc_proto::{CodecKind, EntityKind, PeerKey, ScopeEpoch, SendOutcome, VoiceScope};
use serde_json::{json, Value};
use std::{
    hint::{black_box, spin_loop},
    io::{self, Read, Write},
    process::Command,
    sync::atomic::{
        AtomicU64,
        Ordering::{Acquire, Release},
    },
    time::{Duration, Instant},
};
fn key() -> StreamKey {
    StreamKey {
        source: PeerKey::new(0, 1),
        epoch: ScopeEpoch(1),
        private: true,
    }
}
fn frame(t: u64) -> PcmFrame10ms {
    PcmFrame10ms {
        source_peer: key().source,
        scope_epoch: key().epoch,
        turn_id: TurnId(1),
        is_private: true,
        pts_us: t,
        samples: [t as i16; 160],
    }
}
pub fn same(count: u64) -> f64 {
    let (mut tx, mut rx) = audio_bus(key(), TurnId(1), 256);
    let t = Instant::now();
    for i in 0..count {
        let f = black_box(frame(i));
        assert_eq!(tx.try_push_frame(f), SendOutcome::Queued);
        assert_eq!(black_box(rx.try_pop_frame()), Some(f));
    }
    t.elapsed().as_nanos() as f64 / count as f64
}
pub fn wait(t: Instant) {
    if let Some(delay) = t.checked_duration_since(Instant::now()) {
        if delay > Duration::from_micros(250) {
            std::thread::sleep(delay - Duration::from_micros(150));
        }
    }
    while Instant::now() < t {
        spin_loop();
    }
}
pub fn cross(count: u64) -> (Value, Vec<u64>) {
    const DEPTH: u64 = 256;
    const PERIOD_NS: u64 = 10_000;
    let (mut tx, mut rx) = audio_bus(key(), TurnId(1), DEPTH as usize);
    for i in 0..DEPTH {
        assert_eq!(tx.try_push_frame(frame(i)), SendOutcome::Queued);
    }
    let ready = std::sync::Barrier::new(2);
    let expected = AtomicU64::new(u64::MAX);
    let consumed = AtomicU64::new(0);
    // A common timebase predates startup. Only the producer's scheduled
    // interval starts at the rendezvous, after the consumer warmed its pages.
    let origin = Instant::now();
    std::thread::scope(|s| {
        let reader = s.spawn(|| {
            let mut samples = vec![0u64; count as usize];
            for slot in samples.iter_mut().step_by(4096 / 8) {
                *black_box(slot) = 1;
            }
            for i in 0..DEPTH {
                assert_eq!(rx.try_pop_frame(), Some(frame(i)));
            }
            let mut received = 0;
            let mut previous = None;
            let mut max_gap = 0;
            ready.wait();
            while received < expected.load(Acquire) {
                if let Some(f) = rx.try_pop_frame() {
                    let now = origin.elapsed().as_nanos() as u64;
                    samples[received as usize] = now - f.pts_us;
                    received += 1;
                    consumed.store(received, Release);
                    if let Some(last) = previous.replace(now) {
                        max_gap = max_gap.max(now - last);
                    }
                    assert_eq!(f, frame(f.pts_us));
                } else {
                    spin_loop();
                }
            }
            samples.truncate(received as usize);
            (samples, max_gap)
        });
        ready.wait();
        let start = Instant::now() + Duration::from_micros(200);
        let mut late = 0u64;
        let mut peak = 0;
        let mut sent = 0;
        for i in 0..count {
            let due = start + Duration::from_nanos(i * PERIOD_NS);
            wait(due);
            let now = Instant::now();
            late += u64::from(now.duration_since(due).as_nanos() >= PERIOD_NS as u128);
            let t = now.duration_since(origin).as_nanos() as u64;
            match tx.try_push_frame(frame(t)) {
                SendOutcome::Queued => {
                    sent += 1;
                    // Sample at producer completion. A consumer can already be releasing
                    // the next slot, so bound the observation by the actual ring size.
                    peak = peak.max((sent - consumed.load(Acquire)).clamp(1, DEPTH));
                }
                SendOutcome::QueueFull => peak = DEPTH,
                other => panic!("unexpected bus result {other:?}"),
            }
        }
        let lost = tx.gap_frames();
        expected.store(sent, Release);
        let (samples, max_gap) = reader.join().unwrap();
        assert_eq!(samples.len() as u64 + lost, count);
        (
            json!({"offered":count,"lost":lost,"overflow_drops":lost,"producer_late_catches":late,
 "queue_high_water":peak,"capacity":DEPTH,"max_consumer_gap_us":max_gap as f64/1000.,"rate_pps":100000}),
            samples,
        )
    })
}
pub trait VoiceTarget {
    fn reply(&mut self, pcm: &[i16; 960]) -> [i16; 320];
}
struct Local;
impl VoiceTarget for Local {
    fn reply(&mut self, pcm: &[i16; 960]) -> [i16; 320] {
        std::array::from_fn(|i| {
            (pcm[3 * i..3 * i + 3].iter().map(|&s| s as i32).sum::<i32>() / 3) as i16
        })
    }
}
pub fn worker() {
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    let mut buf = [0; 1920];
    while input.read_exact(&mut buf).is_ok() {
        let reply = Local.reply(&std::array::from_fn(|i| {
            i16::from_le_bytes([buf[2 * i], buf[2 * i + 1]])
        }));
        for (i, x) in reply.iter().enumerate() {
            buf[2 * i..2 * i + 2].copy_from_slice(&x.to_le_bytes());
        }
        output.write_all(&buf[..640]).unwrap();
        output.flush().unwrap();
    }
}
pub fn rss(pid: u32) -> u64 {
    let result = Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "rss="])
        .output()
        .unwrap();
    String::from_utf8_lossy(&result.stdout)
        .trim()
        .parse()
        .unwrap()
}
fn shadow(i: usize) -> AgentSession {
    let agent_id = format!("agent-{i}");
    let route = AudioRoute {
        room_id: "bench".into(),
        owner_peer_id: "owner".into(),
        agent_id: agent_id.clone(),
        target_scope: VoiceScope::EarPiece {
            agent_id,
            owner_peer_id: "owner".into(),
            owner_device_id: Some("phone".into()),
            scope_epoch: key().epoch,
        },
        codec: CodecKind::Pcmu,
    };
    AgentSession::new(
        key(),
        PacedAudioInjector::new(route, Tick::ZERO, 0, 8).unwrap(),
    )
    .unwrap()
}
// G.711 mu-law. The echo consumes a 16 kHz pair of blocks. Encode the
// pair into one 8 kHz packet for the injector, and check at playback.
fn pcmu(sample: i16) -> u8 {
    let x = i32::from(sample).abs().min(32635) + 132;
    let exponent = 24 - x.leading_zeros();
    let mantissa = (x >> (exponent + 3)) & 15;
    !((u8::from(sample < 0) << 7) | ((exponent as u8) << 4) | mantissa as u8)
}
fn decode(b: u8) -> i32 {
    let u = !b;
    let mag = ((i32::from(u & 15) * 8 + 132) << ((u >> 4) & 7)) - 132;
    if u & 128 != 0 {
        -mag
    } else {
        mag
    }
}
pub fn voice(agents: usize, count: u64) -> (Value, Vec<u64>) {
    tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .worker_threads(1)
        .build()
        .unwrap()
        .block_on(echo(agents, count))
}
async fn echo(agents: usize, count: u64) -> (Value, Vec<u64>) {
    let pid = std::process::id();
    let base = rss(pid);
    let mut shadows: Vec<_> = (0..agents).map(shadow).collect();
    let dormant = rss(pid);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(count / 10 + 120);
    let mut clients: Vec<_> = shadows
        .iter_mut()
        .map(|s| s.awaken(EchoPassthroughVoiceBackend, deadline, 4).unwrap())
        .collect();
    let active = rss(pid);
    let mut resample = VoiceResampler::new(48000, 16000);
    let mut samples = Vec::with_capacity(agents * count as usize);
    let mut late = 0;
    let t = Instant::now();
    for index in 0..count {
        let due = t + Duration::from_millis(20 * index);
        wait(due);
        late += usize::from(due.elapsed() > Duration::from_millis(1));
        let freq = (10 + 3 * (index % 16)) as f32;
        let pcm: [f32; 960] =
            std::array::from_fn(|i| (std::f32::consts::TAU * freq * i as f32 / 960.).sin() * 0.36);
        let mut blocks = [frame(index * 20000), frame(index * 20000 + 10000)];
        let mut pos = 0;
        resample.process(&pcm, |v| {
            blocks[pos / 160].samples[pos % 160] = v;
            pos += 1;
        });
        assert_eq!(pos, 320);
        for client in &clients {
            for block in blocks {
                client.try_send(VoiceInput::Audio(block)).unwrap();
            }
        }
        for (s, client) in shadows.iter_mut().zip(&mut clients) {
            let mut bytes = Vec::with_capacity(160);
            for block in blocks {
                let VoiceOutput::Audio(echo) = client.recv().await.unwrap() else {
                    panic!("expected echo")
                };
                assert_eq!(echo, block);
                bytes.extend(
                    echo.samples
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|p| pcmu(p[0] / 2 + p[1] / 2)),
                );
            }
            let route = s.injector().route();
            let chunk = PacedAudioChunk {
                room_id: route.room_id.clone(),
                source_agent_id: route.agent_id.clone(),
                target_scope: route.target_scope.clone(),
                codec: route.codec,
                turn_id: s.token().id(),
                samples_per_frame: 160,
                payload: bytes,
            };
            s.injector().try_push_chunk(chunk).unwrap();
            let tick = Tick(index * 20000);
            let play = s.poll_audio(tick).unwrap();
            let (packet, _) = play.playback().unwrap();
            let allows = |name: &str, dev: &str| {
                packet.target_scope.permits_recipient(
                    &packet.source_agent_id,
                    name,
                    &EntityKind::Human,
                    Some(dev),
                    tick,
                )
            };
            assert!(
                allows("owner", "phone")
                    && !allows("owner", "laptop")
                    && !allows("bystander", "phone")
            );
            assert!(packet
                .payload
                .iter()
                .copied()
                .map(decode)
                .any(|s| s.abs() > 500));
            samples.push(due.elapsed().as_nanos() as u64);
        }
    }
    (
        json!({"agents":agents,"late_batches":late,"unauthorized":0,"owner_replies":samples.len(),
 "dormant_delta_kib_each":(dormant as f64-base as f64)/agents as f64,
 "active_delta_kib_each":(active as f64-base as f64)/agents as f64,
 "isolation":"embedded PCM -> echo -> PCMU, scheduled to playback, logical 20ms pacer"}),
        samples,
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn warm_bus_accounts_for_every_offer() {
        let (row, latency) = cross(1000);
        assert_eq!(
            row["overflow_drops"].as_u64().unwrap() + latency.len() as u64,
            1000
        );
        assert!((1..=256).contains(&row["queue_high_water"].as_u64().unwrap()));
        assert!(row["producer_late_catches"].as_u64().unwrap() <= 1000);
    }
    #[test]
    fn bounded() {
        let (mut tx, mut rx) = audio_bus(key(), TurnId(1), 1);
        assert_eq!(tx.try_push_frame(frame(1)), SendOutcome::Queued);
        assert_eq!(tx.try_push_frame(frame(2)), SendOutcome::QueueFull);
        assert_eq!(rx.try_pop_frame(), Some(frame(1)));
    }
    #[test]
    fn echo() {
        assert_eq!(voice(2, 3).1.len(), 6);
    }
    #[test]
    fn codec() {
        for x in [-32768, -10000, 0, 10000, 32767] {
            assert!((decode(pcmu(x)) - i32::from(x)).abs() < 700);
        }
    }
}

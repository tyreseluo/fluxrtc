#![forbid(unsafe_code)]
use clap::Parser;
use fluxrtc_bench::{
    adapters::{livekit, rtc},
    lifecycle,
    report::Report,
    route::{run, Naive, Production, RouteTarget},
    voice,
};
use fluxrtc_sim::{
    channel::Profile,
    weaknet_eval::{self, Cache, Direction},
};
use rand::{rngs::StdRng, seq::SliceRandom, SeedableRng};
use serde_json::json;
use std::{path::PathBuf, time::Instant};

#[derive(Parser, Debug)]
struct Args {
    #[arg(long, default_value = "A,B,C,D", value_delimiter = ',')]
    suite: Vec<String>,
    #[arg(
        long,
        default_value = "fluxrtc,naive,webrtc-rs,livekit",
        value_delimiter = ','
    )]
    stacks: Vec<String>,
    #[arg(long, value_delimiter = ',')]
    workers: Vec<usize>,
    #[arg(long, value_delimiter = ',')]
    fanout: Vec<usize>,
    #[arg(long, default_value_t = 42)]
    seed: u64,
    #[arg(long, default_value_t = 5)]
    repeat: usize,
    #[arg(long, default_value = "results/local")]
    out: PathBuf,
    #[arg(long)]
    smoke: bool,
    #[arg(long, hide = true)]
    pcm_worker: bool,
    #[arg(long, default_value_t = 60)]
    seconds: usize,
}
fn route(mut target: impl RouteTarget, n: usize, count: u64) -> serde_json::Value {
    run(&mut target, 1000);
    let t = Instant::now();
    let checksum = run(&mut target, count);
    let sec = t.elapsed().as_secs_f64();
    let outputs = n as u64 * count;
    assert_eq!(target.counters(), (outputs + n as u64 * 1000, 0, 0));
    json!({
        "inputs": count,
        "delivered": outputs,
        "lost": 0,
        "mpps": outputs as f64/sec/1e6,
        "ns_per_out": sec*1e9/outputs as f64,
        "checksum": checksum,
        "fanout": n
    })
}
fn trace_seed(
    master: u64,
    suite: &str,
    profile: &Profile,
    round: usize,
    phase: u32,
    trial: u32,
) -> u64 {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(&(master, suite, profile, round, phase, trial)).unwrap();
    u64::from_le_bytes(Sha256::digest(bytes)[..8].try_into().unwrap())
}
#[test]
fn trace_seeds_are_distinct() {
    let p = Profile {
        loss: 0.3,
        burst: 8,
        rtt_ms: 80,
        jitter_ms: 0,
        bps: 10_000_000,
    };
    let mut seen = std::collections::HashSet::new();
    for round in 0..5 {
        for i in 0..200 {
            assert!(seen.insert(trace_seed(42, "video", &p, round, i % 20, i / 20)));
        }
    }
}
fn weak(report: &mut Report, master: u64, smoke: bool) {
    for loss in [0., 0.1, 0.3, 0.4] {
        for burst in [3, 8, 20] {
            for rtt_ms in [20, 80, 200] {
                for jitter_ms in [0, 20] {
                    let profile = Profile {
                        loss,
                        burst,
                        rtt_ms,
                        jitter_ms,
                        bps: 10_000_000,
                    };
                    for dir in [Direction::Up, Direction::Down, Direction::Both] {
                        let seed = trace_seed(
                            master,
                            &format!("D-audio-{dir:?}"),
                            &profile,
                            report.round,
                            0,
                            0,
                        );
                        for copies in 1..=3 {
                            let audio = weaknet_eval::audio(
                                profile,
                                seed,
                                dir,
                                copies,
                                if smoke { 1000 } else { 30000 },
                            );
                            report.row(
                                "D-audio",
                                ["primary","RED2","RED3"][copies-1],
                                json!({"profile":profile,"direction":dir,"seed":seed,"audio":audio}),
                                vec![],
                            );
                        }
                    }
                    let seed = trace_seed(master, "D-video", &profile, report.round, 0, 0);
                    for cache in [Cache::Hit, Cache::Missing, Cache::Expired, Cache::Denied] {
                        let phases: Vec<_> = (0..if smoke { 20 } else { 200 })
                            .map(|i| {
                                weaknet_eval::video(
                                    profile,
                                    trace_seed(
                                        master,
                                        "D-video",
                                        &profile,
                                        report.round,
                                        i % 20,
                                        i / 20,
                                    ),
                                    i % 20 * 100,
                                    cache,
                                )
                            })
                            .collect();
                        let first = phases
                            .iter()
                            .filter_map(|p| p.first_ms.map(|v| v * 1_000_000))
                            .collect();
                        let freeze = phases
                            .iter()
                            .filter_map(|p| p.freeze_ms.map(|v| v * 1_000_000))
                            .collect();
                        let name = format!("{cache:?}");
                        let catchup = phases
                            .iter()
                            .filter_map(|p| p.catchup_ms.map(|v| v * 1_000_000))
                            .collect::<Vec<_>>();
                        report.row("D-catchup",&name,json!({"profile":profile,"seed":seed,"unrecovered":phases.len()-catchup.len()}),catchup);

                        report.row("D-freeze",&name,json!({
                            "profile": profile,
                            "seed": seed,
                            "unrecovered": phases.iter().filter(|p| p.freeze_ms.is_none()).count(),
                            "pli_requests": phases.iter().map(|p| p.freeze_pli_count).sum::<u32>()
                        }),freeze);
                        let mut row = json!({
                            "profile": profile,
                            "seed": seed,
                            "unrecovered": phases.iter().filter(|p| p.first_ms.is_none()).count(),
                            "pli_requests": phases.iter().map(|p| p.join_pli_count).sum::<u32>()
                        });
                        row["phases"] = json!(phases);
                        report.row("D-video", &name, row, first);
                    }
                }
            }
        }
    }
}
fn main() {
    let mut a = Args::parse();
    if a.workers.is_empty() {
        a.workers = if a.smoke { vec![1] } else { vec![1, 6, 18] };
    }
    if a.fanout.is_empty() {
        a.fanout = if a.smoke {
            vec![1, 8]
        } else {
            vec![1, 8, 32, 128]
        };
    }
    assert!(a.fanout.iter().all(|n| (1..=128).contains(n)));
    if a.pcm_worker {
        return voice::worker();
    }
    assert!((1..=600).contains(&a.seconds));
    assert!(a.repeat > 0 && a.workers.iter().all(|w| *w > 0 && *w <= 18));
    assert!(a
        .suite
        .iter()
        .all(|s| matches!(s.as_str(), "A" | "B" | "C" | "D")));
    assert!(a
        .stacks
        .iter()
        .all(|s| matches!(s.as_str(), "fluxrtc" | "naive" | "livekit" | "webrtc-rs")));
    let suite = |x: &str| a.suite.iter().any(|s| s == x);
    let mut report = Report::new(&a.out);
    let mut rng = StdRng::seed_from_u64(a.seed);
    let mut stacks = a.stacks.clone();
    let count = if a.smoke { 30 } else { a.seconds * 50 };
    let warm = if a.smoke { 10 } else { a.seconds.min(10) * 50 };
    let pulses = if a.smoke {
        5
    } else {
        (a.seconds * 100).div_ceil(26)
    };
    if suite("C") {
        for trial in 0..if a.smoke { 2 } else { 30 } {
            report.round = trial;
            stacks.shuffle(&mut rng);
            for stack in stacks.iter().filter(|s| s.as_str() != "naive") {
                let mut row = lifecycle::spawn(stack, a.workers[0]);
                row["first_exec"] = json!(trial == 0);
                report.row("C-exec", stack, row, vec![]);
            }
        }
    }
    for round in 0..if a.smoke { 1 } else { a.repeat } {
        report.round = round;
        stacks.shuffle(&mut rng);
        if suite("B") && stacks.iter().any(|s| s == "fluxrtc" || s == "webrtc-rs") {
            let (row, hist) = rtc::calibrate(count);
            report.row("B-calibration", "direct str0m", row, hist);
        }
        for stack in &stacks {
            let native = stack == "fluxrtc";
            if suite("A") && native {
                report.row(
                    "A0",
                    "AudioBus",
                    json!({"ns_per_pair":voice::same(1_000_000)}),
                    vec![],
                );
                let (row, hist) = voice::cross(if a.smoke { 5000 } else { 1_000_000 });
                report.row("A1", "AudioBus", row, hist);
                for agents in [1, 10, 100, 1000] {
                    let (row, hist) = voice::voice(agents, if a.smoke { 4 } else { count as u64 });
                    report.row("A2", "AgentSession / embedded", row, hist);
                }
            }
            if suite("A") && stack == "livekit" {
                let (row, hist) = livekit::run(a.workers[0], pulses, None);
                report.row("A2-ipc", "LiveKit 1.14.1 SDK + IPC", row, hist);
            }
            if suite("B") && (native || stack == "naive") {
                for n in [1, 8, 32, 128] {
                    let inputs = if a.smoke { 10000 } else { 1000000 };
                    if native {
                        report.row(
                            "B0",
                            "FluxRTC Router + PacketArena",
                            route(Production::new(n), n, inputs),
                            vec![],
                        );
                    } else {
                        report.row("B0", "naive-clone", route(Naive::new(n), n, inputs), vec![]);
                    }
                }
            }
            if (suite("B") || suite("C")) && stack != "naive" {
                let worker_list = if suite("B") {
                    &a.workers[..]
                } else {
                    &a.workers[..1]
                };
                for &workers in worker_list {
                    let sizes: Vec<_> = if suite("B") {
                        a.fanout.clone()
                    } else {
                        vec![9]
                    };
                    let mut measured = false;
                    for n in sizes {
                        let (engine, row, hist) = if stack == "livekit" {
                            if n > 32 {
                                continue;
                            }
                            let (row, hist) = livekit::run(workers, pulses, Some(n));
                            ("LiveKit 1.14.1 (FFI WebRTC)", row, hist)
                        } else {
                            let (row, hist) = rtc::run(n, !native, workers, warm, count);
                            (
                                if native {
                                    "FluxRTC Mux + Router"
                                } else {
                                    "webrtc-rs 0.14.0"
                                },
                                row,
                                hist,
                            )
                        };
                        measured = true;
                        if suite("C") {
                            report.row(
                                "C-media",
                                engine,
                                json!({
                                "workers":workers, "fanout":n, "peers":n+1,
                                "idle_mib":row["idle_rss_kib"].as_f64().unwrap()/1024.,
                                "active_mib":row["active_rss_kib"].as_f64().unwrap()/1024.,
                                "group_setup_ms":row["group_setup_ms"],
                                "cold_group_setup_ms":row["cold_group_setup_ms"],
                                "peer_join_to_first_media_ms":row["peer_join_to_first_media_ms"],
                                "profile":row["profile"]
                                }),
                                vec![],
                            );
                        }
                        if suite("B") {
                            report.row(
                                if stack == "livekit" {
                                    "B2-sdk-pcm"
                                } else {
                                    "B2"
                                },
                                engine,
                                row,
                                hist,
                            );
                        }
                    }
                    assert!(
                        measured,
                        "LiveKit FFI requires at least one requested fanout <=32"
                    );
                }
            }
        }
        if suite("D") {
            weak(&mut report, a.seed, a.smoke);
        }
    }
}

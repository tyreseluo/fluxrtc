#![forbid(unsafe_code)]
use clap::Parser;
use fluxrtc_bench::{
    adapters::{livekit, rtc},
    lifecycle,
    report::Report,
    route::{run, Dense, Naive, RouteTarget},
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
    #[arg(long, hide = true)]
    ready: bool,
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
fn weak(report: &mut Report, seed: u64, smoke: bool) {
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
                    for cache in [Cache::Hit, Cache::Missing, Cache::Expired, Cache::Denied] {
                        let phases: Vec<_> = (0..if smoke { 20 } else { 200 })
                            .map(|i| {
                                weaknet_eval::video(
                                    profile,
                                    seed.wrapping_add(i),
                                    (i % 20 * 100) as u32,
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
    if a.ready {
        return lifecycle::server();
    }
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
    let enabled = |x: &str| a.stacks.iter().any(|s| s == x);
    let mut report = Report::new(&a.out);
    let mut rng = StdRng::seed_from_u64(a.seed);
    let mut stacks = a.stacks.clone();
    for round in 0..if a.smoke { 1 } else { a.repeat } {
        report.round = round;
        stacks.shuffle(&mut rng);
        for stack in &stacks {
            let native = stack == "fluxrtc";
            if suite("A") && native {
                report.row(
                    "A0",
                    "padded-spsc",
                    json!({"ns_per_pair":voice::same(1_000_000)}),
                    vec![],
                );
                let (row, hist) = voice::cross(if a.smoke { 5000 } else { 1_000_000 });
                report.row("A1", "padded-spsc", row, hist);
                for agents in [1, 10, 100, 1000] {
                    for ipc in [false, true] {
                        let (row, hist) = voice::voice(agents, if a.smoke { 4 } else { 3000 }, ipc);
                        report.row("A2", if ipc { "PCM-IPC" } else { "PCM-local" }, row, hist);
                    }
                }
            }
            if (suite("A") || suite("C")) && stack == "livekit" {
                let (row, hist) = livekit::run(a.workers[0], a.smoke);
                report.row("A2/C", "LiveKit 1.14.1 / Homebrew arm64", row, hist);
            }
            if suite("B") && (native || stack == "naive") {
                for n in [1, 8, 32, 128] {
                    let count = if a.smoke { 10000 } else { 1000000 };
                    if native {
                        report.row(
                            "B0",
                            "dense-reference",
                            route(Dense::new(n), n, count),
                            vec![],
                        );
                    } else {
                        report.row("B0", "naive-clone", route(Naive::new(n), n, count), vec![]);
                    }
                }
            }
            if suite("B") && (native || stack == "webrtc-rs") {
                for &workers in &a.workers {
                    for &n in &a.fanout {
                        let (row, hist) = rtc::run(
                            n,
                            !native,
                            workers,
                            if a.smoke { 10 } else { 500 },
                            if a.smoke { 30 } else { 3000 },
                        );
                        report.row(
                            "B2",
                            if native {
                                "str0m-reference"
                            } else {
                                "webrtc-rs 0.14.0 + reference SFU"
                            },
                            row,
                            hist,
                        );
                    }
                }
            }
        }
        if suite("D") {
            weak(&mut report, a.seed.wrapping_add(round as u64), a.smoke);
        }
    }
    if suite("C") && enabled("fluxrtc") {
        for i in 0..if a.smoke { 2 } else { 30 } {
            report.round = i;
            report.row(
                "C-exec",
                if i == 0 {
                    "first process"
                } else {
                    "warm process"
                },
                lifecycle::spawn(),
                vec![],
            );
        }
        report.round = 0;
        for peers in [0, 100, 500] {
            report.row(
                "C-memory",
                "str0m-reference",
                rtc::resident(peers, if a.smoke { 1 } else { 60 }),
                vec![],
            );
        }
    }
}

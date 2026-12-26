"""Regenerate the Markdown from raw observations without taking any new timings."""
from collections import defaultdict, Counter
from bisect import bisect_right
from itertools import product
from functools import lru_cache
from pathlib import Path
import hashlib
import json
import os
import platform
import random
import statistics
import subprocess
import sys

mode, directory, *args = sys.argv[1:]
root = Path(directory)
runs = root / "runs.jsonl"
manifest = root / "manifest.json"
tables = root / "README.tables.md"
rows = [json.loads(line) for line in runs.read_text().splitlines()]
files = [runs] + [root / r["histogram"] for r in rows if "histogram" in r]


def command(*argv):
    return subprocess.check_output(argv, text=True).strip()


def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


sha = {str(p.relative_to(root)): digest(p) for p in files}
if len(sha) != len(files):
    raise ValueError("histogram reused by multiple runs")


def trace_digest():
    # Reproduce the Rust seed domain, preserving struct field order.
    trace = hashlib.sha256()
    master = int(metadata["args"][metadata["args"].index("--seed")+1]) if "--seed" in metadata["args"] else 42
    distinct = set()
    for row in rows:
        if not row["suite"].startswith("D-"):
            continue
        profile = {key: row["profile"][key] for key in ("loss", "burst", "rtt_ms", "jitter_ms", "bps")}
        suite = "D-audio-" + row["direction"] if "direction" in row else "D-video"
        inputs = (master, suite, profile, row["round"])
        def seed(phase, trial):
            blob = json.dumps((*inputs, phase, trial), separators=(",", ":")).encode()
            return hashlib.sha256(blob).digest()[:8]
        if int.from_bytes(seed(0, 0), "little") != row["seed"]:
            raise ValueError("invalid trace seed")
        if row["engine"] == "primary" or (row["suite"] == "D-video" and row["engine"] == "Hit"):
            for i in range(len(row.get("phases", [0]))):
                value = seed(i % 20, i // 20)
                if value in distinct:
                    raise ValueError("trace reuse across independent trials")
                distinct.add(value)
                trace.update(value)
    return trace.hexdigest()



if mode == "record":
    sources = ["Cargo.lock", "benchmarks/competitors/webrtc-rs-sfu/Cargo.lock",
               "target/release/fluxrtc-bench", "target/release/alloc_probe",
               "benchmarks/competitors/webrtc-rs-sfu/target/release/webrtc-rs-sfu",
               "/tmp/fluxrtc-bench-cache/livekit-1.14.1/livekit/1.14.1/bin/livekit-server"]
    sources += ["scripts/bench.sh", "target/release/fluxrtcd", "target/release/flux_sfu",
                "crates/fluxrtc-bench/src/adapters/lk_echo.py",
                "crates/fluxrtc-bench/src/adapters/lk_fanout.py", "crates/fluxrtc-bench/tables.py"]
    metadata = dict(commit=command("git", "rev-parse", "HEAD"),
                    dirty=bool(command("git", "status", "--porcelain")),
                    host=platform.platform(), cores=os.cpu_count(),
                    rustc=command("rustc", "+1.98.0", "-Vv"), args=args,
                    artifacts=sha, inputs={p: digest(Path(p)) for p in sources if Path(p).exists()},
                    cache_line=command("sysctl", "-n", "hw.cachelinesize") if sys.platform == "darwin" else None,
                    cpu=command("sysctl", "-n", "machdep.cpu.brand_string") if sys.platform == "darwin" else platform.processor(),
                    profile="release, locked", config_sha256=hashlib.sha256(json.dumps(args).encode()).hexdigest(), traffic="B2 RTP 80 B zero-padded Opus at 50 pps, B2 FFI decoded PCM marker every 260 ms, IPv4 localhost",
                    python_rtc="livekit==1.0.20", macos_livekit_bottle="38a7ee14bf3c71628e4f214be87f72a41f96d3a7aec01e7857cab388c24c4399")
    metadata["trace_sha256"] = trace_digest()
else:
    metadata = json.loads(manifest.read_text())
    if metadata["trace_sha256"] != trace_digest():
        raise ValueError("trace digest mismatch")
    if metadata["artifacts"] != sha:
        raise ValueError("raw run or histogram digest mismatch")


def fmt(x):
    if x is None:
        return "N/M"
    return f"{x:.6g}" if isinstance(x, float) else str(x)


def ci(values):
    if len(values) < 2:
        return "N/M"
    rng = random.Random(42)
    means = sorted(statistics.mean(rng.choices(values, k=len(values))) for _ in range(2000))
    return f"{fmt(means[49])}–{fmt(means[1949])}"


def line(*cells):
    return "| " + " | ".join(map(fmt, cells)) + " |"


def validate_matrix():
    args = metadata["args"]
    if hashlib.sha256(json.dumps(args).encode()).hexdigest() != metadata["config_sha256"]:
        raise ValueError("configuration digest mismatch")
    if args == ["--profile-alloc"]:
        return

    def opt(name, default):
        return args[args.index(name)+1] if name in args else default

    smoke = "--smoke" in args
    rounds = range(1 if smoke else int(opt("--repeat", 5)))
    workers = list(map(int, opt("--workers", "1" if smoke else "1,6,18").split(",")))
    sizes = list(map(int, opt("--fanout", "1,8" if smoke else "1,8,32,128").split(",")))
    stacks = opt("--stacks", "").split(",")
    suites = opt("--suite", "").split(",")
    engines = {"fluxrtc": "FluxRTC Mux + Router", "webrtc-rs": "webrtc-rs 0.14.0",
               "livekit": "LiveKit 1.14.1 (FFI WebRTC)"}
    wanted = Counter()

    def need(suite, engine, idx, n=None, w=None, profile=None, direction=None):
        wanted[suite, engine, idx, n, w, profile, direction] += 1

    for key in stacks:
        if "C" in suites and key in engines:
            for idx in range(2 if smoke else 30):
                need("C-exec", key, idx, None, workers[0])
        for idx in rounds:
            if "A" in suites and key == "fluxrtc":
                need("A0", "AudioBus", idx)
                need("A1", "AudioBus", idx)
                for agents in (1, 10, 100, 1000):
                    need("A2", "AgentSession / embedded", idx, agents)
            if "A" in suites and key == "livekit":
                need("A2", "LiveKit 1.14.1 SDK + IPC", idx, None, workers[0])
            if "B" in suites and key in ("fluxrtc", "naive"):
                for n in (1, 8, 32, 128):
                    need("B0", "naive-clone" if key == "naive" else "FluxRTC Router + PacketArena", idx, n)
            if key not in engines:
                continue
            for w, n in product(workers if "B" in suites else workers[:1], sizes if "B" in suites else [9]):
                if key == "livekit" and n > 32:
                    continue
                for suite in ("B", "C"):
                    if suite in suites:
                        need("B2" if suite == "B" else "C-media", engines[key], idx, n, w)
    for idx in rounds:
        if "B" in suites and set(stacks).intersection(("fluxrtc", "webrtc-rs")):
            need("B-calibration", "direct str0m", idx, 1, 1)
        if "D" in suites:
            for p in product((0, .1, .3, .4), (3, 8, 20), (20, 80, 200), (0, 20)):
                for direction, engine in product(("Up", "Down", "Both"), ("primary", "RED2", "RED3")):
                    need("D-audio", engine, idx, profile=p, direction=direction)
                for suite, engine in product(("D-video", "D-freeze", "D-catchup"), ("Hit", "Missing", "Expired", "Denied")):
                    need(suite, engine, idx, profile=p)
    got = Counter()
    for r in rows:
        if r["suite"] == "alloc":
            continue
        p = tuple(r["profile"][k] for k in ("loss", "burst", "rtt_ms", "jitter_ms")) if r["suite"].startswith("D-") else None
        got[r["suite"], r["engine"], r["round"], r.get("fanout", r.get("agents")), r.get("workers"), p, r.get("direction")] += 1
    if not wanted or got != wanted:
        raise ValueError(f"matrix mismatch: missing {list((wanted-got).items())[:2]}, extra {list((got-wanted).items())[:2]}")


def merged_quantile(histograms, weights, q):
    # Binary search the exact CDF of the weighted union. Equivalent to
    # concatenating sorted runs with replacement, without copying millions of samples.
    total = sum(len(h)*w for h, w in zip(histograms, weights))
    if not total:
        return None
    rank = (total*q+999)//1000
    lo, hi = 0, max(h[-1] for h in histograms if h)
    while lo < hi:
        x = (lo+hi)//2
        if sum(w*bisect_right(h, x) for h, w in zip(histograms, weights)) >= rank:
            hi = x
        else:
            lo = x+1
    return lo/1000


@lru_cache(None)
def resamples(n):
    rng = random.Random(42)
    return [tuple(sample.count(i) for i in range(n))
            for sample in (rng.choices(range(n), k=n) for _ in range(2000))]


def quantile_ci(histograms, q, denominator=None):
    n = len(histograms)

    @lru_cache(None)
    def get(weights):
        v = merged_quantile(histograms, weights, q)
        if denominator is None:
            return v
        base = merged_quantile(denominator, weights, q)
        return v/base if base and v is not None else None

    point = get((1,)*n)
    if n == 1 or point is None:
        return fmt(point)
    estimates = [get(w) for w in resamples(n)]
    if None in estimates:
        return f"{fmt(point)} [censored]"
    estimates.sort()
    return f"{fmt(point)} [{fmt(estimates[49])}, {fmt(estimates[1949])}]"


validate_matrix()
out = ["# FluxRTC measurement harness", "", f"{metadata['cpu']} · {metadata['cores']} logical CPUs · {metadata['host']}",
       "", "Smoke validation only." if "--smoke" in metadata["args"] else "Fixed offered load. No capacity ranking.",
       "", "[Manifest](manifest.json) · [Raw runs](runs.jsonl). Raw histogram files contain sorted nanoseconds.",
       "B0 measures Router + PacketArena with post-route bounded delivery. Allocation scope excludes the network.",
       "A1 uses two threads without core pinning. PCM timings include scheduled queue delay. LiveKit is a public SDK echo, with no private-routing comparison.",
       "B2 uses one room per child SFU, with independent worker counts. CPU excludes generators. LiveKit FFI decoded markers have a separate clock boundary and unit from RTP.",
       "C-exec uses stock fluxrtcd (signaling), LiveKit and the webrtc-rs adapter. C-media uses child SFUs including the separate FluxRTC Mux process. First exec does not imply cold disk.",
       "D uses frame-level simulation. A packet received after 100 ms is a gap. PLC is excluded. Video percentiles exclude unrecovered trials, counted separately.",
       "No stable p99.9 ranking below one million observations. N/M indicates insufficient measurements.", "",

       "## Run details", "", "<details><summary>All measurements and raw histograms</summary>", "", line("Suite", "Adapter", "Round", "Status", "Measurements", "Samples", "p50 µs", "p95 µs", "p99 µs", "p99.9 µs"),
       "|" + "---|" * 10]
groups = defaultdict(list)
checksums = {}
latencies = defaultdict(list)
weak = defaultdict(list)
if sorted(r["fanout"] for r in rows if r["suite"] == "alloc") != [1, 8, 32, 128]:
    raise ValueError("missing allocation probe")

for row in rows:
    suite = row["suite"]
    key = row["engine"]
    skip = {"suite", "engine", "round", "status", "phases", "per_room", "samples", "histogram",
            "p50_us", "p95_us", "p99_us", "p999_us"}
    if "histogram" in row:
        data = json.loads((root / row["histogram"]).read_text())
        if len(data) != row["samples"] or data != sorted(data):
            raise ValueError("bad histogram")
        for p in (50, 95, 99, 999):
            scale = 1000 if p == 999 else 100
            if row[f"p{p}_us"] != data[(len(data)*p+scale-1)//scale-1] / 1000:
                raise ValueError("percentile mismatch")
    if suite == "alloc" and any(row[k] for k in ("alloc_calls", "alloc_bytes", "dealloc_calls", "realloc_calls", "drops", "outstanding")):
        raise ValueError("allocation contract failed")
    if suite == "alloc" and (row["positive_control"] != 1 or row["outputs"] != row["inputs"] * row["fanout"]):
        raise ValueError("bad allocation positive control or missing egress")
    if suite == "A1" and row["samples"] + row["lost"] != row["offered"]:
        raise ValueError("AudioBus accounting mismatch")
    if suite == "A2" and "agents" in row and (row["unauthorized"] or row["owner_replies"] != row["samples"]):
        raise ValueError("private audio isolation failed")
    if suite == "B0":
        if checksums.setdefault((row["fanout"], row["inputs"]), row["checksum"]) != row["checksum"]:
            raise ValueError("B0 workloads do not agree")
    if suite in ("B2", "B-calibration"):
        if (row["samples"] != row["delivered"] or row["sent"] + row["unsent"] != row["offered"]
                or row["lost"] + row["delivered"] != row["sent"] * row["fanout"]
                or not 0 < row["during_window"] <= row["delivered"]):
            raise ValueError("inconsistent B2 delivery accounting")
        if "per_subscriber" in row:
            counts = row["per_subscriber"]
            if len(counts) != row["fanout"] or min(counts) <= 0 or max(counts) > row["sent"] or sum(counts) != row["delivered"]:
                raise ValueError("missing or duplicate LiveKit subscriber deliveries")
        elif len(row["sequence_offsets"]) != row["fanout"] or None in row["sequence_offsets"]:
            raise ValueError("missing RTP correlation")
    if suite in ("B2", "B-calibration", "A1", "A2"):
        latencies[suite, key, row.get("fanout", row.get("agents", 0)), row.get("workers", 1)].append(row)
    if suite.startswith("D-") and row["profile"]["burst"] == 8 and row["profile"]["rtt_ms"] == 80 and not row["profile"]["jitter_ms"]:
        if row.get("direction", "Down") == "Down":
            weak[suite, row["profile"]["loss"], key].append(row)
    if suite == "D-audio":
        a = row["audio"]
        if not 0 <= a["repaired"] <= a["received"] <= a["frames"] or abs(a["playable_pct"] + a["gap_pct"] - 100) > 1e-6:
            raise ValueError("inconsistent audio accounting")
    if suite in ("B0", "B2") and "mpps" in row:
        groups[suite, key, row["fanout"], row.get("workers", 1)].append(row["mpps"])
    metrics = []
    for k, v in row.items():
        if k not in skip:
            if isinstance(v, dict):
                metrics.extend(f"{field}={fmt(value)}" for field, value in v.items())
            else:
                metrics.append(f"{k}={fmt(v)}")
    samples = f"[{row['samples']}]({row['histogram']})" if "histogram" in row else "—"
    out.append(line(suite, key, row.get("round", 0), row["status"], " · ".join(metrics), samples,
                    *(row.get(k, "—") for k in ("p50_us", "p95_us", "p99_us", "p999_us"))))

out += ["", "</details>", "", "## Goodput across independent rounds", "",
        "Bootstrap percentile interval for mean delivered Mpps, 2,000 resamples with seed 42.", "",
        line("Suite", "Engine", "Fanout", "Workers", "Runs", "Mean Mpps", "95% CI"), "|" + "---|" * 7]
for key, values in sorted(groups.items()):
    out.append(line(*key, len(values), statistics.mean(values), ci(values)))
out += ["", "## Steady-state allocations", ""]
for r in rows:
    if r["suite"] == "alloc":
        out.append(f"- N={r['fanout']}, {r['inputs']:,} packets, {r['outputs']:,} outputs, 0 calls / 0 B")
out += ["", "## Pooled latency in µs [95% CI]", "",
        "2,000 independent-round bootstrap samples. Each resample merges raw histograms before quantile selection.",
        "N denotes agents or subscribers. Tail estimates under one million samples are descriptive only.",
        "", line("Suite", "Engine", "N", "Workers", "Samples", "p50", "p99", "p99.9"), "|" + "---|"*8]


def raw(group):
    return [json.loads((root / r["histogram"]).read_text()) if "histogram" in r else []
            for r in sorted(group, key=lambda r: r["round"])]


for key, group in sorted(latencies.items()):
    hist = raw(group)
    out.append(line(*key, sum(map(len, hist)), *(quantile_ci(hist, q) for q in (500, 990, 999))))
    other = ("B2", "webrtc-rs 0.14.0", *key[2:])
    if key[1] == "FluxRTC Mux + Router" and other in latencies:
        pair = raw(latencies[other])
        out.append(line("B2", "Paired latency ratio FluxRTC / webrtc-rs", *key[2:], "—",
                        *(quantile_ci(hist, q, pair) for q in (500, 990, 999))))
if weak:
    out += ["", "## Weak network simulation", "",
            "All rounds, B = 8 packets, RTT = 80 ms, jitter = 0 ms. Other profiles are in run details.",
            "", line("Downlink loss", "Mode", "Playable by 100 ms", "Repaired", "Residual gap", "Wire overhead"), "|" + "---|" * 6]
    for (suite, loss, engine), group in sorted(weak.items()):
        if suite == "D-audio":
            out.append(line(f"{loss:.0%}", engine,
                            *(f"{statistics.mean(r['audio'][k] for r in group):.2f}%" for k in ("playable_pct", "repaired_pct", "gap_pct", "overhead_pct"))))
    out += ["", line("Loss per link", "Event", "Cache", "p50 µs", "p95 µs", "Unrecovered"), "|" + "---|" * 6]
    for (suite, loss, engine), group in sorted(weak.items()):
        if suite != "D-audio":
            hist = raw(group)
            out.append(line(f"{loss:.0%}", suite, engine, *(quantile_ci(hist, q) for q in (500, 950)),
                            sum(r["unrecovered"] for r in group)))
out += ["", "## External references", "", "Historical workloads, excluded from comparisons and confidence intervals.", "",
        "| Source | Original environment | Reported observation |",
        "|---|---|---|",
        "| [LiveKit](https://docs.livekit.io/transport/self-hosting/benchmark/) | GCP c2-standard-16, 720p livestream, 1 → 3,000 | 560,962 egress packets/s at 92% CPU |",
        "| [mediasoup v3](https://mediasoup.org/documentation/v3/scalability/) | One single-core worker | Roughly 500+ consumers. Each peer may consume multiple tracks. |",
        "| [CoSMo 2018](https://mediasoup.org/resources/CoSMo_ComparativeStudyOfWebrtcOpenSourceSfusForVideoConferencing.pdf#page=5) | AWS c4.4xlarge, seven users/room, Janus 0.4.3 and mediasoup 2.2.3 | Receive bitrate began falling near 270 users. This was not a hard capacity ceiling. |",
        "| [Jitsi Videobridge](https://jitsi.org/jitsi-videobridge-performance-evaluation/) | 33 generators, 1,056 video and 1,056 audio streams | Above 550 Mbps, 20.3% average CPU |"]
text = "\n".join(out) + "\n"
if mode == "verify":
    if tables.read_text() != text:
        raise ValueError("tables differ from raw measurements")
    print(f"Verified {len(rows)} rows and {len(files)-1} raw histograms")
    for r in rows:
        if r["suite"] in ("alloc", "A2", "B2") or (r.get("direction") == "Down" and r["profile"] == dict(loss=.3,burst=8,rtt_ms=80,jitter_ms=0,bps=10000000)):
            print(r["suite"], r["engine"], r.get("fanout", ""), r.get("delivered", r.get("outputs", "")),
                  r.get("p99_us", r.get("public_echo_ms", r.get("audio", {}).get("playable_pct", ""))))
else:
    if mode == "record":
        manifest.write_text(json.dumps(metadata, indent=2, sort_keys=True))
    tables.write_text(text)

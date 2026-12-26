"""Regenerate the Markdown from raw observations without taking any new timings."""
from collections import defaultdict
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
if mode == "record":
    sources = ["Cargo.lock", "benchmarks/competitors/webrtc-rs-sfu/Cargo.lock",
               "target/release/fluxrtc-bench", "target/release/alloc_probe",
               "benchmarks/competitors/webrtc-rs-sfu/target/release/webrtc-rs-sfu",
               "/tmp/fluxrtc-bench-cache/livekit-1.14.1/livekit/1.14.1/bin/livekit-server"]
    sources += ["scripts/bench.sh", "crates/fluxrtc-bench/src/adapters/lk_echo.py"]
    metadata = dict(commit=command("git", "rev-parse", "HEAD"),
                    dirty=bool(command("git", "status", "--porcelain")),
                    host=platform.platform(), cores=os.cpu_count(),
                    rustc=command("rustc", "+1.98.0", "-Vv"), args=args,
                    artifacts=sha, inputs={p: digest(Path(p)) for p in sources if Path(p).exists()},
                    cache_line=command("sysctl", "-n", "hw.cachelinesize") if sys.platform == "darwin" else None,
                    cpu=command("sysctl", "-n", "machdep.cpu.brand_string") if sys.platform == "darwin" else platform.processor(),
                    profile="release, locked", traffic="Opus padded silence 80 B, 50 pps, IPv4 localhost, negotiated SRTP",
                    python_rtc="livekit==1.0.20", macos_livekit_bottle="38a7ee14bf3c71628e4f214be87f72a41f96d3a7aec01e7857cab388c24c4399")
    manifest.write_text(json.dumps(metadata, indent=2, sort_keys=True))
else:
    metadata = json.loads(manifest.read_text())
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


out = ["# FluxRTC reference harness", "", f"{metadata['cpu']} · {metadata['cores']} logical CPUs · {metadata['host']}",
       "", "Smoke validation only." if "--smoke" in metadata["args"] else "Fixed offered load. No capacity ranking.",
       "", "[Manifest](manifest.json) · [Raw runs](runs.jsonl). Raw histogram files contain sorted nanoseconds.",
       "The reference route and str0m bridge are standalone adapters. No production engine performance is inferred.",
       "A1 uses two threads without core pinning. PCM timings include scheduled queue delay. LiveKit is a public SDK echo, with no private-routing comparison.",
       "B2 uses one publishing loop per room. Native CPU includes load generation. External CPU covers SFU processes only. ps is coarse on short runs.",
       "C measures a reference HTTP process and idle ICE sessions including clients. First process does not imply a cold filesystem cache.",
       "D uses frame-level simulation. A packet received after 100 ms is a gap. PLC is excluded. Video percentiles exclude unrecovered trials, counted separately.",
       "No stable p99.9 ranking below one million observations. N/M indicates insufficient measurements.", "",
       "LiveKit B2 is N/M. LiveKit participates in public A2 echo and C lifecycle only.", "",
       "## Run details", "", "<details><summary>All measurements and raw histograms</summary>", "", line("Suite", "Adapter", "Round", "Status", "Measurements", "Samples", "p50 µs", "p95 µs", "p99 µs", "p99.9 µs"),
       "|" + "---|" * 10]
groups = defaultdict(list)
checksums = {}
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
    if suite == "B0":
        if checksums.setdefault((row["fanout"], row["inputs"]), row["checksum"]) != row["checksum"]:
            raise ValueError("B0 workloads do not agree")
    if suite == "B2" and (row["samples"] != row["delivered"] or
                          row["lost"] + row["delivered"] != sum(r["offered_out"] for r in row["per_room"])):
        raise ValueError("inconsistent B2 delivery accounting")
    if suite == "D-audio":
        a = row["audio"]
        if not 0 <= a["repaired"] <= a["received"] <= a["frames"] or abs(a["playable_pct"] + a["gap_pct"] - 100) > 1e-6:
            raise ValueError("inconsistent audio accounting")
    if suite in ("B0", "B2"):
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
if any(r["suite"] == "D-audio" for r in rows):
    out += ["", "## Weak network simulation", "",
            "Round 0, B = 8 packets, RTT = 80 ms, jitter = 0 ms. Other profiles are in the run details.",
            "", line("Downlink loss", "Mode", "Playable by 100 ms", "Repaired", "Residual gap", "Wire overhead"), "|" + "---|" * 6]
    focus = [
             r for r in rows if r.get("round") == 0 and r.get("profile", {}).get("burst") == 8 and
             r["profile"]["rtt_ms"] == 80 and r["profile"]["jitter_ms"] == 0]
    for r in focus:
        if r.get("direction") == "Down":
            out.append(line(f"{r['profile']['loss']:.0%}", r["engine"],
                            *(f"{r['audio'][k]:.2f}%" for k in ("playable_pct", "repaired_pct", "gap_pct", "overhead_pct"))))
    out += ["", line("Loss per link", "Event", "Cache", "p50 ms", "p95 ms", "Unrecovered"), "|" + "---|" * 6]
    for r in focus:
        if r["suite"] in ("D-video", "D-freeze"):
            out.append(line(f"{r['profile']['loss']:.0%}", r["suite"], r["engine"],
                            *(r[k]/1000 if k in r else "N/M" for k in ("p50_us", "p95_us")), r["unrecovered"]))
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
        if r["suite"] in ("alloc", "A2/C", "B2") or (r.get("direction") == "Down" and r["profile"] == dict(loss=.3,burst=8,rtt_ms=80,jitter_ms=0,bps=10000000)):
            print(r["suite"], r["engine"], r.get("fanout", ""), r.get("delivered", r.get("outputs", "")),
                  r.get("p99_us", r.get("public_echo_ms", r.get("audio", {}).get("playable_pct", ""))))
else:
    tables.write_text(text)

# HVox

**English** | [简体中文](README.zh-CN.md) · [AI Audio Agent & Acoustic Fusion Blueprint](docs/hvox-ai-audio-agent-vision.md) · [Web SDK (`@hvox/client`)](packages/client/README.md)

> **Ultra-low-latency pure-Rust WebRTC SFU, anti-fragile weak-network media engine, and in-process zero-copy full-duplex AI Voice Agent runtime.**

[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust: 1.98+](https://img.shields.io/badge/rust-1.98%2B-orange.svg)](Cargo.toml)
[![Unsafe: Forbidden](https://img.shields.io/badge/unsafe-forbid-success.svg)](crates/hvox-core/src/lib.rs)

**HVox** is an open-source, pure-Rust real-time audio/video SFU and voice intelligence engine — built from first principles for **sub-millisecond packet forwarding**, **zero steady-state router heap allocations**, **weak-network resilience (30%–40% burst loss & Wi-Fi ↔ 5G roaming)**, and **native human + companion AI Voice Agent collaboration**.

---

## Core Architecture & Capabilities

1. **Zero-Allocation Generational Data Plane (`0 calls / 0 B` across 169M routed outputs)**
   - Dense `u32` `Slot + Generation` slabs (`RoomKey`, `PeerKey`, `TrackKey`, `DownlinkKey`), contiguous L1-cache `ForwardEdge` slices (`59.56 Million outputs/s` on 1 core), `O(1)` pre-negotiated `stream_tx(&ssrc)` lookups, and tiered `256 B / 2048 B / Jumbo` `PacketArena` leases with **128-byte Apple Silicon cache-line isolation** (`#[repr(align(128))]`).
   - Full per-leg **RFC 3711 DTLS-SRTP** integrity, replay protection, RTX retransmission, and TWCC accounting (`aws-lc-rs` ARMv8 AES-CE / x86 AES-NI hardware acceleration by default, plus `pure-rust` `rind-str0m` mode for OpenHarmony / zero-C targets).
2. **In-Process Zero-Copy Full-Duplex AI Voice Agent Bus (`125 ns` cross-core SPSC, `11.26 KiB` per active agent)**
   - Connects AI voice agents directly to the SFU router via a 128-byte-aligned wait-free atomic SPSC ring in the same process — zero loopback WebRTC PeerConnections, zero kernel UDP hops, and zero cross-process IPC serialization.
   - Native per-scope `300 ms` (`30 × 10 ms @ 16 kHz`) pre-roll ring, adaptive VAD + media-PTS `TurnDetector`, **O(1) standby-queue swap Barge-In (`125 ns` cut & purge)**, and absolute-clock `20 ms` `PacedAudioInjector`.
3. **Universal Human + Companion Agent Collaboration Pattern**
   - First-class `Human | RoomAgent | CompanionAgent | ObserverTap` entity model: companion agents attach to their human owner as lightweight presence metadata (**0 fake video tiles, 0 extra WebRTC PeerConnections**).
   - Cryptographically enforced **Dual-Plane Voice Routing (`Public | Whisper | EarPiece`)**: `Whisper` binds to a dedicated private audio `MID` via two-phase server-verified HMAC-SHA256 `WhisperGrant` (`request_id` + `ScopeEpoch` + trusted companion lease generation) and a sample-exact **`7,200 samples @ 48 kHz` (`150 ms`) capture-clock hangover gate** — property-tested across `512 × 300` randomized chaos traces with **0 unauthorized deliveries** to other humans, recordings, or transcripts.
   - Cryptographic **`ActionGate`** human-in-the-loop approval state machine (`version + SHA-256 payload digest + expiry`) ensuring models never execute unapproved side effects.
4. **Anti-Fragile Weak-Network & Mobility Stack**
   - **Provisional DTLS First-Flight Stash**: eliminates the classic `~1.18 s` DTLS `ClientHello` retransmission stall when `STUN USE-CANDIDATE` and `DTLS ClientHello` arrive in the same burst (`nomination -> DTLS+SRTP connected` median **`0.73–0.82 ms`**).
   - **Explicit `rtp_mode` RFC 2198 Opus RED** (`Primary+1 / Primary+2` adaptive redundancy) + Opus in-band FEC + P95 arrival-deviation adaptive jitter buffer (`40–160 ms`) + phase-continuous pitch PLC.
   - **Transactional SFU Edge GOP Ring Cache** (`44 ms` vs `389–431 ms` first decodable video frame under 30%–40% burst loss) + `300 ms` coalesced PLI + VP8 frame-latched `TL2 -> TL1` temporal dropping + TWCC hysteresis.
   - **Multi-Homed Per-Interface UDP Reply-Source Binding + 10s Authenticated Roaming + Passive ICE-TCP (merged RFC 4571) + Embedded STUN/TURN (`ChannelData`) + Domain-Separated HMAC `ResumeTicket`**.

---

## Architecture

```mermaid
flowchart LR
    subgraph Clients["Cross-Platform Endpoints (Web · macOS · Win · Linux · iOS · Android · OHOS)"]
        H1["Human Owner\nPublic Mic + 150ms Tail-Gated Whisper"]
        H2["Human Peers\nAdaptive RED + P95 Jitter Buffer"]
    end

    subgraph Transport["hvox-transport (Room-Sharded Multi-Core Data Plane)"]
        MUX["Per-IP UDP Mux + Passive ICE-TCP\n+ Embedded STUN/TURN + 256-Tuple DTLS Stash"]
        ARENA["Tiered PacketArena (256B/2KB/Jumbo)\n+ 128B-Aligned SPSC Rings"]
        PEER["str0m 0.26 Peer (HW AES-CE / Pure-Rust)\nO(1) stream_tx(&ssrc) + Explicit RFC 2198 RED + TWCC"]
    end

    subgraph Core["hvox-core (Zero-Alloc Sans-I/O Kernel)"]
        SLAB["Generational DenseSlab\n+ Contiguous L1 ForwardEdge Slices"]
        SCOPE["Capability Scope Gate\nPublic | Whisper | EarPiece"]
        GOP["Transactional Edge GOP Ring Cache\n+ Coalesced PLI + Frame-Latched BWE"]
    end

    subgraph Agent["hvox-agent (In-Process Full-Duplex Voice Runtime)"]
        BUS["Wait-Free Packed Atomic SPSC\n+ Scoped 300ms 16kHz PreRollRing"]
        VAD["Media-PTS VAD + TurnDetector\n+ O(1) TurnToken Barge-In (125 ns)"]
        GATE["20ms Absolute PacedAudioInjector\n+ SHA-256 ActionGate Ledger"]
    end

    H1 <-->|"DTLS-SRTP / ICE Roaming"| MUX
    H2 <-->|"DTLS-SRTP / ICE-TCP / TURN"| MUX
    MUX <--> ARENA <--> PEER <--> SLAB
    SLAB --> SCOPE --> GOP
    SCOPE -->|"ScopedEdgeTap (0 UDP/IPC hops)"| BUS --> VAD --> GATE
    GATE -->|"EarPiece (Owner-Only) or Public TTS"| PEER
```

### Workspace Crate Topology

| Crate | Responsibility | `unsafe` |
|---|---|---|
| [`hvox-proto`](crates/hvox-proto) | Sans-I/O protocol types, `Tick(u64)`, generational keys, HMAC-SHA256 `WhisperGrant` & domain-separated `ResumeTicket`, zero-alloc port traits | `#![forbid(unsafe_code)]` |
| [`hvox-core`](crates/hvox-core) | Zero-allocation steady-state packet router, `DenseSlab`, `EdgeReader` (`ArcSwap`), `Public/Whisper/EarPiece` enforcement, `GopCache`, BWE hysteresis | `#![forbid(unsafe_code)]` |
| [`hvox-transport`](crates/hvox-transport) | Room-sharded WebRTC transport, per-IP UDP + DNAT fallback, passive ICE-TCP, STUN/TURN, provisional DTLS stash, `PacketArena`, RFC 2198 RED | `#![forbid(unsafe_code)]` |
| [`hvox-agent`](crates/hvox-agent) | Wait-free atomic `AudioBus`, scoped `300 ms` `PreRollRing`, VAD + media-PTS `TurnDetector`, `125 ns` standby-swap Barge-In, `20 ms` pacer, `ActionGate` | `#![forbid(unsafe_code)]` |
| [`hvox-client`](crates/hvox-client) | Client two-phase `WhisperUplinkController` (`150 ms` tail gate + lazy 960 KiB buffer), 32-slot zero-alloc `JitterBuffer`, adaptive RED, H.264 reassembler | `#![forbid(unsafe_code)]` |
| [`hvox-server`](crates/hvox-server) | Embeddable `HvoxServer` + standalone `hvoxd` (`6.63 MiB` idle RSS), live `Mux + Router + AgentSession` backend, mixed public/private SDP reservation | `#![forbid(unsafe_code)]` |
| [`hvox-sim`](crates/hvox-sim) | Seeded Gilbert–Elliott Markov burst-loss simulator, `512 × 300` randomized `Router` zero-leak property verifier, and `ddmin` failing-trace shrinker | `#![forbid(unsafe_code)]` |
| [`hvox-bench`](crates/hvox-bench) | `CountingAlloc` zero-allocation verifier and reproducible head-to-head benchmark runner vs **LiveKit 1.14.1**, **`webrtc-rs`**, and naive baselines | `GlobalAlloc` probe only |

---

## Reproducible Benchmarks (Apple M5 Pro · 18 Cores · 48 GiB RAM)

All local measurements below were executed on an **idle Apple M5 Pro (`macOS 26.6 arm64`, 18 physical cores [6 Super + 12 Performance], `128 B` cache line, `rustc 1.98.0 --release --locked`)** against **clean commit `a1834852b218d5fa1ae4aac5c46aedd9e5d54f7f`** across **5 randomized interleaved rounds** (`2,000` bootstrap draws over merged raw nanosecond histograms for 95% CIs).

> **Scientific Methodology & Boundary Discipline**:
> - Same-boundary protocols are compared directly; distinct abstraction boundaries (e.g., raw encrypted `RTP/SRTP` forwarding vs `LiveKit 1.14.1` Python/FFI decoded-PCM SDK callbacks, or in-process `AudioBus` vs external WebRTC+IPC worker processes) are explicitly labeled in separate tables rather than conflated.
> - Zero steady-state heap allocations are reported strictly as **`0 calls / 0 B`** (verified via dedicated `CountingAlloc` global allocator instrumentation with positive allocation controls), never as "infinite speedup".

### Benchmark Comparison Summary

| Benchmark Dimension | HVox (Measured) | Reference Baseline (`LiveKit 1.14.1` / `webrtc-rs`) | Architectural Notes & Measured Delta |
|---|---|---|---|
| **AI Voice Agent Media Handoff (`A0` / `A1` SPSC)** | **`32.7 ns`** (same-thread) / **`125 ns` p50** (cross-core, `0` drops / 5M frames) | `149,326 µs` (`149.3 ms` p50, LiveKit WebRTC + IPC echo) | Zero-copy in-process 128B-padded atomic ring (`0` UDP/SRTP loopback hops) |
| **Concurrent Active Companion Agents (`A2`, 1,000 agents)** | **`6.63 ms` p50 / `10.98 ms` p99** (`11.26 KiB` / active agent, **`0`** leaks) | `149.3 ms` p50 / `230.7 ms` p99 (1 public SDK+IPC agent; multi-MB worker) | **`> 5,000×` higher memory density** (`11.26 KiB` vs `80–150+ MiB` worker) & **22.5×** lower reply latency at **1,000×** concurrency |
| **Router + `PacketArena` Steady-State Heap Allocs (`B0`)** | **`0 calls / 0 B`** across **`169,000,000`** outputs (`N = 1..128`) | `169,000,000` heap allocs (`naive-clone`); GC-managed pools in Go Pion | Zero allocator contention, zero GC pause jitter |
| **Core Packet Routing Throughput (`B0`, 1 core, `N = 128`)** | **`59.56 Mpps`** (`16.8 ns` / output, 95% CI `57.98–60.46`) | `18.07 Mpps` (`naive-clone` Mutex + HashMap + Vec) | **3.30×** higher single-core routing throughput |
| **Encrypted ICE+DTLS+SRTP `1 → 128` Tail Latency (`B2`)** | **`p50 558 µs` / `p99 1,036 µs` / `p99.9 1,184 µs`** (`0` lost / 96k pkts) | `webrtc-rs 0.14.0`: `p99 1,190 µs` / `p99.9 1,574–7,230 µs` | **13% lower `p99`** (paired ratio `0.870`), up to **6.1× tighter `p99.9`**, **28.6% less CPU/pkt** |
| **Live SFU Binary Startup & Idle Footprint (`C-exec`, 30 runs)** | **`2.34 ms`** warm ready · **`0.158 ms`** room RPC · **`6.63 MiB`** idle RSS | LiveKit `1.14.1`: `19.68 ms` ready · `0.959 ms` RPC · `44.89 MiB` idle RSS | **8.4× faster startup**, **6.1× faster room RPC**, **6.8× lower idle RAM** |
| **30%–40% Burst-Loss First Video Frame (`D-video`, RTT 80 ms)** | **`44.0 ms` p50** (Transactional Edge GOP Ring Cache Hit) | `389.0 ms` (30% loss) / `431.0 ms` (40% loss) on cache miss / PLI | **8.8× – 9.8× faster** first decodable video frame under heavy burst loss |

---

### Suite A · AI Voice Agent Bus & Full-Duplex Companion Density

#### `A0` & `A1` — Wait-Free 128B-Aligned `AudioBus` (`160`-sample `10 ms` PCM frames)

| Mode | Offered | Delivered | Overflow / Drop | Queue Peak | Latency `p50` | Latency `p99` | 95% CI |
|---|---|---|---|---|---|---|---|
| **`A0` Same-Thread Pair** | 5 × 1,000,000 | 5,000,000 | 0 (`0.00000%`) | 1 / 256 | **`32.66 ns`** (mean) | — | `32.33–33.22 ns` |
| **`A1` Cross-Thread (`100k` offers/s)** | 5,000,000 | 5,000,000 | **0 (`0.00000%`)** | **9 / 256** | **`0.125 µs` (`125 ns`)** | **`0.292 µs` (`292 ns`)** | `p50 [0.125, 0.125]` · `p99 [0.250, 0.875]` |

#### `A2` (In-Process Scoped Private Companion Agents) vs `A2-ipc` (`LiveKit 1.14.1` WebRTC + IPC Echo)

*Note: `A2` includes scheduled `20 ms` frame pacing and strict `Whisper -> EarPiece` owner-only isolation verification; `A2-ipc` drives `livekit-server 1.14.1` (`arm64`) + `livekit==1.0.20` WebRTC FFI & PCM child worker.*

| Engine & Isolation Boundary | Active Agents | Verified Replies | Unauthorized Leaks | Dormant KiB / Agent | Active KiB / Agent | `p50` (µs) | `p99` (µs) |
|---|---|---|---|---|---|---|---|
| **HVox `AgentSession` (Embedded Private)** | **1** | 750 | **0** | `0` | `16.0` | **5,756.5** `[5283, 5969]` | **9,611.1** `[9373, 9672]` |
| **HVox `AgentSession` (Embedded Private)** | **10** | 7,500 | **0** | `0` | `1.60` | **5,646.7** `[5291, 5946]` | **9,806.3** `[9423, 9866]` |
| **HVox `AgentSession` (Embedded Private)** | **100** | 75,000 | **0** | `2.56` | `2.72` | **5,985.4** `[5848, 6093]` | **9,544.4** `[9371, 9634]` |
| **HVox `AgentSession` (Embedded Private)** | **1,000** | **750,000** | **0** | **`11.25`** | **`11.26`** | **6,629.0** `[6518, 6732]` | **10,980.8** `[10648, 11221]` |
| `LiveKit 1.14.1` (WebRTC FFI + IPC Public Echo) | 1 | 60 | N/A (public) | external proc | external proc | 149,326 `[134807, 151738]` | 230,709 `[191809, 230709]` |

---

### Suite B · Zero-Allocation Proof & Encrypted SRTP Fanout (`1 → N`)

#### `B0` — Production `hvox_core::Router` + `hvox_transport::PacketArena`

| Engine | Fanout `N` | Inputs / Round | Total Verified Outputs (Alloc Probe) | Steady-State Heap Allocs | Mean Throughput (`Mpps`) | 95% CI (`Mpps`) |
|---|---|---|---|---|---|---|
| **HVox `Router + PacketArena`** | **1** | 1,000,000 | 1,000,000 | **`0 calls / 0 B`** | **16.31** | `16.16–16.48` |
| **HVox `Router + PacketArena`** | **8** | 1,000,000 | 8,000,000 | **`0 calls / 0 B`** | **50.26** | `49.50–50.71` |
| **HVox `Router + PacketArena`** | **32** | 1,000,000 | 32,000,000 | **`0 calls / 0 B`** | **59.02** | `57.81–59.78` |
| **HVox `Router + PacketArena`** | **128** | 1,000,000 | **128,000,000** | **`0 calls / 0 B`** | **59.56** | `57.98–60.46` |
| `naive-clone` (`Mutex + HashMap + Vec`) | 32 | 1,000,000 | 32,000,000 | per-packet heap clone | 19.59 | `19.17–19.86` |
| `naive-clone` (`Mutex + HashMap + Vec`) | 128 | 1,000,000 | 128,000,000 | per-packet heap clone | 18.07 | `17.76–18.29` |

#### `B2` — Full Real Encrypted ICE + DTLS + SRTP Child-Process SFU Latency (Single Monotonic Clock)

*Direct `str0m` peer-to-peer loopback calibration (`0` SFU hops): `p50 = 97.2 µs`, `p99 = 146.8 µs`. All `HVox` and `webrtc-rs` runs below delivered **100.0% (`96,000 / 96,000` at `N=128`)** of encrypted SRTP packets with **0 lost**.*

| Engine | Fanout `N` | Workers | Delivered | Lost | `p50` (µs) | `p99` (µs) | `p99.9` (µs) | Median SFU CPU (`ns/out`) |
|---|---|---|---|---|---|---|---|---|
| **HVox `Mux + Router`** | **1** | 1 | 750 | 0 | **91.2** `[87.7, 170.0]` | **196.7** `[173.1, 206.5]` | **287.2** | — |
| `webrtc-rs 0.14.0` | 1 | 1 | 750 | 0 | 91.8 `[87.8, 181.6]` | 205.9 `[175.8, 206.7]` | 901.2 | — |
| **HVox `Mux + Router`** | **32** | 1 | 24,000 | 0 | **233.7** `[223.3, 277.9]` | **404.4** `[355.2, 451.3]` | **891.7** | 10,416.7 |
| `webrtc-rs 0.14.0` | 32 | 1 | 24,000 | 0 | 233.9 `[226.5, 248.2]` | 426.0 `[379.8, 489.5]` | 764.8 | 8,333.3 |
| **HVox `Mux + Router`** | **128** | 6 | **96,000** | **0** | **558.9** `[521.0, 654.7]` | **1,045.1** `[866.2, 1118.7]` | **1,180.1** | **7,812.5** |
| `webrtc-rs 0.14.0` | 128 | 6 | 96,000 | 0 | 543.0 `[528.1, 590.4]` | 1,201.5 `[946.9, 1331.5]` | 7,230.4 | 10,937.5 |
| **HVox `Mux + Router`** | **128** | 18 | **96,000** | **0** | **558.4** `[523.6, 649.0]` | **1,036.5** `[855.7, 1104.8]` | **1,183.7** | **8,333.3** |
| `webrtc-rs 0.14.0` | 128 | 18 | 96,000 | 0 | 543.2 `[528.4, 587.4]` | 1,189.5 `[959.4, 1242.9]` | 1,573.5 | 10,937.5 |

*Separate SDK-Decoded PCM Boundary (`B2-sdk-pcm` — `LiveKit 1.14.1` native `arm64` server + official `livekit` FFI WebRTC client, capture-to-decoded-PCM tone markers, not directly divided against raw RTP):*
- `LiveKit 1.14.1 (FFI WebRTC)`: `N = 1` `p50 = 52.4–61.2 ms` (`p99 = 67.5–88.9 ms`) · `N = 8` `p50 = 60.6–70.4 ms` (`p99 = 82.1–83.1 ms`) · `N = 32` `p50 = 104.0–124.5 ms` (`p99 = 244.7–270.0 ms`).

---

### Suite C · Process Startup, Room Creation, Join Handshake & Memory Footprint

| Server Binary | Spawns | Warm HTTP Ready (`ms`) | In-Process Room Spawn (`µs`) | Create-Room HTTP RPC (`ms`) | Idle Server RSS (`MiB`) | `1 + 32` Peers Group Join (`ms`) | `1 + 32` Peers Active RSS (`MiB`) |
|---|---|---|---|---|---|---|---|
| **HVox (`hvoxd` / `Mux`)** | 30 | **`2.34 ms`** | **`1.54 µs`** | **`0.158 ms`** | **`6.63 MiB`** | **`56.87 ms`** (`peer p50: 12.2 ms`) | **`14.91 MiB`** (1 worker) |
| **`LiveKit 1.14.1` (`arm64`)** | 30 | `19.68 ms` | N/A | `0.959 ms` | `44.89 MiB` | `939.78 ms` (FFI SDK `p50: 896 ms`) | `103.86 MiB` (1 worker) |
| `webrtc-rs 0.14.0` (minimal ref SFU) | 30 | `2.12 ms` | `3.96 µs` | `0.153 ms` | `2.61 MiB` | `29.96 ms` (`peer p50: 14.2 ms`) | `13.59 MiB` (1 worker) |

---

### Suite D · Weak-Network Chaos Survival (Gilbert–Elliott Burst Loss, `B = 8`, `RTT = 80 ms`)

| Loss Rate | Audio Primary (`<=100ms` Playable) | Audio `RFC 2198 RED2` | Audio `RFC 2198 RED3` | Video First Decodable (PLI Miss `p50`) | Video First Decodable (**Edge GOP Cache Hit `p50`**) |
|---|---|---|---|---|---|
| **0%** | `100.00%` | `100.00%` | `100.00%` | `129.0 ms` | **`44.0 ms`** (**2.9× faster**) |
| **10% Burst** | `89.95%` | `91.19%` | **`92.29%`** | `129.0 ms` | **`44.0 ms`** (**2.9× faster**) |
| **30% Burst** | `69.52%` | `73.32%` | **`76.66%`** (`+7.14%` real audio) | `389.0 ms` | **`44.0 ms`** (**8.8× faster**) |
| **40% Burst** | `60.37%` | `65.41%` | **`69.84%`** (`+9.47%` real audio) | `431.0 ms` | **`44.0 ms`** (**9.8× faster**) |

*(PLC synthetic concealment frames are strictly excluded from playable delivery percentages above.)*

---

### External Industry Reference Baselines (Published Literature — Not Divided Across Hosts)

| Stack & Source | Published Testbed | Reported Observation |
|---|---|---|
| **[LiveKit Official Benchmark](https://docs.livekit.io/transport/self-hosting/benchmark/)** | GCP `c2-standard-16` (16 vCPU), 720p livestream `1 → 3,000` | `560,962` egress packets/s at `92%` CPU |
| **[mediasoup v3 Scalability Docs](https://mediasoup.org/documentation/v3/scalability/)** | Single C++/libuv worker core | `~500+` consumers per single-core worker (guideline capacity) |
| **[CoSMo Comparative SFU Study](https://mediasoup.org/resources/CoSMo_ComparativeStudyOfWebrtcOpenSourceSfusForVideoConferencing.pdf#page=5)** | AWS `c4.4xlarge`, 7 users/room (`Janus 0.4.3`, `mediasoup 2.2.3`) | Receive bitrate degradation onset observed near ~270 concurrent users |
| **[Jitsi Videobridge Evaluation](https://jitsi.org/jitsi-videobridge-performance-evaluation/)** | JVM SFU, 33 load generators (`1,056` video + `1,056` audio streams) | `> 550 Mbps` forwarded throughput at `20.3%` average CPU |

---

## Verified Local Hot-Path Micro-Optimizations (Before → After)

1. **Provisional 256-Tuple DTLS First-Flight Stash (`hvox-transport/src/mux.rs`)**:
   - *Before*: `STUN USE-CANDIDATE` + immediate `DTLS ClientHello` in the same UDP burst dropped `ClientHello` prior to async shard route installation, triggering `dimpl`'s `~1,187 ms` DTLS retransmit timer.
   - *After*: Stashing up to 4 authenticated-pending DTLS records (`20..=25`) per tuple until `Route::Verified` installs reduced `nomination -> DTLS+SRTP connected` from **`1,187 ms` → `0.73–0.82 ms` (`~1,500×` speedup)** with `client_hello_sends = 1` across all 33 peers.
2. **O(1) Standby Queue Swap & Wait-Free Packed Atomic SPSC (`hvox-agent/src/{bus,pacer}.rs`)**:
   - *Before*: Synchronous queue drain on Barge-In took `p50 = 2,708 ns` (`p99 = 9,500 ns`).
   - *After*: Generation-tagged O(1) spare queue rotation + unboxed inline `PcmFrame10ms` reduced Barge-In cut + playback invalidation to **`p50 = 125 ns` (`21.6×` speedup)**.
3. **Single-Lookup Fanout Loop & Zero-Zeroing `GopCache` Slots (`hvox-core/src/{router,gop_cache}.rs`)**:
   - Fused 3 per-subscriber `DenseSlab` lookups into 1, hoisted publisher & public-plane scope invariants out of the `1 → N` loop, and replaced `1,500 B` buffer zeroing with slice-prefix overwrites — achieving **`59.56 Mpps`** and **`0` heap allocations**.
4. **32-Slot Unwrapped Ring `JitterBuffer` & Lazy `960 KiB` Whisper Buffer (`hvox-client/src/{jitter,red_uplink,whisper}.rs`)**:
   - Replaced `HashMap<u32, Slot>` + per-20ms `Vec<u8>` allocations with a 32-slot unwrapped circular buffer reusing capacities, 2-slot RED history buffers, and lazy local PCM allocation (saving `960 KiB` per idle mic).

---

## Quick Start

### 1. Run the Standalone `hvoxd` Server

```bash
cargo +1.98.0 run --release -p hvox-server --bin hvoxd -- \
  --listen 0.0.0.0:8090 \
  --udp-port 7882 \
  --tcp-port 7881 \
  --turn-port 3478 \
  --advertised-ip 127.0.0.1 \
  --workers 6
```

### 2. Run the Full Test & Property Verification Suite (300+ Tests)

```bash
CARGO_INCREMENTAL=0 cargo +1.98.0 test --workspace --locked
CARGO_INCREMENTAL=0 cargo +1.98.0 test --manifest-path crates/hvox-core/alloc-check/Cargo.toml
```

### 3. Reproduce the Head-to-Head Benchmarks

```bash
# Quick smoke verification across Suites A, B, C, D (HVox + webrtc-rs + LiveKit 1.14.1)
./scripts/bench.sh --smoke --out /tmp/hvox-smoke

# Full multi-round measurement & Markdown regeneration
./scripts/bench.sh --out results/m5-run --workers 1,6,18 --fanout 1,8,32,128 --repeat 5 --seconds 3 --seed 42
./scripts/bench.sh --render --out results/m5-run
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).

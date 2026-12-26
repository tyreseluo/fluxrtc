# FluxRTC

**FluxRTC** is an ultra-low-latency, pure-Rust WebRTC SFU, anti-fragile weak-network media engine, and in-process zero-copy full-duplex AI Voice Agent runtime — engineered from first principles to surpass Go-based LiveKit (`livekit-server` + `livekit-agents`) and legacy WebRTC SFU stacks.

## Workspace Architecture

- **`fluxrtc-proto`** — Sans-I/O protocol primitives, generational dense-slab handles (`RoomKey`, `PeerKey`, `TrackKey`, `DownlinkKey`), domain-separated HMAC-SHA256 `WhisperGrant` & `ResumeTicket` capability verifiers, and zero-allocation engine port traits.
- **`fluxrtc-core`** — Zero-allocation Sans-I/O packet router, contiguous L1 edge tables, capability-enforced `Public | Whisper | EarPiece` scope isolation, SFU edge GOP ring cache, PLI coalescing, and VP8/simulcast layer controller.
- **`fluxrtc-transport`** — Room-sharded `str0m` WebRTC data plane, 128B-padded cross-core SPSC queues, tiered `PacketArena`, cached `stream_tx(&ssrc)` fast-path, explicit RFC 2198 Opus RED transcoding, TWCC delay-gradient BWE, single-port UDP mux, passive ICE-TCP, embedded STUN/TURN, and RFC 8445/7675 authenticated address roaming.
- **`fluxrtc-agent`** — Native full-duplex in-process AI Voice Agent runtime: 300ms scoped `16kHz` pre-roll ring, energy+spectral VAD, turn detector, generation-gated sub-millisecond Barge-In, absolute-clock 20ms audio pacer, and cryptographic `ActionGate` human-in-the-loop workflow.
- **`fluxrtc-client`** — Cross-platform client media resilience (macOS, Windows, Linux, iOS, Android, OpenHarmony + Makepad JIT safe), 150ms capture-clock `Whisper` hangover gate, P95 adaptive jitter buffer (`Primary -> RED -> Opus FEC -> PLC`), and adaptive RED uplink controller.
- **`fluxrtc-server`** — Embeddable `FluxEngine` / `FluxRoom` library and standalone single-binary `fluxrtcd` signaling + SFU + AI companion server.
- **`fluxrtc-sim`** — Deterministic Sans-I/O Gilbert-Elliott burst-loss chaos network simulator and property-based `Whisper` zero-leak verifier with automatic trace minimization.
- **`fluxrtc-bench`** — Reproducible head-to-head benchmark harness comparing **FluxRTC** against **LiveKit 1.14.1**, **`webrtc-rs`**, and reference SFU baselines.

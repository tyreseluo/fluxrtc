# HVox

[English](README.md) | **简体中文** · [AI Audio Agent 与声学融合架构蓝图](docs/hvox-ai-audio-agent-vision.md) · [Web SDK (`@hvox/client`)](packages/client/README.md)

> **超低延迟纯 Rust WebRTC SFU、反脆弱弱网抗丢包媒体引擎，以及进程内零拷贝全双工 AI 语音 Agent 运行时。**

[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust: 1.98+](https://img.shields.io/badge/rust-1.98%2B-orange.svg)](Cargo.toml)
[![Unsafe: Forbidden](https://img.shields.io/badge/unsafe-forbid-success.svg)](crates/hvox-core/src/lib.rs)

**HVox** 是一个开源的纯 Rust 实时音视频与语音智能基础设施，旨在从第一性原理全面替代基于 Go 的 **LiveKit（`livekit-server` + `livekit-agents`）** 及传统 WebRTC SFU 技术栈——专为**亚毫秒级数据包转发**、**稳态路由器零堆内存分配**、**极端弱网生存（30%–40% 突发丢包与 Wi-Fi ↔ 5G 无缝漫游）**以及**原生「人类 + 随行 AI 语音 Agent」同场协同**而设计。

---

## 为什么选择 HVox？（超越 LiveKit 的核心代际优势）

1. **稳态零堆分配分代数据面（1.69 亿次转发输出 `0 calls / 0 B` 堆分配）**
   - 紧凑 `u32` `Slot + Generation` 分代句柄表（`RoomKey`、`PeerKey`、`TrackKey`、`DownlinkKey`）、连续 L1 缓存友好的 `ForwardEdge` 切片（单核实测 **`59.56 Mpps`** 转发吞吐）、`O(1)` 预协商 `stream_tx(&ssrc)` 查找，以及具备 **128 字节 Apple Silicon 缓存行隔离**（`#[repr(align(128))]`）的分级 `256 B / 2048 B / Jumbo` `PacketArena` 内存池租约。
   - 完整逐链路 **RFC 3711 DTLS-SRTP** 完整性校验、防重放保护、RTX 重传与 TWCC 拥塞核算（默认启用 `aws-lc-rs` ARMv8 AES-CE / x86 AES-NI 硬件加速，并提供 `pure-rust` `rind-str0m` 模式适配 OpenHarmony 及零 C 依赖目标平台）。
2. **进程内零拷贝全双工 AI 语音 Agent 总线（跨核 SPSC `125 ns`，每活跃 Agent 仅 `11.26 KiB`）**
   - 彻底消除 LiveKit Agents 笨重的本地回环 WebRTC PeerConnection + 内核 UDP 跳转 + Python/Node 跨进程 IPC（实测中位回声延迟 `~149 ms`，单 Worker 内存开销 `80–150+ MiB`）。
   - 原生按作用域隔离的 `300 ms`（`30 × 10 ms @ 16 kHz`）语音前滚环形缓冲、自适应 VAD + 媒体 PTS `TurnDetector` 话轮检测、**O(1) 备用队列原子交换打断（Barge-In `125 ns` 瞬时截断清零）**，以及绝对时钟驱动的 `20 ms` `PacedAudioInjector`。
3. **原生「人类 + 随行个人 Agent」多平面协同范式**
   - 一等公民实体模型 `Human | RoomAgent | CompanionAgent | ObserverTap`：随行个人 Agent 作为轻量级在线元数据直接挂载在所属人类名下（**0 虚假视频宫格、0 额外 WebRTC PeerConnection 开销**）。
   - 密码学强隔离的**双平面语音路由（`Public | Whisper | EarPiece`）**：私密授意（`Whisper`）通过服务端二阶段验证的 HMAC-SHA256 `WhisperGrant`（绑定 `request_id` + `ScopeEpoch` + 受信任随行租约代数）锁定至独立私有音频 `MID`，并配合采样级精确的 **`7,200 samples @ 48 kHz`（`150 ms`）采集时钟尾音门限**——历经 `512 × 300` 组随机混沌属性测试验证，对其他人类参会者、会议录制与公开发言纪要实现 **0 越权泄露**；同时支持独立的屏幕共享系统伴音通道（`ScreenAudio`），在私密授意期间保持演示音画公开不中断。
   - 密码学 **`ActionGate`** 人机回环审批状态机（`version + SHA-256 payload digest + expiry`），确保大模型绝不越权执行未经确认的外部副作用。
4. **反脆弱弱网抗损与移动漫游栈**
   - **Provisional DTLS 首飞暂存（First-Flight Stash）**：彻底消除当 `STUN USE-CANDIDATE` 与 `DTLS ClientHello` 在同一突发窗口到达时触发的 `~1.18 s` DTLS 重传卡顿（`nomination -> DTLS+SRTP connected` 中位耗时降至 **`0.73–0.82 ms`**）。
   - **显式 `rtp_mode` RFC 2198 Opus RED 冗余编码**（`Primary+1 / Primary+2` 自适应多代冗余）+ Opus 带内 FEC + P95 到达偏差自适应抖动缓冲（`40–160 ms`）+ 相位连续基音周期 PLC 丢包隐藏。
   - **事务级 SFU 边缘 GOP 环形缓存**（在 30%–40% 突发丢包下首帧可解码视频延迟从 `389–431 ms` 降至 **`44 ms`**）+ `300 ms` 合并式 PLI + VP8 帧边界锁存 `TL2 -> TL1` 时域降级 + TWCC 迟滞带宽估计。
   - **多宿主逐网卡 UDP 源地址对称回复绑定 + 10 秒已认证无缝漫游 + 被动 ICE-TCP（合并 RFC 4571 帧解析）+ 内置嵌入式 STUN/TURN（`ChannelData`）+ 域隔离 HMAC `ResumeTicket` 断线快恢复**。

---

## 系统架构

```mermaid
flowchart LR
    subgraph Clients["跨平台终端 (Web · macOS · Win · Linux · iOS · Android · OHOS)"]
        H1["人类主人\n公开麦 + 150ms 尾音门限私密授意 (Whisper)"]
        H2["远端参会者\n自适应 RED + P95 抖动缓冲"]
    end

    subgraph Transport["hvox-transport (按房间分片多核数据面)"]
        MUX["逐 IP UDP 复用 + 被动 ICE-TCP\n+ 内置 STUN/TURN + 256 元组 DTLS 暂存"]
        ARENA["分级 PacketArena (256B/2KB/Jumbo)\n+ 128B 对齐无锁 SPSC 环"]
        PEER["str0m 0.26 Peer (硬件 AES-CE / 纯 Rust)\nO(1) stream_tx(&ssrc) + 显式 RFC 2198 RED + TWCC"]
    end

    subgraph Core["hvox-core (稳态零分配 Sans-I/O 内核)"]
        SLAB["分代 DenseSlab\n+ 连续 L1 ForwardEdge 转发切片"]
        SCOPE["能力作用域门控\nPublic | Whisper | EarPiece"]
        GOP["事务级边缘 GOP 环形缓存\n+ 合并 PLI + 帧边界锁存 BWE"]
    end

    subgraph Agent["hvox-agent (进程内全双工语音运行时)"]
        BUS["无等待紧凑原子 SPSC\n+ 作用域隔离 300ms 16kHz PreRollRing"]
        VAD["媒体 PTS VAD + TurnDetector\n+ O(1) TurnToken 瞬时打断 (125 ns)"]
        GATE["20ms 绝对时钟 PacedAudioInjector\n+ SHA-256 ActionGate 审批账本"]
    end

    H1 <-->|"DTLS-SRTP / ICE 无缝漫游"| MUX
    H2 <-->|"DTLS-SRTP / ICE-TCP / TURN"| MUX
    MUX <--> ARENA <--> PEER <--> SLAB
    SLAB --> SCOPE --> GOP
    SCOPE -->|"ScopedEdgeTap (0 UDP/IPC 跳转)"| BUS --> VAD --> GATE
    GATE -->|"EarPiece (仅主人私享耳返) 或 Public TTS"| PEER
```

### Workspace Crate 拓扑结构

| Crate | 核心职责 | `unsafe` 策略 |
|---|---|---|
| [`hvox-proto`](crates/hvox-proto) | Sans-I/O 协议类型、`Tick(u64)`、分代句柄、HMAC-SHA256 `WhisperGrant` 与域隔离 `ResumeTicket`、零分配端口 Trait | `#![forbid(unsafe_code)]` |
| [`hvox-core`](crates/hvox-core) | 稳态零分配数据包路由器、`DenseSlab`、`EdgeReader`（`ArcSwap`）、`Public/Whisper/EarPiece` 权限强隔离、`GopCache`、BWE 迟滞控制 | `#![forbid(unsafe_code)]` |
| [`hvox-transport`](crates/hvox-transport) | 按房间分片的 WebRTC 传输层、逐 IP UDP + DNAT 回退、被动 ICE-TCP、内置 STUN/TURN、DTLS 首飞暂存、`PacketArena`、RFC 2198 RED | `#![forbid(unsafe_code)]` |
| [`hvox-agent`](crates/hvox-agent) | 无等待原子 `AudioBus`、作用域隔离 `300 ms` `PreRollRing`、VAD + 媒体 PTS `TurnDetector`、`125 ns` 备用队列交换打断、`20 ms` 注入器、`ActionGate` | `#![forbid(unsafe_code)]` |
| [`hvox-client`](crates/hvox-client) | 客户端二阶段 `WhisperUplinkController`（`150 ms` 尾音门限 + 惰性 960 KiB 缓冲）、32 槽零分配 `JitterBuffer`、自适应 RED、H.264 重组器 | `#![forbid(unsafe_code)]` |
| [`hvox-server`](crates/hvox-server) | 可嵌入 `HvoxServer` + 独立守护进程 `hvoxd`（空闲 RSS 仅 `6.63 MiB`）、实时 `Mux + Router + AgentSession` 后端、公私混合 SDP 槽位预留 | `#![forbid(unsafe_code)]` |
| [`hvox-sim`](crates/hvox-sim) | 确定性种子 Gilbert–Elliott 马尔可夫突发丢包模拟器、`512 × 300` 随机 `Router` 零泄露属性验证器与 `ddmin` 最小故障轨迹收缩器 | `#![forbid(unsafe_code)]` |
| [`hvox-bench`](crates/hvox-bench) | `CountingAlloc` 零堆分配探针验证器，以及对标 **LiveKit 1.14.1**、**`webrtc-rs`** 与朴素基线的可复现同机基准测试套件 | 仅 `GlobalAlloc` 计量探针 |

*(注：前端 TypeScript/Web SDK 位于 [`packages/client`](packages/client)，包名为 `@hvox/client`。)*

---

## 可复现基准测试（Apple M5 Pro · 18 核 · 48 GiB 内存）

以下所有本地实测均在**空闲 Apple M5 Pro（`macOS 26.6 arm64`，18 物理核 [6 Super + 12 Performance]，`128 B` 缓存行，`rustc 1.98.0 --release --locked`）**上基于**干净提交 `a1834852b218d5fa1ae4aac5c46aedd9e5d54f7f`** 执行，采用 **5 轮随机交错测试**（对合并后的原始纳秒直方图做 `2,000` 次 Bootstrap 重采样计算 95% 置信区间）。

> **严谨测量方法论与抽象边界准则**：
> - 相同协议抽象边界直接同表对比；不同抽象边界（如原始加密 `RTP/SRTP` 转发 vs `LiveKit 1.14.1` Python/FFI 解码 PCM SDK 回调，或进程内 `AudioBus` vs 外部 WebRTC+IPC Worker 进程）均明确分表标注边界，绝不混为一谈。
> - 稳态零堆分配严格使用 **`0 calls / 0 B`** 报告（由带正向分配对照校验的 `CountingAlloc` 全局分配器探针实测证明），不使用“无穷倍加速”等夸张表述。

### 核心指标总览

| 测试维度 | HVox（实测值） | LiveKit `1.14.1` (`arm64`) / 对照基线 | 关键架构收益 |
|---|---|---|---|
| **AI 语音 Agent 媒体交接延迟（`A0` / `A1` SPSC）** | **`32.7 ns`**（同线程）/ **`125 ns` p50**（跨核，500 万帧 `0` 丢帧） | `149,326 µs`（`149.3 ms` p50，LiveKit WebRTC + IPC 回声） | 进程内 128B 对齐无锁原子环（`0` 次 UDP/SRTP 回环跳转） |
| **高并发活跃随行 Agent 密度（`A2`，1,000 个 Agent）** | **`6.63 ms` p50 / `10.98 ms` p99**（每活跃 Agent 仅 **`11.26 KiB`**，**`0`** 泄露） | `149.3 ms` p50 / `230.7 ms` p99（1 个公开 SDK+IPC Agent；数十至上百 MB Worker） | **内存密度提升 `> 5,000×`**（`11.26 KiB` vs `80–150+ MiB`），在 **1,000×** 并发下响应延迟仍低 **22.5×** |
| **路由器 + `PacketArena` 稳态堆分配（`B0`）** | **`169,000,000`** 次转发输出全程 **`0 calls / 0 B`**（`N = 1..128`） | `169,000,000` 次堆分配（`naive-clone`）；Go Pion 受 GC 管理的缓冲池 | 零分配器锁竞争、零 GC 停顿抖动 |
| **核心包路由吞吐量（`B0`，单核，`N = 128`）** | **`59.56 Mpps`**（每输出 `16.8 ns`，95% CI `57.98–60.46`） | `18.07 Mpps`（`naive-clone` Mutex + HashMap + Vec） | 单核转发吞吐提升 **3.30×** |
| **真实加密 ICE+DTLS+SRTP `1 → 128` 尾延迟（`B2`）** | **`p50 558 µs` / `p99 1,036 µs` / `p99.9 1,184 µs`**（9.6 万包 `0` 丢包） | `webrtc-rs 0.14.0`：`p99 1,190 µs` / `p99.9 1,574–7,230 µs` | **`p99` 降低 13%**（配对比 `0.870`），`p99.9` 收敛最高 **6.1×**，单包 CPU 降低 **28.6%** |
| **独立 SFU 进程启动与空闲内存占用（`C-exec`，30 轮）** | **`2.34 ms`** 热启动就绪 · **`0.158 ms`** 创房 RPC · **`6.63 MiB`** 空闲 RSS | LiveKit `1.14.1`：`19.68 ms` 就绪 · `0.959 ms` RPC · `44.89 MiB` 空闲 RSS | **启动快 8.4×**、**创房 RPC 快 6.1×**、**空闲内存低 6.8×** |
| **30%–40% 突发丢包视频首帧可解码时间（`D-video`，RTT 80 ms）** | **`44.0 ms` p50**（事务级边缘 GOP 环形缓存命中） | `389.0 ms`（30% 丢包）/ `431.0 ms`（40% 丢包）缓存未命中重传 PLI | 重度突发丢包下视频首帧秒开速度提升 **8.8× – 9.8×** |

---

### 测试集 A · AI 语音 Agent 总线与全双工随行密度

#### `A0` & `A1` — 无等待 128B 对齐 `AudioBus`（`160` 采样 `10 ms` PCM 帧）

| 模式 | 发送帧数 | 送达帧数 | 溢出 / 丢帧 | 队列峰值 | 延迟 `p50` | 延迟 `p99` | 95% 置信区间 |
|---|---|---|---|---|---|---|---|
| **`A0` 同线程对** | 5 × 1,000,000 | 5,000,000 | 0 (`0.00000%`) | 1 / 256 | **`32.66 ns`** (均值) | — | `32.33–33.22 ns` |
| **`A1` 跨线程（`100k` offers/s）** | 5,000,000 | 5,000,000 | **0 (`0.00000%`)** | **9 / 256** | **`0.125 µs` (`125 ns`)** | **`0.292 µs` (`292 ns`)** | `p50 [0.125, 0.125]` · `p99 [0.250, 0.875]` |

#### `A2`（进程内作用域隔离私有随行 Agent）vs `A2-ipc`（`LiveKit 1.14.1` WebRTC + IPC 回声）

*说明：`A2` 包含完整的 `20 ms` 定时帧注入节拍与严格的 `Whisper -> EarPiece` 主人独享零泄露校验；`A2-ipc` 驱动本地 `livekit-server 1.14.1`（`arm64`）+ 官方 `livekit==1.0.20` WebRTC FFI 与 PCM 子进程 Worker。*

| 引擎与隔离边界 | 活跃 Agent 数 | 验证回复帧数 | 越权泄露次数 | 休眠内存 KiB / Agent | 活跃内存 KiB / Agent | `p50` (µs) | `p99` (µs) |
|---|---|---|---|---|---|---|---|
| **HVox `AgentSession`（嵌入式私密平面）** | **1** | 750 | **0** | `0` | `16.0` | **5,756.5** `[5283, 5969]` | **9,611.1** `[9373, 9672]` |
| **HVox `AgentSession`（嵌入式私密平面）** | **10** | 7,500 | **0** | `0` | `1.60` | **5,646.7** `[5291, 5946]` | **9,806.3** `[9423, 9866]` |
| **HVox `AgentSession`（嵌入式私密平面）** | **100** | 75,000 | **0** | `2.56` | `2.72` | **5,985.4** `[5848, 6093]` | **9,544.4** `[9371, 9634]` |
| **HVox `AgentSession`（嵌入式私密平面）** | **1,000** | **750,000** | **0** | **`11.25`** | **`11.26`** | **6,629.0** `[6518, 6732]` | **10,980.8** `[10648, 11221]` |
| `LiveKit 1.14.1`（WebRTC FFI + IPC 公开回声） | 1 | 60 | 不适用 (公开) | 外部独立进程 | 外部独立进程 | 149,326 `[134807, 151738]` | 230,709 `[191809, 230709]` |

---

### 测试集 B · 零堆分配证明与真实加密 SRTP 扇出（`1 → N`）

#### `B0` — 生产级 `hvox_core::Router` + `hvox_transport::PacketArena`

| 引擎 | 扇出规模 `N` | 每轮输入包数 | 分配探针验证总输出数 | 稳态堆内存分配 | 平均吞吐 (`Mpps`) | 95% CI (`Mpps`) |
|---|---|---|---|---|---|---|
| **HVox `Router + PacketArena`** | **1** | 1,000,000 | 1,000,000 | **`0 calls / 0 B`** | **16.31** | `16.16–16.48` |
| **HVox `Router + PacketArena`** | **8** | 1,000,000 | 8,000,000 | **`0 calls / 0 B`** | **50.26** | `49.50–50.71` |
| **HVox `Router + PacketArena`** | **32** | 1,000,000 | 32,000,000 | **`0 calls / 0 B`** | **59.02** | `57.81–59.78` |
| **HVox `Router + PacketArena`** | **128** | 1,000,000 | **128,000,000** | **`0 calls / 0 B`** | **59.56** | `57.98–60.46` |
| `naive-clone` (`Mutex + HashMap + Vec`) | 32 | 1,000,000 | 32,000,000 | 逐包堆克隆分配 | 19.59 | `19.17–19.86` |
| `naive-clone` (`Mutex + HashMap + Vec`) | 128 | 1,000,000 | 128,000,000 | 逐包堆克隆分配 | 18.07 | `17.76–18.29` |

#### `B2` — 独立子进程真实加密 ICE + DTLS + SRTP SFU 转发延迟（统一单调时钟）

*`str0m` 点对点直连回环校准基线（`0` 次 SFU 转发）：`p50 = 97.2 µs`，`p99 = 146.8 µs`。下方所有 `HVox` 与 `webrtc-rs` 实测在 `N=128` 规模下均实现 **100.0%（`96,000 / 96,000`）** 加密 SRTP 送达且 **`0` 丢包**。*

| 引擎 | 扇出 `N` | 工作线程 | 送达包数 | 丢包 | `p50` (µs) | `p99` (µs) | `p99.9` (µs) | 中位 SFU CPU (`ns/out`) |
|---|---|---|---|---|---|---|---|---|
| **HVox `Mux + Router`** | **1** | 1 | 750 | 0 | **91.2** `[87.7, 170.0]` | **196.7** `[173.1, 206.5]` | **287.2** | — |
| `webrtc-rs 0.14.0` | 1 | 1 | 750 | 0 | 91.8 `[87.8, 181.6]` | 205.9 `[175.8, 206.7]` | 901.2 | — |
| **HVox `Mux + Router`** | **32** | 1 | 24,000 | 0 | **233.7** `[223.3, 277.9]` | **404.4** `[355.2, 451.3]` | **891.7** | 10,416.7 |
| `webrtc-rs 0.14.0` | 32 | 1 | 24,000 | 0 | 233.9 `[226.5, 248.2]` | 426.0 `[379.8, 489.5]` | 764.8 | 8,333.3 |
| **HVox `Mux + Router`** | **128** | 6 | **96,000** | **0** | **558.9** `[521.0, 654.7]` | **1,045.1** `[866.2, 1118.7]` | **1,180.1** | **7,812.5** |
| `webrtc-rs 0.14.0` | 128 | 6 | 96,000 | 0 | 543.0 `[528.1, 590.4]` | 1,201.5 `[946.9, 1331.5]` | 7,230.4 | 10,937.5 |
| **HVox `Mux + Router`** | **128** | 18 | **96,000** | **0** | **558.4** `[523.6, 649.0]` | **1,036.5** `[855.7, 1104.8]` | **1,183.7** | **8,333.3** |
| `webrtc-rs 0.14.0` | 128 | 18 | 96,000 | 0 | 543.2 `[528.4, 587.4]` | 1,189.5 `[959.4, 1242.9]` | 1,573.5 | 10,937.5 |

*独立 SDK 解码 PCM 抽象边界参考（`B2-sdk-pcm` — `LiveKit 1.14.1` 原生 `arm64` 服务端 + 官方 `livekit` FFI WebRTC 客户端，包含 Opus 编解码与抖动缓冲的端到端音调标记延迟，不与裸 RTP 转发直接相除）：*
- `LiveKit 1.14.1 (FFI WebRTC)`：`N = 1` `p50 = 52.4–61.2 ms`（`p99 = 67.5–88.9 ms`）· `N = 8` `p50 = 60.6–70.4 ms`（`p99 = 82.1–83.1 ms`）· `N = 32` `p50 = 104.0–124.5 ms`（`p99 = 244.7–270.0 ms`）。

---

### 测试集 C · 进程冷热启动、房间创建、并发入会握手与内存占用

| 服务端程序 | 启动轮数 | HTTP 热就绪 (`ms`) | 进程内创房 (`µs`) | HTTP 创房 RPC (`ms`) | 空闲常驻内存 RSS (`MiB`) | `1 + 32` 人并发入会 (`ms`) | `1 + 32` 人活跃 RSS (`MiB`) |
|---|---|---|---|---|---|---|---|
| **HVox (`hvoxd` / `Mux`)** | 30 | **`2.34 ms`** | **`1.54 µs`** | **`0.158 ms`** | **`6.63 MiB`** | **`56.87 ms`** (`peer p50: 12.2 ms`) | **`14.91 MiB`** (1 worker) |
| **`LiveKit 1.14.1` (`arm64`)** | 30 | `19.68 ms` | 不适用 | `0.959 ms` | `44.89 MiB` | `939.78 ms` (FFI SDK `p50: 896 ms`) | `103.86 MiB` (1 worker) |
| `webrtc-rs 0.14.0` (最小参考 SFU) | 30 | `2.12 ms` | `3.96 µs` | `0.153 ms` | `2.61 MiB` | `29.96 ms` (`peer p50: 14.2 ms`) | `13.59 MiB` (1 worker) |

---

### 测试集 D · 弱网混沌生存能力（Gilbert–Elliott 突发丢包模型，`B = 8`，`RTT = 80 ms`）

| 突发丢包率 | 原始音频单发（`<=100ms` 可播送达率） | 音频 `RFC 2198 RED2` | 音频 `RFC 2198 RED3` | 视频首帧可解码（PLI 重传 `p50`） | 视频首帧可解码（**边缘 GOP 缓存命中 `p50`**） |
|---|---|---|---|---|---|
| **0%** | `100.00%` | `100.00%` | `100.00%` | `129.0 ms` | **`44.0 ms`**（**快 2.9×**） |
| **10% 突发丢包** | `89.95%` | `91.19%` | **`92.29%`** | `129.0 ms` | **`44.0 ms`**（**快 2.9×**） |
| **30% 突发丢包** | `69.52%` | `73.32%` | **`76.66%`**（`+7.14%` 真实语音） | `389.0 ms` | **`44.0 ms`**（**快 8.8×**） |
| **40% 突发丢包** | `60.37%` | `65.41%` | **`69.84%`**（`+9.47%` 真实语音） | `431.0 ms` | **`44.0 ms`**（**快 9.8×**） |

*（注：PLC 合成插值帧严格不计入上方真实音频可播送达率。）*

---

### 外部行业公开基线参考（公开文献数据 — 不跨机器直接相除）

| 技术栈与来源 | 公开测试环境 | 报告观测指标 |
|---|---|---|
| **[LiveKit 官方基准报告](https://docs.livekit.io/transport/self-hosting/benchmark/)** | GCP `c2-standard-16` (16 vCPU)，720p 直播 `1 → 3,000` | `92%` CPU 下出站吞吐 `560,962` 包/秒 |
| **[mediasoup v3 扩展性文档](https://mediasoup.org/documentation/v3/scalability/)** | 单核 C++/libuv Worker | 单核建议承载容量约 `~500+` 消费者 |
| **[CoSMo 开源 SFU 横向评测](https://mediasoup.org/resources/CoSMo_ComparativeStudyOfWebrtcOpenSourceSfusForVideoConferencing.pdf#page=5)** | AWS `c4.4xlarge`，7 人/房间（`Janus 0.4.3`、`mediasoup 2.2.3`） | 约 ~270 并发用户附近开始观测到接收码率衰减 |
| **[Jitsi Videobridge 性能评估](https://jitsi.org/jitsi-videobridge-performance-evaluation/)** | JVM SFU，33 台压测机（`1,056` 路视频 + `1,056` 路音频） | 平均 `20.3%` CPU 下转发吞吐 `> 550 Mbps` |

---

## 已验证的热路径微架构优化（优化前 → 优化后）

1. **256 元组 Provisional DTLS 首飞暂存（`hvox-transport/src/mux.rs`）**：
   - *优化前*：`STUN USE-CANDIDATE` 与紧随其后的 `DTLS ClientHello` 在同一 UDP 突发中到达时，异步分片路由尚未装填会导致首个 `ClientHello` 被丢弃，触发 `dimpl` 约 `~1,187 ms` 的 DTLS 超时重传。
   - *优化后*：在 `Route::Verified` 就绪前按四元组暂存最多 4 条待认证 DTLS 记录（ContentType `20..=25`），将 `nomination -> DTLS+SRTP connected` 握手耗时从 **`1,187 ms` 降至 `0.73–0.82 ms`（提速约 `~1,500×`）**，33 个并发节点全部保持 `client_hello_sends = 1`。
2. **O(1) 备用队列旋转交换与无等待紧凑原子 SPSC（`hvox-agent/src/{bus,pacer}.rs`）**：
   - *优化前*：语音打断（Barge-In）时同步排空播放队列耗时 `p50 = 2,708 ns`（`p99 = 9,500 ns`）。
   - *优化后*：带代数标记的 O(1) 备用队列原子旋转 + 内联无装箱 `PcmFrame10ms`，将 Barge-In 打断截断与播放失效耗时压降至 **`p50 = 125 ns`（提速 `21.6×`）**。
3. **单次查找扇出循环与免清零 `GopCache` 槽位（`hvox-core/src/{router,gop_cache}.rs`）**：
   - 将每个订阅者的 3 次 `DenseSlab` 查找融合为 1 次，把发布者与公开平面作用域不变量外提至 `1 → N` 循环之外，并用切片前缀覆写取代 `1,500 B` 缓冲区清零——达成单核 **`59.56 Mpps`** 与 **`0` 堆分配**。
4. **32 槽展开环形 `JitterBuffer` 与惰性 `960 KiB` Whisper 缓冲（`hvox-client/src/{jitter,red_uplink,whisper}.rs`）**：
   - 用复用容量的 32 槽无模环形缓冲取代 `HashMap<u32, Slot>` 及每 20ms 的 `Vec<u8>` 堆分配，搭配 2 槽 RED 历史缓冲与按需分配的私密授意 PCM 缓冲（每路空闲麦克风节省 `960 KiB` 内存）。

---

## 快速开始

### 1. 启动独立 `hvoxd` 媒体服务器

```bash
cargo +1.98.0 run --release -p hvox-server --bin hvoxd -- \
  --listen 0.0.0.0:8090 \
  --udp-port 7882 \
  --tcp-port 7881 \
  --turn-port 3478 \
  --advertised-ip 127.0.0.1 \
  --workers 6
```

### 2. 运行全量单元测试与随机属性验证套件（300+ 测试）

```bash
CARGO_INCREMENTAL=0 cargo +1.98.0 test --workspace --locked
CARGO_INCREMENTAL=0 cargo +1.98.0 test --manifest-path crates/hvox-core/alloc-check/Cargo.toml
```

### 3. 复现同机对标基准测试

```bash
# 快速冒烟验证 Suites A, B, C, D（HVox + webrtc-rs + LiveKit 1.14.1）
./scripts/bench.sh --smoke --out /tmp/hvox-smoke

# 完整多轮随机交错测量并重新渲染基准表格
./scripts/bench.sh --out results/m5-run --workers 1,6,18 --fanout 1,8,32,128 --repeat 5 --seconds 3 --seed 42
./scripts/bench.sh --render --out results/m5-run
```

## 开源许可

本项目基于 [Apache License, Version 2.0](LICENSE) 许可开源。

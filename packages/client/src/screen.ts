export const screenTiers = {
  ultra: { width: 2560, height: 1440, fps: 60, bitrate: 12000000 },
  fhd: { width: 1920, height: 1080, fps: 60, bitrate: 6000000 },
  hd: { width: 1280, height: 720, fps: 30, bitrate: 2200000 },
} as const;
export type ScreenTier = keyof typeof screenTiers;
export type ScreenMode = ScreenTier | "auto";
export interface ScreenShareOptions {
  /** Request display / tab audio. Browser and user decide whether a track is available. */
  audio?: boolean;
}
export const displayAudioConstraints = {
  echoCancellation: false,
  noiseSuppression: false,
  autoGainControl: false,
} as const;
export function captureScreen({ audio = false }: ScreenShareOptions = {}) {
  return navigator.mediaDevices.getDisplayMedia({
    video: {
      width: { ideal: 2560, max: 2560 },
      height: { ideal: 1440, max: 1440 },
      frameRate: { ideal: 60, max: 60 },
    },
    audio: audio ? { ...displayAudioConstraints } : false,
    ...(audio ? { systemAudio: "include" as const } : {}),
  });
}
export class ScreenController {
  private previous?: { id: string; packets: number; stamp: number };
  private good = 0;
  private bad = 0;
  private cooldown = 0;
  private applied = "";
  private timer?: ReturnType<typeof setInterval>;
  private busy = false;
  private closed = false;
  private mode: ScreenMode = "auto";
  private desired: ScreenTier = "fhd";
  private failures = 0;
  private retryAt = 0;
  constructor(
    private sender: RTCRtpSender,
    private onChange?: (tier: ScreenTier) => void,
  ) {}
  setMode(mode: ScreenMode) {
    this.mode = mode;
    this.desired = mode === "auto" ? "fhd" : mode;
    this.retryAt = this.good = this.bad = this.cooldown = 0;
    this.previous = undefined;
  }
  start(onError: (err: unknown) => void) {
    const poll = () => {
      void this.tick().catch(onError);
    };
    if (!this.timer) this.timer = setInterval(poll, 1000);
    poll();
  }
  stop() {
    this.closed = true;
    clearInterval(this.timer);
  }
  async tick() {
    const track = this.sender.track;
    if (this.busy || this.closed || !track || track.readyState === "ended")
      return;
    this.busy = true;
    try {
      if (this.mode === "auto") {
        const stats = await this.sender.getStats();
        if (this.closed || this.sender.track !== track) return;
        const rows = [...stats.values()];
        const out = rows.find(
          (r) =>
            r.type === "outbound-rtp" &&
            r.kind === "video" &&
            !/rtx|fec/i.test(stats.get(r.codecId)?.mimeType ?? ""),
        );
        const remote =
          out &&
          rows.find(
            (r) =>
              r.type === "remote-inbound-rtp" &&
              (r.localId === out.id ||
                (out.remoteId != null && r.id === out.remoteId)),
          );
        const old = this.previous;
        const stamp = remote?.reportsReceived ?? remote?.timestamp;
        const fresh =
          old &&
          out &&
          remote &&
          old.id === out.id &&
          out.packetsSent > old.packets &&
          stamp > old.stamp;
        this.previous =
          out && remote
            ? { id: out.id, packets: out.packetsSent, stamp }
            : undefined;
        const rtt = remote?.roundTripTime,
          loss = remote?.fractionLost;
        const measured =
          fresh &&
          Number.isFinite(rtt) &&
          rtt >= 0 &&
          Number.isFinite(loss) &&
          loss >= 0;
        const pair = rows.find(
          (r) =>
            r.type === "candidate-pair" &&
            r.nominated &&
            r.state === "succeeded",
        );
        const bw = pair?.availableOutgoingBitrate;
        const low = this.desired === "ultra" ? 8500000 : 3000000;
        const high = this.desired === "hd" ? 6000000 : 12000000;
        this.bad =
          (measured && (rtt > 0.35 || loss > 0.06)) ||
          (fresh && bw > 0 && bw < low)
            ? this.bad + 1
            : 0;
        this.good =
          measured && rtt < 0.15 && loss < 0.015 && (bw == null || bw >= high)
            ? this.good + 1
            : 0;
        if (this.cooldown > 0) this.cooldown--;
        else if (this.bad >= 2 || this.good >= 6) {
          this.desired =
            this.bad >= 2
              ? this.desired === "ultra"
                ? "fhd"
                : "hd"
              : this.desired === "hd"
                ? "fhd"
                : "ultra";
          this.good = this.bad = 0;
          this.cooldown = 5;
        }
      }
      const tier = this.desired,
        t = screenTiers[tier];
      const { width = 0, height = 0 } = track.getSettings();
      const key = [tier, width, height].join(":");
      if (key === this.applied || performance.now() < this.retryAt) return;
      try {
        const p = this.sender.getParameters();
        if (!p.encodings?.length)
          throw new Error("Waiting for screen negotiation");
        for (const e of p.encodings)
          Object.assign(e, {
            maxBitrate: t.bitrate,
            maxFramerate: t.fps,
            scaleResolutionDownBy: Math.max(
              1,
              width / t.width,
              height / t.height,
            ),
          });
        await this.sender.setParameters(p);
        if (this.closed || track !== this.sender.track) return;
        this.applied = key;
        this.failures = 0;
        this.onChange?.(tier);
      } catch (err) {
        this.retryAt =
          performance.now() + 1000 * 2 ** Math.min(3, this.failures++);
        throw err;
      }
    } finally {
      this.busy = false;
    }
  }
}

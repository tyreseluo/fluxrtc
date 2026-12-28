import type { CaptureGate } from "./audio.js";
import type { BrowserRtcTransport } from "./transport.js";
import type {
  FluxClientMsg,
  FluxServerMsg,
  SignedWhisperGrant,
} from "./wire.js";

interface Turn {
  id: number;
  mid?: string;
  epoch?: number;
  grant?: SignedWhisperGrant;
  stage: "request" | "offer" | "activate" | "active";
  targets: string[];
  deadline: number;
  expires?: number;
}
let requestId = 0;
export class WhisperSessionController {
  private turn?: Turn;
  private tailTargets?: string[];
  private blocked = false;
  private enabled = false;
  private disposed = false;
  private timer?: ReturnType<typeof setTimeout>;
  private readonly generation: number;
  constructor(
    private transport: BrowserRtcTransport,
    private gate: CaptureGate,
    private send: (m: FluxClientMsg) => void,
    private nowUs: () => number = () => Date.now() * 1000,
    private changed?: () => void,
  ) {
    this.generation = transport.generation;
    gate.onTailComplete = () => {
      this.tailTargets = undefined;
    };
    this.silence();
  }
  get inProgress() {
    return !!this.turn;
  }
  get active() {
    return this.turn?.stage === "active";
  }
  get publicEnabled() {
    return this.gate.publicTrack.enabled;
  }
  private silence() {
    this.gate.publicTrack.enabled = false;
    this.gate.privateTrack.enabled = false;
    this.gate.command("mute");
  }
  setPublicMic(on: boolean) {
    if (on && this.turn) return;
    this.enabled = on && !this.blocked && !this.disposed;
    if (!this.turn) {
      this.silence();
      if (this.enabled) {
        this.gate.command("public");
        this.gate.publicTrack.enabled = true;
      }
      this.changed?.();
    }
  }
  setHostMuted(muted: boolean) {
    this.blocked = muted;
    if (muted) this.abort();
  }
  updateTargets(ids: string[]) {
    if ((this.turn?.targets ?? this.tailTargets)?.some((t) => !ids.includes(t)))
      this.abort();
  }
  async press(targets: string[], ttlMs = 30000) {
    if (this.disposed || this.blocked || this.turn)
      throw new Error("Whisper unavailable");
    this.silence();
    if (
      !targets.length ||
      targets.some((t) => !t) ||
      new Set(targets).size !== targets.length ||
      !Number.isInteger(ttlMs) ||
      ttlMs <= 0 ||
      ttlMs > 60000
    ) {
      this.abort();
      throw new Error("Invalid whisper request");
    }
    const turn: Turn = {
      id: ++requestId,
      targets: [...targets].sort(),
      stage: "request",
      deadline: performance.now() + 3000,
    };
    this.tailTargets = undefined;
    this.turn = turn;
    this.timer = setTimeout(() => this.abort(), 3000);
    this.changed?.();
    try {
      turn.mid = await this.transport.reservePrivate(
        this.gate.privateTrack,
        JSON.stringify(turn.targets),
        () => {
          if (
            this.turn !== turn ||
            turn.stage !== "offer" ||
            !turn.mid ||
            !turn.grant
          )
            return;
          if (this.expired(turn)) {
            this.abort();
            return;
          }
          turn.stage = "activate";
          this.send({
            type: "activate_whisper_track",
            request_id: turn.id,
            dedicated_mid: turn.mid,
            grant: turn.grant,
          });
        },
        () => this.abort(),
      );
      if (turn !== this.turn) {
        this.transport.cancelPrivate();
        return;
      }
      if (this.expired(turn)) {
        this.abort();
        return;
      }
      this.send({
        type: "request_whisper_grant",
        request_id: turn.id,
        dedicated_mid: turn.mid,
        target_agent_ids: [...turn.targets],
        ttl_ms: ttlMs,
      });
    } catch (e) {
      if (this.turn === turn) this.abort();
      throw e;
    }
  }
  private expired(t: Turn) {
    return (
      (t.stage !== "active" && performance.now() >= t.deadline) ||
      (t.expires !== undefined && this.nowUs() >= t.expires)
    );
  }
  private revoke(epoch: number) {
    if (Number.isSafeInteger(epoch) && epoch > 0)
      this.send({ type: "revoke_whisper_scope", scope_epoch: epoch });
  }
  acceptsText(agent: string, epoch: number) {
    const t = this.turn;
    return (
      !!t &&
      t.stage === "active" &&
      t.epoch === epoch &&
      !this.expired(t) &&
      t.targets.includes(agent)
    );
  }
  handle(msg: FluxServerMsg, pcGeneration: number) {
    if (this.generation !== pcGeneration || this.disposed) return;
    const t = this.turn;
    if (msg.type === "whisper_scope_revoked") {
      if (t?.epoch === msg.scope_epoch) this.finish(false, false);
      return;
    }
    if (
      msg.type !== "whisper_grant_issued" &&
      msg.type !== "whisper_track_activated"
    )
      return;
    const epoch = msg.scope_epoch;
    if (
      !t ||
      msg.request_id !== t.id ||
      !t.mid ||
      msg.dedicated_mid !== t.mid ||
      !Number.isSafeInteger(epoch) ||
      epoch <= 0 ||
      this.expired(t)
    ) {
      if (t && (this.expired(t) || epoch === t.epoch)) this.abort();
      if (epoch !== t?.epoch) this.revoke(epoch);
      return;
    }
    if (msg.type === "whisper_grant_issued") {
      if (t.stage !== "request") {
        if (t.epoch !== epoch) this.revoke(epoch);
        return;
      }
      t.epoch = epoch;
      t.expires = msg.expires_at_us;
      t.grant = msg.grant;
      if (!Number.isSafeInteger(t.expires) || this.expired(t)) {
        this.abort();
        return;
      }
      t.stage = "offer";
      try {
        this.transport.commitPrivate(t.mid);
      } catch (e) {
        this.abort();
        throw e;
      }
    } else {
      if (t.epoch !== epoch) {
        this.revoke(epoch);
        return;
      }
      if (t.stage === "active") return;
      if (t.stage !== "activate" || !t.expires) {
        this.abort();
        return;
      }
      t.stage = "active";
      clearTimeout(this.timer);
      this.timer = setTimeout(
        () => this.abort(),
        Math.min(60000, Math.max(0, (t.expires - this.nowUs()) / 1000)),
      );
      this.gate.command("private");
      this.gate.privateTrack.enabled = true;
    }
  }
  release() {
    if (this.turn) this.finish(true, true);
  }
  abort() {
    this.enabled = false;
    this.finish(false, true);
  }
  private finish(restore: boolean, revoke: boolean) {
    this.silence();
    const t = this.turn;
    this.turn = undefined;
    clearTimeout(this.timer);
    if (!restore) this.enabled = false;
    if (t) {
      const resume = this.enabled && !this.blocked && !this.disposed;
      this.tailTargets = resume ? t.targets : undefined;
      this.gate.command("release", resume);
      // The public track now carries only worklet silence until the exact sample boundary.
      this.gate.publicTrack.enabled = resume;
      try {
        if (revoke && t.epoch !== undefined) this.revoke(t.epoch);
      } finally {
        this.transport.cancelPrivate();
      }
    }
    this.changed?.();
  }
  close() {
    if (this.disposed) return;
    this.disposed = true;
    try {
      this.abort();
    } finally {
      this.gate.close();
    }
  }
}

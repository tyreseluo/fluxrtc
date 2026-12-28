import type {
  Signal,
  DownlinkMapped,
  DownlinkUnmapped,
  MediaKind,
} from "./wire.js";
import {
  ScreenController,
  captureScreen,
  displayAudioConstraints,
  type ScreenShareOptions,
  type ScreenMode,
  type ScreenTier,
} from "./screen.js";
export * from "./screen.js";
export { resolveFastestRegion, discoverRegions, HttpError } from "./network.js";
export type { Signal, MediaKind, DownlinkMapped, DownlinkUnmapped };
const isAudio = (k: MediaKind) => k === "audio" || k === "screen_audio";
export const enumerateDevices = () => navigator.mediaDevices.enumerateDevices();
export async function unlockPlayback(
  ctx: AudioContext | undefined,
  ...media: HTMLMediaElement[]
) {
  await Promise.all([ctx?.resume(), ...media.map((el) => el.play())]);
}
export function speakingLevel(ctx: AudioContext, stream: MediaStream) {
  const src = ctx.createMediaStreamSource(stream),
    meter = ctx.createAnalyser();
  meter.fftSize = 1024;
  src.connect(meter);
  const buf = new Float32Array(meter.fftSize);
  return {
    read() {
      meter.getFloatTimeDomainData(buf);
      let sum = 0;
      for (const x of buf) sum += x * x;
      return Math.sqrt(sum / buf.length);
    },
    close() {
      src.disconnect();
      meter.disconnect();
    },
  };
}

function isCB(fmtp = "") {
  const profile = /(?:^|;)\s*profile-level-id=([\da-f]{6})(?:\s*;|$)/i.exec(
    fmtp,
  )?.[1];
  if (!profile || !/(?:^|;)\s*packetization-mode=1(?:\s*;|$)/i.test(fmtp))
    return false;
  const prefix = parseInt(profile.slice(0, 2), 16),
    flags = parseInt(profile.slice(2, 4), 16);
  return (
    (prefix === 0x42 && (flags & 0x4f) === 0x40) ||
    (prefix === 0x4d && (flags & 0x8f) === 0x80) ||
    (prefix === 0x58 && (flags & 0xcf) === 0xc0)
  );
}
/** Reorder only the payload list, leaving codec-specific fmtp and feedback intact. */
export function preferH264(sdp: string) {
  return sdp
    .split(/(?=^m=)/m)
    .map((section) => {
      if (!section.startsWith("m=video ")) return section;
      return section.replace(/^m=video [^\r\n]+/, (line) => {
        const fields = line.split(/ +/),
          pts = fields.splice(3);
        const formats = new Map(
          [...section.matchAll(/^a=fmtp:(\d+) ([^\r\n]+)/gm)].map((m) => [
            m[1],
            m[2],
          ]),
        );
        const codecs = new Map(
          [...section.matchAll(/^a=rtpmap:(\d+) (\w+)\//gm)].map((m) => [
            m[1],
            m[2].toLowerCase(),
          ]),
        );
        const primary = pts.filter((p) => codecs.get(p) !== "rtx");
        const preferred = (p: string) =>
          Number(codecs.get(p) === "h264" && isCB(formats.get(p)));
        if (!primary.some(preferred)) return line;
        const order = new Set<string>();
        for (const pt of primary.sort((a, b) => preferred(b) - preferred(a))) {
          order.add(pt);
          for (const p of pts)
            if (
              codecs.get(p) === "rtx" &&
              /(?:^|;)\s*apt=(\d+)\b/i.exec(formats.get(p) ?? "")?.[1] === pt
            )
              order.add(p);
        }
        return fields.concat([...new Set([...order, ...pts])]).join(" ");
      });
    })
    .join("");
}
function preferCodecs(
  t: RTCRtpTransceiver,
  kind: "audio" | "video",
  privateAudio = false,
) {
  const codecs = globalThis.RTCRtpSender?.getCapabilities?.(kind)?.codecs;
  if (!codecs?.length || !t.setCodecPreferences) return;
  const rank = (c: RTCRtpCodec) => {
    const name = c.mimeType.toLowerCase();
    if (kind === "video")
      return name === "video/h264" && isCB(c.sdpFmtpLine) ? 0 : 1;
    if (privateAudio)
      return ["audio/pcmu", "audio/pcma"].includes(name)
        ? 0
        : name === "audio/opus"
          ? 1
          : 2;
    return name === "audio/opus" ? 0 : name === "audio/red" ? 1 : 2;
  };
  t.setCodecPreferences([...codecs].sort((a, b) => rank(a) - rank(b)));
}
export interface RemoteMedia {
  mid: string;
  publisherId: string;
  kind: MediaKind;
  track: MediaStreamTrack;
  stream: MediaStream;
  video?: HTMLVideoElement;
}
export interface TransportOptions {
  configuration?: RTCConfiguration;
  createPeer?: (config: RTCConfiguration) => RTCPeerConnection;
  onSignal: (msg: Signal) => void;
  onTrack?: (media: RemoteMedia) => void;
  onRemove?: (media: RemoteMedia) => void;
  identify?: (
    event: RTCTrackEvent,
  ) => { publisherId: string; kind: MediaKind } | undefined;
  formatSdp?: (sdp: string, screenMid: string | null) => string;
  onError?: (e: unknown) => void;
  onFatal?: (e: unknown) => void;
  onLocalChange?: () => void;
  onTier?: (tier: ScreenTier) => void;
}
type Mapping = DownlinkMapped | DownlinkUnmapped;
type Reservation = {
  t: RTCRtpTransceiver;
  targets: string;
  offer?: string;
  sent: boolean;
  ready: boolean;
  onReady: () => void;
  onAbort: () => void;
};
const ufrags = (sdp: string) =>
  [...sdp.matchAll(/^a=ice-ufrag:(\S+)/gm)].map((m) => m[1]);
const iceUser = (c: RTCIceCandidateInit) =>
  c.usernameFragment ?? /\bufrag (\S+)/.exec(c.candidate ?? "")?.[1];
let nextGeneration = 0;
export class PrivateNegotiationError extends Error {}
export class BrowserRtcTransport {
  readonly pc: RTCPeerConnection;
  readonly generation = ++nextGeneration;
  private protectedAudio?: MediaStreamTrack;
  private readonly voiceTracks = new WeakSet<MediaStreamTrack>();
  protectVoiceTrack(track: MediaStreamTrack) {
    if (track === this.track("screen_audio"))
      throw new Error("Display audio cannot be used as microphone");
    this.voiceTracks.add(track);
  }
  private queue = Promise.resolve();
  private closed = false;
  private dirty = false;
  private restart = false;
  private pendingRestart = false;
  private localIce: RTCIceCandidate[] = [];
  private remoteIce: RTCIceCandidateInit[] = [];
  private oldUsers = new Set<string>();
  private blockingIce = false;
  private local = new Map<MediaKind, RTCRtpTransceiver>();
  private receiver = new Map<string, RTCTrackEvent>();
  private mapping = new Map<string, Mapping>();
  private playing = new Map<string, RemoteMedia>();
  private reservation?: Reservation;
  private capture = { audio: 0, camera: 0, screen_share: 0, screen_audio: 0 };
  private screen?: ScreenController;
  private mode: ScreenMode = "auto";
  constructor(private options: TransportOptions) {
    const config = options.configuration ?? {};
    const pc = (this.pc =
      options.createPeer?.(config) ?? new RTCPeerConnection(config));
    pc.onicecandidate = ({ candidate: c }) => {
      if (!c || this.closed) return;
      if (this.blockingIce) this.localIce.push(c);
      else this.emitIce(c);
    };
    pc.ontrack = (e) => {
      const mid = e.transceiver.mid;
      if (mid === null || this.closed) return;
      this.remove(mid);
      this.receiver.set(mid, e);
      e.track.addEventListener(
        "ended",
        () => {
          if (this.receiver.get(mid) === e) {
            this.remove(mid);
            this.receiver.delete(mid);
          }
        },
        { once: true },
      );
      this.attach(mid);
    };
    pc.onconnectionstatechange = () => {
      if (pc.connectionState === "failed")
        this.fail(new Error("Peer connection failed"));
    };
  }
  private run<T>(fn: () => Promise<T>) {
    const p = this.queue.then(() => {
      if (this.closed) throw new Error("Transport closed");
      return fn();
    });
    this.queue = p.then(
      () => {},
      () => {},
    );
    return p;
  }
  private fail(e: unknown) {
    if (this.closed) return;
    const cause =
      this.reservation && !this.reservation.ready
        ? new PrivateNegotiationError(
            "Private MID is uncertain; create a new session",
            { cause: e },
          )
        : e;
    this.close();
    this.options.onFatal?.(cause);
  }
  private emitIce(c: RTCIceCandidate) {
    const u = iceUser(c);
    if (u && !ufrags(this.pc.localDescription?.sdp ?? "").includes(u)) return;
    this.options.onSignal({
      type: "ice_candidate",
      candidate: c.candidate,
      sdp_mid: c.sdpMid,
      sdp_mline_index: c.sdpMLineIndex,
    });
  }
  private emitSdp(type: "sdp_offer" | "sdp_answer", sdp: string) {
    if (this.closed) return;
    this.options.onLocalChange?.();
    const preferred = type === "sdp_offer" ? preferH264(sdp) : sdp;
    this.options.onSignal({
      type,
      sdp: this.options.formatSdp?.(preferred, this.screenMid) ?? preferred,
    });
    this.blockingIce = false;
    for (const c of this.localIce.splice(0)) this.emitIce(c);
  }
  private async localDescription(offer: boolean) {
    this.blockingIce = true;
    const desc = offer
      ? await this.pc.createOffer({ iceRestart: this.restart })
      : await this.pc.createAnswer();
    await this.pc.setLocalDescription(desc);
    if (offer) {
      this.pendingRestart = this.restart;
      this.restart = false;
    }
    const sdp = this.pc.localDescription!.sdp;
    if ((sdp.match(/^m=/gm)?.length ?? 0) > 128)
      throw new Error("Too many media sections");
    return sdp;
  }
  private async offer() {
    if (
      !this.dirty ||
      this.pc.signalingState !== "stable" ||
      (this.reservation && !this.reservation.ready)
    )
      return;
    this.dirty = false;
    try {
      this.emitSdp("sdp_offer", await this.localDescription(true));
    } catch (e) {
      this.fail(e);
      throw e;
    }
  }
  negotiate() {
    return this.run(async () => {
      this.dirty = true;
      await this.offer();
    });
  }
  restartIce() {
    return this.run(async () => {
      this.dirty = true;
      this.restart = true;
      await this.offer();
    });
  }
  addIceCandidate(c: RTCIceCandidateInit) {
    return this.run(async () => {
      const u = iceUser(c);
      if (u && this.oldUsers.has(u)) return;
      if (
        !this.pc.remoteDescription ||
        (u && !ufrags(this.pc.remoteDescription.sdp).includes(u))
      ) {
        if (this.remoteIce.length >= 256) this.remoteIce.shift();
        this.remoteIce.push(c);
      } else await this.pc.addIceCandidate(c);
    });
  }
  handleSignal(msg: Signal) {
    if (msg.type === "ice_candidate")
      return this.addIceCandidate({
        candidate: msg.candidate,
        sdpMid: msg.sdp_mid,
        sdpMLineIndex: msg.sdp_mline_index,
      });
    return this.run(async () => {
      const offer = msg.type === "sdp_offer";
      if (!offer && this.pc.signalingState !== "have-local-offer") return;
      const res = this.reservation;
      if (res && !res.ready && (offer || !res.sent))
        throw new Error("Uncertain reserved MID");
      if (offer && this.pc.signalingState === "have-local-offer") {
        await this.pc.setLocalDescription({ type: "rollback" });
        this.localIce = [];
        this.dirty = true;
        this.restart ||= this.pendingRestart;
      }
      const prior = ufrags(this.pc.remoteDescription?.sdp ?? "");
      await this.pc.setRemoteDescription({
        type: offer ? "offer" : "answer",
        sdp: msg.sdp,
      });
      this.pendingRestart = false;
      const current = ufrags(msg.sdp);
      for (const u of prior) if (!current.includes(u)) this.oldUsers.add(u);
      for (const u of current) this.oldUsers.delete(u);
      for (const c of this.remoteIce.splice(0)) {
        const u = iceUser(c);
        if (!u || current.includes(u)) await this.pc.addIceCandidate(c);
        else if (!this.oldUsers.has(u)) this.remoteIce.push(c);
      }
      if (offer) this.emitSdp("sdp_answer", await this.localDescription(false));
      if (res) {
        if (!this.validPrivate(res.t))
          throw new Error("Private audio rejected");
        if (!res.ready) {
          res.ready = true;
          res.onReady();
        }
      }
      await this.offer();
    }).catch((e) => {
      this.fail(e);
      throw e;
    });
  }
  private validPrivate(t: RTCRtpTransceiver) {
    const section = this.pc.remoteDescription?.sdp
      .split(/(?=^m=)/m)
      .find(
        (s) =>
          s.startsWith("m=audio ") &&
          s.split(/\r?\n/).includes("a=mid:" + t.mid),
      );
    if (
      !section ||
      !["sendonly", "sendrecv"].includes(t.currentDirection ?? "") ||
      /^m=audio 0 /.test(section)
    )
      return false;
    const pts = section.split(/\r?\n/)[0].split(/ +/).slice(3);
    return [
      ...section.matchAll(
        /^a=rtpmap:(\d+) (?:PCMU\/8000|PCMA\/8000|opus\/48000\/2)\s*$/gim,
      ),
    ].some((m) => pts.includes(m[1]));
  }
  reservePrivate(
    track: MediaStreamTrack,
    targets: string,
    onReady: () => void,
    onAbort: () => void,
  ) {
    return this.run(async () => {
      if (this.pc.signalingState !== "stable")
        throw new Error("Negotiation in progress");
      const old = this.reservation;
      if (
        old?.ready &&
        old.targets === targets &&
        old.t.sender.track === track
      ) {
        old.onReady = onReady;
        old.onAbort = onAbort;
        return old.t.mid!;
      }
      if (old) {
        await old.t.sender.replaceTrack(null);
        old.t.direction = "inactive";
        this.reservation = undefined;
      }
      if (this.pc.getTransceivers().length >= 128) throw new Error("MID limit");
      track.enabled = false;
      const t = this.pc.addTransceiver(track, { direction: "sendonly" });
      const res: Reservation = (this.reservation = {
        t,
        targets,
        onReady,
        onAbort,
        sent: false,
        ready: false,
      });
      preferCodecs(t, "audio", true);
      res.offer = await this.localDescription(true);
      if (!t.mid) throw new Error("No reserved MID");
      return t.mid;
    }).catch((e) => {
      if (this.reservation && !this.reservation.ready) this.fail(e);
      throw e;
    });
  }
  commitPrivate(mid: string) {
    const r = this.reservation;
    if (!r || r.t.mid !== mid) throw new Error("Lost private MID");
    if (r.ready) {
      if (!this.validPrivate(r.t)) throw new Error("Invalid private MID");
      r.onReady();
    } else if (!r.sent && r.offer) {
      r.sent = true;
      this.emitSdp("sdp_offer", r.offer);
      r.offer = undefined;
    }
  }
  cancelPrivate() {
    if (this.reservation && !this.reservation.ready)
      this.fail(new Error("Cancelled provisional MID; reconnect required"));
  }
  get screenAudioMid() {
    return this.local.get("screen_audio")?.mid ?? null;
  }
  get screenMid() {
    return this.local.get("screen_share")?.mid ?? null;
  }
  track(kind: MediaKind) {
    return this.local.get(kind)?.sender.track ?? null;
  }
  // Once a gate owns a microphone, device changes must stay upstream of the worklet.
  attachGatedAudio(track: MediaStreamTrack) {
    if (this.track("audio") || this.protectedAudio)
      throw new Error("Audio already attached");
    this.protectVoiceTrack(track);
    this.protectedAudio = track;
    return this.setTrack("audio", track);
  }
  setTrack(kind: MediaKind, track: MediaStreamTrack | null): Promise<void> {
    if (kind === "screen_share") return this.setScreenShare(track);
    ++this.capture[kind];
    return this.run(async () => {
      if (kind === "screen_audio" && track && !this.track("screen_share"))
        throw new Error("Display audio requires a screen share");
      await this.replaceSlot(kind, track);
      this.options.onLocalChange?.();
      await this.offer();
    });
  }
  private async replaceSlot(kind: MediaKind, track: MediaStreamTrack | null) {
    if (
      kind === "audio" &&
      this.protectedAudio &&
      track !== this.protectedAudio
    )
      throw new Error("Cannot bypass microphone gate");
    if (kind === "audio" && track) this.protectVoiceTrack(track);
    const media = isAudio(kind) ? "audio" : "video";
    if (track && track.kind !== media) throw new Error("Unexpected track type");
    let t = this.local.get(kind);
    if (t?.sender.track === track || (!t && !track)) return;
    const old = t?.sender.track;
    if (kind === "screen_audio" && track) {
      if (
        this.voiceTracks.has(track) ||
        track === this.reservation?.t.sender.track
      )
        throw new Error("Display audio must be a separate track");
      // A user agent may expose a captured track with its own processing defaults.
      try {
        await track.applyConstraints?.({ ...displayAudioConstraints });
      } catch (err) {
        // WebAudio-backed tracks have no configurable audio processing.
        // Only accept that case when no processing is reported as enabled.
        const cfg = track.getSettings();
        if (
          !(
            err instanceof DOMException && err.name === "OverconstrainedError"
          ) ||
          cfg.echoCancellation ||
          cfg.noiseSuppression ||
          cfg.autoGainControl
        )
          throw err;
      }
    }
    if (track && this.closed) {
      track.stop();
      throw new Error("Transport closed");
    }
    if (t) await t.sender.replaceTrack(track);
    else if (track) {
      t = this.pc.addTransceiver(track, {
        direction: "sendonly",
        streams: [new MediaStream([track])],
      });
      this.local.set(kind, t);
      preferCodecs(t, media);
      this.dirty = true;
    }
    old?.stop();
    if (track)
      track.addEventListener(
        "ended",
        () => {
          if (this.track(kind) === track)
            void this.setTrack(kind, null).catch(this.options.onError);
        },
        { once: true },
      );
    if (kind === "screen_share") {
      this.screen?.stop();
      if (track && t) {
        this.screen = new ScreenController(t.sender, this.options.onTier);
        this.screen.setMode(this.mode);
        this.screen.start((e) => this.options.onError?.(e));
      }
    }
  }
  setScreenMode(mode: ScreenMode) {
    this.mode = mode;
    this.screen?.setMode(mode);
  }
  async startScreenShare(options: ScreenShareOptions = {}) {
    const ticket = ++this.capture.screen_share;
    const stream = await captureScreen(options);
    const tracks = stream.getTracks();
    const video = tracks.find((t) => t.kind === "video");
    const audio = options.audio
      ? tracks.find((t) => t.kind === "audio")
      : undefined;
    if (this.closed || this.capture.screen_share !== ticket || !video) {
      tracks.forEach((t) => t.stop());
      if (!video) throw new Error("Display capture has no video");
      return;
    }
    tracks.forEach((t) => {
      if (t !== video && t !== audio) t.stop();
    });
    await this.setScreenShare(video, audio);
  }
  /** Publish both display tracks in one negotiation. Takes ownership of the supplied tracks. */
  setScreenShare(
    source: MediaStream | MediaStreamTrack | null,
    audio?: MediaStreamTrack | null,
  ): Promise<void> {
    const stream = source && "getTracks" in source ? source : null;
    const video =
      source && "kind" in source
        ? source
        : (stream?.getVideoTracks()[0] ?? null);
    const sound =
      audio === undefined ? (stream?.getAudioTracks()[0] ?? null) : audio;
    if (
      (source && !video) ||
      (sound && !video) ||
      (video && video.kind !== "video") ||
      (sound && sound.kind !== "audio") ||
      (sound &&
        (this.voiceTracks.has(sound) ||
          sound === this.reservation?.t.sender.track))
    )
      return Promise.reject(new Error("Invalid display tracks"));
    const ticket = ++this.capture.screen_share;
    // Cut capture immediately even when a negotiation is still draining.
    if (!video) {
      this.track("screen_audio")?.stop();
      this.track("screen_share")?.stop();
    }
    const discard = () => {
      video?.stop();
      if (sound && !this.voiceTracks.has(sound)) sound.stop();
    };
    return this.run(async () => {
      if (ticket !== this.capture.screen_share) {
        discard();
        return;
      }
      try {
        await this.replaceSlot("screen_audio", sound);
        await this.replaceSlot("screen_share", video);
        if (
          ticket !== this.capture.screen_share ||
          video?.readyState === "ended"
        ) {
          discard();
          await this.replaceSlot("screen_audio", null);
          await this.replaceSlot("screen_share", null);
        }
        this.options.onLocalChange?.();
        await this.offer();
      } catch (e) {
        discard();
        // A partially replaced pair cannot outlive the share it belongs to.
        this.track("screen_audio")?.stop();
        this.track("screen_share")?.stop();
        try {
          await this.replaceSlot("screen_audio", null);
          await this.replaceSlot("screen_share", null);
          this.options.onLocalChange?.();
        } catch (err) {
          this.fail(err);
        }
        throw e;
      }
    }).catch((e) => {
      discard();
      throw e;
    });
  }
  stopScreenShare() {
    return this.setScreenShare(null);
  }
  async selectDevice(kind: "camera" | "audio", id?: string) {
    return this.acquire(
      kind,
      navigator.mediaDevices.getUserMedia({
        [kind === "audio" ? "audio" : "video"]: id
          ? { deviceId: { exact: id } }
          : true,
      }),
    );
  }
  private async acquire(kind: MediaKind, promise: Promise<MediaStream>) {
    const ticket = ++this.capture[kind];
    const stream = await promise;
    if (ticket !== this.capture[kind] || this.closed) {
      stream.getTracks().forEach((t) => t.stop());
      return;
    }
    try {
      await this.setTrack(kind, stream.getTracks()[0]);
    } catch (e) {
      stream.getTracks().forEach((t) => t.stop());
      throw e;
    }
  }
  updateMapping(m: Mapping) {
    const old = this.mapping.get(m.mid);
    if (
      this.closed ||
      !Number.isSafeInteger(m.generation) ||
      m.generation < 0 ||
      (old &&
        (old.generation > m.generation ||
          (old.generation === m.generation &&
            (old.type === "downlink_unmapped" ||
              m.type === "downlink_mapped"))))
    )
      return;
    this.remove(m.mid);
    this.mapping.set(m.mid, { ...m });
    this.attach(m.mid);
  }
  private attach(mid: string) {
    const e = this.receiver.get(mid),
      m = this.mapping.get(mid);
    if (!e) return;
    const id = m
      ? m.type === "downlink_mapped"
        ? { publisherId: m.publisher_id, kind: m.kind }
        : undefined
      : this.options.identify?.(e);
    if (!id || isAudio(id.kind) !== (e.track.kind === "audio")) return;
    const stream = new MediaStream([e.track]);
    const video =
      e.track.kind === "video" ? document.createElement("video") : undefined;
    if (video) {
      video.muted = true;
      video.playsInline = true;
      video.srcObject = stream;
      void video.play().catch(() => {});
    }
    const media = { mid, ...id, track: e.track, stream, video };
    this.playing.set(mid, media);
    this.options.onTrack?.(media);
  }
  private remove(mid: string) {
    const media = this.playing.get(mid);
    if (!media) return;
    this.playing.delete(mid);
    if (media.video) {
      media.video.pause();
      media.video.srcObject = null;
    }
    this.options.onRemove?.(media);
  }
  close() {
    if (this.closed) return;
    this.closed = true;
    this.screen?.stop();
    this.reservation?.onAbort();
    for (const t of this.local.values()) t.sender.track?.stop();
    for (const mid of this.playing.keys()) this.remove(mid);
    this.pc.close();
  }
}

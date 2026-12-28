import type {
  CreateRoomRequest,
  RoomInfo,
  JoinRoomRequest,
  JoinRoomResponse,
  ActionProposal,
  CompanionBadge,
  HvoxClientMsg,
  HvoxServerMsg,
  MediaKind,
  QualityLayer,
  ParticipantSummary,
} from "./wire.js";
import { PROTOCOL_VERSION } from "./wire.js";
import {
  BrowserRtcTransport,
  PrivateNegotiationError,
  type TransportOptions,
  type ScreenShareOptions,
} from "./transport.js";
import { createCaptureGate } from "./audio.js";
import { WhisperSessionController } from "./whisper.js";
import { rest, roomPath, checkedBase, discoverRegions } from "./network.js";

export async function verifyActionProposalDigest(
  p: Pick<ActionProposal, "payload_json" | "payload_sha256">,
) {
  const { payload_json, payload_sha256 } = p;
  if (
    typeof payload_json !== "string" ||
    !/^[0-9a-f]{64}$/.test(payload_sha256)
  )
    return false;
  const digest = await crypto.subtle.digest(
    "SHA-256",
    new TextEncoder().encode(payload_json),
  );
  return (
    [...new Uint8Array(digest)]
      .map((x) => x.toString(16).padStart(2, "0"))
      .join("") === payload_sha256
  );
}
export interface RoomOptions extends Pick<
  TransportOptions,
  "onTrack" | "onRemove" | "onTier" | "onError" | "createPeer"
> {
  onEvent?: (msg: HvoxServerMsg) => void;
  onDisconnect?: () => void;
  /** Take ownership of a fresh, fully muted room if a private negotiation is interrupted. */
  onReconnected?: (room: HvoxRoom) => void;
  createSocket?: (url: string) => WebSocket;
}
export class HvoxClient {
  readonly base: string;
  constructor(
    entryBase: string,
    private regional = true,
  ) {
    this.base = checkedBase(entryBase);
  }
  private bases() {
    return this.regional
      ? discoverRegions(this.base)
      : Promise.resolve([this.base]);
  }
  async createRoom(body: CreateRoomRequest = {}) {
    return (await rest<RoomInfo>([this.base], "/api/v1/rooms", body)).value;
  }
  async inspectRoom(room: string) {
    return (await rest<RoomInfo>(await this.bases(), roomPath(room))).value;
  }
  async joinRoom(
    room: string,
    body: JoinRoomRequest,
    options: RoomOptions = {},
  ) {
    const { base, value } = await rest<JoinRoomResponse>(
      await this.bases(),
      roomPath(room) + "/join",
      { ...body, protocol_version: PROTOCOL_VERSION },
    );
    if (
      value.protocol_version !== 1 ||
      value.room_id !== room ||
      !value.session_ticket ||
      !value.resume_ticket ||
      !Number.isSafeInteger(value.room_epoch)
    )
      throw new Error("Invalid join response");
    return HvoxRoom.connect(
      this,
      base,
      value,
      {
        display_name: body.display_name,
        companions: body.companions,
        resume_ticket: value.resume_ticket,
      },
      options,
    );
  }
}
export class HvoxRoom {
  readonly transport: BrowserRtcTransport;
  readonly participants = new Map<string, ParticipantSummary>();
  private readonly pending = new Map<string, ActionProposal>();
  private readonly ws: WebSocket;
  private timer?: ReturnType<typeof setInterval>;
  private stopped = false;
  private joined = false;
  private offset = 0;
  private pingAt = 0;
  private welcome?: (err?: Error) => void;
  private controller?: WhisperSessionController;
  private mic?: MediaStreamTrack;
  private acquiring = false;
  private hostMuted = false;
  private recovery?: Promise<HvoxRoom>;
  private priorState = "";
  private constructor(
    private client: HvoxClient,
    base: string,
    private session: JoinRoomResponse,
    private resume: JoinRoomRequest,
    private options: RoomOptions,
  ) {
    const url = new URL(session.ws_url, base);
    if (
      !["ws:", "wss:"].includes(url.protocol) ||
      url.username ||
      url.password ||
      (base.startsWith("https:") && url.protocol !== "wss:")
    )
      throw new Error("Insecure WebSocket");
    this.transport = new BrowserRtcTransport({
      configuration: {
        iceServers: session.ice_servers.map((c) => ({
          urls: c.urls,
          username: c.username ?? undefined,
          credential: c.credential ?? undefined,
        })),
      },
      onTrack: options.onTrack,
      onRemove: options.onRemove,
      onTier: options.onTier,
      createPeer: options.createPeer,
      onLocalChange: () => this.publishState(),
      onSignal: (m) => {
        // str0m accepts numeric candidates. Browser mDNS hosts cannot be resolved by the SFU.
        if (
          m.type === "ice_candidate" &&
          /\.local\.?$/i.test(m.candidate.split(/\s+/)[4] ?? "")
        )
          return;
        this.send(m);
      },
      onError: options.onError,
      onFatal: (e) => this.fail(e),
    });
    try {
      this.ws = options.createSocket?.(url.href) ?? new WebSocket(url.href);
    } catch (e) {
      this.transport.close();
      throw e;
    }
  }
  static async connect(
    client: HvoxClient,
    base: string,
    session: JoinRoomResponse,
    resume: JoinRoomRequest,
    options: RoomOptions,
  ) {
    const room = new HvoxRoom(client, base, session, resume, options);
    await room.start();
    return room;
  }
  get peerId() {
    return this.session.peer_id;
  }
  get roomId() {
    return this.session.room_id;
  }
  get resumeTicket() {
    return this.session.resume_ticket;
  }
  get whisper() {
    return this.controller;
  }
  private nowUs() {
    return (
      Math.round(performance.timeOrigin * 1000 + performance.now() * 1000) +
      this.offset
    );
  }
  private send(message: HvoxClientMsg) {
    if (!this.stopped && this.ws.readyState === 1)
      this.ws.send(JSON.stringify(message));
  }
  private start() {
    return new Promise<void>((resolve, reject) => {
      const timeout = setTimeout(
        () => this.fail(new Error("Welcome timeout")),
        10000,
      );
      this.welcome = (e) => {
        clearTimeout(timeout);
        this.welcome = undefined;
        if (e) reject(e);
        else resolve();
      };
      this.ws.onopen = () =>
        this.send({
          type: "auth",
          protocol_version: 1,
          session_ticket: this.session.session_ticket,
        });
      this.ws.onerror = () => this.fail(new Error("WebSocket error"));
      this.ws.onclose = () => this.close();
      this.ws.onmessage = (e) => {
        if (this.stopped) return;
        try {
          this.receive(JSON.parse(e.data));
        } catch (err) {
          this.fail(err);
        }
      };
    });
  }
  private fail(e: unknown) {
    if (this.stopped) return;
    const recover =
      this.joined &&
      e instanceof PrivateNegotiationError &&
      this.options.onReconnected;
    this.close();
    if (recover)
      void this.reconnect().then(recover, (err) => this.options.onError?.(err));
    this.options.onError?.(e);
  }
  private ping() {
    this.pingAt = this.nowUs() - this.offset;
    this.send({ type: "ping", client_ts_us: this.pingAt });
  }
  private receive(m: HvoxServerMsg) {
    if (!this.joined && m.type !== "welcome")
      throw new Error(m.type === "error" ? m.code : "Welcome expected");
    this.controller?.handle(m, this.transport.generation);
    switch (m.type) {
      case "welcome":
        if (
          this.joined ||
          m.protocol_version !== 1 ||
          m.self_peer_id !== this.peerId ||
          m.room_id !== this.roomId ||
          m.room_epoch !== this.session.room_epoch
        )
          throw new Error("Invalid Welcome");
        this.joined = true;
        for (const p of m.participants) this.participants.set(p.peer_id, p);
        this.ping();
        this.timer = setInterval(() => this.ping(), 10000);
        this.transport.pc.addTransceiver("audio", { direction: "recvonly" });
        this.transport.pc.addTransceiver("video", { direction: "recvonly" });
        void this.transport.negotiate().catch((e) => this.fail(e));
        this.welcome?.();
        break;
      case "peer_joined":
        this.participants.set(m.participant.peer_id, m.participant);
        break;
      case "peer_left":
        this.participants.delete(m.peer_id);
        break;
      case "peer_media_updated":
      case "companions_updated": {
        const p = this.participants.get(m.peer_id);
        if (p) this.participants.set(m.peer_id, { ...p, ...m });
        if (m.peer_id === this.peerId && m.type === "companions_updated")
          this.targets(m.companions);
        break;
      }
      case "downlink_mapped":
      case "downlink_unmapped":
        this.transport.updateMapping(m);
        break;
      case "sdp_offer":
      case "sdp_answer":
        void this.transport.handleSignal(m).catch((e) => this.fail(e));
        break;
      case "pong": {
        const now = this.nowUs() - this.offset;
        if (
          m.client_ts_us === this.pingAt &&
          now - this.pingAt < 3000000 &&
          Number.isSafeInteger(m.server_ts_us)
        )
          this.offset = m.server_ts_us - Math.round((now + this.pingAt) / 2);
        break;
      }
      case "agent_ear_piece_text":
        if (!this.controller?.acceptsText(m.agent_id, m.scope_epoch)) return;
        break;
      case "action_proposed": {
        const p = m.proposal;
        if (
          p.room_id !== this.roomId ||
          p.owner_peer_id !== this.peerId ||
          p.status !== "pending" ||
          (this.pending.get(p.proposal_id)?.version ?? -1) >= p.version
        )
          return;
        this.pending.set(p.proposal_id, { ...p });
        break;
      }
      case "action_finalized":
        if (
          this.pending.get(m.receipt.proposal_id)?.version === m.receipt.version
        )
          this.pending.delete(m.receipt.proposal_id);
        break;
      case "error":
        if (this.controller?.inProgress) this.controller.abort();
        break;
    }
    this.options.onEvent?.(m);
  }
  private publishState() {
    if (!this.joined || this.stopped) return;
    const live = (k: MediaKind) => !!this.transport.track(k)?.enabled;
    const screen = live("screen_share");
    const mids = screen
      ? [
          this.transport.screenMid,
          live("screen_audio") ? this.transport.screenAudioMid : null,
        ].filter((v): v is string => v !== null)
      : [];
    const state = [live("audio"), live("camera"), screen, ...mids].join(":");
    if (this.priorState === state) return;
    this.priorState = state;
    this.send({
      type: "update_media_state",
      audio_muted: !live("audio"),
      video_muted: !live("camera"),
      screen_sharing: screen,
      presentation_mids: mids,
    });
  }
  /** Takes ownership of the microphone. Only the gated output may be published. */
  async attachMicrophone(
    context: AudioContext,
    mic: MediaStreamTrack,
    workletUrl?: string | URL,
  ) {
    if (
      this.stopped ||
      this.acquiring ||
      this.controller ||
      this.transport.track("audio")
    )
      throw new Error("Microphone already attached or unavailable");
    this.transport.protectVoiceTrack(mic);
    this.acquiring = true;
    try {
      const gate = await createCaptureGate(context, mic, workletUrl);
      if (this.stopped) {
        gate.close();
        throw new Error("Room closed");
      }
      this.transport.protectVoiceTrack(gate.privateTrack);
      const c = new WhisperSessionController(
        this.transport,
        gate,
        (m) => this.send(m),
        () => this.nowUs(),
        () => this.publishState(),
      );
      this.controller = c;
      this.mic = mic;
      mic.addEventListener("ended", () => c.abort(), { once: true });
      try {
        await this.transport.attachGatedAudio(gate.publicTrack);
      } catch (e) {
        c.close();
        this.controller = undefined;
        throw e;
      }
      c.setHostMuted(this.hostMuted);
      return c;
    } finally {
      this.acquiring = false;
    }
  }
  startScreenShare(options: ScreenShareOptions = {}) {
    return this.transport.startScreenShare(options);
  }
  stopScreenShare() {
    return this.transport.stopScreenShare();
  }
  setScreenShare(enabled: boolean, options?: ScreenShareOptions): Promise<void>;
  setScreenShare(
    source: MediaStream | MediaStreamTrack | null,
    audio?: MediaStreamTrack | null,
  ): Promise<void>;
  setScreenShare(
    source: boolean | MediaStream | MediaStreamTrack | null,
    options?: ScreenShareOptions | MediaStreamTrack | null,
  ) {
    if (typeof source === "boolean")
      return source
        ? this.startScreenShare((options ?? {}) as ScreenShareOptions)
        : this.stopScreenShare();
    return this.transport.setScreenShare(
      source,
      options as MediaStreamTrack | null | undefined,
    );
  }
  setHostMuted(muted: boolean) {
    this.hostMuted = muted;
    this.controller?.setHostMuted(muted);
  }
  private targets(companions: CompanionBadge[]) {
    this.controller?.updateTargets(
      companions.filter((c) => c.active).map((c) => c.agent_id),
    );
  }
  updateCompanions(companions: CompanionBadge[]) {
    this.targets(companions);
    this.resume.companions = companions;
    this.send({ type: "update_companions", companions });
  }
  setSubscription(
    publisher_id: string,
    kind: MediaKind,
    layer: QualityLayer | null,
  ) {
    this.send({ type: "set_subscription", publisher_id, kind, layer });
  }
  cancelAgentTurn(reason: string) {
    this.send({ type: "cancel_agent_turn", reason });
  }
  async decideActionProposal(proposal: ActionProposal, approved: boolean) {
    const saved = this.pending.get(proposal.proposal_id);
    if (
      !saved ||
      saved.version !== proposal.version ||
      saved.room_id !== proposal.room_id ||
      saved.owner_peer_id !== proposal.owner_peer_id ||
      saved.payload_sha256 !== proposal.payload_sha256 ||
      saved.payload_json !== proposal.payload_json ||
      !(await verifyActionProposalDigest(saved)) ||
      this.pending.get(saved.proposal_id) !== saved ||
      saved.expires_at_us <= this.nowUs() ||
      this.stopped ||
      this.ws.readyState !== 1
    )
      throw new Error("Invalid or stale proposal");
    this.send({
      type: "decide_action_proposal",
      decision: {
        proposal_id: saved.proposal_id,
        room_id: this.roomId,
        approver_peer_id: this.peerId,
        expected_version: saved.version,
        expected_payload_sha256: saved.payload_sha256,
        approved,
        decided_at_us: this.nowUs(),
      },
    });
    this.pending.delete(saved.proposal_id);
  }
  reconnect() {
    this.close();
    return (this.recovery ??= this.client
      .joinRoom(this.roomId, this.resume, this.options)
      .catch((e) => {
        this.recovery = undefined;
        throw e;
      }));
  }
  close() {
    if (this.stopped) return;
    this.stopped = true;
    this.welcome?.(new Error("Room disconnected"));
    clearInterval(this.timer);
    this.controller?.close();
    this.mic?.stop();
    this.ws.close();
    this.transport.close();
    this.pending.clear();
    this.options.onDisconnect?.();
  }
}

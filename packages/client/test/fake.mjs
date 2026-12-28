import {
  BrowserRtcTransport,
  WhisperSessionController,
} from "../dist/index.js";
export const flush = () => new Promise((r) => setImmediate(r));
export class Track extends EventTarget {
  enabled = true;
  readyState = "live";
  constructor(kind = "audio") {
    super();
    this.kind = kind;
  }
  stop() {
    this.readyState = "ended";
  }
  getSettings() {
    return { width: 2560, height: 1440 };
  }
}
globalThis.MediaStream = class {
  constructor(tracks) {
    this.tracks = tracks;
  }
  getTracks() {
    return this.tracks;
  }
  getVideoTracks() {
    return this.tracks.filter((t) => t.kind === "video");
  }
  getAudioTracks() {
    return this.tracks.filter((t) => t.kind === "audio");
  }
};
export class Peer {
  signalingState = "stable";
  ts = [];
  ice = [];
  log = [];
  getTransceivers() {
    return this.ts;
  }
  addTransceiver(track, { direction }) {
    const t = {
      sender: {
        track: typeof track === "string" ? null : track,
        async replaceTrack(track) {
          this.track = track;
        },
      },
      kind: typeof track === "string" ? track : track.kind,
      direction,
      mid: null,
    };
    this.ts.push(t);
    return t;
  }
  sdp(ufrag = "user") {
    return (
      "v=0\r\na=ice-ufrag:" +
      ufrag +
      "\r\n" +
      this.ts
        .map(
          (t, i) =>
            "m=" +
            t.kind +
            " 9 UDP/TLS/RTP/SAVPF 0\r\na=mid:" +
            i +
            "\r\na=rtpmap:0 PCMU/8000\r\na=" +
            t.direction +
            "\r\n",
        )
        .join("")
    );
  }
  async createOffer(opts) {
    this.log.push(opts.iceRestart ? "restart" : "offer");
    return { type: "offer", sdp: this.sdp() };
  }
  async createAnswer() {
    return { type: "answer", sdp: this.sdp() };
  }
  async setLocalDescription(d) {
    this.log.push("local:" + d.type);
    this.localDescription = d;
    this.signalingState = d.type === "offer" ? "have-local-offer" : "stable";
    this.ts.forEach((t, i) => {
      t.mid = String(i);
    });
    if (d.type !== "rollback")
      this.onicecandidate({
        candidate: {
          candidate: "candidate:1 ufrag user",
          sdpMid: "0",
          sdpMLineIndex: 0,
        },
      });
  }
  async setRemoteDescription(d) {
    this.log.push("remote:" + d.type);
    this.remoteDescription = d;
    this.signalingState = d.type === "offer" ? "have-remote-offer" : "stable";
    this.ts.forEach((t) => (t.currentDirection = t.direction));
  }
  async addIceCandidate(c) {
    this.ice.push(c);
  }
  close() {
    this.signalingState = "closed";
  }
}
export function harness(options = {}) {
  const pc = new Peer(),
    sent = [];
  const send = (m) => sent.push(m);
  const transport = new BrowserRtcTransport({
    createPeer: () => pc,
    onSignal: send,
    ...options,
  });
  const gate = {
    publicTrack: new Track(),
    privateTrack: new Track(),
    commands: [],
    command(...args) {
      this.commands.push(args);
    },
    close() {},
  };
  const c = new WhisperSessionController(transport, gate, send, () => 100);
  const handle = (m, g = transport.generation) => c.handle(m, g);
  const grant = (scope_epoch = 1) => {
    const { request_id, dedicated_mid } = sent.findLast(
      (m) => m.type === "request_whisper_grant",
    );
    return {
      type: "whisper_grant_issued",
      request_id,
      dedicated_mid,
      scope_epoch,
      grant: { mac_b64: "mac", payload_b64: "body" },
      expires_at_us: 50000100,
    };
  };
  async function activate(target = "a", epoch = 1) {
    await c.press([target]);
    const issue = grant(epoch);
    handle(issue);
    if (pc.signalingState === "have-local-offer")
      await transport.handleSignal({ type: "sdp_answer", sdp: pc.sdp() });
    const ack = { ...issue, type: "whisper_track_activated" };
    handle(ack);
    return ack;
  }
  return { pc, sent, transport, gate, c, grant, handle, activate };
}

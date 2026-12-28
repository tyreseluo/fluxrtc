import test from "node:test";
import assert from "node:assert/strict";
import { harness, Track } from "./fake.mjs";
import {
  preferH264,
  ScreenController,
  discoverRegions,
} from "../dist/transport.js";

test("only constrained baseline mode 1 and matching RTX move to front", () => {
  const sdp = [
    "v=0",
    "m=video 9 UDP/TLS/RTP/SAVPF 97 98 103 105 104 102",
    "a=rtpmap:97 VP8/90000",
    "a=rtpmap:98 H264/90000",
    "a=fmtp:98 packetization-mode=1;profile-level-id=42001f",
    "a=rtpmap:102 H264/90000",
    "a=fmtp:102 profile-level-id=42e01f;packetization-mode=1",
    "a=rtpmap:103 rtx/90000",
    "a=fmtp:103 apt=102",
    "a=rtpmap:104 H264/90000",
    "a=fmtp:104 profile-level-id=42e033;packetization-mode=0",
    "a=rtpmap:105 rtx/90000",
    "a=fmtp:105 apt=97",
    "",
  ].join("\r\n");
  assert.equal(
    preferH264(sdp),
    sdp.replace("97 98 103 105 104 102", "102 103 97 105 98 104"),
  );
});
test("glare rolls back before answer and reoffers once, ICE restart serialized", async () => {
  const { pc, transport, sent } = harness();
  await Promise.all([
    transport.negotiate(),
    transport.negotiate(),
    transport.restartIce(),
  ]);
  assert.equal(sent.filter((m) => m.type === "sdp_offer").length, 1);
  await transport.handleSignal({ type: "sdp_offer", sdp: pc.sdp() });
  assert.deepEqual(pc.log, [
    "offer",
    "local:offer",
    "local:rollback",
    "remote:offer",
    "local:answer",
    "restart",
    "local:offer",
  ]);
});
test("ICE scoped by ufrag, future buffered and stale ignored", async () => {
  const { pc, transport } = harness();
  const add = (u) =>
    transport.addIceCandidate({ candidate: "candidate:1 ufrag " + u });
  const offer = (u) =>
    transport.handleSignal({ type: "sdp_offer", sdp: pc.sdp(u) });
  await add("one");
  await add("two");
  await offer("one");
  assert.equal(pc.ice.length, 1);
  await offer("two");
  await add("one");
  assert.deepEqual(
    pc.ice.map((c) => c.candidate),
    ["candidate:1 ufrag one", "candidate:1 ufrag two"],
  );
});
test("no attribution before mapping, generation tombstones survive stale events", () => {
  const log = [];
  const { pc, transport } = harness({
    onTrack: (m) => log.push(m.publisherId),
    onRemove: (m) => log.push("-" + m.publisherId),
  });
  pc.ontrack({ transceiver: { mid: "0" }, track: new Track() });
  assert.deepEqual(log, []);
  const map = {
    type: "downlink_mapped",
    kind: "audio",
    mid: "0",
    publisher_id: "one",
    generation: 2,
  };
  transport.updateMapping(map);
  transport.updateMapping({ ...map, generation: 1, publisher_id: "late" });
  transport.updateMapping({
    type: "downlink_unmapped",
    mid: "0",
    generation: 3,
  });
  transport.updateMapping({ ...map, generation: 3 });
  transport.updateMapping({ ...map, generation: 4, publisher_id: "two" });
  transport.updateMapping({
    type: "downlink_unmapped",
    mid: "0",
    generation: 3,
  });
  assert.deepEqual(log, ["one", "-one", "two"]);
});
test("device replacement keeps sender and ends superseded tracks", async () => {
  const { pc, transport } = harness();
  const a = new Track(),
    b = new Track();
  await transport.setTrack("audio", a);
  await transport.setTrack("audio", b);
  assert.equal(a.readyState, "ended");
  assert.equal(pc.ts.length, 1);
  transport.close();
  assert.equal(b.readyState, "ended");
});
test("ABR requires active fresh video reports, scales both axes and steps down", async () => {
  let width = 1280,
    seq = 0,
    rtt,
    loss = 0,
    stamp = 1;
  const params = [];
  const sender = {
    track: { getSettings: () => ({ width, height: 720 }) },
    getParameters: () => ({ encodings: [{}] }),
    setParameters: (p) => params.push(p.encodings[0]),
    getStats: async () =>
      new Map([
        [
          "v",
          { type: "outbound-rtp", kind: "video", id: "v", packetsSent: seq },
        ],
        [
          "a",
          {
            type: "outbound-rtp",
            kind: "audio",
            id: "a",
            packetsSent: seq + 50,
          },
        ],
        [
          "b",
          {
            type: "remote-inbound-rtp",
            localId: "a",
            roundTripTime: 0.02,
            fractionLost: 0,
            timestamp: seq,
          },
        ],
        [
          "r",
          {
            type: "remote-inbound-rtp",
            localId: "v",
            roundTripTime: rtt,
            fractionLost: loss,
            timestamp: stamp,
          },
        ],
      ]),
  };
  const c = new ScreenController(sender);
  for (let i = 0; i < 12; i++) {
    seq++;
    stamp++;
    await c.tick();
  }
  assert.equal(params.at(-1).maxBitrate, 6000000);
  rtt = 0.05;
  for (let i = 0; i < 12; i++) {
    seq++;
    await c.tick();
  }
  assert.equal(params.length, 1);
  for (let i = 0; i < 7; i++) {
    seq++;
    stamp++;
    await c.tick();
  }
  assert.equal(params.at(-1).maxBitrate, 12000000);
  width = 5120;
  await c.tick();
  assert.equal(params.at(-1).scaleResolutionDownBy, 2);
  loss = 0.15;
  for (let i = 0; i < 14; i++) {
    seq++;
    stamp++;
    await c.tick();
  }
  assert.equal(params.at(-1).maxBitrate, 2200000);
});
test("edge probes reject downgrade and redirect, omit dead hosts", async (t) => {
  const calls = [];
  t.mock.method(globalThis, "fetch", async (url, opt) => {
    calls.push(url);
    assert.equal(opt.redirect, "error");
    assert.ok(opt.signal);
    if (url.includes("regions"))
      return Response.json({
        edges: ["http://insecure", "https://safe", "https://bad"].map(
          (api_base_url) => ({ api_base_url }),
        ),
      });
    if (url.includes("bad")) throw Error();
    return Response.json({});
  });
  assert.deepEqual(await discoverRegions("https://entry"), [
    "https://safe",
    "https://entry",
  ]);
  assert.equal(calls.length, 3);
});

test("capture cancelled during picker stops late stream, without republishing", async (t) => {
  const { transport } = harness();
  let finish;
  const old = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  Object.defineProperty(globalThis, "navigator", {
    configurable: true,
    value: {
      mediaDevices: { getDisplayMedia: () => new Promise((r) => (finish = r)) },
    },
  });
  t.after(() =>
    old
      ? Object.defineProperty(globalThis, "navigator", old)
      : delete globalThis.navigator,
  );
  const pending = transport.startScreenShare();
  await transport.stopScreenShare();
  const track = new Track("video");
  finish(new MediaStream([track]));
  await pending;
  assert.equal(track.readyState, "ended");
  assert.equal(transport.track("screen_share"), null);
});
test("no raw microphone substitution after attaching capture gate", async () => {
  const { transport, gate } = harness();
  await transport.attachGatedAudio(gate.publicTrack);
  await assert.rejects(transport.setTrack("audio", new Track()), /bypass/);
  assert.equal(transport.track("audio"), gate.publicTrack);
});
test("ICE restart intent survives rollback", async () => {
  const { pc, transport } = harness();
  await transport.restartIce();
  await transport.handleSignal({ type: "sdp_offer", sdp: pc.sdp() });
  assert.equal(pc.log.filter((x) => x === "restart").length, 2);
});
test("display audio requested explicitly, no microphone DSP, paired teardown on native stop", async (t) => {
  const { transport, sent, pc } = harness();
  t.after(() => transport.close());
  const video = new Track("video"),
    tab = new Track(),
    mic = new Track();
  let request, applied;
  tab.applyConstraints = async (c) => {
    applied = c;
  };
  const old = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  Object.defineProperty(globalThis, "navigator", {
    configurable: true,
    value: {
      mediaDevices: {
        getDisplayMedia: async (opts) => {
          request = opts;
          return new MediaStream([video, tab]);
        },
      },
    },
  });
  t.after(() =>
    old
      ? Object.defineProperty(globalThis, "navigator", old)
      : delete globalThis.navigator,
  );
  await transport.setTrack("audio", mic);
  await transport.handleSignal({ type: "sdp_answer", sdp: pc.sdp() });
  await transport.startScreenShare({ audio: true });
  assert.deepEqual(request.audio, {
    echoCancellation: false,
    autoGainControl: false,
    noiseSuppression: false,
  });
  assert.deepEqual(applied, request.audio);
  assert.equal(transport.track("screen_audio"), tab);
  assert.equal(sent.filter((m) => m.type === "sdp_offer").length, 2);
  assert.equal(pc.ts.length, 3);
  video.dispatchEvent(new Event("ended"));
  await new Promise((r) => setImmediate(r));
  assert.equal(tab.readyState, "ended");
  assert.equal(transport.track("screen_audio"), null);
  assert.equal(transport.track("audio"), mic);
  assert.equal(mic.readyState, "live");
});
test("a late audio and video capture is discarded after cancel", async (t) => {
  const { transport } = harness();
  t.after(() => transport.close());
  const old = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  let complete;
  Object.defineProperty(globalThis, "navigator", {
    configurable: true,
    value: {
      mediaDevices: {
        getDisplayMedia: () => new Promise((r) => (complete = r)),
      },
    },
  });
  t.after(() =>
    old
      ? Object.defineProperty(globalThis, "navigator", old)
      : delete globalThis.navigator,
  );
  const job = transport.startScreenShare({ audio: true });
  await transport.stopScreenShare();
  const tracks = [new Track("video"), new Track()];
  complete(new MediaStream(tracks));
  await job;
  assert.ok(tracks.every((track) => track.readyState === "ended"));
});
test("a protected microphone cannot become display audio", async (t) => {
  const { transport, gate } = harness();
  t.after(() => transport.close());
  const mic = new Track();
  transport.protectVoiceTrack(mic);
  await transport.attachGatedAudio(gate.publicTrack);
  for (const track of [mic, gate.publicTrack]) {
    await assert.rejects(transport.setScreenShare(new Track("video"), track));
    assert.equal(track.readyState, "live");
  }
});
test("voice and display audio use independent sinks and unmap independently", () => {
  const active = new Set();
  const { pc, transport } = harness({
    onTrack: (m) => active.add(m.kind),
    onRemove: (m) => active.delete(m.kind),
  });
  for (const kind of ["audio", "screen_audio"]) {
    pc.ontrack({ transceiver: { mid: kind }, track: new Track() });
    transport.updateMapping({
      type: "downlink_mapped",
      mid: kind,
      generation: 1,
      publisher_id: "alice",
      kind,
    });
  }
  assert.deepEqual([...active], ["audio", "screen_audio"]);
  transport.updateMapping({
    type: "downlink_unmapped",
    mid: "screen_audio",
    generation: 2,
  });
  assert.deepEqual([...active], ["audio"]);
  transport.close();
});

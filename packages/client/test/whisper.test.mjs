import test from "node:test";
import assert from "node:assert/strict";
import { harness } from "./fake.mjs";
import { createWorkletURL } from "../dist/worklet.js";
import vm from "node:vm";
for (const rate of [48000, 44100, 11025]) {
  test(
    "worklet exact dual silence across 128-frame quanta at " + rate,
    async () => {
      let Gate;
      const url = createWorkletURL();
      try {
        vm.runInNewContext(await (await fetch(url)).text(), {
          AudioWorkletProcessor: class {
            port = { postMessage() {} };
          },
          sampleRate: rate,
          registerProcessor: (_, p) => (Gate = p),
        });
      } finally {
        URL.revokeObjectURL(url);
      }
      const g = new Gate(),
        ones = new Float32Array(128).fill(1);
      let serial = 0;
      function cmd(mode, restore) {
        g.port.onmessage({ data: { mode, restore, serial: ++serial } });
      }
      function block(input = ones) {
        const a = ones.slice(),
          b = ones.slice();
        g.process([[input]], [[a], [b]]);
        return [a, b];
      }
      cmd("private");
      assert.deepEqual(block(), [new Float32Array(128), ones]);
      cmd("release", true);
      for (let i = 0; i < 100; i++)
        assert.ok(
          block(new Float32Array()).every((b) => b.every((x) => x === 0)),
        );
      let left = Math.ceil((rate * 7200) / 48000);
      while (left > 0) {
        const [a, b] = block();
        assert.ok(b.every((x) => x === 0));
        assert.ok(a.every((x, i) => x === Number(i >= left)));
        left -= 128;
      }
      assert.deepEqual(block(), [ones, new Float32Array(128)]);
      cmd("release", false);
      for (let i = 0; i < 70; i++)
        assert.ok(block().every((b) => b.every((x) => x === 0)));
    },
  );
}
test("no offer, trickle or audio before matching grant and activation", async () => {
  const { pc, transport, c, gate, sent, grant, handle } = harness();
  c.setPublicMic(true);
  const req = c.press(["bot"]);
  assert.equal(gate.publicTrack.enabled, false);
  await req;
  assert.deepEqual(
    sent.map((m) => m.type),
    ["request_whisper_grant"],
  );
  const issued = grant(),
    ack = { ...issued, type: "whisper_track_activated" };
  assert.equal(issued.dedicated_mid, "0");
  handle(issued);
  assert.deepEqual(
    sent.map((m) => m.type),
    ["request_whisper_grant", "sdp_offer", "ice_candidate"],
  );
  await transport.handleSignal({ type: "sdp_answer", sdp: pc.sdp() });
  assert.equal(sent.at(-1).type, "activate_whisper_track");
  handle(ack, -1);
  handle({ ...ack, scope_epoch: 2 });
  assert.equal(gate.privateTrack.enabled, false);
  handle(ack);
  assert.equal(gate.privateTrack.enabled, true);
  c.release();
  assert.deepEqual(gate.commands.at(-1), ["release", true]);
  assert.equal(gate.privateTrack.enabled, false);
  handle(ack);
  assert.equal(sent.at(-1).type, "revoke_whisper_scope");
  assert.equal(c.active, false);
});
test("target switch detaches old private sender and uses a new MID", async () => {
  const { activate, c, pc, gate } = harness();
  const first = await activate();
  c.release();
  const again = await activate("a", 2);
  assert.equal(first.dedicated_mid, again.dedicated_mid);
  c.release();
  const next = await activate("b", 3);
  assert.notEqual(first.dedicated_mid, next.dedicated_mid);
  assert.equal(pc.ts[0].sender.track, null);
  c.updateTargets(["a"]);
  assert.equal(gate.privateTrack.enabled, false);
  assert.equal(c.publicEnabled, false);
});
test("host mute and disconnect revoke before stale activation", async () => {
  for (const event of ["mute", "close", "revoked"]) {
    const { transport, c, gate, activate, handle } = harness();
    c.setPublicMic(true);
    const ack = await activate();
    if (event === "mute") c.setHostMuted(true);
    else if (event === "close") transport.close();
    else handle({ type: "whisper_scope_revoked", scope_epoch: 1 });
    handle(ack);
    assert.ok(!gate.publicTrack.enabled && !gate.privateTrack.enabled);
  }
});
test("3 second timeout revokes late ACK, never restores public mic", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { transport, c, pc, sent, grant, handle, gate } = harness();
  c.setPublicMic(true);
  await c.press(["a"]);
  const m = grant();
  handle(m);
  await transport.handleSignal({ type: "sdp_answer", sdp: pc.sdp() });
  t.mock.timers.tick(3000);
  handle({ ...m, type: "whisper_track_activated" });
  assert.equal(sent.filter((m) => m.type === "revoke_whisper_scope").length, 2);
  assert.ok(!gate.privateTrack.enabled && !gate.publicTrack.enabled);
});
test("rejects wrong codec, unexpected glare or rejected m-line on held negotiation", async () => {
  for (const type of ["bad", "glare", "zero"]) {
    const { c, transport, pc, grant, handle, gate } = harness();
    await c.press(["a"]);
    handle(grant());
    await assert.rejects(
      transport.handleSignal(
        type === "glare"
          ? { type: "sdp_offer", sdp: pc.sdp() }
          : {
              type: "sdp_answer",
              sdp:
                type === "bad"
                  ? pc.sdp().replace("PCMU", "G729")
                  : pc.sdp().replace("audio 9", "audio 0"),
            },
      ),
    );
    assert.equal(pc.signalingState, "closed");
    assert.ok(!gate.privateTrack.enabled && !gate.publicTrack.enabled);
  }
});
test("early release never emits held offer and invalidates uncertain PC", async () => {
  const { c, transport, pc, sent, grant, handle } = harness();
  await c.press(["a"]);
  const late = grant();
  c.release();
  handle(late);
  assert.equal(pc.signalingState, "closed");
  assert.ok(!sent.some((m) => m.type === "sdp_offer"));
  assert.equal(sent.at(-1).type, "revoke_whisper_scope");
  transport.close();
});
test("128-section guard fails before allocating", async () => {
  const { pc, c } = harness();
  pc.ts.length = 128;
  await assert.rejects(c.press(["a"]), /limit/);
  assert.equal(pc.ts.length, 128);
});

test("private track never opens on wrong MID or wrong request id", async () => {
  for (const bad of [{ request_id: 0 }, { dedicated_mid: "other" }]) {
    const { gate, handle, c, grant, pc, transport } = harness();
    await c.press(["a"]);
    const issued = grant();
    handle(issued);
    await transport.handleSignal({ type: "sdp_answer", sdp: pc.sdp() });
    handle({ ...issued, type: "whisper_track_activated", ...bad });
    assert.equal(gate.privateTrack.enabled, false);
    assert.equal(c.active, false);
    c.close();
  }
});
test("activation past server expiry fails closed without waiting for local timeout", async () => {
  const { gate, handle, c, grant, sent } = harness();
  c.setPublicMic(true);
  await c.press(["a"]);
  handle({ ...grant(), expires_at_us: 100 });
  assert.ok(sent.some((m) => m.type === "revoke_whisper_scope"));
  assert.ok(!gate.privateTrack.enabled && !gate.publicTrack.enabled);
});
test("target loss during the release guard cancels public restoration", async () => {
  const { c, gate, activate } = harness();
  c.setPublicMic(true);
  await activate();
  c.release();
  c.updateTargets([]);
  assert.ok(!gate.publicTrack.enabled && !gate.privateTrack.enabled);
  assert.equal(gate.commands.at(-1)[0], "mute");
});
test("cannot opt in to live public audio while holding a private turn", async () => {
  const { c, gate, activate } = harness();
  await activate();
  c.setPublicMic(true);
  c.release();
  assert.ok(!gate.publicTrack.enabled && !gate.privateTrack.enabled);
});

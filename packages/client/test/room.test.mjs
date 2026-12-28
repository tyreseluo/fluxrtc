import test from "node:test";
import assert from "node:assert/strict";
import { Peer, Track, flush } from "./fake.mjs";
import { HvoxClient, verifyActionProposalDigest } from "../dist/index.js";
import { HvoxAdminClient } from "../dist/admin.js";
import { createHash } from "node:crypto";
const payload_json = '{"msg": "确认📡"}';
const proposal = {
  room_id: "red",
  owner_peer_id: "alice",
  agent_id: "bot",
  version: 2,
  proposal_id: "job1",
  status: "pending",
  payload_json,
  payload_sha256: createHash("sha256").update(payload_json).digest("hex"),
  expires_at_us: Date.now() * 1000 + 1e8,
};
const join = {
  room_id: "red",
  room_epoch: 17,
  protocol_version: 1,
  peer_id: "alice",
  session_ticket: "session",
  resume_ticket: "resume",
  ws_url: "wss://host/ws",
  ice_servers: [],
};
async function fixture(t) {
  const sockets = [],
    posts = [];
  t.mock.method(globalThis, "fetch", async (url, init) => {
    posts.push(JSON.parse(init.body));
    return Response.json(join);
  });
  const room = await new HvoxClient("https://host", false).joinRoom(
    "red",
    { display_name: "Alice", passcode: "pin" },
    {
      createPeer: () => new Peer(),
      createSocket: () => {
        const ws = {
          readyState: 1,
          sent: [],
          send(data) {
            this.sent.push(JSON.parse(data));
          },
          close() {
            this.readyState = 3;
          },
          receive(msg) {
            this.onmessage({ data: JSON.stringify(msg) });
          },
        };
        sockets.push(ws);
        queueMicrotask(() => {
          ws.onopen();
          ws.receive({
            type: "welcome",
            room_id: "red",
            room_epoch: 17,
            self_peer_id: "alice",
            protocol_version: 1,
            participants: [],
          });
        });
        return ws;
      },
    },
  );
  t.after(() => room.close());
  await flush();
  return { room, sockets, posts, ws: sockets[0] };
}
test("v1 auth, subscription, cancel, resume replaces PC without repeating passcode", async (t) => {
  const { room, ws, posts } = await fixture(t);
  assert.deepEqual(ws.sent[0], {
    type: "auth",
    protocol_version: 1,
    session_ticket: "session",
  });
  room.setSubscription("bob", "camera", null);
  room.cancelAgentTurn("stop");
  assert.deepEqual(
    ws.sent.slice(-2).map((m) => m.type),
    ["set_subscription", "cancel_agent_turn"],
  );
  const next = await room.reconnect();
  t.after(() => next.close());
  assert.equal(posts[1].resume_ticket, "resume");
  assert.equal(posts[1].passcode, undefined);
  assert.notEqual(next.transport.generation, room.transport.generation);
  assert.equal(room.transport.pc.signalingState, "closed");
});
test("SHA-256 binds exact UTF8, owner, version, proposal digest, prevents replay", async (t) => {
  assert.equal(await verifyActionProposalDigest(proposal), true);
  assert.equal(
    await verifyActionProposalDigest({
      ...proposal,
      payload_json: JSON.stringify(JSON.parse(payload_json)),
    }),
    false,
  );
  const { room, ws } = await fixture(t);
  ws.receive({ type: "action_proposed", proposal });
  for (const patch of [
    { owner_peer_id: "bob" },
    { version: 1 },
    { proposal_id: "else" },
    { payload_sha256: "0".repeat(64) },
    { payload_json: "{}" },
  ]) {
    await assert.rejects(
      room.decideActionProposal({ ...proposal, ...patch }, true),
    );
  }
  await room.decideActionProposal(proposal, true);
  assert.equal(
    ws.sent.at(-1).decision.expected_payload_sha256,
    proposal.payload_sha256,
  );
  await assert.rejects(room.decideActionProposal(proposal, false));
});
test("proposal finalized during digest cannot be approved", async (t) => {
  const { room, ws } = await fixture(t);
  ws.receive({ type: "action_proposed", proposal });
  const p = room.decideActionProposal(proposal, true);
  ws.receive({
    type: "action_finalized",
    receipt: { proposal_id: "job1", version: 2 },
  });
  await assert.rejects(p);
});
test("admin endpoints require explicit bearer, no participant export", async (t) => {
  assert.equal((await import("../dist/index.js")).HvoxAdminClient, undefined);
  const urls = [];
  t.mock.method(globalThis, "fetch", async (url, opts) => {
    urls.push(url);
    assert.equal(opts.headers.Authorization, "Bearer 123");
    assert.equal(opts.redirect, "error");
    return new Response(null, { status: 204 });
  });
  const admin = new HvoxAdminClient("https://host", "123");
  await admin.registerTrustedCompanions("red", {
    peer_id: "alice",
    agent_ids: ["bot"],
  });
  await admin.proposeAction(proposal);
  assert.deepEqual(urls, [
    "https://host/api/v1/rooms/red/companions",
    "https://host/api/v1/rooms/red/proposals",
  ]);
});
test("only 404/network failure may fail over, never wrong passcode", async (t) => {
  let stage = 404;
  const urls = [];
  t.mock.method(globalThis, "fetch", async (url) => {
    if (url.endsWith("regions"))
      return Response.json({ edges: [{ api_base_url: "https://fast" }] });
    if (url.endsWith("healthz")) return Response.json({});
    urls.push(url);
    if (url.includes("fast")) {
      if (!stage) throw Error("dead");
      return new Response("", { status: stage });
    }
    return Response.json({ room_id: "red" });
  });
  const client = new HvoxClient("https://root");
  assert.equal((await client.inspectRoom("red")).room_id, "red");
  stage = 0;
  await client.inspectRoom("red");
  stage = 403;
  await assert.rejects(client.inspectRoom("red"), /403/);
  assert.equal(urls.length, 5);
});
test("rejects insecure signaling before authentication", async (t) => {
  t.mock.method(globalThis, "fetch", async () =>
    Response.json({ ...join, ws_url: "ws://host/ws" }),
  );
  await assert.rejects(
    new HvoxClient("https://host", false).joinRoom("red", {
      display_name: "x",
    }),
    /Insecure/,
  );
});

test("Hvox filters mDNS hosts while preserving literal ICE candidates", async (t) => {
  const { room, ws } = await fixture(t);
  for (const ip of ["abc.local", "192.0.2.1"])
    room.transport.pc.onicecandidate({
      candidate: { candidate: "candidate:3 1 udp 10 " + ip + " 1222 typ host" },
    });
  assert.ok(ws.sent.some((m) => m.candidate?.includes("192.0.2.1")));
  assert.ok(!ws.sent.some((m) => m.candidate?.includes("abc.local")));
});
test("publishes the two presentation MIDs independently of microphone mute", async (t) => {
  const { room, ws } = await fixture(t);
  const pc = room.transport.pc;
  ws.receive({ type: "sdp_answer", sdp: pc.sdp() });
  await flush();
  const video = new Track("video"),
    sound = new Track();
  await room.setScreenShare(new MediaStream([video, sound]));
  const latest = () => ws.sent.findLast((m) => m.type === "update_media_state");
  assert.deepEqual(latest().presentation_mids, [
    room.transport.screenMid,
    room.transport.screenAudioMid,
  ]);
  assert.equal(new Set(latest().presentation_mids).size, 2);
  assert.equal(latest().audio_muted, true);
  sound.dispatchEvent(new Event("ended"));
  await flush();
  assert.deepEqual(latest().presentation_mids, [room.transport.screenMid]);
  assert.ok(latest().screen_sharing);
  await room.setScreenShare(false);
  assert.deepEqual(latest().presentation_mids, []);
  assert.equal(latest().screen_sharing, false);
});
test("Hvox SDK exports retain v1 class aliases", async () => {
  const sdk = await import("../dist/index.js");
  assert.equal(sdk.HvoxRoom, sdk.FluxRoom);
  assert.equal(sdk.HvoxClient, sdk.FluxClient);
  const admin = await import("../dist/admin.js");
  assert.equal(admin.HvoxAdminClient, admin.FluxAdminClient);
});

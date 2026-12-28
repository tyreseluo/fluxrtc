# @fluxrtc/client

Browser WebRTC, FluxRTC v1 rooms and private companion audio. Zero runtime npm dependencies. The four entry points provide ES modules, CommonJS and TypeScript declarations.

```sh
npm install @fluxrtc/client
```

## Join a room

Use HTTPS or localhost. Start playback in a user gesture. A receiver needs an audio sink even when a meter is attached. Keep the latest room when reconnecting.

```ts
import { FluxClient, unlockPlayback } from "@fluxrtc/client";

const client = new FluxClient("https://rtc.example.org");
const sinks = new Map<string, HTMLMediaElement>();
let room = await client.joinRoom("demo", { display_name: "Ada" }, {
  onTrack({ mid, kind, stream, video, publisherId }) {
    const el = video ?? new Audio();
    el.srcObject = stream;
    el.dataset.owner = publisherId;
    sinks.set(mid, el);
    if (video) document.body.append(video);
    void el.play().catch(() => console.info("Tap to enable playback"));
  },
  onRemove({ mid }) {
    const el = sinks.get(mid);
    if (el) { el.pause(); el.srcObject = null; el.remove(); }
    sinks.delete(mid);
  },
  onEvent(event) { if (event.type === "error") console.warn(event.code); },
  onReconnected(next) { room = next; }, // interrupted private negotiation
  onError: console.warn
});

// Invoke from user gestures.
async function enableAudio() {
  const ctx = new AudioContext();
  const devices = navigator.mediaDevices.getUserMedia({ audio: true });
  await unlockPlayback(ctx, ...sinks.values());
  const [mic] = (await devices).getAudioTracks();
  const controller = await room.attachMicrophone(ctx, mic, "/rtc/worklet.js");
  controller.setPublicMic(true);
  return ctx; // close this context when done
}
const camera = () => room.transport.selectDevice("camera");
const share = () => room.transport.startScreenShare();
const stop = () => room.transport.stopScreenShare();
```

The application owns permission prompts and the audio context. Room closure stops attached capture tracks and closes signaling. Call `room.close()` when leaving. After a signaling failure, use `room = await room.reconnect()` to obtain a new room, WebSocket and peer connection using the resume ticket. No passcode fallback, microphone permission reuse or private turn replay occurs. Reattach capture explicitly. `onReconnected` opts into the same fresh-room recovery for uncertain provisional MIDs. Without it, the room closes and the application can call `reconnect()`. Keep credentials and events containing grants out of logs.

Discovery trusts the entry server's directory and probes advertised edges concurrently. Pass `false` as the second `FluxClient` argument to pin requests to one endpoint. Lookup and join try subsequent candidates only on HTTP 404 or transport failure. Configure the server's public WSS URL behind TLS termination. Creation uses the entry endpoint only. `createRoom` and `inspectRoom` return room metadata.

## Private audio and approvals

Copy the published ESM file `dist/worklet.js` (the import resolution of `@fluxrtc/client/worklet`) unchanged to a same-origin JavaScript URL such as `/rtc/worklet.js`. Omitting the URL uses a temporary Blob if your CSP permits it. A context registers one gate processor. Route the microphone solely through `attachMicrophone`. The SDK locks that transport's microphone sender against raw replacement. Do not publish parallel microphone sources or manipulate its underlying peer connection.

1. Call `room.updateCompanions([{agent_id:"helper",display_name:"Helper",active:true}])`. Presence alone grants no access. A trusted service must separately lease the companion for this peer.
2. On press call `room.whisper!.press(["helper"])`. Public capture shuts immediately. The returned promise indicates that the request was sent. Show the private live indicator only when `room.whisper?.active` becomes true. No pending speech is replayed.
3. On release call `room.whisper?.release()`. Both routes drop the next 150 ms of input samples. The public track can carry silence during that guard. An explicit `abort()`, target loss or `room.setHostMuted(true)` leaves it muted. Wire moderation to the host mute API. Clearing host mute does not automatically unmute.

The client waits at most 3 s for authorization and activation. The private leg uses its own MID, with a fresh transceiver when recipient sets change. The SFU must support private MID reservation, companion leases and authoritative downlink mappings. Browsers control their own encoder and retransmission caches. The gate controls captured samples and cannot retract packets already sent.

Verify `await verifyActionProposalDigest(event.proposal)` before rendering an approval prompt. Render only trusted UI around the exact reviewed payload. After explicit human approval or dismissal call `room.decideActionProposal(event.proposal, approved)`. The SDK rechecks the cached owner, room, version, expiry and SHA-256 of the original UTF-8 JSON. Treat remote text and markdown as untrusted.

The separate `@fluxrtc/client/admin` entry is for a trusted host service only.

```ts
import { FluxAdminClient } from "@fluxrtc/client/admin";
const admin = new FluxAdminClient(baseURL, hostPasscode);
await admin.registerTrustedCompanions(roomId, {peer_id: owner, agent_ids:["helper"]});
await admin.proposeAction(proposal);
```

## Other signaling protocols

Import `BrowserRtcTransport` from `@fluxrtc/client/transport`. Supply `onSignal` and feed received `Signal` objects to `handleSignal`. The adapter translates its own envelopes. `setTrack(kind, track)` takes ownership and negotiates new senders. Use `negotiate()` after adding receive slots and `restartIce()` to restart. `updateMapping` takes server MID assignments and monotonically increasing generations. For non-Flux services only, `identify(event)` may provide verified MSID attribution and `formatSdp(sdp, screenMid)` can add presentation tags. Never infer a participant by arrival order. An unmapped track stays hidden.

Screen modes are `auto`, `ultra` (1440p60, 12 Mbps), `fhd` (1080p60, 6 Mbps), `hd` (720p30, 2.2 Mbps). Set with `setScreenMode`. These are sender ceilings subject to capture, network and browser limits. The transport reports decoded, muted, inline video elements via `onTrack` for WebGL consumption.

## Development

Run `npm ci`, `npm test`, then `npm run test:pack` with Node 22+ and npm. The pack check installs the tarball offline in a disposable consumer and compiles and runs both module formats. For real browser verification install the matching Chromium with `npx playwright-core install chromium` and run `npm run test:browser`. Setting `FLUXRTCD=/absolute/path/to/fluxrtcd` adds an ephemeral localhost SFU test with two Chromium participants, synthesized audio, companion authorization, a bystander meter, camera and screen. No physical devices are used. The package targets a Flux server with the Web v1 signaling additions.

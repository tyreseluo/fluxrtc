import { createWorkletURL } from "./worklet.js";
export interface CaptureGate {
  onTailComplete?: () => void;
  readonly publicTrack: MediaStreamTrack;
  readonly privateTrack: MediaStreamTrack;
  command(
    mode: "mute" | "public" | "private" | "release",
    restore?: boolean,
  ): void;
  close(): void;
}
// A context owns a single processor registry, even across room reconnects.
const installed = new WeakMap<AudioContext, Promise<void>>();
async function installGate(context: AudioContext, url?: string | URL) {
  const module = url ?? createWorkletURL();
  try {
    await context.audioWorklet.addModule(module);
  } finally {
    if (!url) URL.revokeObjectURL(String(module));
  }
}
export async function createCaptureGate(
  context: AudioContext,
  mic: MediaStreamTrack,
  url?: string | URL,
): Promise<CaptureGate> {
  if (mic.kind !== "audio") throw new Error("Audio track required");
  let ready = installed.get(context);
  if (!ready) {
    ready = installGate(context, url).catch((e) => {
      installed.delete(context);
      throw e;
    });
    installed.set(context, ready);
  }
  await ready;
  const input = context.createMediaStreamSource(new MediaStream([mic]));
  const node = new AudioWorkletNode(context, "fluxrtc-gate-v1", {
    numberOfInputs: 1,
    numberOfOutputs: 2,
    outputChannelCount: [1, 1],
    channelCount: 1,
    channelCountMode: "explicit",
  });
  const pub = context.createMediaStreamDestination(),
    priv = context.createMediaStreamDestination();
  input.connect(node);
  node.connect(pub, 0);
  node.connect(priv, 1);
  const publicTrack = pub.stream.getAudioTracks()[0],
    privateTrack = priv.stream.getAudioTracks()[0];
  publicTrack.enabled = privateTrack.enabled = false;
  let serial = 0;
  const gate: CaptureGate = {
    publicTrack,
    privateTrack,
    command(mode, restore = false) {
      node.port.postMessage({ mode, restore, serial: ++serial });
    },
    close() {
      publicTrack.stop();
      privateTrack.stop();
      input.disconnect();
      node.disconnect();
      node.port.close();
    },
  };
  node.port.onmessage = ({ data }) => {
    if (data.tailDone === serial) gate.onTailComplete?.();
  };
  return gate;
}

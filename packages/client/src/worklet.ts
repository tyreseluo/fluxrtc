/** Standalone module. No imports, including in the serialized Blob variant. */
declare const sampleRate: number;
declare class AudioWorkletProcessor {
  port: MessagePort;
}
declare function registerProcessor(
  name: string,
  processor: typeof AudioWorkletProcessor,
): void;

function install() {
  class Gate extends AudioWorkletProcessor {
    mode = "mute";
    tail = 0;
    serial = 0;
    constructor() {
      super();
      this.port.onmessage = ({ data }) => {
        if (data.serial <= this.serial) return;
        this.serial = data.serial;
        this.mode = data.mode;
        if (this.mode === "release") {
          this.tail = Math.ceil((sampleRate * 7200) / 48000);
          this.mode = data.restore ? "public" : "mute";
        }
        if (this.mode === "private") this.tail = 0;
      };
    }
    process(inputs: Float32Array[][], outputs: Float32Array[][]) {
      const samples = inputs[0]?.[0],
        pub = outputs[0][0],
        priv = outputs[1][0];
      pub.fill(0);
      priv.fill(0);
      if (!samples?.length) return true;
      const skip = Math.min(this.tail, samples.length);
      this.tail -= skip;
      if (skip && !this.tail) this.port.postMessage({ tailDone: this.serial });
      const out =
        this.mode === "private" ? priv : this.mode === "public" ? pub : null;
      if (out) for (let i = skip; i < samples.length; i++) out[i] = samples[i];
      return true;
    }
  }
  registerProcessor("fluxrtc-gate-v1", Gate);
}
if (typeof registerProcessor === "function") install();
export function createWorkletURL(): string {
  return URL.createObjectURL(
    new Blob(["(" + install.toString() + ")()"], { type: "text/javascript" }),
  );
}

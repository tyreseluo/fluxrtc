import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { once } from "node:events";
// Only target our own ephemeral process. No accounts, production services or mic.
export async function live(page, bin) {
  const child = spawn(
    bin,
    [
      "--listen",
      "127.0.0.1:0",
      "--udp-port",
      "0",
      "--tcp-port",
      "0",
      "--turn-port",
      "0",
    ],
    { env: {}, stdio: ["ignore", "ignore", "pipe"] },
  );
  try {
    const lines = createInterface({ input: child.stderr });
    const [line] = await once(lines, "line", {
      signal: AbortSignal.timeout(10000),
    });
    const address = /HTTP (127\.0\.0\.1:\d+)/.exec(String(line))?.[1];
    if (!address) throw Error(String(line));
    page.on("console", (msg) => console.log(msg.text()));
    console.log(
      await page.evaluate(async (base) => {
        const { FluxClient, speakingLevel } = await import("/index.js");
        const { FluxAdminClient } = await import("/admin.js");
        const api = new FluxClient(base);
        const { room_id } = await api.createRoom({ host_passcode: "test" });
        const ctx = new AudioContext();
        await ctx.resume();
        const videos = new Map();
        let remote, error;
        const audio = new Audio();
        const onError = (e) => {
          error = e;
          console.log(String(e));
        };
        const onEvent = (m) => {
          if (m.type === "error") onError(Error(m.code));
        };
        const companion = {
          agent_id: "assistant",
          display_name: "Helper",
          active: true,
        };
        const a = await api.joinRoom(
          room_id,
          { display_name: "A", companions: [companion] },
          { onError, onEvent },
        );
        const b = await api.joinRoom(
          room_id,
          { display_name: "B" },
          {
            onError,
            onEvent,
            onTrack: (m) => {
              if (m.publisherId !== a.peerId)
                throw Error("Misattributed downlink");
              if (m.kind !== "audio") {
                videos.set(m.kind, m.video);
                return;
              }
              audio.srcObject = m.stream;
              audio.play().catch(onError);
              remote = speakingLevel(ctx, m.stream);
            },
          },
        );
        const wait = async (fn) => {
          const start = performance.now();
          while (!fn()) {
            if (error) throw error;
            if (performance.now() - start > 8000)
              throw Error(
                "Timeout " +
                  fn +
                  " " +
                  a.transport.pc.connectionState +
                  " " +
                  b.transport.pc.connectionState,
              );
            await new Promise((r) => setTimeout(r, 20));
          }
        };
        await wait(() =>
          [a, b].every((r) => r.transport.pc.connectionState === "connected"),
        );
        await new FluxAdminClient(base, "test").registerTrustedCompanions(
          room_id,
          { peer_id: a.peerId, agent_ids: ["assistant"] },
        );
        const source = ctx.createMediaStreamDestination(),
          osc = ctx.createOscillator();
        osc.connect(source);
        osc.start();
        const c = await a.attachMicrophone(
          ctx,
          source.stream.getAudioTracks()[0],
          "/worklet.js",
        );
        c.setPublicMic(true);
        await wait(() => remote?.read() > 0.05);
        await c.press(["assistant"]);
        await wait(() => c.active && remote.read() < 0.01);
        for (let i = 0; i < 20; i++) {
          await new Promise((r) => setTimeout(r, 20));
          if (!c.active || remote.read() > 0.01)
            throw Error("Private audio escaped or scope revoked");
        }
        c.release();
        await wait(() => remote.read() > 0.05);
        const timers = [];
        for (const [kind, width] of [
          ["camera", 160],
          ["screen_share", 320],
        ]) {
          const canvas = document.createElement("canvas");
          canvas.width = width;
          canvas.height = 180;
          const g = canvas.getContext("2d");
          const draw = () => {
            g.fillStyle = "hsl(" + performance.now() + " 90% 50%)";
            g.fillRect(0, 0, width, 180);
          };
          timers.push(setInterval(draw, 66));
          draw();
          await a.transport.setTrack(
            kind,
            canvas.captureStream(15).getVideoTracks()[0],
          );
          await wait(() => videos.get(kind)?.videoWidth === width);
        }
        timers.forEach(clearInterval);
        a.close();
        b.close();
        osc.stop();
        await ctx.close();
        return "Live FluxRTC: public audio → authorized Whisper with silent bystander → public audio + camera + screen";
      }, "http://" + address),
    );
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      const done = once(child, "exit");
      child.kill();
      await done;
    }
  }
}

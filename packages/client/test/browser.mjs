// Optional integration test. Uses synthesized audio only. No devices or external signaling.
import { chromium } from "playwright-core";
import { createServer } from "node:http";
import { readFileSync } from "node:fs";
const server = createServer((req, res) => {
  if (req.url === "/") {
    res.setHeader("Content-Type", "text/html");
    return res.end("<title>RTC</title>");
  }
  if (!/^\/[a-z]+\.js$/.test(req.url)) {
    res.writeHead(404);
    return res.end();
  }
  res.setHeader("Content-Type", "text/javascript");
  res.end(readFileSync("dist" + req.url));
});
await new Promise((r) => server.listen(0, "127.0.0.1", r));
let browser;
try {
  browser = await chromium.launch({
    args: ["--autoplay-policy=no-user-gesture-required"],
  });
  const page = await browser.newPage();
  page.setDefaultTimeout(12000);
  await page.goto("http://127.0.0.1:" + server.address().port);
  console.log(
    await page.evaluate(async () => {
      const {
        createCaptureGate,
        BrowserRtcTransport,
        WhisperSessionController,
        speakingLevel,
      } = await import("/index.js");
      const ctx = new AudioContext({ sampleRate: 48000 });
      await ctx.resume();
      const tone = ctx.createOscillator(),
        out = ctx.createMediaStreamDestination();
      tone.connect(out);
      tone.start();
      const gate = await createCaptureGate(
        ctx,
        out.stream.getAudioTracks()[0],
        "/worklet.js",
      );
      const pub = speakingLevel(ctx, new MediaStream([gate.publicTrack])),
        priv = speakingLevel(ctx, new MediaStream([gate.privateTrack]));
      let a, b, error, grant;
      const until = async (fn) => {
        const start = performance.now();
        while (!fn()) {
          if (error) throw error;
          if (performance.now() - start > 5000)
            throw Error("Timeout " + fn + " " + pub.read() + " " + priv.read());
          await new Promise((r) => setTimeout(r, 10));
        }
      };
      const report = (e) => {
        error = e;
      };
      const to = (dest) => (m) => {
        dest().handleSignal(m).catch(report);
      };
      a = new BrowserRtcTransport({ onSignal: to(() => b), onFatal: report });
      b = new BrowserRtcTransport({ onSignal: to(() => a), onFatal: report });
      const c = new WhisperSessionController(a, gate, (m) => {
        if (m.type === "request_whisper_grant") grant = m;
        if (m.type === "activate_whisper_track")
          queueMicrotask(() =>
            c.handle(
              { ...m, type: "whisper_track_activated", scope_epoch: 1 },
              a.generation,
            ),
          );
      });
      await a.setTrack("audio", gate.publicTrack);
      c.setPublicMic(true);
      await until(
        () =>
          a.pc.connectionState === "connected" &&
          pub.read() > 0.1 &&
          priv.read() === 0,
      );
      await c.press(["agent"]);
      await until(() => pub.read() === 0 && priv.read() === 0);
      if (b.pc.getTransceivers().length !== 1) throw Error("Offer escaped");
      c.handle(
        {
          ...grant,
          type: "whisper_grant_issued",
          scope_epoch: 1,
          expires_at_us: Date.now() * 1000 + 15000000,
          grant: { payload_b64: "x", mac_b64: "x" },
        },
        a.generation,
      );
      await until(() => c.active && priv.read() > 0.1 && pub.read() === 0);
      c.release();
      await until(() => priv.read() === 0 && pub.read() === 0);
      await until(() => priv.read() === 0 && pub.read() > 0.1);
      const result = {
        connection: a.pc.connectionState,
        mid: grant.dedicated_mid,
        sampleRate: ctx.sampleRate,
      };
      c.close();
      a.close();
      b.close();
      tone.stop();
      await ctx.close();
      return result;
    }),
  );
  if (process.env.HVOXD || process.env.FLUXRTCD)
    await (
      await import("./live.mjs")
    ).live(page, process.env.HVOXD || process.env.FLUXRTCD);
} finally {
  await browser?.close();
  server.close();
}

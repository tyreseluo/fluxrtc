"""Local public voice echo. No claim of owner-only semantics or SDK parity."""
import asyncio
import json
import numpy as np
import os
import socket
import subprocess
import sys
import time
import urllib.request
from livekit import rtc

BIN = "/tmp/fluxrtc-bench-cache/livekit-1.14.1/livekit/1.14.1/bin/livekit-server"


def port(kind):
    with socket.socket(socket.AF_INET, kind) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def run():
    np.fft.rfft(np.zeros(320))  # Keep lazy imports out of the callback.
    http = port(socket.SOCK_STREAM)
    udp = port(socket.SOCK_DGRAM)
    config = f"""port: {http}
rtc:
  tcp_port: 0
  udp_port: {udp}
  use_external_ip: false
  enable_loopback_candidate: true
  ips:
    includes: ["127.0.0.0/8"]
"""
    worker = await asyncio.create_subprocess_exec(
        os.environ["FLUX_WORKER"], "--pcm-worker",
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
    t0 = time.monotonic_ns()
    server = subprocess.Popen([BIN, "--dev", "--bind", "127.0.0.1", "--node-ip",
                               "127.0.0.1", "--config-body", config], stdout=sys.stderr)
    rooms = [rtc.Room(), rtc.Room()]
    tasks = []
    base = f"127.0.0.1:{http}"
    try:
        for _ in range(200):
            if server.poll() is not None:
                raise RuntimeError("LiveKit exited")
            try:
                with socket.create_connection(("127.0.0.1", http), timeout=.2):
                    break
            except OSError:
                await asyncio.sleep(.01)
        ready = time.monotonic_ns()
        request = urllib.request.Request("http://" + base + "/twirp/livekit.RoomService/CreateRoom",
                                         b'{"name":"flux-bench"}', {
                                             "Authorization": "Bearer " + os.environ["PUB_TOKEN"],
                                             "Content-Type": "application/json"})
        start = time.monotonic_ns()
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=5) as r:
            assert json.load(r)["name"] == "flux-bench"
        rpc = time.monotonic_ns() - start
        sources = [rtc.AudioSource(rate, 1, queue_size_ms=40) for rate in (48000, 16000)]
        joined = [asyncio.Event(), asyncio.Event()]
        # 20 ms FFT bins are 50 Hz apart. Reuse a marker only after 4s.
        bins = [10 + 3*i for i in range(16)]
        pending = {}
        echoes = []
        first = []

        async def receive(index, stream):
            joined[index].set()
            async for event in stream:
                block = event.frame
                if index == 1:
                    # Same PCM conversion as the embedded reference, in a separate process.
                    if len(block.data) != 960:
                        raise ValueError("expected 20 ms mono PCM at 48 kHz")
                    worker.stdin.write(block.data.tobytes())
                    await worker.stdin.drain()
                    pcm = await worker.stdout.readexactly(640)
                    await sources[1].capture_frame(rtc.AudioFrame(pcm, 16000, 1, 320))
                else:
                    end = time.monotonic_ns()
                    spectrum = np.abs(np.fft.rfft(block.data))
                    peak = int(np.argmax(spectrum))
                    if peak in pending and spectrum[peak] > len(block.data) * 500:
                        delta = end - pending.pop(peak)
                        if delta < 2_000_000_000:
                            echoes.append(delta)
                            if not first:
                                first.append(end)

        join = time.monotonic_ns()
        for i, (room, key) in enumerate(zip(rooms, ("PUB_TOKEN", "BOT_TOKEN"))):
            def subscribe(track, pub, peer, index=i):
                stream = rtc.AudioStream(track, sample_rate=48000 if index else 16000,
                                         frame_size_ms=20, num_channels=1)
                tasks.append(asyncio.create_task(receive(index, stream)))
            room.on("track_subscribed", subscribe)
            await room.connect("ws://" + base, os.environ[key])
        for room, source in zip(rooms, sources):
            track = rtc.LocalAudioTrack.create_audio_track("probe", source)
            await room.local_participant.publish_track(track)
        await asyncio.gather(*(e.wait() for e in joined))
        pulses = {k: (12000*np.sin(np.arange(960)*(2*np.pi*k/960))).astype("<i2").tobytes()
                  for k in bins}
        silence = bytes(1920)
        count = int(os.environ["FLUX_PULSES"])
        origin = time.monotonic_ns()
        late = 0
        for seq in range(count * 13):
            batch, part = divmod(seq, 13)
            key = bins[batch % len(bins)]
            frame = rtc.AudioFrame(pulses[key] if part < 4 else silence, 48000, 1, 960)
            due = origin + seq * 20_000_000
            await asyncio.sleep(max(0, (due - time.monotonic_ns()) / 1e9))
            sent = time.monotonic_ns()
            late += int(sent > due + 2_000_000)
            if part == 0:
                pending[key] = sent
            await sources[0].capture_frame(frame)
        if pending:
            await asyncio.sleep(1.8)
        if not echoes:
            raise RuntimeError("no verified echo markers")
        rss = int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(server.pid)]))
        print(json.dumps(dict(exec_ready_ms=(ready-t0)/1e6, create_rpc_ms=rpc/1e6,
                              join_first_ms=(first[0]-join)/1e6, public_echo_ms=echoes[0]/1e6,
                              latencies=echoes, lost_markers=count-len(echoes), late_inputs=late,
                              workers=int(os.environ["GOMAXPROCS"]),
                              server_rss_kib=rss, ipc_worker=True, peers=2, owner_only="NA")))
    finally:
        worker.stdin.close()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await worker.wait()
        await asyncio.gather(*(r.disconnect() for r in rooms), return_exceptions=True)
        server.terminate()
        try:
            server.wait(5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(run(), int(os.environ["FLUX_PULSES"])*.26+60))

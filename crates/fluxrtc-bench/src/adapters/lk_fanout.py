"""B2-PCM. 20 ms PCM tone bursts measured at SDK capture and decoded sinks."""
import asyncio
import json
import os
import socket
import subprocess
import time
import numpy as np
from livekit import rtc
from lk_echo import BIN, port


def usage(pid):
    rss, cpu = subprocess.check_output(["ps", "-o", "rss=,time=", "-p", str(pid)]).split()
    seconds = 0
    for field in cpu.split(b":"):
        seconds = seconds * 60 + float(field)
    return int(rss), seconds


async def measure(server, url):
    tokens = json.loads(os.environ["FLUX_TOKENS"])
    n = len(tokens) - 1
    count = int(os.environ["FLUX_PULSES"])
    rooms = [rtc.Room() for _ in tokens]
    subscribed = [asyncio.Event() for _ in range(n)]
    samples, tasks, first = [], [], []
    pending = {}
    # At 260 ms/marker, a bin is reused only after >8 seconds.
    bins = [10 + 3*i for i in range(32)]
    tones = {k: (12000*np.sin(np.arange(960)*(2*np.pi*k/960))).astype("<i2").tobytes()
             for k in bins}
    silence = bytes(1920)
    clock = time.monotonic_ns
    received = [0]*n
    in_window = 0
    end = 0

    async def listen(index, stream):
        nonlocal in_window
        subscribed[index].set()
        async for event in stream:
            now = clock()
            pcm = event.frame.data
            spectrum = np.abs(np.fft.rfft(pcm))
            peak = int(np.argmax(spectrum))
            if peak not in pending or spectrum[peak] < len(pcm)*500:
                continue
            t, seen, warm = pending[peak]
            if index in seen or now-t > 2_000_000_000:
                continue
            seen.add(index)
            if not first:
                first.append(now)
            if not warm:
                samples.append(now-t)
                received[index] += 1
                in_window += now < end

    try:
        for i, room in enumerate(rooms[1:]):
            def subscribe(track, pub, peer, index=i):
                stream = rtc.AudioStream(track, sample_rate=48000, frame_size_ms=20, num_channels=1)
                tasks.append(asyncio.create_task(listen(index, stream)))
            room.on("track_subscribed", subscribe)
        join = clock()
        await asyncio.gather(*(r.connect(url, token) for r, token in zip(rooms, tokens)))
        source = rtc.AudioSource(48000, 1, queue_size_ms=40)
        track = rtc.LocalAudioTrack.create_audio_track("tone", source)
        await rooms[0].local_participant.publish_track(track)
        await asyncio.gather(*(e.wait() for e in subscribed))
        idle, _ = usage(server.pid)
        late = 0

        async def emit(start, total, warm):
            nonlocal late
            for seq in range(total*13):
                batch, part = divmod(seq, 13)
                key = bins[(batch if not warm else -1-batch) % len(bins)]
                due = start + seq*20_000_000
                await asyncio.sleep(max(0, (due-clock())/1e9))
                frame = rtc.AudioFrame(tones[key] if part < 4 else silence, 48000, 1, 960)
                if part == 0:
                    t = clock()
                    late += int(not warm and t > due+2_000_000)
                    pending[key] = t, set(), warm
                await source.capture_frame(frame)
            await asyncio.sleep(max(0, (start+total*260_000_000-clock())/1e9))

        await emit(clock(), 3, True)
        _, cpu = usage(server.pid)
        origin = clock()
        end = origin+count*260_000_000
        await emit(origin, count, False)
        active, last_cpu = usage(server.pid)
        if len(samples) != n*count:
            await asyncio.sleep(2)
        for task in tasks:
            if task.done():
                task.result()
        if not in_window or not all(received):
            raise RuntimeError(f"no verified markers for some subscribers: {received}")
        return dict(fanout=n, rooms=1, workers=int(os.environ["GOMAXPROCS"]),
                    profile="SDK decoded PCM tone marker / 260 ms", offered=count, sent=count,
                    delivered=len(samples), during_window=in_window, unsent=0, late_inputs=late,
                    lost=count*n-len(samples), per_subscriber=received, latencies=samples,
                    window_sec=count*.26, markers_per_second=in_window/(count*.26),
                    cpu_scope="child SFU only per decoded marker", idle_rss_kib=idle, active_rss_kib=active,
                    cpu_ns_out=(last_cpu-cpu)*1e9/in_window if last_cpu > cpu else None,
                    join_first_ms=(first[0]-join)/1e6)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*(r.disconnect() for r in rooms), return_exceptions=True)


async def run():
    http, udp = port(socket.SOCK_STREAM), port(socket.SOCK_DGRAM)
    cfg = f"""port: {http}
rtc:
  tcp_port: 0
  udp_port: {udp}
  use_external_ip: false
  enable_loopback_candidate: true
  ips:
    includes: ["127.0.0.0/8"]
"""
    server = subprocess.Popen([BIN, "--dev", "--bind", "127.0.0.1", "--node-ip",
                               "127.0.0.1", "--config-body", cfg], stdout=subprocess.DEVNULL)
    try:
        for _ in range(200):
            try:
                with socket.create_connection(("127.0.0.1", http), timeout=.2):
                    break
            except OSError:
                await asyncio.sleep(.01)
        print(json.dumps(await measure(server, f"ws://127.0.0.1:{http}")))
    finally:
        server.terminate()
        try:
            server.wait(5)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()


asyncio.run(asyncio.wait_for(run(), int(os.environ["FLUX_PULSES"])*.26+60))

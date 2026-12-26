//! One publisher and N subscribers on independent UDP ICE/DTLS/SRTP legs.
//! No transport timestamps cross clocks. Match RTP sequence and timestamp after decryption.
use serde_json::{json, Value};
use std::{
    io::{BufRead, BufReader, ErrorKind, Write},
    net::UdpSocket,
    process::{Child, ChildStdout, Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};
use str0m::{
    change::SdpAnswer,
    media::{Direction, MediaKind, Mid},
    net::{Protocol, Receive},
    rtp::RtpWrite,
    Candidate, Event, Input, Output, Rtc,
};

struct Reference {
    child: Child,
    reader: BufReader<ChildStdout>,
}
impl Drop for Reference {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Reference {
    fn new(workers: usize, external: bool) -> Self {
        let mut child = Command::new(if external {
            "benchmarks/competitors/webrtc-rs-sfu/target/release/webrtc-rs-sfu"
        } else {
            "target/release/flux_sfu"
        })
        .env("TOKIO_WORKER_THREADS", workers.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "ready");
        Self { child, reader }
    }
    fn answer(&mut self, sdp: String) -> SdpAnswer {
        writeln!(self.child.stdin.as_mut().unwrap(), "{}", json!(sdp)).unwrap();
        let mut line = String::new();
        self.reader.read_line(&mut line).unwrap();
        SdpAnswer::from_sdp_string(&serde_json::from_str::<String>(&line).expect("reference SDP"))
            .unwrap()
    }
}

fn ms(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1000.
}
struct Timing {
    start: Instant,
    sdp: f64,
    ice: Option<f64>,
    dtls_tx: Option<f64>,
    dtls_rx: Option<f64>,
    connected: Option<f64>,
    first: Option<f64>,
    hellos: u32,
}
impl Timing {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            sdp: 0.,
            ice: None,
            dtls_tx: None,
            dtls_rx: None,
            connected: None,
            first: None,
            hellos: 0,
        }
    }
    fn observe(&mut self, data: &[u8], outgoing: bool) {
        // DTLS handshake records. Count ClientHello sends, including retries.
        if self.connected.is_some() || data.len() < 14 || data[0] != 22 || data[1] != 0xfe {
            return;
        }
        if outgoing {
            self.dtls_tx.get_or_insert_with(|| ms(self.start));
            if data[3..5] == [0, 0] && data[13] == 1 {
                self.hellos += 1;
            }
        } else {
            self.dtls_rx.get_or_insert_with(|| ms(self.start));
        }
    }
    fn snapshot(&self) -> Value {
        json!({"sdp_ms":self.sdp,"ice_ms":self.ice,"first_dtls_tx_ms":self.dtls_tx,"first_dtls_rx_ms":self.dtls_rx,
 "client_hello_sends":self.hellos,"connected_ms":self.connected,"first_media_ms":self.first})
    }
}
struct Leg {
    timing: Timing,
    rtc: Rtc,
    sock: UdpSocket,
    deadline: Instant,
    wire: u64,
}
impl Leg {
    fn new() -> Self {
        let timing = Timing::new();
        let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
        sock.set_nonblocking(true).unwrap();
        let mut rtc = Rtc::builder()
            .clear_codecs()
            .enable_opus(true, false)
            .set_rtp_mode(true)
            .build(Instant::now());
        rtc.add_local_candidate(Candidate::host(sock.local_addr().unwrap(), "udp").unwrap())
            .unwrap();
        Self {
            rtc,
            sock,
            deadline: Instant::now(),
            wire: 0,
            timing,
        }
    }
    fn drain(&mut self, on_packet: &mut impl FnMut(str0m::rtp::RtpPacket)) {
        loop {
            match self.rtc.poll_output().unwrap() {
                Output::Timeout(t) => {
                    self.deadline = t;
                    break;
                }
                Output::Transmit(tx) => {
                    self.timing.observe(&tx.contents, true);
                    self.wire +=
                        self.sock.send_to(&tx.contents, tx.destination).unwrap() as u64 + 28;
                }
                Output::Event(Event::IceConnectionStateChange(
                    str0m::IceConnectionState::Connected | str0m::IceConnectionState::Completed,
                )) => {
                    self.timing.ice.get_or_insert_with(|| ms(self.timing.start));
                }
                Output::Event(Event::RtpPacket(p)) => on_packet(p),
                _ => (),
            }
        }
    }
    fn pump(&mut self, mut receive: impl FnMut(str0m::rtp::RtpPacket)) {
        let now = Instant::now();
        if self.deadline <= now {
            self.rtc.handle_input(Input::Timeout(now)).unwrap();
            self.drain(&mut receive);
        }
        let mut buf = [0; 4096];
        for _ in 0..64 {
            match self.sock.recv_from(&mut buf) {
                Ok((n, source)) => {
                    self.timing.observe(&buf[..n], false);
                    self.wire += n as u64 + 28;
                    let d = Receive {
                        proto: Protocol::Udp,
                        source,
                        destination: self.sock.local_addr().unwrap(),
                        contents: buf[..n].try_into().unwrap(),
                    };
                    self.rtc
                        .handle_input(Input::Receive(Instant::now(), d))
                        .unwrap();
                    self.drain(&mut receive);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => panic!("UDP: {e}"),
            }
        }
    }
    fn send(&mut self, mid: Mid, id: u64, packet: Arc<[u8]>) {
        let pt = self.rtc.codec_config().find(|_| true).unwrap().pt();
        self.rtc
            .direct_api()
            .stream_tx_by_mid(mid, None)
            .unwrap()
            .write_rtp(
                RtpWrite::new(
                    pt,
                    (id + 1).into(),
                    (id as u32).wrapping_mul(960),
                    Instant::now(),
                    packet,
                )
                .marker(id == 0),
            );
        self.drain(&mut |_| {});
    }
}
// RFC 6716 code 3: one 20ms silence frame, all 75 padding bytes zero.
fn payload() -> Arc<[u8]> {
    let mut buf = [0; 80];
    buf[..5].copy_from_slice(&[0xfb, 0x41, 75, 0xff, 0xfe]);
    buf.into()
}
enum Engine {
    Direct,
    Flux,
    Webrtc,
}
fn negotiate(direction: Direction, server: Option<&mut Reference>) -> (Leg, Mid, Option<Leg>) {
    let mut client = Leg::new();
    let mut change = client.rtc.sdp_api();
    let mid = change.add_media(MediaKind::Audio, direction, None, None, None);
    let (offer, pending) = change.apply().unwrap();
    client.drain(&mut |_| {});
    let mut direct = None;
    let answer = if let Some(s) = server {
        s.answer(offer.to_sdp_string())
    } else {
        let mut sub = Leg::new();
        let answer = sub.rtc.sdp_api().accept_offer(offer).unwrap();
        sub.timing.sdp = ms(sub.timing.start);
        sub.drain(&mut |_| {});
        direct = Some(sub);
        answer
    };
    client.rtc.sdp_api().accept_answer(pending, answer).unwrap();
    client.timing.sdp = ms(client.timing.start);
    client.drain(&mut |_| {});
    (client, mid, direct)
}
struct Setup {
    server: Option<Reference>,
    legs: Vec<Leg>,
    mid: Mid,
    probes: usize,
    group_ms: f64,
    cold_ms: f64,
}
fn setup(n: usize, engine: Engine, workers: usize) -> Setup {
    let cold = Instant::now();
    let mut server = match engine {
        Engine::Direct => None,
        Engine::Flux => Some(Reference::new(workers, false)),
        Engine::Webrtc => Some(Reference::new(workers, true)),
    };
    let ready = Instant::now();
    let (publisher, mid, direct) = negotiate(Direction::SendOnly, server.as_mut());
    let mut legs = vec![publisher];
    legs.extend(direct);
    let deadline = ready + Duration::from_secs(30);
    // A subscriber joins a room with a connected publisher. SDP on the
    // control pipe can block, so pump all earlier legs on this thread.
    if server.is_some() {
        while !legs[0].rtc.is_connected() {
            legs[0].pump(|_| {});
            assert!(Instant::now() < deadline, "publisher handshake timed out");
            std::thread::sleep(Duration::from_micros(40));
        }
        legs[0].timing.connected = Some(ms(legs[0].timing.start));
    }
    let packet = payload();
    let (tx, rx) = std::sync::mpsc::channel();
    let mut probes = 0;
    let mut next = Instant::now();
    let mut connected = None;
    std::thread::scope(|scope| {
        if let Some(s) = server.as_mut() {
            scope.spawn(move || {
                for _ in 0..n {
                    let (leg, _, _) = negotiate(Direction::RecvOnly, Some(s));
                    if tx.send(leg).is_err() {
                        return;
                    }
                }
            });
        }
        loop {
            legs.extend(rx.try_iter());
            for (idx, leg) in legs.iter_mut().enumerate() {
                let mut first = None;
                leg.pump(|p| {
                    assert!(
                        idx > 0
                            && p.payload == packet
                            && p.header.timestamp % 960 == 0
                            && (p.header.timestamp / 960) < probes as u32
                    );
                    first.get_or_insert_with(Instant::now);
                });
                if leg.timing.connected.is_none() && leg.rtc.is_connected() {
                    leg.timing.connected = Some(ms(leg.timing.start));
                }
                if let Some(t) = first {
                    leg.timing
                        .first
                        .get_or_insert(t.duration_since(leg.timing.start).as_secs_f64() * 1000.);
                }
            }
            if legs.len() == n + 1 && legs.iter().all(|l| l.timing.connected.is_some()) {
                connected.get_or_insert_with(Instant::now);
                if legs[1..].iter().all(|l| l.timing.first.is_some()) {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "ICE/DTLS or first SRTP timeout");
            // Start as soon as one subscriber connects. No all-peer barrier for media.
            if Instant::now() >= next
                && legs[0].rtc.is_connected()
                && legs[1..].iter().any(|l| l.rtc.is_connected())
            {
                legs[0].send(mid, probes as u64, packet.clone());
                probes += 1;
                next = Instant::now() + Duration::from_millis(20);
            }
            std::thread::sleep(Duration::from_micros(40));
        }
    });
    let end = connected.unwrap();
    Setup {
        server,
        legs,
        mid,
        probes,
        group_ms: end.duration_since(ready).as_secs_f64() * 1000.,
        cold_ms: end.duration_since(cold).as_secs_f64() * 1000.,
    }
}
fn cpu(pid: u32) -> f64 {
    let v = Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "time="])
        .output()
        .unwrap();
    assert!(v.status.success());
    String::from_utf8_lossy(&v.stdout)
        .trim()
        .split(':')
        .fold(0., |acc, n| acc * 60. + n.parse::<f64>().unwrap())
}
pub fn calibrate(count: usize) -> (Value, Vec<u64>) {
    measure(1, Engine::Direct, 1, 10, count)
}
pub fn run(
    n: usize,
    external: bool,
    workers: usize,
    warm: usize,
    count: usize,
) -> (Value, Vec<u64>) {
    measure(
        n,
        if external {
            Engine::Webrtc
        } else {
            Engine::Flux
        },
        workers,
        warm,
        count,
    )
}
fn measure(
    n: usize,
    engine: Engine,
    workers: usize,
    warm: usize,
    count: usize,
) -> (Value, Vec<u64>) {
    let Setup {
        server,
        mut legs,
        mid,
        probes,
        group_ms,
        cold_ms,
    } = setup(n, engine, workers);
    let peers: Vec<_> = legs[1..].iter().map(|l| l.timing.first.unwrap()).collect();
    let timings: Vec<_> = legs.iter().map(|l| l.timing.snapshot()).collect();
    let pid = server.as_ref().map(|s| s.child.id());
    let idle = pid.map(crate::voice::rss);
    let packet = payload();
    let mut times = vec![None; warm + count];
    let mut seen = vec![false; count * n];
    let mut seq_offsets = vec![None; n];
    let mut samples = Vec::with_capacity(n * count);
    let (mut duplicates, mut late, mut sent, mut in_window) = (0, 0, 0, 0usize);
    let mut scheduled = Vec::new();
    let period = Duration::from_millis(20);
    let wire = |legs: &[Leg]| legs.iter().map(|p| p.wire).sum::<u64>();
    let mut wire_start = 0;
    let mut cpu_start = None;
    let mut start = Instant::now();
    let mut cursor = 0;
    let mut window = None;
    loop {
        let mut now = Instant::now();
        if cursor == warm && cpu_start.is_none() && now >= start + period * warm as u32 {
            cpu_start = Some(pid.map(cpu).unwrap_or_default());
            wire_start = wire(&legs);
            now = Instant::now();
            start = now - period * warm as u32;
        }
        let stop = start + period * (warm + count) as u32;
        if now >= stop && window.is_none() {
            window = Some((
                wire(&legs) - wire_start,
                pid.map(cpu).map(|v| v - cpu_start.unwrap()),
            ));
        }
        while cursor < times.len() && now >= start + period * cursor as u32 {
            if cursor == warm && cpu_start.is_none() {
                break;
            }
            let id = cursor;
            cursor += 1;
            let due = start + period * id as u32;
            if now >= due + period {
                continue;
            }
            let t = Instant::now();
            if id >= warm {
                sent += 1;
                late += usize::from(t > due + Duration::from_millis(1));
            }
            times[id] = Some(t);
            legs[0].send(mid, (id + probes) as u64, packet.clone());
        }
        for (i, c) in legs.iter_mut().enumerate() {
            c.pump(|p| {
                let t = Instant::now();
                assert!(i > 0 && p.payload == packet);
                let Some(id) = (p.header.timestamp as usize / 960).checked_sub(probes) else {
                    return;
                };
                assert_eq!(p.header.timestamp % 960, 0);
                let offset = (*p.seq_no as u16).wrapping_sub(id as u16);
                assert_eq!(*seq_offsets[i - 1].get_or_insert(offset), offset);
                let Some(sent_at) = times[id] else {
                    panic!("unsent sequence")
                };
                if id < warm {
                    return;
                }
                if std::mem::replace(&mut seen[(id - warm) * n + i - 1], true) {
                    duplicates += 1;
                    return;
                }
                in_window += usize::from(t < stop);
                samples.push(t.duration_since(sent_at).as_nanos() as u64);
                scheduled.push(t.duration_since(start + period * id as u32).as_nanos() as u64);
            });
        }
        if window.is_some() && (samples.len() == sent * n || now > stop + Duration::from_secs(2)) {
            break;
        }
        std::thread::sleep(Duration::from_micros(40));
    }
    assert!(
        in_window > 0 && seq_offsets.iter().all(Option::is_some),
        "missing RTP delivery"
    );
    let seconds = count as f64 / 50.;
    let mpps = in_window as f64 / seconds / 1e6;
    let (bytes, cpu) = window.unwrap();
    scheduled.sort_unstable();
    let row = json!({
    "fanout":n,"workers":workers,"rooms":1,"profile":"Opus 20ms / 80B / SRTP","sequence_offsets":seq_offsets,
    "group_setup_ms":group_ms,"cold_group_setup_ms":cold_ms,
    "peer_join_to_first_media_ms":peers,"connection_timings":timings,
    "unique_delivered":samples.len(),"late":late,
    "idle_rss_kib":idle,"active_rss_kib":pid.map(crate::voice::rss),
    "offered_in_pps":50,"offered":count,"sent":sent,"unsent":count-sent,"late_inputs":late,
    "delivered":samples.len(),"duplicates":duplicates,"lost":sent*n-samples.len(),"during_window":in_window,
    "window_sec":seconds,"mpps":mpps,"payload_mbps":mpps*640.,"wire_ipv4_mbps":bytes as f64*8./seconds/1e6,
    "cpu_scope":"child SFU only","cpu_ns_out":cpu.filter(|v|*v>0.).map(|v|v*1e9/in_window as f64),
    "scheduled_p99_us":scheduled[scheduled.len()*99/100] as f64/1000.
    });
    (row, samples)
}

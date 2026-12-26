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

struct Leg {
    rtc: Rtc,
    sock: UdpSocket,
    deadline: Instant,
    wire: u64,
}
impl Leg {
    fn new() -> Self {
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
                    self.wire +=
                        self.sock.send_to(&tx.contents, tx.destination).unwrap() as u64 + 28;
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
fn setup(n: usize, engine: Engine, workers: usize) -> (Option<Reference>, Vec<Leg>, Mid) {
    let mut server = match engine {
        Engine::Direct => None,
        Engine::Flux => Some(Reference::new(workers, false)),
        Engine::Webrtc => Some(Reference::new(workers, true)),
    };
    let mut clients = Vec::new();
    let mut publisher = None;
    for i in 0..=n {
        let mut client = Leg::new();
        let mut change = client.rtc.sdp_api();
        let mid = change.add_media(
            MediaKind::Audio,
            if i == 0 {
                Direction::SendOnly
            } else {
                Direction::RecvOnly
            },
            None,
            None,
            None,
        );
        publisher.get_or_insert(mid);
        let (offer, pending) = change.apply().unwrap();
        client.drain(&mut |_| {});
        if let Some(s) = &mut server {
            let answer = s.answer(offer.to_sdp_string());
            client.rtc.sdp_api().accept_answer(pending, answer).unwrap();
        } else {
            let mut sub = Leg::new();
            let answer = sub.rtc.sdp_api().accept_offer(offer).unwrap();
            sub.drain(&mut |_| {});
            client.rtc.sdp_api().accept_answer(pending, answer).unwrap();
            client.drain(&mut |_| {});
            clients.extend([client, sub]);
            break;
        }
        client.drain(&mut |_| {});
        clients.push(client);
        for leg in &mut clients {
            leg.pump(|_| {});
        }
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    while !clients.iter().all(|c| c.rtc.is_connected()) {
        for leg in &mut clients {
            leg.pump(|_| {});
        }
        std::thread::sleep(Duration::from_micros(100));
        assert!(Instant::now() < deadline, "ICE/DTLS timeout");
    }
    (server, clients, publisher.unwrap())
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
    let join = Instant::now();
    let (server, mut legs, mid) = setup(n, engine, workers);
    let pid = server.as_ref().map(|s| s.child.id());
    let idle = pid.map(crate::voice::rss);
    let packet = payload();
    let mut first = None;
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
            legs[0].send(mid, id as u64, packet.clone());
        }
        for (i, c) in legs.iter_mut().enumerate() {
            c.pump(|p| {
                let t = Instant::now();
                assert!(i > 0 && p.payload == packet);
                let id = p.header.timestamp as usize / 960;
                assert_eq!(p.header.timestamp % 960, 0);
                let offset = (*p.seq_no as u16).wrapping_sub(id as u16);
                assert_eq!(*seq_offsets[i - 1].get_or_insert(offset), offset);
                let Some(sent_at) = times[id] else {
                    panic!("unsent sequence")
                };
                first.get_or_insert(t.duration_since(join).as_secs_f64() * 1000.);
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
    "join_first_ms":first,"idle_rss_kib":idle,"active_rss_kib":pid.map(crate::voice::rss),
    "offered_in_pps":50,"offered":count,"sent":sent,"unsent":count-sent,"late_inputs":late,
    "delivered":samples.len(),"duplicates":duplicates,"lost":sent*n-samples.len(),"during_window":in_window,
    "window_sec":seconds,"mpps":mpps,"payload_mbps":mpps*640.,"wire_ipv4_mbps":bytes as f64*8./seconds/1e6,
    "cpu_scope":"child SFU only","cpu_ns_out":cpu.filter(|v|*v>0.).map(|v|v*1e9/in_window as f64),
    "scheduled_p99_us":scheduled[scheduled.len()*99/100] as f64/1000.
    });
    (row, samples)
}

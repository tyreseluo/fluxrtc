//! One publisher and N subscribers on independent UDP ICE/DTLS/SRTP legs.
//! No transport timestamps cross clocks. Match the padding marker after decryption.
use serde_json::{json, Value};
use std::{
    io::{BufRead, BufReader, ErrorKind, Write},
    net::UdpSocket,
    process::{Child, ChildStdout, Command, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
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
    fn new(workers: usize) -> Self {
        let mut child =
            Command::new("benchmarks/competitors/webrtc-rs-sfu/target/release/webrtc-rs-sfu")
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
    fn drain(&mut self, on_packet: &mut impl FnMut(Arc<[u8]>)) {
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
                Output::Event(Event::RtpPacket(p)) => on_packet(p.payload),
                _ => (),
            }
        }
    }
    fn pump(&mut self, mut receive: impl FnMut(Arc<[u8]>)) {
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
fn payload(id: u64) -> Arc<[u8]> {
    // RFC 6716 code 3, one Opus silence frame and 75 bytes of padding.
    let mut buf = [0; 80];
    buf[..5].copy_from_slice(&[0xfb, 0x41, 75, 0xff, 0xfe]);
    buf[5..13].copy_from_slice(b"FLUXTEST");
    buf[13..21].copy_from_slice(&id.to_be_bytes());
    buf.into()
}
fn marker(p: &[u8]) -> u64 {
    assert_eq!(&p[5..13], b"FLUXTEST");
    u64::from_be_bytes(p[13..21].try_into().unwrap())
}
struct Room {
    clients: Vec<Leg>,
    server: Vec<Leg>,
    mids: Vec<Mid>,
    external: Option<Reference>,
}
impl Room {
    fn new(n: usize, external: bool, workers: usize) -> Self {
        let mut room = Self {
            clients: vec![],
            server: vec![],
            mids: vec![],
            external: external.then(|| Reference::new(workers)),
        };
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
            let (offer, pending) = change.apply().unwrap();
            client.drain(&mut |_| {});
            let answer = if let Some(server) = &mut room.external {
                server.answer(offer.to_sdp_string())
            } else {
                let mut server = Leg::new();
                let answer = server.rtc.sdp_api().accept_offer(offer).unwrap();
                server.drain(&mut |_| {});
                room.server.push(server);
                answer
            };
            client.rtc.sdp_api().accept_answer(pending, answer).unwrap();
            client.drain(&mut |_| {});
            room.mids.push(mid);
            room.clients.push(client);
        }
        let deadline = Instant::now() + Duration::from_secs(15);
        while !room
            .clients
            .iter()
            .chain(&room.server)
            .all(|p| p.rtc.is_connected())
        {
            room.pump(|_, _| {});
            std::thread::sleep(Duration::from_micros(100));
            assert!(Instant::now() < deadline, "ICE/DTLS timeout");
        }
        room
    }
    fn pump(&mut self, mut received: impl FnMut(usize, usize)) {
        if let Some((incoming, others)) = self.server.split_first_mut() {
            incoming.pump(|p| {
                let id = marker(&p);
                for (out, mid) in others.iter_mut().zip(&self.mids[1..]) {
                    out.send(*mid, id, p.clone());
                }
            });
            for out in others {
                out.pump(|_| {});
            }
        }
        for (i, c) in self.clients.iter_mut().enumerate() {
            c.pump(|p| received(i - 1, marker(&p) as usize));
        }
    }
    fn wire(&self) -> u64 {
        self.clients.iter().map(|p| p.wire).sum()
    }
}
/// Fixed 50 packets/s offered per publisher, including during congestion.
fn measure(
    n: usize,
    external: bool,
    workers: usize,
    warm: usize,
    count: usize,
    remaining: &AtomicUsize,
) -> (Value, Vec<u64>) {
    let join = Instant::now();
    let mut r = Room::new(n, external, workers);
    remaining.fetch_sub(1, Ordering::AcqRel);
    while remaining.load(Ordering::Acquire) != 0 {
        // Keep early connections alive while the other rooms finish setup.
        assert!(
            join.elapsed() < Duration::from_secs(120),
            "parallel setup timed out"
        );
        r.pump(|_, _| {});
        std::thread::sleep(Duration::from_millis(1));
    }
    let mut first = None;
    let mut late = 0;
    let mut sent = Vec::with_capacity(count + warm);
    let mut samples = Vec::with_capacity(n * count);
    let mut seen = vec![false; n * count];
    let child = r.external.as_ref().map(|x| x.child.id());
    let mut wire = 0;
    let mut initial_cpu = 0.;
    let mut start = Instant::now();
    let mut duplicates = 0;
    let mut scheduled = Vec::with_capacity(n * count);
    let mut end = start;
    loop {
        let now = Instant::now();
        let id = sent.len();
        if id < count + warm && now >= start + Duration::from_millis(id as u64 * 20) {
            if id == warm {
                wire = r.wire();
                initial_cpu = cpu(child);
                start = Instant::now() - Duration::from_millis(id as u64 * 20);
            }
            let p = payload(id as u64);
            let t = Instant::now();
            if id >= warm && t > start + Duration::from_millis(id as u64 * 20 + 1) {
                late += 1;
            }
            sent.push(t);
            r.clients[0].send(r.mids[0], id as u64, p);
        }
        r.pump(|i, id| {
            let t = Instant::now();
            first.get_or_insert(t.duration_since(join).as_secs_f64() * 1000.);
            if id >= warm {
                if std::mem::replace(&mut seen[(id - warm) * n + i], true) {
                    duplicates += 1;
                    return;
                }
                samples.push(t.duration_since(sent[id]).as_nanos() as u64);
                scheduled.push(
                    t.duration_since(start + Duration::from_millis(id as u64 * 20))
                        .as_nanos() as u64,
                );
                end = t;
            }
        });
        if samples.len() == count * n
            || now > start + Duration::from_millis((warm + count) as u64 * 20 + 2000)
        {
            break;
        }
        std::thread::sleep(Duration::from_micros(40));
    }
    assert!(!samples.is_empty(), "zero verified RTP deliveries");
    let seconds = (end - start).as_secs_f64().max((warm + count) as f64 / 50.) - warm as f64 / 50.;
    let mpps = samples.len() as f64 / seconds / 1e6;
    let elapsed_cpu = cpu(child) - initial_cpu;
    scheduled.sort_unstable();
    let row = json!({
        "process_cpu_sec": elapsed_cpu,
        "fanout": n,
        "workers": workers,
        "join_first_ms": first,
        "offered_pps": 50,
        "offered_out": n*count,
        "delivered": samples.len(),
        "duplicates": duplicates,
        "late_inputs": late,
        "lost": n*count-samples.len(),
        "mpps": mpps,
        "payload_mbps": mpps*640.,
        "all_legs_ipv4_mbps": (r.wire()-wire) as f64*8./seconds/1e6,
        "scheduled_p99_us": scheduled[scheduled.len()*99/100] as f64/1000.
    });
    (row, samples)
}
fn cpu(child: Option<u32>) -> f64 {
    let pid = child.unwrap_or_else(std::process::id);
    let v = Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "time="])
        .output()
        .unwrap();
    String::from_utf8_lossy(&v.stdout)
        .trim()
        .split(':')
        .fold(0., |acc, n| acc * 60. + n.parse::<f64>().unwrap())
}
/// Scale independent rooms, one load loop per room. Native CPU includes
/// the co-resident generator. External CPU covers only the bridge processes.
pub fn run(
    n: usize,
    external: bool,
    workers: usize,
    warm: usize,
    count: usize,
) -> (Value, Vec<u64>) {
    let barrier = AtomicUsize::new(workers);
    let runs: Vec<_> = std::thread::scope(|s| {
        let threads: Vec<_> = (0..workers)
            .map(|_| s.spawn(|| measure(n, external, 1, warm, count, &barrier)))
            .collect();
        threads.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let total = |k: &str| {
        runs.iter()
            .map(|(v, _)| v[k].as_f64().unwrap())
            .sum::<f64>()
    };
    let delivered = total("delivered");
    let seconds = if external {
        total("process_cpu_sec")
    } else {
        total("process_cpu_sec") / workers as f64
    };
    let row = json!({
        "fanout": n,
        "rooms": workers,
        "workers": workers,
        "offered_in_pps": workers*50,
        "mpps": total("mpps"),
        "wire_ipv4_mbps": total("all_legs_ipv4_mbps"),
        "payload_mbps": total("payload_mbps"),
        "delivered": delivered,
        "lost": total("lost"),
        "late_inputs": total("late_inputs"),
        "cpu_scope": if external{"SFU only"}else{"SFU + generator"},
        "cpu_ns_out": (seconds>0.).then_some(seconds*1e9/delivered),
        "per_room": runs.iter().map(|r|&r.0).collect::<Vec<_>>()
    });
    (row, runs.into_iter().flat_map(|r| r.1).collect())
}
pub fn resident(peers: usize, seconds: u64) -> Value {
    use crate::voice::rss;
    let pid = std::process::id();
    let before = rss(pid);
    let mut rooms = Vec::new();
    for _ in 0..peers / 10 {
        rooms.push(Room::new(9, false, 1));
        for r in &mut rooms {
            r.pump(|_, _| {});
        }
    }
    let start = Instant::now();
    let mut samples = vec![];
    while start.elapsed() < Duration::from_secs(seconds) {
        for r in &mut rooms {
            r.pump(|_, _| {});
        }
        if start.elapsed().as_secs() >= samples.len() as u64 {
            samples.push(rss(pid));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    samples.sort_unstable();
    let footprint = Command::new("vmmap")
        .args(["-summary", &pid.to_string()])
        .output()
        .ok()
        .and_then(|v| {
            String::from_utf8_lossy(&v.stdout)
                .lines()
                .find(|l| l.trim_start().starts_with("Physical footprint:"))
                .map(|l| l.trim().to_string())
        });
    drop(rooms);
    json!({"peers":peers,"scope":"idle, handshake complete; includes clients","baseline_kib":before,"median_rss_kib":samples[samples.len()/2],"peak_sampled_kib":samples.last(),"footprint":footprint,"after_leave_kib":rss(pid)})
}

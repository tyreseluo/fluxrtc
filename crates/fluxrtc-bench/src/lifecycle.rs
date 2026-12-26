//! Same loopback HTTP readiness probe for three release binaries. The live
//! fluxrtcd binds ephemeral media ports. B2 measures standalone media processes.
use crate::{adapters::livekit, voice::rss};
use fluxrtc_server::{CreateRoomRequest, FluxServer, ServerConfig};
use serde_json::{json, Value};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream, UdpSocket},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn http(port: u16, method: &str, path: &str, body: &str, token: &str) -> std::io::Result<String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    write!(stream,"{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n{token}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len())?;
    let mut text = String::new();
    stream.read_to_string(&mut text)?;
    assert!(text.starts_with("HTTP/1.1 2"), "HTTP response: {text}");
    Ok(text.split_once("\r\n\r\n").unwrap().1.to_owned())
}
pub fn spawn(engine: &str, workers: usize) -> Value {
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let addr = format!("127.0.0.1:{port}");
    let (mut cmd, health, path, body, token) = match engine {
        "fluxrtc" => {
            let mut cmd = Command::new("target/release/fluxrtcd");
            cmd.args([
                "--listen",
                &addr,
                "--workers",
                &workers.to_string(),
                "--udp-mux-port",
                "0",
                "--ice-tcp-port",
                "0",
                "--stun-turn-port",
                "0",
            ]);
            (
                cmd,
                "/healthz",
                "/api/v1/rooms",
                r#"{"room_id":"flux-bench"}"#,
                String::new(),
            )
        }
        "webrtc-rs" => {
            let mut cmd =
                Command::new("benchmarks/competitors/webrtc-rs-sfu/target/release/webrtc-rs-sfu");
            cmd.env("FLUX_BENCH_HTTP", &addr)
                .env("TOKIO_WORKER_THREADS", workers.to_string());
            (cmd, "/healthz", "/rooms", "", String::new())
        }
        "livekit" => {
            let udp = UdpSocket::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port();
            let mut cmd = Command::new(
                "/tmp/fluxrtc-bench-cache/livekit-1.14.1/livekit/1.14.1/bin/livekit-server",
            );
            cmd.env("GOMAXPROCS",workers.to_string()).args(["--dev","--bind","127.0.0.1","--node-ip","127.0.0.1","--config-body",&format!("port: {port}\nrtc:\n  tcp_port: 0\n  udp_port: {udp}\n  use_external_ip: false\n  enable_loopback_candidate: true\n  ips:\n    includes: [\"127.0.0.0/8\"]")]);
            (
                cmd,
                "/",
                "/twirp/livekit.RoomService/CreateRoom",
                r#"{"name":"flux-bench"}"#,
                format!("Authorization: Bearer {}\r\n", livekit::token("control")),
            )
        }
        _ => unreachable!(),
    };
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let start = Instant::now();
    let mut server = Server(cmd.spawn().unwrap());
    while http(port, "GET", health, "", "").is_err() {
        assert!(
            server.0.try_wait().unwrap().is_none() && start.elapsed() < Duration::from_secs(5),
            "failed HTTP readiness {engine}"
        );
        std::thread::sleep(Duration::from_micros(200));
    }
    let ready = start.elapsed().as_secs_f64() * 1000.;
    let before = rss(server.0.id());
    let rpc = Instant::now();
    let reply = http(port, "POST", path, body, &token).unwrap();
    let elapsed = rpc.elapsed().as_secs_f64() * 1000.;
    let reply: Value = serde_json::from_str(&reply).unwrap();
    let spawn = match engine {
        "fluxrtc" => {
            assert_eq!(reply["room_id"], "flux-bench");
            let s = FluxServer::new(ServerConfig::default());
            let req = CreateRoomRequest {
                room_id: Some("flux-bench".into()),
                passcode: None,
                host_passcode: None,
            };
            let t = Instant::now();
            let _room = s.create_room(req).unwrap();
            Some(t.elapsed().as_secs_f64() * 1e6)
        }
        "livekit" => {
            assert_eq!(reply["name"], "flux-bench");
            None
        }
        _ => Some(reply["spawn_us"].as_f64().unwrap()),
    };
    json!({"workers":workers,"exec_ready_ms":ready,"create_rpc_ms":elapsed,"local_room_spawn_us":spawn,"idle_rss_kib":before,"room_rss_kib":rss(server.0.id())})
}

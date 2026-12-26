use crate::route::Dense;
use serde_json::{json, Value};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    process::{Command, Stdio},
    time::Instant,
};
/// Standalone reference control plane, deliberately separate from real LiveKit RPC.
pub fn server() {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    println!("{}", socket.local_addr().unwrap());
    let mut stream = socket.accept().unwrap().0;
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(3)))
        .unwrap();
    let request = "POST /rooms HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n";
    let mut buf = vec![0; request.len()];
    stream.read_exact(&mut buf).unwrap();
    assert_eq!(buf, request.as_bytes());
    let room = std::hint::black_box(Dense::new(0));
    stream
        .write_all(b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n")
        .unwrap();
    std::hint::black_box(room);
}
pub fn spawn() -> Value {
    let t = Instant::now();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .arg("--ready")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut addr = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut addr)
        .unwrap();
    let ready = t.elapsed();
    let rss = crate::voice::rss(child.id());
    let t = Instant::now();
    let mut stream = TcpStream::connect(addr.trim()).unwrap();
    stream
        .write_all(b"POST /rooms HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n")
        .unwrap();
    let mut response = [0; 12];
    stream.read_exact(&mut response).unwrap();
    assert_eq!(&response, b"HTTP/1.1 201");
    let rpc = t.elapsed();
    assert!(child.wait().unwrap().success());
    let t = Instant::now();
    let room = std::hint::black_box(Dense::new(0));
    let local = t.elapsed();
    std::hint::black_box(room);
    json!({
        "exec_ready_ms": ready.as_secs_f64()*1000.,
        "idle_rss_kib": rss,
        "rpc_ms": rpc.as_secs_f64()*1000.,
        "spawn_us": local.as_secs_f64()*1e6
    })
}

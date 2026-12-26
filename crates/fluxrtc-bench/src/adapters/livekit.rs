//! Local --dev credentials only. The native SDK handles LiveKit-specific signaling.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use hmac::{Hmac, Mac};
use serde_json::json;
use std::{
    process::Command,
    time::{SystemTime, UNIX_EPOCH},
};
pub(crate) fn token(identity: &str) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let claim = json!({
        "iss": "devkey",
        "sub": identity,
        "nbf": now-5,
        "exp": now+300,
        "video": {
            "room": "flux-bench",
            "roomJoin": true,
            "canPublish": true,
            "canSubscribe": true,
            "roomCreate": true
        }
    });
    let data = format!(
        "{}.{}",
        B64.encode(br#"{"alg":"HS256","typ":"JWT"}"#),
        B64.encode(claim.to_string())
    );
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(b"secret").unwrap();
    mac.update(data.as_bytes());
    format!("{data}.{}", B64.encode(mac.finalize().into_bytes()))
}
pub fn run(workers: usize, pulses: usize, fanout: Option<usize>) -> (serde_json::Value, Vec<u64>) {
    let script = if fanout.is_some() {
        "lk_fanout.py"
    } else {
        "lk_echo.py"
    };
    let tokens: Vec<_> = (0..=fanout.unwrap_or(0))
        .map(|i| token(&format!("participant-{i}")))
        .collect();
    let launch = "import sys,runpy; sys.path.insert(0,sys.argv[1]); runpy.run_path(sys.argv[1]+'/'+sys.argv[2],run_name='__main__')";
    let output = Command::new("/tmp/fluxrtc-bench-cache/py/bin/python")
        .args([
            "-I",
            "-B",
            "-c",
            launch,
            concat!(env!("CARGO_MANIFEST_DIR"), "/src/adapters"),
            script,
        ])
        .env("FLUX_TOKENS", json!(tokens).to_string())
        .env("FLUX_PULSES", pulses.to_string())
        .env("GOMAXPROCS", workers.to_string())
        .env("FLUX_WORKER", std::env::current_exe().unwrap())
        .env("PUB_TOKEN", token("publisher"))
        .env("BOT_TOKEN", token("agent"))
        .output()
        .expect("prepare LiveKit with scripts/bench.sh");
    if !output.status.success() {
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        let exception = diagnostic.rsplit("Traceback").next().unwrap_or_default();
        panic!("LiveKit adapter failed: {exception}");
    }
    let mut row: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let hist = row.as_object_mut().unwrap().remove("latencies").unwrap();
    (row, serde_json::from_value(hist).unwrap())
}

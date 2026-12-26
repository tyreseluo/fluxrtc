//! Local --dev credentials only. The native SDK handles LiveKit-specific signaling.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use hmac::{Hmac, Mac};
use serde_json::json;
use std::{
    process::Command,
    time::{SystemTime, UNIX_EPOCH},
};
fn token(identity: &str) -> String {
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
pub fn run(workers: usize, smoke: bool) -> (serde_json::Value, Vec<u64>) {
    let output = Command::new("/tmp/fluxrtc-bench-cache/py/bin/python")
        .arg("-I")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/adapters/lk_echo.py"
        ))
        .env("FLUX_PULSES", if smoke { "5" } else { "231" })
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

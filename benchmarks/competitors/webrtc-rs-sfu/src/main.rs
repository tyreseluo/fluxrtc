//! Local test adapter. One JSON SDP offer per stdin line; stdout carries answers only.
//! First leg publishes, subsequent legs subscribe to the same static track.
#![forbid(unsafe_code)]
use std::{
    io::{self, BufRead, Write},
    sync::Arc,
};
use tokio::sync::Mutex;
use webrtc::{
    api::{
        media_engine::{MediaEngine, MIME_TYPE_OPUS},
        setting_engine::SettingEngine,
        APIBuilder,
    },
    peer_connection::{
        configuration::RTCConfiguration, sdp::session_description::RTCSessionDescription,
    },
    rtp_transceiver::rtp_codec::RTCRtpCodecCapability,
    track::track_local::{track_local_static_rtp::TrackLocalStaticRTP, TrackLocalWriter},
};
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut media = MediaEngine::default();
    media.register_default_codecs()?;
    let mut settings = SettingEngine::default();
    settings.set_include_loopback_candidate(true);
    settings.set_ip_filter(Box::new(|ip| ip.is_loopback()));
    let api = APIBuilder::new()
        .with_media_engine(media)
        .with_setting_engine(settings)
        .build();
    // Lifecycle mode creates the same single static-track room through HTTP.
    let mut request = None;
    if let Ok(addr) = std::env::var("HVOX_BENCH_HTTP") {
        let listener = std::net::TcpListener::bind(addr)?;
        for client in listener.incoming() {
            let mut stream = client?;
            let mut headers = io::BufReader::new(&stream).lines();
            let method = headers.next().unwrap()?;
            for h in headers {
                if h?.is_empty() {
                    break;
                }
            }
            if method.starts_with("POST /rooms ") {
                request = Some(stream);
                break;
            }
            stream.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK",
            )?;
        }
    }
    let started = std::time::Instant::now();
    let track = Arc::new(TrackLocalStaticRTP::new(
        RTCRtpCodecCapability {
            mime_type: MIME_TYPE_OPUS.into(),
            clock_rate: 48000,
            channels: 2,
            ..Default::default()
        },
        "audio".into(),
        "hvox".into(),
    ));
    let shared = Arc::new(Mutex::new(track.clone()));
    let mut peers = Vec::new();
    if let Some(mut stream) = request {
        let body = serde_json::json!({"spawn_us":started.elapsed().as_secs_f64()*1e6}).to_string();
        write!(
            stream,
            "HTTP/1.1 201 Created\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )?;
    }
    println!("ready");
    for line in io::stdin().lock().lines() {
        let offer: String = serde_json::from_str(&line?)?;
        let pc = api.new_peer_connection(RTCConfiguration::default()).await?;
        if peers.is_empty() {
            let shared = shared.clone();
            pc.on_track(Box::new(move |remote, _, _| {
                let shared = shared.clone();
                Box::pin(async move {
                    while let Ok((packet, _)) = remote.read_rtp().await {
                        if let Err(e) = shared.lock().await.write_rtp(&packet).await {
                            eprintln!("forward: {e}");
                        }
                    }
                })
            }));
        } else {
            let sender = pc.add_track(track.clone()).await?;
            tokio::spawn(async move { while sender.read_rtcp().await.is_ok() {} });
        }
        pc.set_remote_description(RTCSessionDescription::offer(offer)?)
            .await?;
        let answer = pc.create_answer(None).await?;
        let mut done = pc.gathering_complete_promise().await;
        pc.set_local_description(answer).await?;
        done.recv().await;
        println!(
            "{}",
            serde_json::to_string(&pc.local_description().await.unwrap().sdp)?
        );
        io::stdout().flush()?;
        peers.push(pc);
    }
    for pc in peers {
        pc.close().await?;
    }
    Ok(())
}

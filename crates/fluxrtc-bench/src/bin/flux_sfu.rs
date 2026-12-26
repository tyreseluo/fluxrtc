//! One room per process, signaling over private pipes. All routes and UDP
//! forward calls run on the room's production Mux shard.
#![forbid(unsafe_code)]
use fluxrtc_bench::route::{options, NoTap};
use fluxrtc_core::Router;
use fluxrtc_proto::*;
use fluxrtc_transport::{Mux, PeerEvent};
use std::{
    io::{self, BufRead, Write},
    sync::{Arc, Mutex},
    time::Instant,
};
use str0m::media::Mid;

#[tokio::main]
async fn main() -> io::Result<()> {
    let count = std::env::var("TOKIO_WORKER_THREADS")
        .unwrap()
        .parse()
        .unwrap();
    let mut router = Router::new();
    let room = router.create_room("bench", RoomEpoch(1)).unwrap();
    let owner = router
        .add_peer(room, "pub", None, EntityKind::Human)
        .unwrap();
    let track = router
        .publish_public(owner, "audio", MediaKind::Audio, CodecKind::Opus, &[])
        .unwrap();
    let epoch = router.scope(track).unwrap().1;
    let router = Arc::new(Mutex::new(router));
    let origin = Instant::now();
    let mux = Mux::bind_with("127.0.0.1:0".parse().unwrap(), count, |_| {
        let state = router.clone();
        move |shard, r, key, event| {
            let PeerEvent::Media(p) = event else { return };
            if r != room || key != owner || p.codec != CodecKind::Opus {
                return;
            }
            let packet = IngressPacketRef {
                room,
                publisher: key,
                track,
                scope: &VoiceScope::Public,
                scope_epoch: epoch,
                kind: MediaKind::Audio,
                codec: p.codec,
                layer: None,
                header: p.header,
                video_meta: None,
                payload: &p.payload,
                arrival: Tick(p.arrival.saturating_duration_since(origin).as_micros() as u64),
            };
            state
                .lock()
                .unwrap()
                .route(&packet, &mut shard.fanout(&p.payload), &mut NoTap);
        }
    })
    .await?;
    println!("ready");
    for (index, line) in io::stdin().lock().lines().enumerate() {
        let sdp: String = serde_json::from_str(&line?)?;
        let mid = Mid::from(
            sdp.lines()
                .find_map(|l| l.strip_prefix("a=mid:"))
                .expect("audio MID"),
        );
        let state = router.clone();
        let answer = mux
            .call(room, move |shard| {
                let mut router = state.lock().unwrap();
                let key = if index == 0 {
                    owner
                } else {
                    router
                        .add_peer(room, &format!("sub-{index}"), None, EntityKind::Human)
                        .unwrap()
                };
                shard.join(room, key, false)?;
                let result = shard.with_peer(key, |p| {
                    let answer = p.answer(&sdp)?;
                    if key != owner {
                        // A new subscriber has exactly one output. Discover the negotiation
                        // through a provisional binding, then install the actual Router key.
                        let probe = DownlinkKey::new(key, 0, 1);
                        let b = p.bind(probe, mid, None, CodecKind::Opus, epoch)?;
                        let link = router
                            .subscribe(
                                track,
                                key,
                                options(b.pt, b.ssrc),
                                Tick::ZERO,
                                &mut Vec::new(),
                            )
                            .map_err(|e| io::Error::other(format!("{e:?}")))?;
                        if link != probe {
                            p.unbind(probe);
                            p.bind(link, mid, None, CodecKind::Opus, epoch)?;
                        }
                    }
                    Ok(answer)
                });
                if result.is_err() {
                    shard.leave(key)?;
                    router.remove_peer(key, &mut Vec::new()).unwrap();
                }
                result
            })
            .await??;
        println!("{}", serde_json::to_string(&answer)?);
        io::stdout().flush()?;
    }
    Ok(())
}

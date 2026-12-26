//! One room per process, signaling over private pipes. All routes and UDP
//! forward calls run on the room's production Mux shard.
#![forbid(unsafe_code)]
use crossbeam_queue::ArrayQueue;
use fluxrtc_bench::route::{options, NoTap};
use fluxrtc_core::Router;
use fluxrtc_proto::*;
use fluxrtc_transport::{Mux, PeerEvent};
use std::{io, sync::Arc, time::Instant};
use str0m::media::Mid;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

// The two Mux entry points execute serially on one shard task, which may
// migrate between worker threads. Transfer exclusive ownership through a
// preallocated single slot. No waiting, thread affinity or shared mutation.
struct ShardState(ArrayQueue<Box<Router>>);
impl ShardState {
    fn new(router: Router) -> Self {
        let slot = ArrayQueue::new(1);
        assert!(slot.push(Box::new(router)).is_ok());
        Self(slot)
    }
    fn with<T>(&self, f: impl FnOnce(&mut Router) -> T) -> T {
        let mut router = self.0.pop().expect("overlapping shard operations");
        let result = f(&mut router);
        assert!(self.0.push(router).is_ok());
        result
    }
}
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
    let router = Arc::new(ShardState::new(router));
    let origin = Instant::now();
    let mux = Mux::bind_with("127.0.0.1:0".parse().unwrap(), count, |index| {
        let state = (index == room.index() % count).then(|| router.clone());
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
                .as_ref()
                .expect("owning shard")
                .with(|router| router.route(&packet, &mut shard.fanout(&p.payload), &mut NoTap));
        }
    })
    .await?;
    let mut input = tokio::io::BufReader::new(tokio::io::stdin()).lines();
    let mut output = tokio::io::stdout();
    output.write_all(b"ready\n").await?;
    output.flush().await?;
    let mut index = 0;
    while let Some(line) = input.next_line().await? {
        let sdp: String = serde_json::from_str(&line)?;
        let mid = Mid::from(
            sdp.lines()
                .find_map(|l| l.strip_prefix("a=mid:"))
                .expect("audio MID"),
        );
        let state = router.clone();
        let answer = mux
            .call(room, move |shard| {
                state.with(|router| {
                    let key = if index == 0 {
                        owner
                    } else {
                        router
                            .add_peer(room, &format!("sub-{index}"), None, EntityKind::Human)
                            .unwrap()
                    };
                    if let Err(error) = shard.join(room, key, false) {
                        router.remove_peer(key, &mut Vec::new()).unwrap();
                        return Err(error);
                    }
                    let result = shard.with_peer(key, |p| {
                        let answer = p.answer(&sdp)?;
                        if key != owner {
                            let b = p.preview_binding_for(mid, None, CodecKind::Opus)?;
                            let link = router
                                .subscribe(
                                    track,
                                    key,
                                    options(b.pt, b.ssrc),
                                    Tick::ZERO,
                                    &mut Vec::new(),
                                )
                                .map_err(|e| io::Error::other(format!("{e:?}")))?;
                            p.bind(link, mid, None, CodecKind::Opus, epoch)?;
                        }
                        Ok(answer)
                    });
                    if result.is_err() {
                        shard.leave(key)?;
                        router.remove_peer(key, &mut Vec::new()).unwrap();
                    }
                    result
                })
            })
            .await??;
        let mut bytes = serde_json::to_vec(&answer)?;
        bytes.push(b'\n');
        output.write_all(&bytes).await?;
        output.flush().await?;
        index += 1;
    }
    Ok(())
}

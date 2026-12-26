//! One Router per Mux shard. Both control closures and packet callbacks run on
//! that shard's task. Media never locks or calls the signaling room.
mod agent;
mod media;
mod replay;
mod sdp;
mod video;
use crate::{Error, FluxServer, MediaBackend, MediaEffect, Result, ServerConfig};
pub use agent::TapStats;
use fluxrtc_core::Router;
use fluxrtc_proto::*;
use fluxrtc_transport::{turn::TurnService, Mux, MuxConfig, PeerEvent, Shard};
use media::RoomMedia;
use std::{
    collections::HashMap,
    io,
    sync::{
        atomic::{AtomicU32, Ordering},
        mpsc, Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::runtime::{Builder, Runtime};

#[derive(Clone, Copy)]
struct Clock {
    origin: Instant,
    base: u64,
}
impl Clock {
    fn now(self) -> Tick {
        Tick(self.base + self.origin.elapsed().as_micros() as u64)
    }
}

struct Engine {
    router: Router,
    rooms: HashMap<RoomKey, RoomMedia>,
    clock: Clock,
}
impl Engine {
    fn media(&mut self, shard: &mut Shard, room: RoomKey, peer: PeerKey, event: PeerEvent) {
        if let Some(state) = self.rooms.get_mut(&room) {
            state.event(&mut self.router, shard, peer, event, self.clock);
        }
    }
    fn tick(&mut self, shard: &mut Shard) {
        let now = self.clock.now();
        let mut effects = Vec::new();
        self.router.drain_keyframe_requests(now, &mut effects);
        for room in self.rooms.values_mut() {
            room.maintain(&mut self.router, shard, now, &effects);
        }
    }
}

// The synchronous control facade needs an independent executor, including
// when an embedder runs Axum on a current-thread runtime.
struct Driver {
    runtime: Option<Runtime>,
    engines: Vec<Arc<Mutex<Engine>>>,
    mux: Arc<Mux>,
    turn: TurnService,
    next: AtomicU32,
}
impl Drop for Driver {
    fn drop(&mut self) {
        if let Some(rt) = self.runtime.take() {
            rt.shutdown_background();
        }
    }
}

impl FluxServer {
    /// Bind media first. The caller serves the returned router on config.listen.
    /// Wildcard listeners advertise every configured concrete IP on both ICE ports.
    pub async fn bind_live(mut config: ServerConfig) -> io::Result<FluxServer<LiveSfuBackend>> {
        let mux_config = MuxConfig {
            advertised_ips: std::mem::take(&mut config.advertised_ips),
            udp_port: config.udp_mux_port,
            tcp_port: config.ice_tcp_port,
            shards: config.workers.get(),
        };
        let count = config.workers.get();
        if count > 256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Mux supports at most 256 shards",
            ));
        }
        let secret = config.turn_secret.clone();
        let turn_port = config.stun_turn_port;
        let clock = Clock {
            base: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_micros() as u64,
            origin: Instant::now(),
        };
        let driver = tokio::task::spawn_blocking(move || -> io::Result<_> {
            let runtime = Builder::new_multi_thread()
                .worker_threads(count)
                .thread_name("flux-media")
                .enable_all()
                .build()?;
            let mut engines = Vec::new();
            let mux = Arc::new(runtime.block_on(Mux::bind_config_with(mux_config, |_| {
                let state = Arc::new(Mutex::new(Engine {
                    router: Router::new(),
                    rooms: HashMap::new(),
                    clock,
                }));
                engines.push(state.clone());
                move |shard: &mut Shard, r, k, e| {
                    state.lock().expect("media shard").media(shard, r, k, e)
                }
            }))?);
            let turn = runtime.block_on(mux.turn(turn_port, secret))?;
            for (index, state) in engines.iter().enumerate() {
                let weak = Arc::downgrade(&mux);
                let state = state.clone();
                runtime.spawn(async move {
                    let mut timer = tokio::time::interval(Duration::from_millis(50));
                    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    loop {
                        timer.tick().await;
                        let Some(mux) = weak.upgrade() else { break };
                        let engine = state.clone();
                        if mux
                            .call(RoomKey::new(index as u32, 1), move |s| {
                                engine.lock().expect("media shard").tick(s)
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                });
            }
            Ok(Arc::new(Driver {
                runtime: Some(runtime),
                engines,
                mux,
                turn,
                next: AtomicU32::new(0),
            }))
        })
        .await??;
        config.advertised_ips = driver.mux.advertised_ips().to_vec();
        config.udp_mux_port = driver.mux.udp_port();
        config.ice_tcp_port = driver.mux.tcp_port();
        config.stun_turn_port = driver.turn.port();
        let mut server = FluxServer::with_backend(config, move |id, epoch| LiveSfuBackend {
            driver: driver.clone(),
            room: RoomKey::new(driver.next.fetch_add(1, Ordering::Relaxed), 1),
            id: id.into(),
            epoch,
            feedback: Default::default(),
        });
        let inner = Arc::get_mut(&mut server.0).expect("new server");
        inner.started = clock.origin;
        inner.base_us = clock.base;
        Ok(server)
    }
}

type Feedback = Arc<Mutex<Vec<MediaEffect>>>;
pub struct LiveSfuBackend {
    driver: Arc<Driver>,
    room: RoomKey,
    id: String,
    epoch: RoomEpoch,
    feedback: Feedback,
}
impl LiveSfuBackend {
    // The caller cannot send an activation ACK until Mux::call has returned
    // the actual worker result. No task on the media runtime waits on the caller.
    fn command<T: Send + 'static>(
        &self,
        op: impl FnOnce(&mut Engine, &mut Shard, RoomKey) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let mux = self.driver.mux.clone();
        let key = self.room;
        let engine = self.driver.engines[mux.shard_for(key)].clone();
        let (tx, rx) = mpsc::sync_channel(1);
        self.driver
            .runtime
            .as_ref()
            .ok_or(Error::Busy)?
            .spawn(async move {
                let result = mux
                    .call(key, move |shard| {
                        op(&mut engine.lock().expect("media shard"), shard, key)
                    })
                    .await
                    .unwrap_or(Err(Error::Busy));
                let _ = tx.send(result);
            });
        rx.recv().unwrap_or(Err(Error::Busy))
    }
    fn run<T: Send + 'static>(
        &self,
        op: impl FnOnce(&mut RoomMedia, &mut Router, &mut Shard, Clock) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.command(move |engine, shard, key| {
            let room = engine
                .rooms
                .get_mut(&key)
                .ok_or(Error::Missing("media_room_missing"))?;
            op(room, &mut engine.router, shard, engine.clock)
        })
    }
    /// Trusted host API. Only subscribe after consent from this source.
    pub fn set_room_agent_consent(&self, source: &str, agent: &str, allowed: bool) -> Result<()> {
        let pair = (source.into(), agent.into());
        self.run(move |room, router, _, _| room.room_agent_consent(router, pair, allowed))
    }
    pub fn room_agent_stats(&self, source: &str, agent: &str) -> Result<TapStats> {
        let pair = (source.into(), agent.into());
        self.run(move |room, _, _, _| room.room_agent_stats(&pair))
    }
    pub fn tap_stats(&self, owner: &str, agent: &str) -> Result<TapStats> {
        let key = (owner.to_owned(), agent.to_owned());
        self.run(move |room, _, _, _| room.stats(&key))
    }
}
impl MediaBackend for LiveSfuBackend {
    fn joined(&mut self, p: &ParticipantSummary) -> Result<()> {
        let (id, epoch, feedback, peer) = (
            self.id.clone(),
            self.epoch,
            self.feedback.clone(),
            p.peer_id.clone(),
        );
        self.command(move |engine, shard, key| {
            if let std::collections::hash_map::Entry::Vacant(entry) = engine.rooms.entry(key) {
                let local = engine
                    .router
                    .create_room(&id, epoch)
                    .map_err(|_| Error::Busy)?;
                entry.insert(RoomMedia::new(id, key, local, feedback, engine.clock));
            }
            engine
                .rooms
                .get_mut(&key)
                .unwrap()
                .join(&mut engine.router, shard, peer)
        })
    }
    fn left(&mut self, id: &str) {
        let id = id.to_owned();
        let _ = self.run(move |room, router, s, _| {
            room.leave(router, s, &id);
            Ok(())
        });
    }
    fn reserve_private_mid(&mut self, id: &str, mid: &str) -> Result<()> {
        let (id, mid) = (id.to_owned(), mid.to_owned());
        self.run(move |room, _, _, _| room.reserve(&id, mid))
    }
    fn companions_changed(&mut self, _: &ParticipantSummary) {}
    fn lease(
        &mut self,
        owner: &str,
        agent: &str,
        generation: u64,
        until: Option<u64>,
    ) -> Result<()> {
        let pair = (owner.into(), agent.into());
        self.run(move |room, router, _, clock| {
            room.lease(router, pair, generation, until, clock.now())
        })
    }
    fn signal(&mut self, id: &str, message: FluxClientMsg) -> Result<Vec<MediaEffect>> {
        let id = id.to_owned();
        self.run(move |room, router, s, _| room.signal(router, s, id, message))
    }
    fn activate(&mut self, grant: VerifiedWhisperGrant, generations: &[u64]) -> Result<()> {
        let generations = generations.to_vec();
        self.run(move |room, router, _, clock| room.activate(router, grant, &generations, clock))
    }
    fn revoke(&mut self, id: &str, epoch: ScopeEpoch) {
        let id = id.to_owned();
        let _ = self.run(move |room, router, _, now| {
            room.revoke(router, &id, epoch, now.now());
            Ok(())
        });
    }
    fn feedback(&mut self) -> Vec<MediaEffect> {
        std::mem::take(&mut *self.feedback.lock().expect("feedback"))
    }
    fn proposed(&mut self, _: &ActionProposal) {}
    fn finalized(&mut self, _: &ActionProposal, _: &ActionReceipt) {}
}
impl Drop for LiveSfuBackend {
    fn drop(&mut self) {
        let _ = self.command(|engine, shard, key| {
            if let Some(room) = engine.rooms.remove(&key) {
                room.shutdown(&mut engine.router, shard);
            }
            Ok(())
        });
    }
}

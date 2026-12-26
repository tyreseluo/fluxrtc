use crate::{rooms::Room, Error, FluxRoomHandle, FluxServer, MediaBackend, Result};
use axum::extract::ws::{Message, WebSocket};
use fluxrtc_proto::{
    sanitize_companions, FluxClientMsg as Client, FluxServerMsg as Event, WhisperGrantSigner,
    PROTOCOL_VERSION,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{interval, timeout, Duration},
};

fn error(e: Error) -> Event {
    Event::Error {
        code: e.code().into(),
        message: e.to_string(),
    }
}
fn parse(text: &str) -> Result<Client> {
    serde_json::from_str(text).map_err(|_| Error::Invalid("invalid_message"))
}

impl<B: MediaBackend> Room<B> {
    fn message(
        &mut self,
        id: &str,
        msg: Client,
        signer: &WhisperGrantSigner,
        now: u64,
    ) -> Result<()> {
        self.peer(id)?;
        match msg {
            Client::Auth { .. } => Err(Error::Invalid("already_authenticated")),
            Client::Ping { client_ts_us } => self.peer(id)?.send(Event::Pong {
                client_ts_us,
                server_ts_us: now,
            }),
            Client::UpdateCompanions { companions } => {
                let companions = sanitize_companions(&companions);
                let p = self
                    .peers
                    .get_mut(id)
                    .ok_or(Error::Missing("peer_missing"))?;
                if p.summary.companions != companions {
                    let companion_count = companions.len();
                    p.summary.companion_count = companion_count;
                    p.summary.companions = companions.clone();
                    self.expire_scopes(now);
                    self.expire_actions(now);
                    self.backend.companions_changed(&self.peers[id].summary);
                    self.broadcast(Event::CompanionsUpdated {
                        peer_id: id.into(),
                        companion_count,
                        companions,
                    });
                }
                Ok(())
            }
            Client::RequestWhisperGrant {
                dedicated_mid,
                target_agent_ids,
                ttl_ms,
            } => self.request(id, dedicated_mid, target_agent_ids, ttl_ms, signer, now),
            Client::ActivateWhisperTrack {
                dedicated_mid,
                grant,
            } => self.activate(id, &dedicated_mid, &grant, signer, now),
            Client::RevokeWhisperScope { scope_epoch } => self.revoke_epoch(id, scope_epoch),
            Client::DecideActionProposal { decision } => self.decide(id, decision),
            Client::SdpOffer { .. }
            | Client::SdpAnswer { .. }
            | Client::IceCandidate { .. }
            | Client::SetSubscription { .. }
            | Client::CancelAgentTurn { .. } => {
                if let Client::SdpOffer { sdp } | Client::SdpAnswer { sdp } = &msg {
                    self.register_sdp(id, sdp)?;
                }
                for effect in self.backend.signal(id, msg)? {
                    self.emit(effect)?;
                }
                Ok(())
            }
        }
    }
}

struct Connection<B: MediaBackend> {
    handle: FluxRoomHandle<B>,
    peer: String,
    events: mpsc::Receiver<Event>,
    closed: oneshot::Receiver<()>,
}
impl<B: MediaBackend> Drop for Connection<B> {
    fn drop(&mut self) {
        let _ = self.handle.access(|r, _| {
            r.disconnect(&self.peer);
            Ok(())
        });
    }
}

fn authenticate<B: MediaBackend>(server: &FluxServer<B>, text: &str) -> Result<Connection<B>> {
    let Client::Auth {
        protocol_version,
        session_ticket,
    } = parse(text)?
    else {
        return Err(Error::Forbidden("auth_required"));
    };
    if protocol_version != PROTOCOL_VERSION {
        return Err(Error::Invalid("protocol_version"));
    }
    let invalid = Error::Forbidden("invalid_session");
    let (id, rest) = session_ticket.split_once('.').ok_or(invalid)?;
    let (peer, tag) = rest.split_once('.').ok_or(invalid)?;
    let handle = server.room(id).map_err(|_| invalid)?;
    let (tx, events) = mpsc::channel(64);
    let (close, closed) = oneshot::channel();
    handle.access(|r, _| r.connect(peer, tag, tx, close))?;
    Ok(Connection {
        handle,
        peer: peer.into(),
        events,
        closed,
    })
}

async fn send(socket: &mut WebSocket, event: Event) -> bool {
    let Ok(json) = serde_json::to_string(&event) else {
        return false;
    };
    matches!(
        timeout(
            Duration::from_secs(5),
            socket.send(Message::Text(json.into()))
        )
        .await,
        Ok(Ok(()))
    )
}

pub(crate) async fn serve<B: MediaBackend>(server: FluxServer<B>, mut socket: WebSocket) {
    let auth = match timeout(server.0.config.auth_timeout, socket.recv()).await {
        Ok(Some(Ok(Message::Text(text)))) => authenticate(&server, &text),
        _ => Err(Error::Forbidden("auth_required")),
    };
    let mut conn = match auth {
        Ok(c) => c,
        Err(e) => {
            send(&mut socket, error(e)).await;
            return;
        }
    };
    let mut timer = interval(Duration::from_millis(250));
    loop {
        tokio::select! {
            biased;
            _ = &mut conn.closed => break,
            _ = timer.tick() => {
                if conn.handle.access(|_, _| Ok(())).is_err() {
                    break;
                }
            }
            event = conn.events.recv() => {
                let Some(event) = event else { break };
                if !send(&mut socket, event).await {
                    break;
                }
            }
            incoming = socket.recv() => {
                let data = match incoming {
                    Some(Ok(Message::Text(text))) => parse(&text),
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                    _ => break,
                };
                let result = conn.handle.access(|room, now| {
                    let reply = data.and_then(|msg| room.message(&conn.peer, msg, &server.0.signer, now));
                    if let Err(e) = reply {
                        room.peer(&conn.peer)?.send(error(e))?;
                    }
                    Ok(())
                });
                if result.is_err() {
                    break;
                }
            }
        }
    }
}

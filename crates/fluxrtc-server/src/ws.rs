use crate::{
    rooms::{Outbound, Room},
    Error, FluxRoomHandle, FluxServer, MediaBackend, Result,
};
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
    fn flush_feedback(&mut self, now: u64) {
        for effect in self.backend.feedback() {
            // A closed destination must not suppress another peer's offer.
            let _ = self.emit(effect, now);
        }
    }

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
            Client::UpdateMediaState {
                audio_muted,
                video_muted,
                screen_sharing,
                presentation_mids,
            } => {
                if presentation_mids.len() > crate::mids::MAX_MIDS
                    || presentation_mids
                        .iter()
                        .any(|mid| !crate::mids::valid_mid(mid))
                {
                    return Err(Error::Invalid("invalid_mid"));
                }
                for effect in self.backend.signal(
                    id,
                    Client::UpdateMediaState {
                        audio_muted,
                        video_muted,
                        screen_sharing,
                        presentation_mids,
                    },
                )? {
                    self.emit(effect, now)?;
                }
                let p = &mut self.peer(id)?.summary;
                p.audio_muted = audio_muted;
                p.video_muted = video_muted;
                p.screen_sharing = screen_sharing;
                self.broadcast(Event::PeerMediaUpdated {
                    peer_id: id.to_owned(),
                    audio_muted,
                    video_muted,
                    screen_sharing,
                });
                Ok(())
            }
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
            Client::RequestWhisperGrant { .. } => self.request(id, msg, signer, now),
            Client::ActivateWhisperTrack {
                request_id,
                dedicated_mid,
                grant,
            } => self.activate(id, request_id, &dedicated_mid, &grant, signer, now),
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
                    self.emit(effect, now)?;
                }
                Ok(())
            }
        }
    }
}

struct Connection<B: MediaBackend> {
    handle: FluxRoomHandle<B>,
    peer: String,
    events: mpsc::Receiver<Outbound>,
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

impl<B: MediaBackend> Connection<B> {
    fn prepare(&self, frame: Outbound) -> Option<Message> {
        match frame {
            Outbound::Broadcast(json) => Some(Message::Text(json.as_ref().into())),
            Outbound::Direct(event) => {
                let text = Message::Text(serde_json::to_string(&event).ok()?.into());
                // Check after serialization and immediately before handing the
                // frame to the socket. A revoke can overtake a queued reply.
                if let Event::AgentEarPieceText {
                    agent_id,
                    scope_epoch,
                    ..
                } = event.as_ref()
                {
                    self.handle
                        .access(|room, now| {
                            room.peer(&self.peer)?
                                .authorize_earpiece(agent_id, *scope_epoch, now)
                        })
                        .ok()?;
                }
                Some(text)
            }
        }
    }
}

async fn send(socket: &mut WebSocket, message: Message) -> bool {
    matches!(
        timeout(Duration::from_secs(5), socket.send(message)).await,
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
            if let Ok(json) = serde_json::to_string(&error(e)) {
                send(&mut socket, Message::Text(json.into())).await;
            }
            return;
        }
    };
    let mut timer = interval(Duration::from_millis(250));
    loop {
        tokio::select! {
            biased;
            _ = &mut conn.closed => break,
            _ = timer.tick() => {
                if conn.handle.access(|room, now| {
                    room.flush_feedback(now);
                    Ok(())
                }).is_err() {
                    break;
                }
            }
            event = conn.events.recv() => {
                let Some(event) = event else { break };
                let Some(message) = conn.prepare(event) else { continue };
                if !send(&mut socket, message).await {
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
                    // Deliver any mappings and next offer after the synchronous
                    // answer, before another inbound negotiation can overtake it.
                    room.flush_feedback(now);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{InMemorySignalingMediaBackend, ServerConfig};
    use fluxrtc_proto::JoinRoomRequest;
    use std::sync::Arc;

    fn connected(server: &FluxServer) -> Connection<InMemorySignalingMediaBackend> {
        let j = server
            .room("shared")
            .unwrap()
            .join(JoinRoomRequest {
                protocol_version: PROTOCOL_VERSION,
                display_name: "Alice".into(),
                passcode: None,
                resume_ticket: None,
                companions: vec![],
            })
            .unwrap();
        let auth = Client::Auth {
            protocol_version: PROTOCOL_VERSION,
            session_ticket: j.session_ticket,
        };
        let mut conn = authenticate(server, &serde_json::to_string(&auth).unwrap()).unwrap();
        assert!(matches!(conn.events.try_recv(), Ok(Outbound::Direct(_))));
        conn
    }

    #[test]
    fn recipients_share_one_serialized_roster_frame() {
        let server = FluxServer::new(ServerConfig::default());
        server
            .create_room(crate::CreateRoomRequest {
                room_id: Some("shared".into()),
                ..Default::default()
            })
            .unwrap();
        let mut a = connected(&server);
        let mut b = connected(&server);
        a.events.try_recv().unwrap();
        let c = connected(&server);
        let (Outbound::Broadcast(x), Outbound::Broadcast(y)) =
            (a.events.try_recv().unwrap(), b.events.try_recv().unwrap())
        else {
            panic!("expected shared frames");
        };
        assert!(Arc::ptr_eq(&x, &y));
        let Event::PeerJoined { participant } = serde_json::from_str(&x).unwrap() else {
            panic!("expected peer_joined");
        };
        assert_eq!(participant.peer_id, c.peer);
    }
}

#![forbid(unsafe_code)]
use fluxrtc_server::{fluxrtc_proto::*, FluxRoomHandle, FluxServer, ServerConfig};
use futures_util::{SinkExt, StreamExt};
use reqwest::{Client, Response};
use serde_json::{json, Value};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{timeout, Duration},
};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const PATH: &str = "/api/v1/rooms/demo";
const JOIN: &str = "/api/v1/rooms/demo/join";
const PROPOSE: &str = "/api/v1/rooms/demo/proposals";
const RESUME_KEY: &str = "test-key-for-bound-resume-tickets";

struct App {
    server: FluxServer,
    client: Client,
    base: String,
    task: JoinHandle<()>,
}
impl Drop for App {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl App {
    async fn start() -> Self {
        // The workspace enables reqwest's no-provider rustls feature. Other
        // test threads may already have installed the same default.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listen = listener.local_addr().unwrap();
        let server = FluxServer::new(ServerConfig {
            listen,
            resume_secret: RESUME_KEY.into(),
            auth_timeout: Duration::from_millis(500),
            ..Default::default()
        });
        let router = server.router();
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let app = Self {
            server,
            client: Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap(),
            base: format!("http://{listen}"),
            task,
        };
        app.create().await;
        app
    }
    async fn create(&self) {
        let r = self
            .post(
                "/api/v1/rooms",
                json!({"room_id":"demo","passcode":"123456","host_passcode":"owner-key"}),
            )
            .await;
        assert_eq!(r.status(), 200);
        assert_eq!(r.json::<Value>().await.unwrap()["participant_count"], 0);
    }
    fn room(&self) -> FluxRoomHandle {
        self.server.room("demo").unwrap()
    }
    async fn get(&self, path: &str) -> Value {
        self.client
            .get(format!("{}{path}", self.base))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }
    async fn post(&self, path: &str, body: Value) -> Response {
        self.client
            .post(format!("{}{path}", self.base))
            .json(&body)
            .send()
            .await
            .unwrap()
    }
    async fn join(&self) -> JoinRoomResponse {
        self.post(
            JOIN,
            json!({"protocol_version":1,"display_name":"Alice","passcode":"123456","companions":[
                {"agent_id":" bot ","display_name":" Siri\n","active":true},
                {"agent_id":"bot","display_name":"Duplicate","active":false},
                {"agent_id":"","display_name":"Blank","active":true}
            ]}),
        )
        .await
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
    }
    async fn resume(&self, j: &JoinRoomResponse) -> Response {
        self.post(
            JOIN,
            json!({"display_name":"Renamed","resume_ticket":j.resume_ticket}),
        )
        .await
    }
    async fn connect(&self) -> (String, Socket) {
        let j = self.join().await;
        let (ws, _) = auth(&j).await;
        self.room()
            .register_companion_lease(&j.peer_id, "bot", 1, self.server.now_us() + 180_000_000)
            .unwrap();
        (j.peer_id, ws)
    }
    fn proposal(&self, owner: &str) -> ActionProposal {
        ActionProposal {
            proposal_id: "task".into(),
            room_id: "demo".into(),
            owner_peer_id: owner.into(),
            agent_id: "bot".into(),
            version: 3,
            title: "Review".into(),
            summary: "Check action".into(),
            action_kind: "draft".into(),
            payload_json: "{}".into(),
            payload_sha256: ActionProposal::compute_payload_sha256("{}"),
            expires_at_us: self.server.now_us() + 60_000_000,
            status: ActionProposalStatus::Pending,
        }
    }
}
async fn send(ws: &mut Socket, v: Value) {
    ws.send(Message::Text(v.to_string().into())).await.unwrap();
}
async fn recv(ws: &mut Socket, kind: &str) -> Value {
    let data = timeout(Duration::from_secs(3), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let msg: Value = serde_json::from_str(data.to_text().unwrap()).unwrap();
    assert_eq!(msg["type"], kind, "{msg}");
    msg
}
async fn auth(j: &JoinRoomResponse) -> (Socket, Value) {
    let mut ws = raw(j).await;
    let welcome = recv(&mut ws, "welcome").await;
    assert_eq!(welcome["self_peer_id"], j.peer_id);
    (ws, welcome)
}
async fn raw(j: &JoinRoomResponse) -> Socket {
    let (mut ws, _) = connect_async(&j.ws_url).await.unwrap();
    send(
        &mut ws,
        json!({"type":"auth","protocol_version":1,"session_ticket":j.session_ticket}),
    )
    .await;
    ws
}
async fn barrier(ws: &mut Socket) {
    send(ws, json!({"type":"ping","client_ts_us":42})).await;
    assert_eq!(recv(ws, "pong").await["client_ts_us"], 42);
}
async fn request(ws: &mut Socket, mid: &str) {
    send(ws,json!({"type":"request_whisper_grant","dedicated_mid":mid,"target_agent_ids":["bot"],"ttl_ms":120000})).await;
}
async fn issue(ws: &mut Socket) -> Value {
    request(ws, "private").await;
    recv(ws, "whisper_grant_issued").await
}
async fn send_activate(ws: &mut Socket, g: &Value) {
    send(
        ws,
        json!({
            "type": "activate_whisper_track",
            "request_id": g["request_id"],
            "dedicated_mid": g["dedicated_mid"],
            "grant": g["grant"]
        }),
    )
    .await;
}
async fn activate(ws: &mut Socket, g: &Value) {
    send_activate(ws, g).await;
    let ack = recv(ws, "whisper_track_activated").await;
    assert_eq!(ack["request_id"], g["request_id"]);
    assert_eq!(ack["dedicated_mid"], g["dedicated_mid"]);
    assert_eq!(ack["scope_epoch"], g["scope_epoch"]);
}
fn decision(p: &ActionProposal) -> Value {
    json!({"type":"decide_action_proposal","decision":{"room_id":p.room_id,"proposal_id":p.proposal_id,
    "expected_version":p.version,"expected_payload_sha256":p.payload_sha256,"approver_peer_id":p.owner_peer_id,
    "decided_at_us":p.expires_at_us-1,"approved":true}})
}

#[tokio::test]
async fn room_creation_inspection_and_health_are_redacted() {
    let app = App::start().await;
    assert_eq!(app.get("/healthz").await["ok"], true);
    let info = app.get(PATH).await;
    assert_eq!(info["has_passcode"], true);
    assert_eq!(info["has_host_passcode"], true);
    assert!(!info.to_string().contains("123456") && !info.to_string().contains("owner-key"));
    assert_eq!(
        app.post("/api/v1/rooms", json!({"room_id":"demo"}))
            .await
            .status(),
        409
    );
    assert_eq!(
        app.post("/api/v1/rooms", json!({"room_id":"bad.room"}))
            .await
            .status(),
        400
    );
}
#[tokio::test]
async fn protocol_and_passcode_required() {
    let app = App::start().await;
    for pin in ["bad", "owner-key", ""] {
        assert_eq!(
            app.post(JOIN, json!({"display_name":"A","passcode":pin}))
                .await
                .status(),
            403
        );
    }
    assert_eq!(
        app.post(
            JOIN,
            json!({"display_name":"A","protocol_version":99,"passcode":"123456"})
        )
        .await
        .status(),
        400
    );
    let j = app.join().await;
    assert_eq!(j.protocol_version, PROTOCOL_VERSION);
    assert!(j.ice_servers[0]
        .username
        .as_ref()
        .unwrap()
        .ends_with(&j.peer_id));
    assert!(j.ice_servers[0].credential.is_some());
    assert_eq!(app.get(PATH).await["participant_count"], 0);
}
#[tokio::test]
async fn resume_roams_with_new_peer_and_no_password() {
    let app = App::start().await;
    let a = app.join().await;
    let b: JoinRoomResponse = app
        .resume(&a)
        .await
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(a.peer_id, b.peer_id);
    assert_ne!(a.resume_ticket, b.resume_ticket);
    let (_ws, w) = auth(&b).await;
    assert_eq!(w["participants"][0]["display_name"], "Renamed");
    assert_eq!(w["participants"][0]["entity"]["kind"], "human");
}
#[tokio::test]
async fn rejects_waiting_expired_and_unknown_admission() {
    let app = App::start().await;
    let mut j = app.join().await;
    let codec = ResumeTicketCodec::new(RESUME_KEY);
    let now = app.server.now_us();
    let kind = ResumeTicketKind::AdmittedSession;
    let mut claims = codec
        .decode_and_verify(kind, &j.resume_ticket, "demo", j.room_epoch, Tick(now))
        .unwrap();
    j.resume_ticket = codec
        .encode(ResumeTicketKind::WaitingLobby, &claims)
        .unwrap();
    assert_eq!(app.resume(&j).await.status(), 403);
    let expiry = claims.expires_at_us;
    claims.expires_at_us = now;
    j.resume_ticket = codec.encode(kind, &claims).unwrap();
    assert_eq!(app.resume(&j).await.status(), 403);
    claims.expires_at_us = expiry;
    claims.subject_fingerprint = "not-admitted".into();
    j.resume_ticket = codec.encode(kind, &claims).unwrap();
    assert_eq!(app.resume(&j).await.status(), 403);
}
#[tokio::test]
async fn end_recreate_invalidates_capabilities_and_old_handle() {
    let app = App::start().await;
    let j = app.join().await;
    let old = app.room();
    old.end().unwrap();
    assert_eq!(app.resume(&j).await.status(), 404);
    app.create().await;
    assert!(app.room().epoch() > j.room_epoch);
    assert!(old.end().is_err());
    assert_eq!(app.resume(&j).await.status(), 403);
    assert_eq!(
        recv(&mut raw(&j).await, "error").await["code"],
        "invalid_session"
    );
}
#[tokio::test]
async fn other_room_rejects_resume_even_when_open() {
    let app = App::start().await;
    let j = app.join().await;
    assert_eq!(
        app.post("/api/v1/rooms", json!({"room_id":"open"}))
            .await
            .status(),
        200
    );
    let path = "/api/v1/rooms/open/join";
    assert_eq!(
        app.post(
            path,
            json!({"display_name":"B","resume_ticket":j.resume_ticket})
        )
        .await
        .status(),
        403
    );
    assert_eq!(
        app.post(path, json!({"display_name":"B"})).await.status(),
        200
    );
}
#[tokio::test]
async fn ban_revokes_renamed_subject_and_outstanding_sessions() {
    let app = App::start().await;
    let a = app.join().await;
    let (_ws, _) = auth(&a).await;
    let b: JoinRoomResponse = app.resume(&a).await.json().await.unwrap();
    app.room().ban_peer(&a.peer_id).unwrap();
    assert_eq!(app.resume(&a).await.status(), 403);
    assert_eq!(app.resume(&b).await.status(), 403);
    assert_eq!(
        recv(&mut raw(&b).await, "error").await["code"],
        "invalid_session"
    );
    assert_eq!(app.server.metrics().active_human_peers, 0);
}
#[tokio::test]
async fn ws_auth_timeout_and_first_message() {
    let app = App::start().await;
    let j = app.join().await;
    let (mut ws, _) = connect_async(&j.ws_url).await.unwrap();
    send(&mut ws, json!({"type":"ping","client_ts_us":0})).await;
    assert_eq!(recv(&mut ws, "error").await["code"], "auth_required");
    let (mut idle, _) = connect_async(&j.ws_url).await.unwrap();
    assert_eq!(recv(&mut idle, "error").await["code"], "auth_required");
}
#[tokio::test]
async fn session_mac_and_one_time_use() {
    let app = App::start().await;
    let j = app.join().await;
    let mut invalid = j.clone();
    invalid.session_ticket.push('x');
    assert_eq!(
        recv(&mut raw(&invalid).await, "error").await["code"],
        "invalid_session"
    );
    let (mut ws, _) = auth(&j).await;
    assert_eq!(
        recv(&mut raw(&j).await, "error").await["code"],
        "invalid_session"
    );
    barrier(&mut ws).await;
}
#[tokio::test]
async fn badges_are_sanitized_and_never_counted_as_peers() {
    let app = App::start().await;
    let (_, mut a) = app.connect().await;
    let j = app.join().await;
    let (mut b, w) = auth(&j).await;
    let p = &recv(&mut a, "peer_joined").await["participant"];
    assert_eq!(p["companion_count"], 1);
    assert_eq!(p["companions"][0]["display_name"], "Siri");
    assert_eq!(w["participants"].as_array().unwrap().len(), 2);
    let metrics = app.get("/api/v1/metrics").await;
    assert_eq!(metrics["active_human_peers"], 2);
    assert_eq!(metrics["companion_count"], 2);
    b.close(None).await.unwrap();
    assert_eq!(recv(&mut a, "peer_left").await["peer_id"], j.peer_id);
}
#[tokio::test]
async fn update_dedup_and_late_welcome() {
    let app = App::start().await;
    let (_, mut a) = app.connect().await;
    let (_, mut b) = app.connect().await;
    recv(&mut a, "peer_joined").await;
    let update = json!({"type":"update_companions","companions":[{"agent_id":" ai ","display_name":" AI ","active":true}]});
    send(&mut a, update.clone()).await;
    assert_eq!(
        recv(&mut a, "companions_updated").await["companions"][0]["agent_id"],
        "ai"
    );
    recv(&mut b, "companions_updated").await;
    send(&mut a, update).await;
    barrier(&mut a).await;
    barrier(&mut b).await;
    let (_, w) = auth(&app.join().await).await;
    assert!(w["participants"]
        .as_array()
        .unwrap()
        .iter()
        .any(|p| p["companions"][0]["agent_id"] == "ai"));
}
#[tokio::test]
async fn sdp_ice_and_layer_demand_reach_the_correct_peer() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let (_, mut b) = app.connect().await;
    recv(&mut a, "peer_joined").await;
    send(
        &mut a,
        json!({"type":"sdp_offer","sdp":"v=0\r\na=mid:0\r\n"}),
    )
    .await;
    send(
        &mut a,
        json!({"type":"ice_candidate","candidate":"candidate:1"}),
    )
    .await;
    barrier(&mut a).await;
    assert_eq!(
        app.room()
            .inspect_backend(|m| m.signals(&id).count())
            .unwrap(),
        2
    );
    send(
        &mut b,
        json!({"type":"set_subscription","publisher_id":id,"kind":"camera","layer":"low"}),
    )
    .await;
    assert_eq!(
        recv(&mut a, "layer_demand").await["notice"]["active_layers"],
        json!(["low"])
    );
}
#[tokio::test]
async fn public_mids_and_unowned_or_inactive_agents_are_rejected() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    app.room().register_public_mid(&id, "mic").unwrap();
    send(
        &mut a,
        json!({"type":"sdp_answer","sdp":"v=0\r\na=mid:camera\r\n"}),
    )
    .await;
    for mid in ["mic", "camera", ""] {
        request(&mut a, mid).await;
        assert_eq!(
            recv(&mut a, "error").await["code"],
            "dedicated_mid_required"
        );
    }
    send(&mut a,json!({"type":"update_companions","companions":[{"agent_id":"bot","display_name":"bot","active":false}]})).await;
    recv(&mut a, "companions_updated").await;
    request(&mut a, "private").await;
    assert_eq!(
        recv(&mut a, "error").await["code"],
        "invalid_whisper_targets"
    );
    assert_eq!(app.server.metrics().whisper_grants_issued, 0);
}

#[tokio::test]
async fn whisper_grant_is_private_and_owner_mid_bound() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let (_, mut b) = app.connect().await;
    recv(&mut a, "peer_joined").await;
    let g = issue(&mut a).await;
    assert!(g["expires_at_us"].as_u64().unwrap() <= app.server.now_us() + 60_000_000);
    barrier(&mut b).await;
    send_activate(&mut b, &g).await;
    assert_eq!(recv(&mut b, "error").await["code"], "invalid_grant");
    let mut bad = g.clone();
    bad["dedicated_mid"] = json!("different");
    send_activate(&mut a, &bad).await;
    assert_eq!(recv(&mut a, "error").await["code"], "invalid_grant");
    bad = g.clone();
    bad["grant"]["mac_b64"] = json!("bad");
    send_activate(&mut a, &bad).await;
    assert_eq!(recv(&mut a, "error").await["code"], "invalid_grant");
    activate(&mut a, &g).await;
    barrier(&mut a).await;
    assert!(app
        .room()
        .inspect_backend(|m| m.private_route(&id).is_some())
        .unwrap());
    assert!(app.room().register_public_mid(&id, "private").is_err());
}

#[tokio::test]
async fn revoked_grant_cannot_reactivate_and_epochs_increase() {
    let app = App::start().await;
    let (_, mut a) = app.connect().await;
    let g = issue(&mut a).await;
    activate(&mut a, &g).await;
    send(
        &mut a,
        json!({"type":"revoke_whisper_scope","scope_epoch":g["scope_epoch"]}),
    )
    .await;
    recv(&mut a, "whisper_scope_revoked").await;
    send_activate(&mut a, &g).await;
    assert_eq!(recv(&mut a, "error").await["code"], "scope_revoked");
    let next = issue(&mut a).await;
    assert!(next["scope_epoch"].as_u64().unwrap() > g["scope_epoch"].as_u64().unwrap());
}
#[tokio::test]
async fn roster_removal_revokes_private_route() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let g = issue(&mut a).await;
    activate(&mut a, &g).await;
    send(&mut a, json!({"type":"update_companions","companions":[]})).await;
    recv(&mut a, "whisper_scope_revoked").await;
    recv(&mut a, "companions_updated").await;
    assert!(app
        .room()
        .inspect_backend(|m| m.private_route(&id).is_none())
        .unwrap());
}
#[tokio::test]
async fn disconnect_revokes_scope_and_notifies_remaining_peer() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let (_, mut b) = app.connect().await;
    recv(&mut a, "peer_joined").await;
    let g = issue(&mut a).await;
    activate(&mut a, &g).await;
    barrier(&mut a).await;
    a.close(None).await.unwrap();
    recv(&mut b, "peer_left").await;
    assert_eq!(app.server.metrics().whisper_grants_revoked, 1);
    assert!(app
        .room()
        .inspect_backend(|m| m.private_route(&id).is_none())
        .unwrap());
}
#[tokio::test]
async fn grant_expires_without_client_traffic() {
    let app = App::start().await;
    let (_, mut a) = app.connect().await;
    send(&mut a,json!({"type":"request_whisper_grant","dedicated_mid":"private","target_agent_ids":["bot"],"ttl_ms":20})).await;
    let g = recv(&mut a, "whisper_grant_issued").await;
    recv(&mut a, "whisper_scope_revoked").await;
    send_activate(&mut a, &g).await;
    assert_eq!(recv(&mut a, "error").await["code"], "invalid_grant");
}

#[tokio::test]
async fn proposal_requires_host_and_approval_is_idempotent() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let p = app.proposal(&id);
    assert_eq!(app.post(PROPOSE, json!(p)).await.status(), 403);
    let r = app
        .client
        .post(format!("{}{PROPOSE}", app.base))
        .bearer_auth("owner-key")
        .json(&p)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);
    recv(&mut a, "action_proposed").await;
    assert_eq!(app.server.metrics().proposals_pending, 1);
    send(&mut a, decision(&p)).await;
    let receipt = recv(&mut a, "action_finalized").await;
    assert_eq!(receipt["receipt"]["status"], "approved");
    assert!(receipt["receipt"]["dispatch_id"].is_string());
    send(&mut a, decision(&p)).await;
    assert_eq!(recv(&mut a, "action_finalized").await, receipt);
    assert_eq!(app.server.metrics().proposals_approved, 1);
    assert_eq!(app.server.metrics().proposals_pending, 0);
}
#[tokio::test]
async fn proposal_payload_and_version_must_match() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let p = app.proposal(&id);
    let mut tampered = p.clone();
    tampered.payload_json = "null".into();
    assert!(app.room().propose(tampered).is_err());
    app.room().propose(p.clone()).unwrap();
    recv(&mut a, "action_proposed").await;
    for (field, value) in [
        ("expected_payload_sha256", json!("bad")),
        ("expected_version", json!(2)),
    ] {
        let mut d = decision(&p);
        d["decision"][field] = value;
        send(&mut a, d).await;
        assert_eq!(recv(&mut a, "error").await["code"], "proposal_mismatch");
    }
    assert_eq!(app.room().receipt("task").unwrap(), None);
    let mut d = decision(&p);
    d["decision"]["approved"] = json!(false);
    send(&mut a, d).await;
    let receipt = recv(&mut a, "action_finalized").await;
    assert_eq!(receipt["receipt"]["status"], "dismissed");
    assert_eq!(receipt["receipt"]["dispatch_id"], Value::Null);
}
#[tokio::test]
async fn only_owner_receives_and_decides_proposal() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let (other, mut b) = app.connect().await;
    recv(&mut a, "peer_joined").await;
    let p = app.proposal(&id);
    app.room().propose(p.clone()).unwrap();
    recv(&mut a, "action_proposed").await;
    barrier(&mut b).await;
    let mut d = decision(&p);
    send(&mut b, d.clone()).await;
    assert_eq!(recv(&mut b, "error").await["code"], "not_owner");
    d["decision"]["approver_peer_id"] = json!(other);
    send(&mut a, d).await;
    assert_eq!(recv(&mut a, "error").await["code"], "not_owner");
    assert_eq!(app.server.metrics().proposals_approved, 0);
}
#[tokio::test]
async fn expiry_is_server_authoritative_even_on_backdated_replay() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let mut p = app.proposal(&id);
    p.expires_at_us = app.server.now_us() + 50_000;
    app.room().propose(p.clone()).unwrap();
    recv(&mut a, "action_proposed").await;
    let receipt = recv(&mut a, "action_finalized").await;
    assert_eq!(receipt["receipt"]["status"], "expired");
    send(&mut a, decision(&p)).await;
    assert_eq!(recv(&mut a, "action_finalized").await, receipt);
    assert_eq!(app.server.metrics().proposals_approved, 0);
}

#[tokio::test]
async fn trusted_subject_cannot_evade_ban_with_new_name_and_pin() {
    let app = App::start().await;
    let room = app.room();
    let mut request = JoinRoomRequest {
        protocol_version: PROTOCOL_VERSION,
        display_name: "Initial".into(),
        passcode: Some("123456".into()),
        resume_ticket: None,
        companions: vec![],
    };
    let j = room.join_for_subject("account-A", request.clone()).unwrap();
    request.display_name = "Renamed".into();
    request.resume_ticket = Some(j.resume_ticket);
    assert_eq!(
        room.join_for_subject("account-B", request.clone())
            .unwrap_err()
            .code(),
        "wrong_subject"
    );
    room.ban_peer(&j.peer_id).unwrap();
    request.resume_ticket = None;
    assert_eq!(
        room.join_for_subject("account-A", request.clone())
            .unwrap_err()
            .code(),
        "banned"
    );
    assert!(room.join_for_subject("account-B", request).is_ok());
}

#[tokio::test]
async fn outbound_sdp_marks_public_mid_and_is_routed_to_its_peer() {
    let app = App::start().await;
    let (peer_id, mut a) = app.connect().await;
    let (_, mut b) = app.connect().await;
    recv(&mut a, "peer_joined").await;
    app.room()
        .emit(fluxrtc_server::MediaEffect::Signal {
            peer_id,
            message: FluxServerMsg::SdpAnswer {
                sdp: "v=0\r\na=mid:out\r\n".into(),
            },
        })
        .unwrap();
    recv(&mut a, "sdp_answer").await;
    barrier(&mut b).await;
    request(&mut a, "out").await;
    assert_eq!(
        recv(&mut a, "error").await["code"],
        "dedicated_mid_required"
    );
}

fn mixed_sdp(private_attrs: &str) -> String {
    format!("v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:mic\r\na=msid:room microphone\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=mid:private\r\n{private_attrs}m=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:cam\r\n")
}

#[tokio::test]
async fn grant_before_mixed_sdp_survives_answer_and_renegotiation() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let g = issue(&mut a).await;
    for _ in 0..2 {
        send(&mut a, json!({"type":"sdp_offer","sdp":mixed_sdp("")})).await;
        barrier(&mut a).await;
        app.room()
            .emit(fluxrtc_server::MediaEffect::Signal {
                peer_id: id.clone(),
                message: FluxServerMsg::SdpAnswer { sdp: mixed_sdp("") },
            })
            .unwrap();
        recv(&mut a, "sdp_answer").await;
        activate(&mut a, &g).await;
        barrier(&mut a).await;
    }
    assert!(app
        .room()
        .inspect_backend(|m| m.is_private_mid(&id, "private")
            && !m.is_private_mid(&id, "mic")
            && m.private_route(&id).is_some())
        .unwrap());
    assert!(app.room().register_public_mid(&id, "private").is_err());
    send(
        &mut a,
        json!({"type":"sdp_offer","sdp":"m=video 9 RTP/AVP 96\r\na=mid:private\r\n"}),
    )
    .await;
    assert_eq!(recv(&mut a, "error").await["code"], "invalid_private_mid");
}

#[tokio::test]
async fn tagged_sdp_before_grant_reserves_audio_across_revoke_and_regrant() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    send(
        &mut a,
        json!({"type":"sdp_offer","sdp":mixed_sdp("a=msid:alice alice-whisper\r\n")}),
    )
    .await;
    barrier(&mut a).await;
    assert!(app
        .room()
        .inspect_backend(|m| m.is_private_mid(&id, "private") && m.private_route(&id).is_none())
        .unwrap());
    let g = issue(&mut a).await;
    activate(&mut a, &g).await;
    send(
        &mut a,
        json!({"type":"revoke_whisper_scope","scope_epoch":g["scope_epoch"]}),
    )
    .await;
    recv(&mut a, "whisper_scope_revoked").await;
    assert!(app.room().register_public_mid(&id, "private").is_err());
    send(&mut a, json!({"type":"sdp_answer","sdp":mixed_sdp("")})).await;
    let next = issue(&mut a).await;
    assert_ne!(g["scope_epoch"], next["scope_epoch"]);
    activate(&mut a, &next).await;
    barrier(&mut a).await;
    assert!(app
        .room()
        .inspect_backend(|m| m.private_route(&id).is_some())
        .unwrap());
}

#[tokio::test]
async fn public_sdp_cannot_be_relabeled_by_whisper_attributes_or_requests() {
    let app = App::start().await;
    let (_, mut a) = app.connect().await;
    send(&mut a, json!({"type":"sdp_offer","sdp":mixed_sdp("")})).await;
    send(
        &mut a,
        json!({"type":"sdp_offer","sdp":mixed_sdp("a=ssrc:42 msid:mine-whisper track\r\n")}),
    )
    .await;
    assert_eq!(recv(&mut a, "error").await["code"], "invalid_private_mid");
    for mid in ["private", "mic", "cam"] {
        request(&mut a, mid).await;
        assert_eq!(
            recv(&mut a, "error").await["code"],
            "dedicated_mid_required"
        );
    }
}

#[tokio::test]
async fn self_reported_badge_and_another_owners_lease_cannot_authorize_whisper() {
    let app = App::start().await;
    let (_registered, _owner) = app.connect().await;
    let j = app.join().await;
    let (mut a, _) = auth(&j).await;
    request(&mut a, "private").await;
    assert_eq!(
        recv(&mut a, "error").await["code"],
        "invalid_whisper_targets"
    );
    send(&mut a,json!({"type":"update_companions","companions":[{"agent_id":"bot","display_name":"new","active":true}]})).await;
    recv(&mut a, "companions_updated").await;
    request(&mut a, "private").await;
    assert_eq!(
        recv(&mut a, "error").await["code"],
        "invalid_whisper_targets"
    );
    assert!(app
        .room()
        .register_companion_lease(&j.peer_id, "bot", 1, app.server.now_us() - 1)
        .is_err());
    assert_eq!(app.server.metrics().whisper_grants_issued, 0);
}

#[tokio::test]
async fn rotating_generation_invalidates_unactivated_grants_and_active_routes() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let room = app.room();
    let end = app.server.now_us() + 90_000_000;
    let stale = issue(&mut a).await;
    room.register_companion_lease(&id, "bot", 2, end).unwrap();
    recv(&mut a, "whisper_scope_revoked").await;
    send_activate(&mut a, &stale).await;
    assert_eq!(recv(&mut a, "error").await["code"], "scope_revoked");
    let g = issue(&mut a).await;
    activate(&mut a, &g).await;
    barrier(&mut a).await;
    assert!(room.revoke_companion_lease(&id, "bot", 1).is_err());
    assert!(room
        .inspect_backend(|b| b.private_route(&id).is_some())
        .unwrap());
    room.register_companion_lease(&id, "bot", 3, end).unwrap();
    assert!(room
        .inspect_backend(|b| b.private_route(&id).is_none())
        .unwrap());
    recv(&mut a, "whisper_scope_revoked").await;
    room.revoke_companion_lease(&id, "bot", 3).unwrap();
    assert!(room.register_companion_lease(&id, "bot", 3, end).is_err());
    request(&mut a, "private").await;
    assert_eq!(
        recv(&mut a, "error").await["code"],
        "invalid_whisper_targets"
    );
}

#[tokio::test]
async fn earliest_target_lease_bounds_grant_and_revokes_multi_agent_route() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    send(
        &mut a,
        json!({"type":"update_companions","companions":[
            {"agent_id":"bot","display_name":"first","active":true},
            {"agent_id":"second","display_name":"second","active":true}
        ]}),
    )
    .await;
    recv(&mut a, "companions_updated").await;
    let req = json!({"type":"request_whisper_grant","dedicated_mid":"private","target_agent_ids":["bot","second"],"ttl_ms":60000});
    send(&mut a, req.clone()).await;
    assert_eq!(
        recv(&mut a, "error").await["code"],
        "invalid_whisper_targets"
    );
    let expires = app.server.now_us() + 300_000;
    app.room()
        .register_companion_lease(&id, "second", 1, expires)
        .unwrap();
    send(&mut a, req).await;
    let g = recv(&mut a, "whisper_grant_issued").await;
    assert_eq!(g["expires_at_us"], expires);
    activate(&mut a, &g).await;
    barrier(&mut a).await;
    assert!(app
        .room()
        .inspect_backend(|b| b.private_route(&id).is_some())
        .unwrap());
    recv(&mut a, "whisper_scope_revoked").await;
    assert!(app
        .room()
        .inspect_backend(|b| b.private_route(&id).is_none())
        .unwrap());
    assert!(app.room().emit(earpiece(&id, "bot", &g)).is_err());
}

fn earpiece(id: &str, agent: &str, g: &Value) -> fluxrtc_server::MediaEffect {
    fluxrtc_server::MediaEffect::Signal {
        peer_id: id.into(),
        message: FluxServerMsg::AgentEarPieceText {
            agent_id: agent.into(),
            scope_epoch: ScopeEpoch(g["scope_epoch"].as_u64().unwrap()),
            markdown: "private".into(),
        },
    }
}

#[tokio::test]
async fn earpiece_requires_active_matching_owner_agent_and_scope() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let (other, mut b) = app.connect().await;
    recv(&mut a, "peer_joined").await;
    let room = app.room();
    let g = issue(&mut a).await;
    assert!(room.emit(earpiece(&id, "bot", &g)).is_err());
    activate(&mut a, &g).await;
    barrier(&mut a).await;
    assert!(room.emit(earpiece(&other, "bot", &g)).is_err());
    assert!(room.emit(earpiece(&id, "wrong", &g)).is_err());
    assert!(room
        .emit(earpiece(&id, "bot", &json!({"scope_epoch":999})))
        .is_err());
    room.emit(earpiece(&id, "bot", &g)).unwrap();
    assert_eq!(
        recv(&mut a, "agent_ear_piece_text").await["markdown"],
        "private"
    );
    barrier(&mut b).await;
    send(
        &mut a,
        json!({"type":"revoke_whisper_scope","scope_epoch":g["scope_epoch"]}),
    )
    .await;
    recv(&mut a, "whisper_scope_revoked").await;
    assert!(room.emit(earpiece(&id, "bot", &g)).is_err());
    barrier(&mut a).await;
}

#[tokio::test(flavor = "current_thread")]
async fn queued_earpiece_is_dropped_if_revoked_before_socket_write() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let room = app.room();
    let g = issue(&mut a).await;
    activate(&mut a, &g).await;
    barrier(&mut a).await;
    // No yield between enqueue and revoke on this single-thread runtime.
    room.emit(earpiece(&id, "bot", &g)).unwrap();
    room.revoke_companion_lease(&id, "bot", 1).unwrap();
    recv(&mut a, "whisper_scope_revoked").await;
    barrier(&mut a).await;
}

#[tokio::test]
async fn pending_and_dismissed_revisions_replace_receipts_but_approved_is_final() {
    let app = App::start().await;
    let (id, mut a) = app.connect().await;
    let room = app.room();
    let mut p = app.proposal(&id);
    room.propose(p.clone()).unwrap();
    recv(&mut a, "action_proposed").await;
    let old = decision(&p);
    assert!(room.propose(p.clone()).is_err());
    p.version += 1;
    p.payload_json = r#"{"v":2}"#.into();
    p.payload_sha256 = ActionProposal::compute_payload_sha256(&p.payload_json);
    room.propose(p.clone()).unwrap();
    assert_eq!(
        recv(&mut a, "action_proposed").await["proposal"]["version"],
        p.version
    );
    send(&mut a, old).await;
    assert_eq!(recv(&mut a, "error").await["code"], "proposal_mismatch");
    let mut reject = decision(&p);
    reject["decision"]["approved"] = json!(false);
    send(&mut a, reject).await;
    recv(&mut a, "action_finalized").await;
    assert_eq!(
        room.receipt("task").unwrap().unwrap().status,
        ActionProposalStatus::Dismissed
    );
    p.version += 1;
    p.expires_at_us += 10_000;
    room.propose(p.clone()).unwrap();
    assert_eq!(
        recv(&mut a, "action_proposed").await["proposal"]["status"],
        "pending"
    );
    assert!(room.receipt("task").unwrap().is_none());
    send(&mut a, decision(&p)).await;
    assert_eq!(
        recv(&mut a, "action_finalized").await["receipt"]["status"],
        "approved"
    );
    p.version += 1;
    assert!(room.propose(p).is_err());
    assert_eq!(app.server.metrics().proposals_approved, 1);
}

#[tokio::test]
async fn browser_preflight_and_single_node_region_discovery() {
    let app = App::start().await;
    let url = format!("{}/api/v1/rooms/demo/companions", app.base);
    let preflight = app
        .client
        .request(reqwest::Method::OPTIONS, &url)
        .header("origin", "https://browser.example")
        .header("access-control-request-method", "POST")
        .header(
            "access-control-request-headers",
            "authorization, content-type",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(preflight.status(), 204);
    for (name, value) in [
        ("access-control-allow-origin", "*"),
        ("access-control-allow-methods", "GET, POST, OPTIONS"),
        (
            "access-control-allow-headers",
            "authorization, content-type",
        ),
    ] {
        assert_eq!(preflight.headers()[name], value)
    }
    let response = app
        .client
        .get(format!("{}/api/v1/regions", app.base))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["access-control-allow-origin"], "*");
    let directory = response.json::<RegionDirectoryResponse>().await.unwrap();
    assert_eq!(directory.canonical_base_url, app.base);
    assert_eq!(
        directory.edges,
        vec![RegionEdgeInfo {
            id: directory.current_node_id,
            label: directory.current_node_label,
            api_base_url: app.base.clone()
        }]
    );
    let failure = app
        .client
        .post(url)
        .json(&json!({"peer_id":"none","agent_ids":["bot"]}))
        .send()
        .await
        .unwrap();
    assert_eq!(failure.status(), 403);
    assert_eq!(failure.headers()["access-control-allow-origin"], "*");
}

#[tokio::test]
async fn media_changes_are_broadcast_and_persist_in_welcome() {
    let app = App::start().await;
    let (owner, mut a) = app.connect().await;
    let (_, mut b) = app.connect().await;
    send(&mut a, json!({"type":"update_media_state","audio_muted":true,"video_muted":true,"screen_sharing":true})).await;
    let expected = FluxServerMsg::PeerMediaUpdated {
        peer_id: owner.clone(),
        audio_muted: true,
        video_muted: true,
        screen_sharing: true,
    };
    assert_eq!(
        serde_json::from_value::<FluxServerMsg>(recv(&mut b, "peer_media_updated").await).unwrap(),
        expected
    );
    let (_, welcome) = auth(&app.join().await).await;
    let FluxServerMsg::Welcome { participants, .. } = serde_json::from_value(welcome).unwrap()
    else {
        panic!("expected welcome")
    };
    let p = participants.iter().find(|p| p.peer_id == owner).unwrap();
    assert!(p.audio_muted && p.video_muted && p.screen_sharing);
}

#[tokio::test]
async fn custom_region_directory_preserves_canonical_and_edge_urls() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen = listener.local_addr().unwrap();
    let directory = RegionDirectoryResponse {
        canonical_base_url: "https://rtc.example".into(),
        current_node_id: "west".into(),
        current_node_label: "West".into(),
        edges: vec![RegionEdgeInfo {
            id: "east".into(),
            label: "East".into(),
            api_base_url: "https://east.example".into(),
        }],
    };
    let server = FluxServer::new(ServerConfig {
        listen,
        regions: Some(directory.clone()),
        ..Default::default()
    });
    let task = tokio::spawn(async move { axum::serve(listener, server.router()).await.unwrap() });
    let response = Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(format!("http://{listen}/api/v1/regions"))
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.json::<RegionDirectoryResponse>().await.unwrap(),
        directory
    );
    task.abort();
}

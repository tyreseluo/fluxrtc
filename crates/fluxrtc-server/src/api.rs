use crate::{CreateRoomRequest, Error, FluxServer, MediaBackend, Metrics, Result, RoomInfo};
use axum::{
    extract::{DefaultBodyLimit, Path, Request, State, WebSocketUpgrade},
    http::{
        header::{
            ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
            ACCESS_CONTROL_ALLOW_ORIGIN, AUTHORIZATION,
        },
        HeaderMap, HeaderValue, Method, StatusCode,
    },
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use fluxrtc_proto::{
    ActionProposal, JoinRoomRequest, JoinRoomResponse, RegionDirectoryResponse, PROTOCOL_VERSION,
};
use serde_json::{json, Value};

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = match self {
            Error::Invalid(_) => StatusCode::BAD_REQUEST,
            Error::Forbidden(_) => StatusCode::FORBIDDEN,
            Error::Missing(_) => StatusCode::NOT_FOUND,
            Error::Conflict(_) => StatusCode::CONFLICT,
            Error::Busy => StatusCode::TOO_MANY_REQUESTS,
        };
        (status, Json(json!({"error":self.code()}))).into_response()
    }
}

impl<B: MediaBackend> FluxServer<B> {
    pub fn router(&self) -> Router {
        Router::new()
            .route("/healthz", get(health::<B>))
            .route("/api/v1/regions", get(regions::<B>))
            .route("/api/v1/rooms/{room_id}/companions", post(companions::<B>))
            .route("/api/v1/metrics", get(metrics::<B>))
            .route("/api/v1/rooms", post(create::<B>))
            .route("/api/v1/rooms/{room_id}", get(inspect::<B>))
            .route("/api/v1/rooms/{room_id}/join", post(join::<B>))
            .route("/api/v1/rooms/{room_id}/proposals", post(propose::<B>))
            .route("/api/v1/ws", get(upgrade::<B>))
            .layer(DefaultBodyLimit::max(64 * 1024))
            .layer(middleware::from_fn(cors))
            .with_state(self.clone())
    }
}
async fn health<B: MediaBackend>(State(server): State<FluxServer<B>>) -> Json<Value> {
    let c = &server.0.config;
    Json(
        json!({"ok":true,"protocol_version":PROTOCOL_VERSION,"workers":c.workers,
        "advertised_ips":c.advertised_ips,"udp_mux_port":c.udp_mux_port,"ice_tcp_port":c.ice_tcp_port,"stun_turn_port":c.stun_turn_port}),
    )
}
async fn metrics<B: MediaBackend>(State(s): State<FluxServer<B>>) -> Json<Metrics> {
    Json(s.metrics())
}
async fn create<B: MediaBackend>(
    State(s): State<FluxServer<B>>,
    Json(req): Json<CreateRoomRequest>,
) -> Result<Json<RoomInfo>> {
    s.create_room(req)?.info().map(Json)
}
async fn inspect<B: MediaBackend>(
    State(s): State<FluxServer<B>>,
    Path(id): Path<String>,
) -> Result<Json<RoomInfo>> {
    s.room(&id)?.info().map(Json)
}
async fn join<B: MediaBackend>(
    State(s): State<FluxServer<B>>,
    Path(id): Path<String>,
    Json(req): Json<JoinRoomRequest>,
) -> Result<Json<JoinRoomResponse>> {
    s.room(&id)?.join(req).map(Json)
}
async fn propose<B: MediaBackend>(
    State(s): State<FluxServer<B>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(p): Json<ActionProposal>,
) -> Result<StatusCode> {
    let pass = host_token(&headers)?;
    s.room(&id)?.access(|room, now| {
        room.authorize_host(pass)?;
        room.propose(p, now)?;
        Ok(StatusCode::ACCEPTED)
    })
}
async fn upgrade<B: MediaBackend>(
    State(s): State<FluxServer<B>>,
    ws: WebSocketUpgrade,
) -> Response {
    ws.max_message_size(128 * 1024)
        .max_frame_size(128 * 1024)
        .on_upgrade(move |socket| crate::ws::serve(s, socket))
}

async fn cors(request: Request, next: Next) -> Response {
    let mut response = if request.method() == Method::OPTIONS {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(request).await
    };
    let headers = response.headers_mut();
    headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    headers.insert(
        ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, OPTIONS"),
    );
    headers.insert(
        ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("authorization, content-type"),
    );
    response
}

async fn regions<B: MediaBackend>(State(s): State<FluxServer<B>>) -> Json<RegionDirectoryResponse> {
    Json(s.config().region_directory())
}
fn host_token(headers: &HeaderMap) -> Result<&str> {
    headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(Error::Forbidden("host_required"))
}
#[derive(serde::Deserialize)]
struct Registration {
    peer_id: String,
    agent_ids: Vec<String>,
}
async fn companions<B: MediaBackend>(
    State(s): State<FluxServer<B>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<Registration>,
) -> Result<StatusCode> {
    let token = host_token(&headers)?;
    s.room(&id)?.access(|room, now| {
        room.authorize_host(token)?;
        room.register_companions(&req.peer_id, &req.agent_ids, now)?;
        Ok(StatusCode::NO_CONTENT)
    })
}

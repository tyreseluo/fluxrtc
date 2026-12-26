# fluxrtc-server

`FluxServer::new(ServerConfig::default())` creates an in-memory signaling server.
Serve `server.router()` with Axum or run `cargo run -p fluxrtc-server --bin fluxrtcd -- --workers 1`.
The daemon binds HTTP on loopback port 8090 by default. Set `--ws-url` to the
public WebSocket endpoint when using a reverse proxy. Terminate TLS and apply
access controls and rate limits at the proxy before exposing the service.

## Admission and identity

1. POST JSON to `/api/v1/rooms` with optional `room_id`, `passcode` and
   `host_passcode`. GET `/api/v1/rooms/{room_id}` returns public room metadata.
2. POST a protocol `JoinRoomRequest` to `/api/v1/rooms/{room_id}/join`.
   The returned session ticket authorizes one socket for 60 seconds.
   Send `Auth` as the first text frame within five seconds of opening `ws_url`.
3. Refresh with `display_name` and the admitted `resume_ticket`. A successful
   refresh issues a fresh peer ID, socket ticket and 24-hour resume ticket.
   A supplied invalid or waiting-lobby ticket fails closed. No ticket grants
   host privileges.

Anonymous PIN admissions have random subject fingerprints. A ban covers all
tickets for that admission, including renamed and roaming sessions. A new
anonymous PIN admission represents a new identity. To enforce account bans
across independent logins, route joins through the trusted embedding
application's `join_for_subject` and disable anonymous access at the proxy.
The authenticated subject must come from the application's identity provider.

## Control and media

- Pass a room factory to `FluxServer::with_backend` to install a `MediaBackend`.
  Hooks run synchronously under the shard lock. Use bounded queues for external
  work and send asynchronous replies through `FluxRoomHandle::emit`.
  The default backend records bounded SDP/ICE history, tracks subscriptions
  and verified routes, and leaves WebRTC negotiation and RTP to the adapter.
  The configured media ports are advertisements. The daemon binds HTTP only.
- Public MIDs are tracked per peer connection from SDP or `register_public_mid`.
  Reserve a separate private MID for a verified whisper track. Grants last at
  most 60 seconds. The adapter must enforce expiry at packet time and handle
  synchronous revocation. Badge metadata alone cannot authorize a route.
- Register proposals with `FluxRoomHandle::propose` or POST an `ActionProposal`
  to `/api/v1/rooms/{room_id}/proposals` using the host passcode as a bearer
  credential. Only the owner's socket receives the proposal and receipt.
  Backend finalization runs once per terminal transition. Use the dispatch ID
  to deduplicate approved work. Receipts remain accessible through `receipt`
  for the room lifetime. Persist them in the adapter for durable auditing.
- Read `/healthz` for advertised configuration and `/api/v1/metrics` for room
  and participant counts, badge counts, grant counters, proposal counts and uptime.
  End rooms via `FluxRoomHandle::end`. Restarting discards all in-memory state.

Use independent random keys in `FLUXRTC_SESSION_SECRET`, `FLUXRTC_RESUME_SECRET`,
`FLUXRTC_WHISPER_SECRET` and `FLUXRTC_TURN_SECRET`. Omitted keys are generated
at startup. Share the TURN key with the relay. See `fluxrtcd --help` for
advertised addresses, ports and worker configuration.

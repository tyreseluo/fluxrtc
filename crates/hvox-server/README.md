# hvox-server

`HvoxServer::new(ServerConfig::default())` creates an in-memory signaling server.
For live media, call `HvoxServer::bind_live(config).await?` and serve
`server.router()` with Axum. The standalone daemon uses the same live backend.
Run `cargo run --release -p hvox-server --bin hvoxd -- --workers 1`.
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

- Pass a room factory to `HvoxServer::with_backend` to install a `MediaBackend`.
  Hooks run synchronously under the shard lock. Use bounded queues for external
  work and send asynchronous replies through `HvoxRoomHandle::emit`.
  The default backend records bounded SDP/ICE history, tracks subscriptions
  and verified routes, and leaves WebRTC negotiation and RTP to the adapter.
- Live mode listens on wildcard sockets. Repeat `--advertised-ip` for each
  ICE address. Set `--udp-port` (default 7882), `--tcp-port` (default 7881)
  and `--turn-port` (default 3478) independently. Use zero for ephemeral
  ports. Read the assigned ports from `server.config()` or `/healthz`.
- GET `/api/v1/regions` returns the current node and available edges. Set
  `ServerConfig.regions` or pass the full JSON directory via `HVOX_REGIONS`
  to override the single-node default. The legacy variable `FLUXRTC_REGIONS` is read only if `HVOX_REGIONS` is unset. The HTTP router accepts cross-origin
  GET and POST requests with authorization and JSON content headers.
- Each media shard owns one router. Negotiate the initial SDP from the client.
  The live server reuses compatible downstream sections or sends a new
  `SdpOffer` for each missing track. Answer each offer before starting another
  negotiation. Apply `DownlinkMapped` and `DownlinkUnmapped` in increasing
  generation order on the current connection. Identify publishers by MID.
  Declare both the video and optional display-audio MIDs in
  `UpdateMediaState.presentation_mids` before publishing. The latter maps to
  `screen_audio` with stream ID `<publisher>-screen-audio`. It has a separate
  subscription from the microphone and stays out of per-speaker agent taps.
  Withdraw both MIDs on stop to unmap both legs and discard late packets. Use
  `PeerMediaUpdated` to update roster flags.
  A `SetSubscription` with a null layer disables
  that source and media kind. A new subscription attempts a complete cached
  video GOP. On a cache miss the publisher gets a layer demand with the
  packet-loss recovery reason and an RTCP keyframe request on the source MID/RID.
- For trusted room audio processing, use `set_room_agent_consent` on the
  live backend after validating source consent. Room agents receive public
  audio only. Companion sessions receive only authorized whisper traffic.
  `room_agent_stats` and `tap_stats` distinguish authorized RTP packets
  from 10 ms PCM blocks delivered to the agent session. The built-in agent
  decoder handles G.711 PCMU and PCMA. Private offers prefer G.711 when
  available. Opus and G.722 are supported for forwarding but are not
  decoded to PCM by this build.
- Register each companion through the trusted room handle using
  `register_companion_lease(owner_peer_id, agent_id, generation, lease_expires_at_us)`.
  Use `server.now_us()` as the clock. The client badge only reports presence.
  An active badge and a trusted lease are both required. Replacing an agent
  requires a higher generation. Rotation, expiry, and
  `revoke_companion_lease(owner_peer_id, agent_id, generation)` invalidate
  dependent scopes. A grant lasts at most 60 seconds and cannot outlive a target.
- A trusted host backend can also POST `peer_id` and an `agent_ids` array to
  `/api/v1/rooms/{room_id}/companions` with the host passcode as a bearer
  credential. Each registration grants a one-hour lease and rotates any
  previous generation. Keep this credential out of participant clients.
  In live mode `CancelAgentTurn` interrupts the sender's agent sessions and
  returns `AgentTurnCancelled` without revoking the active scope.
- Reserve a dedicated audio MID by requesting a whisper grant before SDP or
  by tagging an audio stream or track ID with the `-whisper` suffix in SDP.
  Both negotiation directions retain the MID classification. The adapter's
  `reserve_private_mid` hook must keep that MID off public routes for the
  connection lifetime, even after revocation. Enforce expiry at packet time.
  Private text is authorized both on enqueue and immediately before writing.
  Wait for `WhisperTrackActivated` with the original request ID, dedicated
  MID and granted scope epoch before sending private audio. Live activation
  requires a negotiated audio section, all current target generations and
  a confirmed router subscription for every target.
- Register proposals with `HvoxRoomHandle::propose` or POST an `ActionProposal`
  to `/api/v1/rooms/{room_id}/proposals` using the host passcode as a bearer
  credential. Only the owner's socket receives the proposal and receipt.
  Backend finalization runs once per terminal transition. Use the dispatch ID
  to deduplicate approved work. A strictly higher version can replace a
  non-approved proposal for the same owner and agent. The room handle's
  `receipt` method returns the current version's receipt. Persist them in the adapter for durable auditing.
- Read `/healthz` for advertised configuration and `/api/v1/metrics` for room
  and participant counts, badge counts, grant counters, proposal counts and uptime.
  End rooms via `HvoxRoomHandle::end`. Restarting discards all in-memory state.

Use independent random keys in `HVOX_SESSION_SECRET`, `HVOX_RESUME_SECRET`,
`HVOX_WHISPER_SECRET` and `HVOX_TURN_SECRET`. Omitted keys are generated
at startup. Share the TURN key with the relay. See `hvoxd --help` for
advertised addresses, ports and worker configuration.

# fluxrtc-core

The router owns one shard. Call it from a single writer with trusted monotonic
microsecond ticks. The host authenticates identities, assigns a fresh room epoch
on recreation, verifies grants with its own signer and validates consent before
calling `set_consent`. Never populate entity, clock or scope metadata directly
from an untrusted RTP sender.

## Control and packet flow

1. Create a room and register humans before their companions. Register each
   companion with its own peer key and lease. Room agents and observer taps
   require explicit consent before subscribing to public media.
2. Call `publish_public` with an empty layer slice for audio. For video, pass
   the distinct available spatial layers. Bind a dedicated private MID with
   `publish_whisper` and derive any return track with `publish_earpiece`.
   The grant binds the currently registered companion generations. Replacing
   a companion requires a fresh grant. Revoke, then unpublish the old track
   before reusing its private MID with a higher grant epoch. Send the epoch
   returned by `revoke_whisper_scope` in the revocation notice.
3. Subscribe with the negotiated payload type, SSRC and spatial and temporal
   ceilings. Pass a borrowed packet to `Router::route`. The ingress adapter
   must preserve the track, MID mapping, scope and epoch captured at ingress.
   Use `ScopedEdgeTap` for asynchronous queues. Keep the original edge and
   call `tap_valid` at dequeue with the current time. The `ScopedAudioTap`
   adapter only supports synchronous processing. Private audio never enters
   the GOP cache.
4. Feed bandwidth samples per downlink. Apply the transport's decoder
   configuration epoch via `configure_layer` before feeding the new stream.
   Use `catch_up` on join or after changing layers. The replay sink receives
   absolute send deadlines and the configuration epoch. Stage an entire batch
   privately, publish on atomic commit and discard all staged data on abort.
   Check `replay_valid` with the original link, layer and configuration epoch
   at dispatch. Keep replay ordered before live traffic. Run
   `drain_keyframe_requests` each tick to emit coalesced requests for live
   subscriptions waiting for a configured keyframe.
5. For short batches use `EdgeReader::load_guard` and drop the guard before
   yielding. Check both `EdgeReader::is_current` and the individual snapshot
   `edge_is_live` on cross-shard dispatch. Revalidate queued
   deliveries with `Router::downlink_valid` before release. Old snapshots are
   immutable and holding one does not extend the grant or lease.

## Allocation regression

Run `cargo +1.98.0 test -p fluxrtc-core --all-targets` from the repository root.
The allocator-instrumented test uses a separate manifest to keep the process-wide
test allocator and its dependency outside the workspace.

```sh
cargo +1.98.0 test --manifest-path crates/fluxrtc-core/alloc-check/Cargo.toml
```

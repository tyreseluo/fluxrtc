# fluxrtc-agent

A host-driven voice runtime for one authorized source, scope and output route per session. The host owns the codec, routing policy, time source, model adapters and action delivery.

## Connect a media stream

1. Validate the room, lease, grant and recipient using the router. Construct a fresh `StreamKey` with the generational peer handle, scope epoch and privacy bit. Use distinct sessions for public audio and private whispers. Private capture requires an owner-bound ear piece with the same epoch.
2. Create a `PacedAudioInjector` and an `AgentSession`. Create an `audio_bus` for that key and the session's current turn. Give the media thread the producer or an `AudioTap` with a bounded decoder. A 20 ms packet yields two mono 16 kHz PCM blocks. Queue overflow drops incoming blocks and increments `gap_frames`.
3. On the worker, drain the consumer into `AgentSession::push_frame` in capture order. Use microsecond ticks from one monotonic clock. The ASR callback can receive 30 history frames plus the onset in one call. Reserve space for this burst. Passive VAD leaves the agent in `ShadowListener`.
4. On explicit wake call `awaken` inside Tokio with an absolute deadline. Exchange audio, text and draft proposals through the bounded `VoiceClient`. Keep blocking work off the runtime. Cancelling a turn drops the backend future. Providers with external jobs should also propagate cancellation to their service. Drop the client after the response to end the awake session. On timeout call `cancel(TurnTimeout, now)` to invalidate already encoded packets.
5. Encode the response in 20 ms units. Bind the encoder to the original `PacedProducer`. Set `set_tts_active(true)` during speech, then clear it after playback. Poll at `next_deadline()` using the same clock. Keep the `PlaybackPacket` envelope until the mixer calls `playback()` and applies the returned gain. Discard a packet when the check returns `None`.
6. The first active block ducks TTS to 0.15. A second active block or speech with transcript evidence interrupts it. On a `BargeInNotice`, replace the capture bus and encoder producer for the new generation. Forward the confirmed onset frames emitted by the callback. On scope change revoke both the consumer and session immediately, then build fresh bindings.

## Human-approved actions

Keep one trusted `ActionGate` per room, owner and agent on the control plane. Only pass model-generated `ActionDraft` values to `propose`. Assign the expiry on the host. Display the exact action and payload for review. Route `DecideActionProposal` through `handle` with the authenticated peer and current server tick. The ledger verifies the owner, room, version and SHA-256 of the original JSON bytes. An edit requires a fresh decision.

The synchronous sink runs outside the ledger lock. Concurrent retries of the same approved version share its result, including ambiguous delivery errors. The ledger lives in memory. For restart-safe delivery the host must persist decisions and use a durable idempotency key including room, owner, agent, proposal ID and version. Apply the host's action allowlist and payload schema before dispatch. Keep the gate and sink outside backend access.

use fluxrtc_agent::*;
use fluxrtc_proto::{
    ActionProposal, ActionProposalStatus, BargeInReason, CodecKind, PeerKey, ScopeEpoch, VoiceScope,
};
use std::sync::Arc;
use tokio::time::{timeout, Duration, Instant};

fn session() -> AgentSession {
    let key = StreamKey {
        source: PeerKey::new(4, 1),
        epoch: ScopeEpoch(1),
        private: false,
    };
    let route = AudioRoute {
        room_id: "room".into(),
        owner_peer_id: "alice".into(),
        agent_id: "bot".into(),
        target_scope: VoiceScope::Public,
        codec: CodecKind::Opus,
    };
    AgentSession::new(
        key,
        PacedAudioInjector::new(route, Tick::ZERO, 0, 16).unwrap(),
    )
    .unwrap()
}
fn audio(s: &AgentSession) -> PcmFrame10ms {
    PcmFrame10ms {
        source_peer: s.key().source,
        scope_epoch: s.key().epoch,
        turn_id: s.token().id(),
        ..Default::default()
    }
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(2)
}

#[tokio::test]
async fn bounded_echo_is_full_duplex_and_rejects_cross_scope_input() {
    let mut s = session();
    let mut client = s
        .awaken(EchoPassthroughVoiceBackend, deadline(), 1)
        .unwrap();
    let frame = audio(&s);
    let private = PcmFrame10ms {
        is_private: true,
        ..frame
    };
    assert_eq!(
        client.try_send(VoiceInput::Audio(private)),
        Err(TurnError::WrongStream)
    );
    client.try_send(VoiceInput::Audio(frame)).unwrap();
    assert_eq!(
        client.try_send(VoiceInput::Text("x".into())),
        Err(TurnError::Full)
    );
    assert_eq!(client.recv().await.unwrap(), VoiceOutput::Audio(frame));
    client.try_send(VoiceInput::Text("hello".into())).unwrap();
    assert_eq!(
        client.recv().await.unwrap(),
        VoiceOutput::Text("hello".into())
    );
    assert_eq!(
        client.try_send(VoiceInput::Text("x".repeat(17000))),
        Err(TurnError::TooLarge)
    );
}

#[tokio::test]
async fn offline_advisor_can_draft_but_cannot_approve() {
    let mut s = session();
    assert_eq!(s.presence().mode(), AgentPresenceMode::ShadowListener);
    let mut client = s.awaken(RuleAdvisorBackend, deadline(), 4).unwrap();
    assert_eq!(s.presence().mode(), AgentPresenceMode::AwakenedAdvisor);
    assert!(matches!(
        s.awaken(RuleAdvisorBackend, deadline(), 4),
        Err(TurnError::Full)
    ));
    client
        .try_send(VoiceInput::Text("有何建议？".into()))
        .unwrap();
    assert!(matches!(client.recv().await.unwrap(),VoiceOutput::Text(t) if t.contains("有何建议")));
    client
        .try_send(VoiceInput::Text("task 07 design prepare draft".into()))
        .unwrap();
    let VoiceOutput::Proposal(draft) = client.recv().await.unwrap() else {
        panic!("missing draft")
    };
    let gate = ActionGate::new("room", "alice", "bot", |_: &ActionProposal| {
        panic!("model must not dispatch")
    });
    assert_eq!(
        gate.propose(draft, Tick(10), Tick::ZERO).unwrap().status,
        ActionProposalStatus::Pending
    );
    drop(client);
    tokio::task::yield_now().await;
    assert_eq!(s.presence().mode(), AgentPresenceMode::ShadowListener);
}

#[tokio::test]
async fn blocked_model_and_queued_results_are_cancelled_even_during_immediate_rewake() {
    let mut s = session();
    let mut old = s
        .awaken(EchoPassthroughVoiceBackend, deadline(), 1)
        .unwrap();
    old.try_send(VoiceInput::Text("stale".into())).unwrap();
    tokio::task::yield_now().await;
    old.try_send(VoiceInput::Text("blocked".into())).unwrap();
    tokio::task::yield_now().await;
    s.cancel(BargeInReason::ExplicitUserCancel, Tick(200));
    assert_eq!(s.presence().mode(), AgentPresenceMode::ShadowListener);
    let mut new = s
        .awaken(EchoPassthroughVoiceBackend, deadline(), 2)
        .unwrap();
    assert_eq!(old.recv().await, Err(TurnError::Cancelled));
    assert_eq!(
        old.try_send(VoiceInput::Text("bad".into())),
        Err(TurnError::Cancelled)
    );
    new.try_send(VoiceInput::Text("new".into())).unwrap();
    assert_eq!(new.recv().await.unwrap(), VoiceOutput::Text("new".into()));
    assert_eq!(s.presence().mode(), AgentPresenceMode::AwakenedAdvisor);
}

#[tokio::test]
async fn cancellation_wakes_old_and_late_waiters() {
    let mut s = session();
    let token = s.token();
    let before = token.clone();
    let waiter = tokio::spawn(async move { before.cancelled().await });
    tokio::task::yield_now().await;
    s.revoke(Tick(200));
    timeout(Duration::from_secs(1), waiter)
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(1), token.cancelled())
        .await
        .unwrap();
    assert!(matches!(
        s.awaken(RuleAdvisorBackend, deadline(), 1),
        Err(TurnError::Cancelled)
    ));
}

#[tokio::test]
async fn voice_deadline_includes_idle_wait() {
    let mut s = session();
    let mut c = s
        .awaken(
            EchoPassthroughVoiceBackend,
            Instant::now() + Duration::from_millis(20),
            1,
        )
        .unwrap();
    assert_eq!(c.recv().await, Err(TurnError::Deadline));
    tokio::task::yield_now().await;
    assert_eq!(s.presence().mode(), AgentPresenceMode::ShadowListener);
}

struct Stt;
impl SttBackend for Stt {
    async fn transcribe(&mut self, _: PcmFrame10ms) -> Result<Option<String>, TurnError> {
        Ok(Some("Hello".into()))
    }
}
struct BlockingTts(Arc<tokio::sync::Notify>);
impl TtsBackend for BlockingTts {
    async fn synthesize(&mut self, _: &str, _: &VoiceIo) -> Result<(), TurnError> {
        std::future::pending().await
    }
}
impl Drop for BlockingTts {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[tokio::test]
async fn near_end_speech_drops_pending_synthesis() {
    let mut s = session();
    let dropped = Arc::new(tokio::sync::Notify::new());
    let mut c = s
        .awaken(
            SpeechPipeline {
                stt: Stt,
                tts: BlockingTts(dropped.clone()),
            },
            deadline(),
            4,
        )
        .unwrap();
    let mut frame = audio(&s);
    c.try_send(VoiceInput::Audio(frame)).unwrap();
    assert!(matches!(c.recv().await.unwrap(),VoiceOutput::Text(t) if t.contains("Hello")));
    s.set_tts_active(true);
    frame.samples[0..80].fill(-4000);
    frame.samples[80..].fill(4000);
    s.push_frame(frame, None, Tick(0), |_| {}).unwrap();
    frame.pts_us = 10_000;
    let result = s.push_frame(frame, None, Tick(10_000), |_| {}).unwrap();
    assert_eq!(result.step, TurnStep::BargeInInterrupt);
    timeout(Duration::from_secs(1), dropped.notified())
        .await
        .unwrap();
    assert_eq!(c.recv().await, Err(TurnError::Cancelled));
}

struct FailedProvider;
impl RealtimeVoiceBackend for FailedProvider {
    async fn run(self, _: VoiceIo) -> Result<(), TurnError> {
        Err(TurnError::WrongStream)
    }
}

#[tokio::test]
async fn backend_errors_reach_the_host_and_release_presence() {
    let mut s = session();
    let mut c = s.awaken(FailedProvider, deadline(), 1).unwrap();
    assert_eq!(c.recv().await, Err(TurnError::WrongStream));
    assert_eq!(c.recv().await, Err(TurnError::Closed));
    assert_eq!(s.presence().mode(), AgentPresenceMode::ShadowListener);
}

fn response(turn_id: TurnId) -> PacedAudioChunk {
    PacedAudioChunk {
        room_id: "room".into(),
        source_agent_id: "bot".into(),
        target_scope: VoiceScope::Public,
        turn_id,
        codec: CodecKind::Opus,
        samples_per_frame: 960,
        payload: vec![42],
    }
}

#[tokio::test]
async fn normal_finish_rejects_lingering_audio_after_rewake() {
    let mut s = session();
    let mut client = s
        .awaken(EchoPassthroughVoiceBackend, deadline(), 2)
        .unwrap();
    let producer = s.injector().producer();
    let prev = s.token();
    producer.try_push_chunk(response(prev.id())).unwrap();
    let issued = s.poll_audio(Tick::ZERO).unwrap();
    producer.try_push_chunk(response(prev.id())).unwrap();
    let next = s.finish_turn();
    assert_eq!(next, TurnId(2));
    assert!(!prev.is_current());
    assert!(issued.playback().is_none());
    assert_eq!(s.injector().queued(), 0);
    let mut new = s
        .awaken(EchoPassthroughVoiceBackend, deadline(), 1)
        .unwrap();
    assert_eq!(client.recv().await, Err(TurnError::Cancelled));
    drop(client);
    assert_eq!(s.presence().mode(), AgentPresenceMode::AwakenedAdvisor);
    assert_eq!(
        producer.try_push_chunk(response(prev.id())),
        Err(PaceError::StaleTurn)
    );
    assert_eq!(
        producer.try_push_chunk(response(next)),
        Err(PaceError::StaleTurn)
    );
    s.injector()
        .producer()
        .try_push_chunk(response(next))
        .unwrap();
    new.try_send(VoiceInput::Audio(audio(&s))).unwrap();
    assert_eq!(new.recv().await.unwrap(), VoiceOutput::Audio(audio(&s)));
}

#[tokio::test]
async fn client_drop_then_immediate_rewake_also_rotates() {
    let mut s = session();
    let client = s.awaken(RuleAdvisorBackend, deadline(), 2).unwrap();
    let tx = s.injector().producer();
    drop(client);
    let _new = s.awaken(RuleAdvisorBackend, deadline(), 2).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(s.presence().mode(), AgentPresenceMode::AwakenedAdvisor);
    assert_eq!(s.token().id(), TurnId(2));
    assert_eq!(
        tx.try_push_chunk(response(TurnId(1))),
        Err(PaceError::StaleTurn)
    );
}

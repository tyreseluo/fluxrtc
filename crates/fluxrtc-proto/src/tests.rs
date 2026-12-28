use crate::*;

#[test]
fn whisper_grant_roundtrip_and_tamper_rejection() {
    let signer = WhisperGrantSigner::new(b"fluxrtc-test-secret-key-32-bytes!");
    let claims = WhisperGrantClaims {
        request_id: 1,
        room_id: "891142937".into(),
        room_epoch: RoomEpoch(7),
        owner_peer_id: "peer-alice".into(),
        dedicated_mid: "mid-whisper-1".into(),
        scope_epoch: ScopeEpoch(3),
        target_agent_ids: vec!["agent-alpha".into(), "agent-beta".into()],
        issued_at_us: 1_000_000,
        expires_at_us: 31_000_000,
    };
    let signed = signer.issue(&claims).expect("issue grant");

    let verified = signer
        .verify(
            &signed,
            "891142937",
            RoomEpoch(7),
            "peer-alice",
            "mid-whisper-1",
            Tick::from_micros(5_000_000),
        )
        .expect("verify valid grant");
    assert_eq!(verified.claims(), &claims);

    // Wrong MID must fail (cannot bind a public MID to a whisper grant).
    assert_eq!(
        signer.verify(
            &signed,
            "891142937",
            RoomEpoch(7),
            "peer-alice",
            "mid-public-0",
            Tick::from_micros(5_000_000),
        ),
        Err(GrantError::MidMismatch)
    );

    // Wrong owner must fail.
    assert_eq!(
        signer.verify(
            &signed,
            "891142937",
            RoomEpoch(7),
            "peer-mallory",
            "mid-whisper-1",
            Tick::from_micros(5_000_000),
        ),
        Err(GrantError::OwnerMismatch)
    );

    // Expired timestamp must fail.
    assert_eq!(
        signer.verify(
            &signed,
            "891142937",
            RoomEpoch(7),
            "peer-alice",
            "mid-whisper-1",
            Tick::from_micros(32_000_000),
        ),
        Err(GrantError::Expired)
    );
}

#[test]
fn voice_scope_blocks_human_observer_and_expired_companion_leakage() {
    let scope = VoiceScope::Whisper {
        owner_peer_id: "alice".into(),
        scope_epoch: ScopeEpoch(11),
        target_agent_ids: vec!["cindy-advisor".into()],
    };
    assert!(scope.is_private());
    assert!(!scope.permits_recording_or_global_tap());

    // Never deliver Whisper to another human!
    assert!(!scope.permits_recipient(
        "alice",
        "bob",
        &EntityKind::Human,
        None,
        Tick::from_secs(10),
    ));

    // Never deliver Whisper to a room-wide observer tap!
    assert!(!scope.permits_recipient(
        "alice",
        "rec-1",
        &EntityKind::ObserverTap {
            observer_id: "rec-1".into(),
            consent_token: "ok".into(),
        },
        None,
        Tick::from_secs(10),
    ));

    // Deliver ONLY to Alice's non-expired targeted companion agent.
    assert!(scope.permits_recipient(
        "alice",
        "companion-slot-1",
        &EntityKind::CompanionAgent {
            agent_id: "cindy-advisor".into(),
            owner_peer_id: "alice".into(),
            lease_expires_at: Tick::from_secs(20),
        },
        None,
        Tick::from_secs(10),
    ));

    // Expired companion lease or another user's companion must be rejected.
    assert!(!scope.permits_recipient(
        "alice",
        "companion-slot-1",
        &EntityKind::CompanionAgent {
            agent_id: "cindy-advisor".into(),
            owner_peer_id: "alice".into(),
            lease_expires_at: Tick::from_secs(9),
        },
        None,
        Tick::from_secs(10),
    ));
    assert!(!scope.permits_recipient(
        "alice",
        "companion-slot-2",
        &EntityKind::CompanionAgent {
            agent_id: "cindy-advisor".into(),
            owner_peer_id: "bob".into(),
            lease_expires_at: Tick::from_secs(20),
        },
        None,
        Tick::from_secs(10),
    ));
}

#[test]
fn resume_ticket_enforces_domain_separation_between_waiting_and_admitted() {
    let codec = ResumeTicketCodec::new(b"resume-secret-key-fluxrtc-2026");
    let claims = ResumeTicketClaims {
        room_id: "room-42".into(),
        room_epoch: RoomEpoch(1),
        subject_fingerprint: "fp-abc".into(),
        display_name: "Tyrese".into(),
        issued_at_us: 100,
        expires_at_us: 500_000,
    };
    let waiting_tok = codec
        .encode(ResumeTicketKind::WaitingLobby, &claims)
        .expect("encode waiting ticket");

    // Waiting-lobby ticket MUST NOT verify as an admitted-session ticket!
    assert_eq!(
        codec.decode_and_verify(
            ResumeTicketKind::AdmittedSession,
            &waiting_tok,
            "room-42",
            RoomEpoch(1),
            Tick::from_micros(1_000),
        ),
        Err(GrantError::InvalidSignature)
    );

    let ok = codec
        .decode_and_verify(
            ResumeTicketKind::WaitingLobby,
            &waiting_tok,
            "room-42",
            RoomEpoch(1),
            Tick::from_micros(1_000),
        )
        .expect("valid waiting ticket");
    assert_eq!(ok, claims);
}

#[test]
fn companion_sanitizer_trims_dedupes_and_caps() {
    let mut raw = Vec::new();
    raw.push(CompanionBadge {
        agent_id: "  a1 \n".into(),
        display_name: "  Researcher ".into(),
        active: true,
    });
    raw.push(CompanionBadge {
        agent_id: "a1".into(),
        display_name: "Duplicate".into(),
        active: false,
    });
    for i in 0..25 {
        raw.push(CompanionBadge {
            agent_id: format!("bot-{i}"),
            display_name: format!("Bot {i}"),
            active: true,
        });
    }
    let clean = sanitize_companions(&raw);
    assert_eq!(clean.len(), MAX_COMPANION_AGENTS_PER_OWNER);
    assert_eq!(clean[0].agent_id, "a1");
    assert_eq!(clean[0].display_name, "Researcher");
}

#[test]
fn browser_v1_media_and_mapping_wire_contract() {
    let legacy = serde_json::json!({"type":"update_media_state","audio_muted":true,"video_muted":false,"screen_sharing":false});
    assert!(
        matches!(serde_json::from_value::<FluxClientMsg>(legacy).unwrap(),FluxClientMsg::UpdateMediaState{presentation_mids,..} if presentation_mids.is_empty())
    );
    for json in [
        serde_json::json!({"type":"peer_media_updated","peer_id":"p","audio_muted":true,"video_muted":false,"screen_sharing":true}),
        serde_json::json!({"type":"downlink_mapped","mid":"5","publisher_id":"p","kind":"screen_share","stream_id":"p-screen","generation":1}),
        serde_json::json!({"type":"downlink_unmapped","mid":"5","generation":2}),
        serde_json::json!({"type":"agent_turn_cancelled","reason":"stop"}),
    ] {
        let message: FluxServerMsg = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(serde_json::to_value(message).unwrap(), json);
    }
}

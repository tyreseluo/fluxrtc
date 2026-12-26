use fluxrtc_agent::*;
use fluxrtc_proto::{
    BargeInReason, CodecKind, IngressPacketRef, MediaKind, PeerKey, QualityLayer, RoomKey,
    ScopeEpoch, ScopedAudioTap, SendOutcome, TrackKey, VoiceScope,
};
use std::sync::Arc;

fn key(private: bool) -> StreamKey {
    StreamKey {
        source: PeerKey::new(10, 2),
        epoch: ScopeEpoch(7),
        private,
    }
}
fn frame(n: u64, private: bool) -> PcmFrame10ms {
    let key = key(private);
    PcmFrame10ms {
        source_peer: key.source,
        scope_epoch: key.epoch,
        turn_id: TurnId(1),
        pts_us: n * 10_000,
        is_private: private,
        ..Default::default()
    }
}
fn speech(n: u64) -> PcmFrame10ms {
    let mut frame = frame(n, false);
    for (i, sample) in frame.samples.iter_mut().enumerate() {
        *sample = if i % 40 < 20 { 3500 } else { -3500 };
    }
    frame
}
fn route(codec: CodecKind) -> AudioRoute {
    AudioRoute {
        room_id: "room".into(),
        owner_peer_id: "owner".into(),
        agent_id: "bot".into(),
        target_scope: VoiceScope::Public,
        codec,
    }
}
fn injector(codec: CodecKind) -> PacedAudioInjector {
    PacedAudioInjector::new(route(codec), Tick::ZERO, 0, 32).unwrap()
}
fn chunk(codec: CodecKind, turn: u64, value: u8) -> PacedAudioChunk {
    PacedAudioChunk {
        room_id: "room".into(),
        source_agent_id: "bot".into(),
        target_scope: VoiceScope::Public,
        turn_id: TurnId(turn),
        codec,
        samples_per_frame: codec.clock_rate() / 50,
        payload: vec![value],
    }
}
fn session() -> AgentSession {
    AgentSession::new(key(false), injector(CodecKind::Opus)).unwrap()
}

#[test]
fn exact_pcm_budget_and_wrap_order() {
    assert_eq!(PRE_ROLL_PCM_BYTES, 9600);
    let mut r = PreRollRing::new(key(false), TurnId(1));
    for n in 0..77 {
        assert!(r.push(frame(n, false)));
    }
    assert_eq!(r.len(), 30);
    let mut times = vec![];
    r.flush(|f| times.push(f.pts_us));
    assert_eq!(times, (47..77).map(|n| n * 10_000).collect::<Vec<_>>());
    assert!(r.is_empty());
}

#[test]
fn same_epoch_public_and_whisper_never_mix() {
    let mut r = PreRollRing::new(key(true), TurnId(1));
    assert!(r.push(frame(0, true)));
    assert!(!r.push(frame(1, false)));
    r.reset(key(false), TurnId(1));
    assert!(!r.push(frame(2, true)));
    assert!(r.push(frame(3, false)));
    let mut out = vec![];
    r.flush(|f| out.push(f));
    assert_eq!(out, [frame(3, false)]);
}

#[test]
fn stale_peer_epoch_or_turn_cannot_resurrect_history() {
    let mut r = PreRollRing::new(key(false), TurnId(1));
    r.push(frame(0, false));
    let stale = frame(1, false);
    r.reset(
        StreamKey {
            epoch: ScopeEpoch(8),
            ..key(false)
        },
        TurnId(1),
    );
    assert!(r.is_empty());
    assert!(!r.push(stale));
    r.reset(
        StreamKey {
            source: PeerKey::new(10, 3),
            ..key(false)
        },
        TurnId(1),
    );
    assert!(!r.push(stale));
    r.reset(key(false), TurnId(2));
    assert!(!r.push(stale));
    r.revoke();
    assert!(!r.push(PcmFrame10ms {
        turn_id: TurnId(2),
        ..stale
    }));
    r.flush(|_| panic!("revoked"));
}

#[test]
fn spsc_drop_incoming_counts_only_overflow() {
    let (mut tx, mut rx) = audio_bus(key(false), TurnId(1), 2);
    assert_eq!(tx.try_push_frame(frame(0, true)), SendOutcome::ScopeRevoked);
    assert_eq!(
        tx.try_push_frame(PcmFrame10ms {
            turn_id: TurnId(8),
            ..frame(0, false)
        }),
        SendOutcome::Expired
    );
    for n in 0..100 {
        let result = tx.try_push_frame(frame(n, false));
        assert_eq!(
            result,
            if n < 2 {
                SendOutcome::Queued
            } else {
                SendOutcome::QueueFull
            }
        );
    }
    assert_eq!(tx.gap_frames(), 98);
    assert_eq!(rx.gap_frames(), 98);
    assert_eq!(rx.try_pop_frame(), Some(frame(0, false)));
    rx.revoke();
    assert_eq!(rx.try_pop_frame(), None);
    assert_eq!(
        tx.try_push_frame(frame(101, false)),
        SendOutcome::ScopeRevoked
    );
}

#[test]
fn concurrent_bus_conserves_frames_and_order() {
    let (mut tx, mut rx) = audio_bus(key(false), TurnId(1), 8);
    let worker = std::thread::spawn(move || {
        for n in 0..10_000 {
            tx.try_push_frame(frame(n, false));
        }
    });
    let mut delivered = 0;
    let mut previous = None;
    while delivered + rx.gap_frames() < 10_000 {
        if let Some(f) = rx.try_pop_frame() {
            assert!(previous.is_none_or(|pts| pts < f.pts_us));
            previous = Some(f.pts_us);
            delivered += 1;
        } else if worker.is_finished() {
            break;
        }
    }
    worker.join().unwrap();
    while rx.try_pop_frame().is_some() {
        delivered += 1;
    }
    assert_eq!(delivered + rx.gap_frames(), 10_000);
}

#[test]
fn tap_rejects_other_rooms_recipients_and_planes_before_decode() {
    let (tx, mut rx) = audio_bus(key(false), TurnId(1), 1);
    let target = PeerKey::new(3, 1);
    let room = RoomKey::new(2, 2);
    let mut calls = 0;
    let mut tap = AudioTap::new(tx, room, target, VoiceScope::Public, |_| {
        calls += 1;
        Some(frame(1, false))
    });
    let mut p = IngressPacketRef {
        room,
        publisher: key(false).source,
        track: TrackKey::new(1, 1),
        kind: MediaKind::Audio,
        codec: CodecKind::Opus,
        layer: Some(QualityLayer::AudioOnly),
        scope: &VoiceScope::Public,
        scope_epoch: key(false).epoch,
        header: Default::default(),
        video_meta: None,
        payload: &[],
        arrival: Tick::ZERO,
    };
    assert_eq!(
        tap.try_tap_audio(PeerKey::INVALID, &p),
        SendOutcome::ScopeRevoked
    );
    p.room = RoomKey::INVALID;
    assert_eq!(tap.try_tap_audio(target, &p), SendOutcome::ScopeRevoked);
    p.room = room;
    assert_eq!(tap.try_tap_audio(target, &p), SendOutcome::Queued);
    let whisper = VoiceScope::Whisper {
        owner_peer_id: "owner".into(),
        scope_epoch: p.scope_epoch,
        target_agent_ids: vec!["bot".into()],
    };
    p.scope = &whisper;
    assert_eq!(tap.try_tap_audio(target, &p), SendOutcome::ScopeRevoked);
    assert_eq!(calls, 1);
    assert_eq!(rx.try_pop_frame(), Some(frame(1, false)));
}

#[test]
fn vad_ignores_dc_and_hiss_and_adapts() {
    let mut vad = VadEngine::new();
    let mut f = frame(0, false);
    f.samples.fill(i16::MIN);
    assert!(!vad.push(&f).speech);
    for (i, s) in f.samples.iter_mut().enumerate() {
        *s = if i % 2 == 0 { 400 } else { -400 };
    }
    for _ in 0..100 {
        assert!(!vad.push(&f).active);
    }
    let d = vad.push(&f);
    assert!(d.noise_floor > 300. && d.zero_crossings == 159);
    assert!(vad.push(&speech(1)).active);
}

#[test]
fn vad_first_10ms_and_smoothed_tail() {
    let mut v = VadEngine::new();
    assert!(v.push(&speech(0)).active);
    let tail = v.push(&frame(1, false));
    assert!(tail.speech && !tail.active);
    for i in 2..10 {
        v.push(&frame(i, false));
    }
    assert!(!v.push(&frame(11, false)).speech);
}

#[test]
fn partial_final_punctuation_shortens_pause() {
    let mut t = TurnDetector::new();
    let voice = VadEngine::new().push(&speech(0));
    let silent = VadDecision::default();
    assert_eq!(t.step(voice, None, Tick::ZERO), TurnStep::SpeechStart);
    assert_eq!(
        t.step(silent, None, Tick::from_millis(180)),
        TurnStep::SpeechContinue
    );
    assert_eq!(
        t.step(silent, Some("结束。"), Tick::from_millis(190)),
        TurnStep::TurnEnd
    );
    assert_eq!(t.step(silent, None, Tick::from_millis(200)), TurnStep::Idle);
}

#[test]
fn session_flushes_full_300ms_then_exact_onset() {
    let mut s = session();
    let mut out = vec![];
    for i in 0..40 {
        let f = frame(i, false);
        s.push_frame(f, None, Tick(f.pts_us), |f| out.push(f))
            .unwrap();
    }
    assert!(out.is_empty());
    let onset = speech(40);
    let event = s
        .push_frame(onset, None, Tick(onset.pts_us), |f| out.push(f))
        .unwrap();
    assert_eq!(event.step, TurnStep::SpeechStart);
    assert_eq!(out.len(), 31);
    assert_eq!(out[0], frame(10, false));
    assert_eq!(out[30], onset);
    s.push_frame(speech(41), None, Tick(410_000), |f| out.push(f))
        .unwrap();
    assert_eq!(out.len(), 32);
    assert_eq!(s.presence().mode(), AgentPresenceMode::ShadowListener);
}

#[test]
fn transient_duck_recovers_without_cancelling() {
    let mut s = session();
    s.set_tts_active(true);
    s.push_frame(speech(0), None, Tick::ZERO, |_| {}).unwrap();
    assert_eq!(s.injector().duck_gain(), 0.15);
    s.push_frame(frame(1, false), None, Tick(10_000), |_| {})
        .unwrap();
    assert_eq!(s.injector().duck_gain(), 1.);
    assert_eq!(s.token().id(), TurnId(1));
}

#[test]
fn interruption_invalidates_producer_queue_and_playback_and_preserves_consonant() {
    let mut s = session();
    let tx = s.injector().producer();
    for i in 0..10 {
        tx.try_push_chunk(chunk(CodecKind::Opus, 1, i)).unwrap();
    }
    let issued = s.poll_audio(Tick::ZERO).unwrap();
    s.set_tts_active(true);
    let mut captured = vec![];
    s.push_frame(speech(1), None, Tick(10_000), |f| captured.push(f))
        .unwrap();
    assert_eq!(issued.playback().unwrap().1, 0.15);
    let step = s
        .push_frame(speech(2), None, Tick(20_000), |f| captured.push(f))
        .unwrap();
    assert_eq!(step.step, TurnStep::BargeInInterrupt);
    let notice = step.notice.unwrap();
    assert_eq!(notice.reason, BargeInReason::NearEndSpeechDetected);
    assert_eq!(notice.detected_at, Tick(20_000));
    assert_eq!(notice.next_turn, TurnId(2));
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0].samples, speech(1).samples);
    assert_eq!(captured[0].turn_id, TurnId(2));
    assert!(issued.playback().is_none());
    assert_eq!(s.injector().queued(), 0);
    assert_eq!(s.injector().metrics().purged, 9);
    assert_eq!(
        tx.try_push_chunk(chunk(CodecKind::Opus, 2, 21)),
        Err(PaceError::StaleTurn)
    );
    assert_eq!(
        s.injector().try_push_chunk(chunk(CodecKind::Opus, 1, 22)),
        Err(PaceError::StaleTurn)
    );
    s.injector()
        .try_push_chunk(chunk(CodecKind::Opus, 2, 42))
        .unwrap();
    assert_eq!(
        s.poll_audio(Tick(20_000))
            .unwrap()
            .playback()
            .unwrap()
            .0
            .payload,
        [42]
    );
}

#[test]
fn racing_late_producer_cannot_contaminate_replacement_queue() {
    let mut p = injector(CodecKind::Opus);
    let old = Arc::new(p.producer());
    let tx = old.clone();
    let writer = std::thread::spawn(move || {
        for _ in 0..2000 {
            let _ = tx.try_push_chunk(chunk(CodecKind::Opus, 1, 0));
        }
    });
    p.interrupt(BargeInReason::ExplicitUserCancel, Tick::ZERO);
    p.try_push_chunk(chunk(CodecKind::Opus, 2, 1)).unwrap();
    writer.join().unwrap();
    assert_eq!(p.queued(), 1);
    assert_eq!(
        p.poll(Tick::ZERO).unwrap().playback().unwrap().0.payload,
        [1]
    );
}

#[test]
fn scope_revocation_is_terminal_for_all_paths() {
    let mut s = session();
    s.push_frame(frame(1, false), None, Tick(10_000), |_| {})
        .unwrap();
    let token = s.token();
    s.revoke(Tick(20_000));
    assert!(!token.is_current() && !s.token().is_current());
    assert_eq!(
        s.push_frame(speech(3), None, Tick(30_000), |_| panic!())
            .unwrap_err(),
        TurnError::Cancelled
    );
    assert_eq!(
        s.injector().try_push_chunk(chunk(CodecKind::Opus, 2, 1)),
        Err(PaceError::StaleTurn)
    );
}

#[test]
fn private_input_requires_matching_earpiece_output() {
    assert!(AgentSession::new(key(true), injector(CodecKind::Opus)).is_err());
    let mut r = route(CodecKind::Opus);
    r.target_scope = VoiceScope::EarPiece {
        agent_id: "bot".into(),
        owner_peer_id: "owner".into(),
        owner_device_id: Some("device".into()),
        scope_epoch: key(true).epoch,
    };
    let p = PacedAudioInjector::new(r, Tick::ZERO, 0, 5).unwrap();
    assert_eq!(
        p.try_push_chunk(chunk(CodecKind::Opus, 1, 0)),
        Err(PaceError::WrongRoute)
    );
    let mut s = AgentSession::new(key(true), p).unwrap();
    assert_eq!(
        s.push_frame(speech(0), None, Tick::ZERO, |_| panic!())
            .unwrap_err(),
        TurnError::WrongStream
    );
}

#[test]
fn absolute_rtp_clocks_and_wrap() {
    for (codec, step) in [
        (CodecKind::Opus, 960),
        (CodecKind::G722, 160),
        (CodecKind::Pcmu, 160),
        (CodecKind::Pcma, 160),
    ] {
        let mut p = PacedAudioInjector::new(route(codec), Tick(37), u32::MAX - 10, 4).unwrap();
        for i in 0..3 {
            p.try_push_chunk(chunk(codec, 1, i)).unwrap();
        }
        assert!(p.poll(Tick(36)).is_none());
        for i in 0..3 {
            let packet = p.poll(Tick(37 + 20_000 * i + 500)).unwrap();
            assert_eq!(
                packet.rtp_timestamp,
                (u32::MAX - 10).wrapping_add(i as u32 * step)
            );
            assert_eq!(packet.scheduled_at, Tick(37 + 20_000 * i));
            assert!(p.poll(Tick(37 + 20_000 * i + 501)).is_none());
        }
    }
}

#[test]
fn late_poll_skips_slots_without_bursts() {
    let mut p = injector(CodecKind::Opus);
    for i in 0..20 {
        p.try_push_chunk(chunk(CodecKind::Opus, 1, i)).unwrap();
    }
    assert!(p.poll(Tick::ZERO).is_some());
    let packet = p.poll(Tick(201_111)).unwrap();
    assert_eq!(packet.playback().unwrap().0.payload, [10]);
    assert_eq!(packet.rtp_timestamp, 9600);
    assert_eq!(p.metrics().late_drops, 9);
    assert_eq!(p.metrics().missed_slots, 9);
    assert!(p.poll(Tick(201_111)).is_none());
    assert!(p.poll(Tick(20_000)).is_none());
    assert_eq!(p.next_deadline(), Tick(221_111));
}

#[test]
fn bounded_pacer_rejects_mismatched_duration_video_and_overflow() {
    assert!(PacedAudioInjector::new(route(CodecKind::H264), Tick::ZERO, 0, 1).is_err());
    let p = PacedAudioInjector::new(route(CodecKind::G722), Tick::ZERO, 0, 1).unwrap();
    let mut c = chunk(CodecKind::G722, 1, 0);
    c.samples_per_frame = 960;
    assert_eq!(p.try_push_chunk(c.clone()), Err(PaceError::InvalidPacket));
    c.samples_per_frame = 320;
    p.try_push_chunk(c.clone()).unwrap();
    assert_eq!(p.try_push_chunk(c), Err(PaceError::Full));
}

#[test]
fn tap_splits_twenty_ms_and_counts_lost_blocks() {
    let (tx, mut rx) = audio_bus(key(false), TurnId(1), 2);
    let target = PeerKey::new(3, 1);
    let room = RoomKey::new(2, 2);
    let mut tap = AudioTap::new(tx, room, target, VoiceScope::Public, |_| {
        [frame(1, false), frame(2, false)]
    });
    let packet = IngressPacketRef {
        room,
        publisher: key(false).source,
        track: TrackKey::new(1, 1),
        kind: MediaKind::Audio,
        codec: CodecKind::Opus,
        layer: None,
        scope: &VoiceScope::Public,
        scope_epoch: key(false).epoch,
        header: Default::default(),
        video_meta: None,
        payload: &[],
        arrival: Tick::ZERO,
    };
    assert_eq!(tap.try_tap_audio(target, &packet), SendOutcome::Queued);
    assert_eq!(tap.try_tap_audio(target, &packet), SendOutcome::QueueFull);
    assert_eq!(rx.gap_frames(), 2);
    assert_eq!(rx.try_pop_frame(), Some(frame(1, false)));
    assert_eq!(rx.try_pop_frame(), Some(frame(2, false)));
}

#[test]
fn two_sides_of_a_late_boundary_cannot_burst() {
    let mut p = injector(CodecKind::Opus);
    for i in 0..12 {
        p.try_push_chunk(chunk(CodecKind::Opus, 1, i)).unwrap();
    }
    assert!(p.poll(Tick::ZERO).is_some());
    assert_eq!(p.poll(Tick(199_999)).unwrap().scheduled_at, Tick(180_000));
    assert_eq!(p.next_deadline(), Tick(219_999));
    for now in [200_000, 210_000, 219_998] {
        assert!(p.poll(Tick(now)).is_none());
    }
    assert_eq!(p.poll(Tick(219_999)).unwrap().rtp_timestamp, 10 * 960);
    assert!(p.poll(Tick(220_000)).is_none());
    assert_eq!(p.next_deadline(), Tick(239_999));
    assert_eq!(p.poll(Tick(239_999)).unwrap().rtp_timestamp, 11 * 960);
}

#[test]
fn synchronous_cut_invalidates_playback_before_returning() {
    let mut p = injector(CodecKind::Opus);
    let mut timings = Vec::new();
    for i in 0..128 {
        let now = Tick(i * PACKET_US);
        let tx = p.producer();
        for j in 0..32 {
            tx.try_push_chunk(chunk(CodecKind::Opus, i + 1, j)).unwrap();
        }
        let issued = p.poll(now).unwrap();
        let start = std::time::Instant::now();
        p.interrupt(BargeInReason::NearEndSpeechDetected, now);
        assert!(issued.playback().is_none());
        timings.push(start.elapsed());
        assert_eq!(p.queued(), 0);
    }
    assert_eq!(p.metrics().purged, 128 * 31);
    timings.sort_unstable();
    // Diagnostics only. CI scheduling pauses are outside the runtime's control.
    eprintln!(
        "Synchronous cut + 31 packet queue swap + playback check p50 {:?}, p99 {:?}",
        timings[63], timings[126]
    );
}

#[test]
fn split_packet_same_processing_tick_still_interrupts() {
    let mut s = session();
    s.set_tts_active(true);
    let mut out = Vec::new();
    let arrival = Tick(724_066);
    for n in [0, 1] {
        let event = s
            .push_frame(speech(n), None, arrival, |f| out.push(f.pts_us))
            .unwrap();
        if n == 0 {
            assert_eq!(event.step, TurnStep::Idle);
            assert_eq!(s.injector().duck_gain(), 0.15);
        } else {
            assert_eq!(event.step, TurnStep::BargeInInterrupt);
            assert_eq!(event.notice.unwrap().detected_at, arrival);
        }
    }
    assert_eq!(out, [0, 10_000]);
}

#[test]
fn processing_jitter_does_not_change_confirmation_or_silence() {
    let mut s = session();
    s.set_tts_active(true);
    s.push_frame(speech(12), None, Tick(1_000), |_| panic!())
        .unwrap();
    let burst = Tick(970_000);
    let event = s.push_frame(speech(13), None, burst, |_| {}).unwrap();
    assert_eq!(event.step, TurnStep::BargeInInterrupt);
    let silent = |n| PcmFrame10ms {
        turn_id: TurnId(2),
        ..frame(n, false)
    };
    assert_eq!(
        s.push_frame(silent(14), None, Tick(2_000_000), |_| {})
            .unwrap()
            .step,
        TurnStep::SpeechContinue
    );
    assert_eq!(
        s.push_frame(silent(45), None, Tick(2_000_000), |_| {})
            .unwrap()
            .step,
        TurnStep::TurnEnd
    );
}

#[test]
fn missing_capture_block_restarts_candidate() {
    let mut s = session();
    let mut out = Vec::new();
    s.set_tts_active(true);
    for n in [0, 2, 2] {
        assert_eq!(
            s.push_frame(speech(n), None, Tick::ZERO, |_| panic!())
                .unwrap()
                .step,
            TurnStep::Idle
        );
    }
    let event = s
        .push_frame(speech(3), None, Tick::ZERO, |f| out.push(f.pts_us))
        .unwrap();
    assert_eq!(event.step, TurnStep::BargeInInterrupt);
    assert_eq!(out, [20_000, 30_000]);
}

#[test]
fn transcript_never_retags_a_stale_candidate() {
    let mut s = session();
    let mut out = Vec::new();
    s.set_tts_active(true);
    s.push_frame(speech(1), None, Tick(42), |_| panic!())
        .unwrap();
    let result = s
        .push_frame(speech(150), Some("stop"), Tick(43), |f| out.push(f.pts_us))
        .unwrap();
    assert_eq!(result.step, TurnStep::BargeInInterrupt);
    assert_eq!(out, [1_500_000]);
}

#[test]
fn idle_clock_debt_does_not_consume_fresh_packets() {
    let mut p = injector(CodecKind::Opus);
    let tx = p.producer();
    for n in [0, 1] {
        if n == 0 {
            assert!(p.poll(Tick(20_000)).is_none());
        }
        for i in 0..5 {
            tx.try_push_chunk(chunk(CodecKind::Opus, 1, i)).unwrap();
        }
        let start = 1_999_999 + n * 4_000_000;
        for i in 0..5 {
            let now = Tick(start + i * PACKET_US);
            let packet = p.poll(now).unwrap();
            assert_eq!(packet.scheduled_at, now);
            assert_eq!(packet.playback().unwrap().0.payload, [i as u8]);
            assert_eq!(p.next_deadline(), now.saturating_add_us(PACKET_US));
        }
    }
    assert_eq!(p.metrics().late_drops, 0);
    assert_eq!(p.metrics().missed_slots, 0);
}

#[test]
fn packed_slots_round_trip_signed_samples_and_wrap_at_arbitrary_capacity() {
    for capacity in [1, 3, 5] {
        let (mut tx, mut rx) = audio_bus(key(true), TurnId(1), capacity);
        for i in 0..50 {
            let mut input = frame(i, true);
            input.samples =
                std::array::from_fn(|j| (i as i16).wrapping_add((j as i16).wrapping_mul(743)));
            input.samples[0] = i16::MIN;
            input.samples[159] = i16::MAX;
            assert_eq!(tx.try_push_frame(input), SendOutcome::Queued);
            assert_eq!(rx.try_pop_frame(), Some(input));
            assert!(rx.try_pop_frame().is_none());
        }
    }
}

#[test]
fn repeated_cuts_without_intervening_producers_keep_queues_isolated() {
    let mut p = injector(CodecKind::Opus);
    let tx = p.producer();
    tx.try_push_chunk(chunk(CodecKind::Opus, 1, 3)).unwrap();
    for _ in 0..64 {
        p.interrupt(BargeInReason::ExplicitUserCancel, Tick::ZERO);
    }
    assert_eq!(p.metrics().purged, 1);
    assert_eq!(
        tx.try_push_chunk(chunk(CodecKind::Opus, 1, 1)),
        Err(PaceError::StaleTurn)
    );
    p.try_push_chunk(chunk(CodecKind::Opus, 65, 7)).unwrap();
    assert_eq!(
        p.poll(Tick::ZERO).unwrap().playback().unwrap().0.payload,
        [7]
    );
}

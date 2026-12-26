use fluxrtc_agent::*;
use fluxrtc_proto::{
    ActionApprovalDecision, ActionProposal, ActionProposalStatus as Status, FluxClientMsg,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Barrier,
};

fn draft(payload: &str) -> ActionDraft {
    ActionDraft {
        proposal_id: "p".into(),
        title: "Review".into(),
        summary: "Check item".into(),
        action_kind: "ticket".into(),
        payload_json: payload.into(),
    }
}
fn decision(p: &ActionProposal) -> ActionApprovalDecision {
    ActionApprovalDecision {
        proposal_id: p.proposal_id.clone(),
        room_id: "r".into(),
        approver_peer_id: "alice".into(),
        expected_version: p.version,
        expected_payload_sha256: p.payload_sha256.clone(),
        approved: true,
        decided_at_us: 1,
    }
}
struct Counter(Arc<AtomicUsize>);
impl ActionDispatchSink for Counter {
    fn dispatch(&self, p: &ActionProposal) -> Result<String, String> {
        assert_eq!(p.status, Status::Approved);
        assert_eq!(
            p.payload_sha256,
            ActionProposal::compute_payload_sha256(&p.payload_json)
        );
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(format!("p-{}", p.version))
    }
}
fn fixture() -> (ActionGate<Counter>, ActionProposal, Arc<AtomicUsize>) {
    let count = Arc::new(AtomicUsize::new(0));
    let gate = ActionGate::new("r", "alice", "bot", Counter(count.clone()));
    let p = gate.propose(draft("{}"), Tick(100), Tick::ZERO).unwrap();
    (gate, p, count)
}

#[test]
fn proposal_is_pending_and_digest_binds_exact_bytes() {
    let (gate, p, calls) = fixture();
    assert_eq!(p.version, 1);
    assert_eq!(p.status, Status::Pending);
    assert_eq!(
        p.payload_sha256,
        "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
    );
    assert_eq!(gate.propose(draft("{}"), Tick(100), Tick(2)).unwrap(), p);
    assert_eq!(
        gate.propose(draft("bad json"), Tick(100), Tick(2)),
        Err(GateError::InvalidDraft)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn connection_and_decision_owner_and_room_are_independently_required() {
    let (gate, p, calls) = fixture();
    let mut d = decision(&p);
    assert_eq!(
        gate.decide("bob", &d, Tick(3)),
        Err(GateError::Unauthorized)
    );
    d.approver_peer_id = "bob".into();
    assert_eq!(
        gate.decide("alice", &d, Tick(3)),
        Err(GateError::Unauthorized)
    );
    let mut d = decision(&p);
    d.room_id = "other".into();
    assert_eq!(gate.decide("alice", &d, Tick(3)), Err(GateError::WrongRoom));
    let mut d = decision(&p);
    d.proposal_id = "unknown".into();
    assert_eq!(
        gate.decide("alice", &d, Tick(3)),
        Err(GateError::UnknownProposal)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn tampering_cannot_authorize_either_transition() {
    let (gate, p, calls) = fixture();
    for approved in [false, true] {
        let mut d = decision(&p);
        d.approved = approved;
        d.expected_payload_sha256 = ActionProposal::compute_payload_sha256("{ }");
        assert_eq!(
            gate.decide("alice", &d, Tick(1)),
            Err(GateError::WrongDigest)
        );
        d.expected_payload_sha256.clone_from(&p.payload_sha256);
        d.expected_version = 0;
        assert_eq!(
            gate.decide("alice", &d, Tick(1)),
            Err(GateError::WrongVersion)
        );
    }
    assert_eq!(gate.inspect("p", Tick(2)).unwrap().status, Status::Pending);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn expiry_uses_server_time_even_for_backdated_click() {
    let (gate, p, calls) = fixture();
    let d = decision(&p);
    assert_eq!(gate.decide("alice", &d, Tick(100)), Err(GateError::Expired));
    assert_eq!(
        gate.inspect("p", Tick(101)).unwrap().status,
        Status::Expired
    );
    assert_eq!(gate.decide("alice", &d, Tick(2)), Err(GateError::Expired));
    assert_eq!(
        gate.propose(draft("{}"), Tick(100), Tick(100)),
        Err(GateError::Expired)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn dismissal_is_terminal_and_replayable_without_side_effects() {
    let (gate, p, calls) = fixture();
    let mut d = decision(&p);
    d.approved = false;
    let receipt = gate.decide("alice", &d, Tick(3)).unwrap();
    assert_eq!(receipt.status, Status::Dismissed);
    assert!(receipt.dispatch_id.is_none());
    assert_eq!(gate.decide("alice", &d, Tick(4)).unwrap(), receipt);
    d.approved = true;
    assert_eq!(gate.decide("alice", &d, Tick(5)), Err(GateError::Conflict));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn version_increments_even_on_metadata_or_expiry_changes() {
    let (gate, p, calls) = fixture();
    let msg = FluxClientMsg::DecideActionProposal {
        decision: decision(&p),
    };
    let receipt = gate.handle("alice", &msg, Tick(3)).unwrap();
    assert_eq!(receipt.dispatch_id.as_deref(), Some("p-1"));
    let change = gate.propose(draft("{ }"), Tick(100), Tick(4)).unwrap();
    assert_eq!(change.status, Status::Pending);
    assert_eq!(change.version, 2);
    assert_ne!(change.payload_sha256, p.payload_sha256);
    assert_eq!(
        gate.handle("alice", &msg, Tick(6)),
        Err(GateError::WrongVersion)
    );
    let mut v3 = draft("{ }");
    v3.action_kind = "note".into();
    assert_eq!(
        gate.propose(v3.clone(), Tick(100), Tick(7))
            .unwrap()
            .version,
        3
    );
    assert_eq!(gate.propose(v3, Tick(200), Tick(8)).unwrap().version, 4);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn concurrent_replays_dispatch_exactly_once() {
    let (gate, p, calls) = fixture();
    let gate = Arc::new(gate);
    let barrier = Arc::new(Barrier::new(12));
    let threads = (0..12)
        .map(|_| {
            let gate = gate.clone();
            let barrier = barrier.clone();
            let d = decision(&p);
            std::thread::spawn(move || {
                barrier.wait();
                gate.decide("alice", &d, Tick(2)).unwrap()
            })
        })
        .collect::<Vec<_>>();
    let expected = threads
        .into_iter()
        .map(|t| t.join().unwrap())
        .collect::<Vec<_>>();
    assert!(expected.iter().all(|r| *r == expected[0]));
    assert_eq!(
        gate.decide("alice", &decision(&p), Tick(200)).unwrap(),
        expected[0]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn failures_are_cached_to_avoid_ambiguous_retries() {
    let calls = AtomicUsize::new(0);
    let gate = ActionGate::new("r", "alice", "bot", |_: &ActionProposal| {
        calls.fetch_add(1, Ordering::Relaxed);
        Err("unknown outcome".to_string())
    });
    let p = gate.propose(draft("{}"), Tick(20), Tick(1)).unwrap();
    for _ in 0..2 {
        assert!(matches!(
            gate.decide("alice", &decision(&p), Tick(3)),
            Err(GateError::Dispatch(_))
        ));
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[test]
fn conflicting_decisions_have_exactly_one_winner() {
    let (gate, p, calls) = fixture();
    let barrier = Barrier::new(2);
    let (approve, dismiss) = std::thread::scope(|s| {
        let approval = s.spawn(|| {
            barrier.wait();
            gate.decide("alice", &decision(&p), Tick(5))
        });
        let mut d = decision(&p);
        d.approved = false;
        barrier.wait();
        let dismissal = gate.decide("alice", &d, Tick(5));
        (approval.join().unwrap(), dismissal)
    });
    let winner = gate.inspect("p", Tick(6)).unwrap().status;
    match (approve, dismiss) {
        (Ok(r), Err(GateError::Conflict)) => {
            assert_eq!(winner, Status::Approved);
            assert_eq!(r.status, winner);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
        (Err(GateError::Conflict), Ok(r)) => {
            assert_eq!(winner, Status::Dismissed);
            assert_eq!(r.status, winner);
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }
        results => panic!("inconsistent decisions {results:?}"),
    }
}

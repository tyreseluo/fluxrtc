use crate::{Tick, TurnId};
use fluxrtc_proto::{BargeInNotice, BargeInReason};
use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};
use tokio::{sync::Notify, time::Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnError {
    Cancelled,
    Deadline,
    Closed,
    Full,
    WrongStream,
    TooLarge,
}

struct Clock {
    id: AtomicU64,
    closed: AtomicBool,
    ducked: AtomicBool,
    notify: Notify,
}

/// A snapshot, never an auto-updating pointer to the newest turn.
#[derive(Clone)]
pub struct TurnToken {
    clock: Arc<Clock>,
    id: TurnId,
}
impl TurnToken {
    pub fn id(&self) -> TurnId {
        self.id
    }
    pub fn is_current(&self) -> bool {
        !self.clock.closed.load(Ordering::Acquire)
            && self.clock.id.load(Ordering::Acquire) == self.id.0
    }
    pub fn duck_gain(&self) -> f32 {
        let ducked = self.clock.ducked.load(Ordering::Acquire);
        if !self.is_current() {
            0.
        } else if ducked {
            0.15
        } else {
            1.
        }
    }
    pub async fn cancelled(&self) {
        loop {
            // Register before testing the generation: no lost wake between
            // checking the counter and first polling the notification.
            let notified = self.clock.notify.notified();
            if !self.is_current() {
                return;
            }
            notified.await;
        }
    }
    /// Drops the in-flight backend future on cancellation or deadline. No
    /// timeout re-arming when a backend makes incremental progress.
    pub async fn run_until<T>(
        &self,
        deadline: Instant,
        work: impl Future<Output = T>,
    ) -> Result<T, TurnError> {
        if !self.is_current() {
            return Err(TurnError::Cancelled);
        }
        if Instant::now() >= deadline {
            return Err(TurnError::Deadline);
        }
        tokio::select! {
            biased;
            _=self.cancelled()=>Err(TurnError::Cancelled),
            _=tokio::time::sleep_until(deadline)=>Err(TurnError::Deadline),
            value=work=>{
                if !self.is_current(){Err(TurnError::Cancelled)}
                else if Instant::now()>=deadline{Err(TurnError::Deadline)}
                else{Ok(value)}
            }
        }
    }
}

pub struct BargeInController {
    room: String,
    owner: String,
    token: TurnToken,
}
impl BargeInController {
    pub fn new(room: impl Into<String>, owner: impl Into<String>, turn: TurnId) -> Self {
        let clock = Arc::new(Clock {
            id: AtomicU64::new(turn.0),
            closed: AtomicBool::new(false),
            ducked: AtomicBool::new(false),
            notify: Notify::new(),
        });
        Self {
            room: room.into(),
            owner: owner.into(),
            token: TurnToken { clock, id: turn },
        }
    }
    pub fn token(&self) -> TurnToken {
        self.token.clone()
    }
    pub fn turn_id(&self) -> TurnId {
        self.token.id
    }
    pub fn set_ducked(&self, ducked: bool) {
        self.token.clock.ducked.store(ducked, Ordering::Release);
    }
    pub fn duck_gain(&self) -> f32 {
        self.token.duck_gain()
    }
    pub(crate) fn advance(&mut self, revoke: bool) -> TurnId {
        let cancelled_turn = self.token.id;
        let next_turn = TurnId(
            cancelled_turn
                .0
                .checked_add(1)
                .expect("turn generation exhausted"),
        );
        self.token.clock.id.store(next_turn.0, Ordering::Release);
        if revoke {
            self.token.clock.closed.store(true, Ordering::Release);
        }
        self.token.clock.notify.notify_waiters();
        self.token.id = next_turn;
        self.set_ducked(false);
        next_turn
    }
    pub fn interrupt(&mut self, reason: BargeInReason, now: Tick) -> BargeInNotice {
        let cancelled_turn = self.token.id;
        let next_turn = self.advance(reason == BargeInReason::ScopeRevoked);
        BargeInNotice {
            room_id: self.room.clone(),
            owner_peer_id: self.owner.clone(),
            cancelled_turn,
            next_turn,
            detected_at: now,
            reason,
        }
    }
}
impl Drop for BargeInController {
    fn drop(&mut self) {
        self.token.clock.closed.store(true, Ordering::Release);
        self.token.clock.notify.notify_waiters();
    }
}

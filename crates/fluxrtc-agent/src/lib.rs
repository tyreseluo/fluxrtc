//! Room-local, generation-gated voice processing. Only the PCM producer is
//! intended to run on the media thread. All clocks are supplied by the host.
#![forbid(unsafe_code)]

pub mod action_gate;
pub mod backends;
pub mod barge_in;
pub mod bus;
pub mod pacer;
pub mod preroll;
pub mod session;
pub mod turn;
pub mod vad;

pub use action_gate::*;
pub use backends::*;
pub use barge_in::*;
pub use bus::*;
pub use fluxrtc_proto;
pub use fluxrtc_proto::{PacedAudioChunk, PcmFrame10ms, Tick, TurnId};
pub use pacer::*;
pub use preroll::*;
pub use session::*;
pub use turn::*;
pub use vad::*;

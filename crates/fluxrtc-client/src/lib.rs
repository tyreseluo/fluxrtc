//! Platform-neutral, single-writer media primitives. All deadlines use the
//! caller's monotonic clock, independent of a UI, executor or crypto provider.
#![forbid(unsafe_code)]
pub use fluxrtc_proto;
pub mod jitter;
pub mod quality;
pub mod red_uplink;
pub mod video_reassembly;
pub mod whisper;
pub use jitter::JitterBuffer;
pub use quality::NetworkQuality;
pub use red_uplink::RedUplinkController;
pub use whisper::{WhisperRequestId, WhisperUplinkController};

/// Leaves space for RTP extensions, RTX, SRTP, UDP and IPv6 on a 1280-byte path.
pub const MAX_PAYLOAD: usize = 1140;

//! Reference adapters only. Timing and allocation probes run in separate processes.
#![forbid(unsafe_code)]
pub use fluxrtc_proto;
pub mod route;
pub mod voice;
pub mod adapters {
    pub mod livekit;
    pub mod rtc;
}
pub mod report;
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub mod lifecycle;

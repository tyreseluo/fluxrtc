//! FluxRTC Sans-I/O protocol primitives, generational handles, cryptographic
//! Whisper/Resume capability verifiers, and zero-allocation engine port traits.
//!
//! Kept strictly free of Tokio, `str0m`, socket I/O, and host UI frameworks so
//! every core, transport, agent, client, server, and simulator crate shares one
//! deterministic contract.
#![forbid(unsafe_code)]

pub mod agent;
pub mod ids;
pub mod media;
pub mod ports;
pub mod scope;
pub mod signal;
pub mod telemetry;

pub use agent::*;
pub use ids::*;
pub use media::*;
pub use ports::*;
pub use scope::*;
pub use signal::*;
pub use telemetry::*;

#[cfg(test)]
mod tests;

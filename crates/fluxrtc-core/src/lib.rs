//! Single-writer, Sans-I/O media router. Time comes from the shard's monotonic clock.
#![forbid(unsafe_code)]

pub use fluxrtc_proto;
pub mod bwe;
pub mod gop_cache;
pub mod router;
pub mod slab;
pub use bwe::*;
pub use gop_cache::*;
pub use router::*;

#[cfg(test)]
mod tests;

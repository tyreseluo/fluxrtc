//! Room-sharded ICE-lite WebRTC transport. The application owns policy and
//! assigns unique generational peer slots within a shard.
//!
//! Use [Mux::bind_with] to construct an independent router per worker. Use
//! [Mux::call] for signaling, [Shard::join] to allocate a peer and
//! [Shard::with_peer] to apply an offer/answer. After each negotiation, call
//! [Peer::bind] for the active output slots. Publish the returned primary PT
//! and SSRC in the router's ForwardEdge. RED is negotiated independently on
//! each leg. The router always sees primary payloads.
//!
//! On [PeerEvent::Media], borrow the inbound payload for IngressPacketRef and
//! pass [Shard::fanout] as the EgressSink to share payloads across subscribers.
//! The router authorizes the recipient and supplies scope epochs. The transport
//! checks room identity, downlink generation and scope epoch at enqueue time.
//! Call [Peer::unbind] before reassigning a slot. Keep the returned TURN
//! service alive for as long as its control socket should accept allocations.
#![forbid(unsafe_code)]
pub use fluxrtc_proto;
pub use str0m;
pub mod arena;
pub mod mux;
pub mod peer;
pub mod red;
mod scheduler;
pub mod spsc;
pub mod timers;
pub mod turn;
pub use arena::{PacketArena, PacketLease};
pub use mux::{Mux, Shard};
pub use peer::{Binding, Inbound, Network, Peer, PeerEvent, SequenceMapper};
pub use scheduler::{Priority, SendQueue};

fn invalid(e: impl ToString) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
}
#[cfg(test)]
mod tests;

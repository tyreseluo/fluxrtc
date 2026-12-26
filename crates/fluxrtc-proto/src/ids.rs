//! Monotonic microsecond clock ticks and generational dense-slab identifiers.
//! Wire DTOs never accept raw internal memory slot indices from untrusted clients.

use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u16 = 1;

/// Monotonic timestamp in microseconds supplied explicitly by the outer driver.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Tick(pub u64);

impl Tick {
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn from_micros(us: u64) -> Self {
        Self(us)
    }

    #[inline]
    pub const fn from_millis(ms: u64) -> Self {
        Self(ms.saturating_mul(1_000))
    }

    #[inline]
    pub const fn from_secs(secs: u64) -> Self {
        Self(secs.saturating_mul(1_000_000))
    }

    #[inline]
    pub const fn as_micros(self) -> u64 {
        self.0
    }

    #[inline]
    pub const fn as_millis(self) -> u64 {
        self.0 / 1_000
    }

    #[inline]
    pub const fn saturating_add_us(self, delta_us: u64) -> Self {
        Self(self.0.saturating_add(delta_us))
    }

    #[inline]
    pub const fn saturating_sub_us(self, earlier: Self) -> u64 {
        self.0.saturating_sub(earlier.0)
    }
}

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct RoomEpoch(pub u64);

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct TrackEpoch(pub u64);

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct ScopeEpoch(pub u64);

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct TurnId(pub u64);

/// Generational room handle inside a router/shard slab.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RoomKey {
    pub slot: u32,
    pub gen: u32,
}

impl RoomKey {
    pub const INVALID: Self = Self {
        slot: u32::MAX,
        gen: 0,
    };

    #[inline]
    pub const fn new(slot: u32, gen: u32) -> Self {
        Self { slot, gen }
    }

    #[inline]
    pub const fn index(self) -> usize {
        self.slot as usize
    }
}

/// Generational participant/transport handle inside a router/shard slab.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PeerKey {
    pub slot: u32,
    pub gen: u32,
}

impl PeerKey {
    pub const INVALID: Self = Self {
        slot: u32::MAX,
        gen: 0,
    };

    #[inline]
    pub const fn new(slot: u32, gen: u32) -> Self {
        Self { slot, gen }
    }

    #[inline]
    pub const fn index(self) -> usize {
        self.slot as usize
    }
}

/// Generational published media track handle.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TrackKey {
    pub slot: u32,
    pub gen: u32,
}

impl TrackKey {
    pub const INVALID: Self = Self {
        slot: u32::MAX,
        gen: 0,
    };

    #[inline]
    pub const fn new(slot: u32, gen: u32) -> Self {
        Self { slot, gen }
    }

    #[inline]
    pub const fn index(self) -> usize {
        self.slot as usize
    }
}

/// Generational subscriber downlink slot bound to a `PeerKey` and `ScopeEpoch`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DownlinkKey {
    pub peer: PeerKey,
    pub out_idx: u16,
    pub epoch: u32,
}

impl DownlinkKey {
    #[inline]
    pub const fn new(peer: PeerKey, out_idx: u16, epoch: u32) -> Self {
        Self {
            peer,
            out_idx,
            epoch,
        }
    }
}

//! Sparse generational indices into packed, swap-removed storage.
use fluxrtc_proto::{DownlinkKey, PeerKey, RoomKey, TrackKey};

pub trait SlabKey: Copy + Eq {
    fn slot(self) -> usize;
    fn build(slot: u32, generation: u32, owner: PeerKey) -> Option<Self>;
}

impl SlabKey for RoomKey {
    fn slot(self) -> usize {
        self.index()
    }
    fn build(slot: u32, generation: u32, _: PeerKey) -> Option<Self> {
        Some(Self::new(slot, generation))
    }
}
impl SlabKey for PeerKey {
    fn slot(self) -> usize {
        self.index()
    }
    fn build(slot: u32, generation: u32, _: PeerKey) -> Option<Self> {
        Some(Self::new(slot, generation))
    }
}
impl SlabKey for TrackKey {
    fn slot(self) -> usize {
        self.index()
    }
    fn build(slot: u32, generation: u32, _: PeerKey) -> Option<Self> {
        Some(Self::new(slot, generation))
    }
}
impl SlabKey for DownlinkKey {
    fn slot(self) -> usize {
        self.out_idx.into()
    }
    fn build(slot: u32, generation: u32, owner: PeerKey) -> Option<Self> {
        (owner != PeerKey::INVALID).then_some(Self::new(owner, slot.try_into().ok()?, generation))
    }
}

struct Slot {
    generation: u32,
    // Index into dense when occupied, next free slot otherwise.
    index: usize,
}

const END: usize = usize::MAX;

pub struct DenseSlab<K, T> {
    owner: PeerKey,
    slots: Vec<Slot>,
    dense: Vec<(K, T)>,
    free: usize,
}

impl<K, T> Default for DenseSlab<K, T> {
    fn default() -> Self {
        Self {
            owner: PeerKey::INVALID,
            slots: Vec::new(),
            dense: Vec::new(),
            free: END,
        }
    }
}

impl<T> DenseSlab<DownlinkKey, T> {
    pub fn for_peer(owner: PeerKey) -> Self {
        Self {
            owner,
            ..Self::default()
        }
    }
}

impl<K: SlabKey, T> DenseSlab<K, T> {
    pub fn insert(&mut self, value: T) -> Option<K> {
        let index = self.dense.len();
        let key = if self.free == END {
            let key = K::build(self.slots.len().try_into().ok()?, 1, self.owner)?;
            self.slots.push(Slot {
                generation: 1,
                index,
            });
            key
        } else {
            let slot = &mut self.slots[self.free];
            let key = K::build(self.free as u32, slot.generation, self.owner)?;
            self.free = slot.index;
            slot.index = index;
            key
        };
        self.dense.push((key, value));
        Some(key)
    }

    #[inline]
    fn position(&self, key: K) -> Option<usize> {
        let i = self.slots.get(key.slot())?.index;
        (self.dense.get(i)?.0 == key).then_some(i)
    }
    #[inline]
    pub fn get(&self, key: K) -> Option<&T> {
        let (stored, value) = self.dense.get(self.slots.get(key.slot())?.index)?;
        (*stored == key).then_some(value)
    }
    #[inline]
    pub fn get_mut(&mut self, key: K) -> Option<&mut T> {
        let (stored, value) = self.dense.get_mut(self.slots.get(key.slot())?.index)?;
        (*stored == key).then_some(value)
    }
    pub fn remove(&mut self, key: K) -> Option<T> {
        let i = self.position(key)?;
        let (_, value) = self.dense.swap_remove(i);
        if let Some((moved, _)) = self.dense.get(i) {
            self.slots[moved.slot()].index = i;
        }
        let slot = &mut self.slots[key.slot()];
        // Retire on exhaustion. Never wrap a generation back into a valid key.
        slot.index = END;
        if let Some(next) = slot.generation.checked_add(1) {
            slot.generation = next;
            slot.index = self.free;
            self.free = key.slot();
        }
        Some(value)
    }
    pub(crate) fn entries_mut(&mut self) -> impl Iterator<Item = (&K, &mut T)> {
        self.dense.iter_mut().map(|(key, value)| (&*key, value))
    }

    pub fn entries(&self) -> &[(K, T)] {
        &self.dense
    }
}

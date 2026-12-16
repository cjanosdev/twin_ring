//! Least-to-most recently used key order with O(1) updates.
//!
//! Every strategy keeps its entries in a `HashMap` and their recency here.
//! Earlier each one used a `VecDeque<String>` and found a key with a linear
//! search before moving it. That cost grew with the number of stored keys and
//! was paid on every hit while holding the cache mutex, which made a busy node
//! slow down over time at constant load (measured on the VMs, Dec 16 2026).
//!
//! This is a hand-written doubly linked list stored in a `Vec` (slots are
//! linked by index, freed slots are reused) plus a key → slot index, so
//! finding, moving and removing a key are all constant time.
//! The front is least recently used; the back is most recently used.

use std::collections::HashMap;

/// Marks "no slot" in a link.
const NONE: usize = usize::MAX;

struct Slot {
    key: String,
    prev: usize,
    next: usize,
}

pub(crate) struct LruOrder {
    slots: Vec<Slot>,
    /// Slots whose key was removed, ready to be reused.
    free: Vec<usize>,
    /// Where each stored key's slot is.
    index: HashMap<String, usize>,
    /// Least recently used slot, or NONE when empty.
    head: usize,
    /// Most recently used slot, or NONE when empty.
    tail: usize,
}

impl LruOrder {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        LruOrder {
            slots: Vec::with_capacity(capacity),
            free: Vec::new(),
            index: HashMap::with_capacity(capacity),
            head: NONE,
            tail: NONE,
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.index.len()
    }

    /// Make `key` the most recently used. Adds it if it is not stored yet,
    /// so a key never appears twice.
    pub(crate) fn push_back(&mut self, key: String) {
        if let Some(&slot) = self.index.get(&key) {
            self.unlink(slot);
            self.link_back(slot);
            return;
        }
        let slot = self.allocate(key.clone());
        self.index.insert(key, slot);
        self.link_back(slot);
    }

    /// Same as `push_back`, without allocating when the key is already stored
    /// (the common case: a cache hit).
    pub(crate) fn touch(&mut self, key: &str) {
        match self.index.get(key) {
            Some(&slot) => {
                self.unlink(slot);
                self.link_back(slot);
            }
            None => self.push_back(key.to_owned()),
        }
    }

    /// Remove `key`. Returns whether it was stored.
    pub(crate) fn remove(&mut self, key: &str) -> bool {
        match self.index.remove(key) {
            Some(slot) => {
                self.unlink(slot);
                self.release(slot);
                true
            }
            None => false,
        }
    }

    /// Remove and return the least recently used key.
    pub(crate) fn pop_front(&mut self) -> Option<String> {
        if self.head == NONE {
            return None;
        }
        let slot = self.head;
        self.unlink(slot);
        let key = self.release(slot);
        self.index.remove(&key);
        Some(key)
    }

    pub(crate) fn clear(&mut self) {
        self.slots.clear();
        self.free.clear();
        self.index.clear();
        self.head = NONE;
        self.tail = NONE;
    }

    /// Keys from least to most recently used.
    #[cfg(test)]
    pub(crate) fn iter(&self) -> Iter<'_> {
        Iter {
            order: self,
            next: self.head,
        }
    }

    fn allocate(&mut self, key: String) -> usize {
        let slot = Slot {
            key,
            prev: NONE,
            next: NONE,
        };
        match self.free.pop() {
            Some(index) => {
                self.slots[index] = slot;
                index
            }
            None => {
                self.slots.push(slot);
                self.slots.len() - 1
            }
        }
    }

    /// Mark an unlinked slot free and hand back its key.
    fn release(&mut self, slot: usize) -> String {
        self.free.push(slot);
        std::mem::take(&mut self.slots[slot].key)
    }

    /// Take `slot` out of the list, joining its neighbours.
    fn unlink(&mut self, slot: usize) {
        let (prev, next) = (self.slots[slot].prev, self.slots[slot].next);
        if prev == NONE {
            self.head = next;
        } else {
            self.slots[prev].next = next;
        }
        if next == NONE {
            self.tail = prev;
        } else {
            self.slots[next].prev = prev;
        }
        self.slots[slot].prev = NONE;
        self.slots[slot].next = NONE;
    }

    /// Put an unlinked `slot` at the most recently used end.
    fn link_back(&mut self, slot: usize) {
        self.slots[slot].prev = self.tail;
        self.slots[slot].next = NONE;
        if self.tail == NONE {
            self.head = slot;
        } else {
            self.slots[self.tail].next = slot;
        }
        self.tail = slot;
    }
}

#[cfg(test)]
pub(crate) struct Iter<'a> {
    order: &'a LruOrder,
    next: usize,
}

#[cfg(test)]
impl<'a> Iterator for Iter<'a> {
    type Item = &'a String;

    fn next(&mut self) -> Option<&'a String> {
        if self.next == NONE {
            return None;
        }
        let slot = &self.order.slots[self.next];
        self.next = slot.next;
        Some(&slot.key)
    }
}

#[cfg(test)]
mod lru_order_tests;

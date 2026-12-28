//! Single-owner endpoints. One contiguous ArrayQueue owns the cells so even
//! non-Copy payloads are moved and dropped safely on endpoint cancellation.
use crossbeam_queue::ArrayQueue;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[repr(align(128))]
#[derive(Default)]
pub(crate) struct Padded<T>(pub T);

struct Ring<T> {
    head: Padded<AtomicUsize>,
    tail: Padded<AtomicUsize>,
    cells: ArrayQueue<T>,
}
pub struct Producer<T>(Arc<Ring<T>>);
pub struct Consumer<T>(Arc<Ring<T>>);

/// Capacity must be a nonzero power of two, including across counter wrap.
pub fn channel<T>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    assert!(capacity.is_power_of_two());
    let ring = Arc::new(Ring {
        head: Padded::default(),
        tail: Padded::default(),
        cells: ArrayQueue::new(capacity),
    });
    (Producer(ring.clone()), Consumer(ring))
}
impl<T> Producer<T> {
    pub fn try_push(&mut self, item: T) -> Result<(), T> {
        let r = &self.0;
        let tail = r.tail.0.load(Ordering::Relaxed);
        if tail.wrapping_sub(r.head.0.load(Ordering::Acquire)) == r.cells.capacity() {
            return Err(item);
        }
        r.cells.push(item)?;
        r.tail.0.store(tail.wrapping_add(1), Ordering::Release);
        Ok(())
    }
}
impl<T> Consumer<T> {
    pub fn try_pop(&mut self) -> Option<T> {
        let r = &self.0;
        let head = r.head.0.load(Ordering::Relaxed);
        if head == r.tail.0.load(Ordering::Acquire) {
            return None;
        }
        let value = r.cells.pop()?;
        r.head.0.store(head.wrapping_add(1), Ordering::Release);
        Some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn alignment_and_full_ring() {
        let (mut tx, mut rx) = channel(2);
        assert_eq!(std::mem::align_of::<Ring<u8>>(), 128);
        assert!(
            std::ptr::addr_of!(tx.0.head)
                .addr()
                .abs_diff(std::ptr::addr_of!(tx.0.tail).addr())
                >= 128
        );
        tx.try_push(1).unwrap();
        tx.try_push(2).unwrap();
        assert_eq!(tx.try_push(3), Err(3));
        assert_eq!(rx.try_pop(), Some(1));
        tx.try_push(3).unwrap();
        assert_eq!(rx.try_pop(), Some(2));
        assert_eq!(rx.try_pop(), Some(3));
        assert_eq!(rx.try_pop(), None);
    }
    #[test]
    fn cross_thread_order() {
        let (mut tx, mut rx) = channel(32);
        let t = std::thread::spawn(move || {
            for i in 0..10000 {
                while tx.try_push(i).is_err() {
                    std::thread::yield_now()
                }
            }
        });
        for i in 0..10000 {
            loop {
                if let Some(value) = rx.try_pop() {
                    assert_eq!(value, i);
                    break;
                }
                std::thread::yield_now()
            }
        }
        t.join().unwrap();
    }
}

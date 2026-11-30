//! Fixed-capacity single-producer, single-consumer (SPSC) ring buffer.
//!
//! Protocol:
//! - Only the producer writes `tail`; only the consumer writes `head`.
//! - Slots in `[head, tail)` hold initialized values owned by the queue.
//! - Slots outside that range are uninitialized (or already moved out).
//! - The producer writes a slot, then publishes it with a Release store to `tail`.
//!   The consumer Acquire-loads `tail`, so it sees the slot's contents.
//! - The consumer moves a value out, then frees the slot with a Release store to `head`.
//!   The producer Acquire-loads `head`, so it never overwrites a slot still being read.

use crate::sync::{Arc, AtomicUsize, Ordering, UnsafeCell};
use std::mem::MaybeUninit;

/// Where the two indices live in memory. Implemented by [`Packed`] and [`Padded`].
pub trait Indices: Send + Sync + 'static {
    fn new() -> Self;
    fn head(&self) -> &AtomicUsize;
    fn tail(&self) -> &AtomicUsize;
    /// Byte offsets of the indices inside the struct (used for simulator traces).
    const HEAD_OFFSET: usize;
    const TAIL_OFFSET: usize;
    const NAME: &'static str;
}

/// Both indices next to each other: they share one cache line.
#[repr(C)]
pub struct Packed {
    head: AtomicUsize,
    tail: AtomicUsize,
}

/// Wrapper that forces its contents onto its own 128-byte-aligned block.
/// 128 bytes covers Apple Silicon's cache line (and two 64-byte x86 lines).
#[repr(C, align(128))]
pub struct CachePad<T>(pub T);

/// Each index on its own cache line.
#[repr(C)]
pub struct Padded {
    head: CachePad<AtomicUsize>,
    tail: CachePad<AtomicUsize>,
}

impl Indices for Packed {
    fn new() -> Self {
        Packed { head: AtomicUsize::new(0), tail: AtomicUsize::new(0) }
    }
    fn head(&self) -> &AtomicUsize { &self.head }
    fn tail(&self) -> &AtomicUsize { &self.tail }
    const HEAD_OFFSET: usize = std::mem::offset_of!(Packed, head);
    const TAIL_OFFSET: usize = std::mem::offset_of!(Packed, tail);
    const NAME: &'static str = "packed";
}

impl Indices for Padded {
    fn new() -> Self {
        Padded {
            head: CachePad(AtomicUsize::new(0)),
            tail: CachePad(AtomicUsize::new(0)),
        }
    }
    fn head(&self) -> &AtomicUsize { &self.head.0 }
    fn tail(&self) -> &AtomicUsize { &self.tail.0 }
    const HEAD_OFFSET: usize = std::mem::offset_of!(Padded, head);
    const TAIL_OFFSET: usize = std::mem::offset_of!(Padded, tail);
    const NAME: &'static str = "padded";
}

struct RingBuffer<T, L: Indices> {
    idx: L,
    mask: usize,
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
}

// SAFETY: The buffer only hands each value to one thread at a time (producer
// writes, then consumer reads after an Acquire/Release handoff), so sharing it
// between threads is sound as long as the values themselves can move between
// threads (`T: Send`). `T: Sync` is not needed: no `&T` is ever shared.
unsafe impl<T: Send, L: Indices> Send for RingBuffer<T, L> {}
unsafe impl<T: Send, L: Indices> Sync for RingBuffer<T, L> {}

impl<T, L: Indices> Drop for RingBuffer<T, L> {
    fn drop(&mut self) {
        // `&mut self` means no other thread can touch the buffer now.
        let mut head = self.idx.head().load(Ordering::Acquire);
        let tail = self.idx.tail().load(Ordering::Acquire);
        while head != tail {
            // SAFETY: slots in [head, tail) are initialized and still owned
            // by the queue, so each is dropped here exactly once.
            self.slots[head & self.mask].with_mut(|p| unsafe { (*p).assume_init_drop() });
            head = head.wrapping_add(1);
        }
    }
}

/// Sending half. Not `Clone`, so there is only ever one producer.
///
/// `CACHE = true` keeps a private copy of the consumer's `head` and only
/// re-reads the shared one when the queue looks full (the trick used by
/// fast SPSC crates such as `rtrb`).
pub struct Producer<T, L: Indices = Padded, const CACHE: bool = false> {
    rb: Arc<RingBuffer<T, L>>,
    cached_head: usize,
}

/// Receiving half. Not `Clone`, so there is only ever one consumer.
pub struct Consumer<T, L: Indices = Padded, const CACHE: bool = false> {
    rb: Arc<RingBuffer<T, L>>,
    cached_tail: usize,
}

/// Create a queue with the given capacity (must be a power of two).
/// `CACHE` turns on the cached-index optimization.
pub fn channel_with<T, L: Indices, const CACHE: bool>(
    capacity: usize,
) -> (Producer<T, L, CACHE>, Consumer<T, L, CACHE>) {
    assert!(capacity.is_power_of_two(), "capacity must be a power of two");
    let slots = (0..capacity)
        .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let rb = Arc::new(RingBuffer { idx: L::new(), mask: capacity - 1, slots });
    (Producer { rb: rb.clone(), cached_head: 0 }, Consumer { rb, cached_tail: 0 })
}

/// Create a basic queue (no cached indices).
pub fn channel<T, L: Indices>(capacity: usize) -> (Producer<T, L>, Consumer<T, L>) {
    channel_with::<T, L, false>(capacity)
}

impl<T, L: Indices, const CACHE: bool> Producer<T, L, CACHE> {
    /// Push a value. Returns it back in `Err` if the queue is full.
    pub fn push(&mut self, value: T) -> Result<(), T> {
        let rb = &*self.rb;
        let cap = rb.slots.len();
        let tail = rb.idx.tail().load(Ordering::Relaxed); // only we write tail
        if !CACHE || tail.wrapping_sub(self.cached_head) == cap {
            // Acquire: see the consumer's frees before reusing a slot.
            self.cached_head = rb.idx.head().load(Ordering::Acquire);
            if tail.wrapping_sub(self.cached_head) == cap {
                return Err(value);
            }
        }
        // SAFETY: the slot at `tail` is outside [cached_head, tail), and the
        // real head is at least cached_head, so the slot is free:
        // the consumer has finished with it (Acquire on head) and will not read
        // it until we publish it below.
        rb.slots[tail & rb.mask].with_mut(|p| unsafe { (*p).write(value) });
        rb.idx.tail().store(tail.wrapping_add(1), Ordering::Release); // publish
        Ok(())
    }
}

impl<T, L: Indices, const CACHE: bool> Consumer<T, L, CACHE> {
    /// Pop a value, or `None` if the queue is empty.
    pub fn pop(&mut self) -> Option<T> {
        let rb = &*self.rb;
        let head = rb.idx.head().load(Ordering::Relaxed); // only we write head
        if !CACHE || head == self.cached_tail {
            // Acquire: see the producer's slot writes before reading a slot.
            self.cached_tail = rb.idx.tail().load(Ordering::Acquire);
            if head == self.cached_tail {
                return None;
            }
        }
        // SAFETY: `head < cached_tail <= tail`, so the producer initialized this slot and
        // published it with Release; our Acquire load makes the write visible.
        // We move the value out exactly once, then free the slot below.
        let value = rb.slots[head & rb.mask].with_mut(|p| unsafe { (*p).assume_init_read() });
        rb.idx.head().store(head.wrapping_add(1), Ordering::Release); // free slot
        Some(value)
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize as StdAtomic;

    #[test]
    fn fifo_order() {
        let (mut p, mut c) = channel::<i32, Padded>(8);
        for i in 0..5 { p.push(i).unwrap(); }
        for i in 0..5 { assert_eq!(c.pop(), Some(i)); }
    }

    #[test]
    fn full_and_empty() {
        let (mut p, mut c) = channel::<i32, Packed>(4);
        assert_eq!(c.pop(), None);
        for i in 0..4 { p.push(i).unwrap(); }
        assert_eq!(p.push(99), Err(99));
        assert_eq!(c.pop(), Some(0));
        p.push(4).unwrap();
    }

    #[test]
    fn wraparound() {
        let (mut p, mut c) = channel::<usize, Padded>(4);
        for i in 0..1000 {
            p.push(i).unwrap();
            assert_eq!(c.pop(), Some(i));
        }
    }

    struct DropCounter(Arc<StdAtomic>);
    impl Drop for DropCounter {
        fn drop(&mut self) { self.0.fetch_add(1, Ordering::SeqCst); }
    }

    #[test]
    fn values_dropped_exactly_once() {
        let drops = Arc::new(StdAtomic::new(0));
        {
            let (mut p, mut c) = channel::<DropCounter, Padded>(8);
            for _ in 0..6 { assert!(p.push(DropCounter(drops.clone())).is_ok()); }
            drop(c.pop()); // 1 dropped by us
            drop(c.pop()); // 2
            // 4 still inside: dropped when the queue is dropped
        }
        assert_eq!(drops.load(Ordering::SeqCst), 6);
    }

    #[test]
    fn layouts_are_what_we_claim() {
        assert_eq!(Packed::TAIL_OFFSET - Packed::HEAD_OFFSET, 8);
        assert!(Padded::TAIL_OFFSET - Padded::HEAD_OFFSET >= 128);
        assert_eq!(std::mem::align_of::<Padded>(), 128);
    }

    #[test]
    fn two_thread_stress() {
        stress::<Packed, false>();
        stress::<Padded, false>();
        stress::<Packed, true>();
        stress::<Padded, true>();
    }

    fn stress<L: Indices, const CACHE: bool>() {
        const N: usize = 1_000_000;
        let (mut p, mut c) = channel_with::<usize, L, CACHE>(64);
        let t = std::thread::spawn(move || {
            for i in 0..N {
                while p.push(i).is_err() { std::hint::spin_loop(); }
            }
        });
        for i in 0..N {
            loop {
                if let Some(v) = c.pop() { assert_eq!(v, i); break; }
                std::hint::spin_loop();
            }
        }
        t.join().unwrap();
    }
}

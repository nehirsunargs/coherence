//! Run with:  RUSTFLAGS="--cfg loom" cargo test --test loom --release
#![cfg(loom)]

use coherence::ring::{channel_with, Indices, Packed, Padded};

fn fifo_under_all_interleavings<L: Indices, const CACHE: bool>() {
    loom::model(|| {
        // Capacity 2 with 3 items forces the queue to fill and wrap around.
        let (mut p, mut c) = channel_with::<usize, L, CACHE>(2);
        let producer = loom::thread::spawn(move || {
            for i in 0..3 {
                while p.push(i).is_err() {
                    loom::thread::yield_now();
                }
            }
        });
        for i in 0..3 {
            loop {
                if let Some(v) = c.pop() {
                    assert_eq!(v, i);
                    break;
                }
                loom::thread::yield_now();
            }
        }
        producer.join().unwrap();
    });
}

#[test]
fn loom_packed() {
    fifo_under_all_interleavings::<Packed, false>();
}

#[test]
fn loom_padded() {
    fifo_under_all_interleavings::<Padded, false>();
}

#[test]
fn loom_padded_cached() {
    fifo_under_all_interleavings::<Padded, true>();
}

#[test]
fn loom_packed_cached() {
    fifo_under_all_interleavings::<Packed, true>();
}

/// Full and empty behave correctly while the other thread is running.
/// Capacity 2: the producer's third push must fail until the consumer frees a slot,
/// and the consumer must never see a value that was not pushed.
fn full_and_empty_concurrent<L: Indices, const CACHE: bool>() {
    loom::model(|| {
        let (mut p, mut c) = channel_with::<usize, L, CACHE>(2);
        let producer = loom::thread::spawn(move || {
            assert!(p.push(0).is_ok()); // empty queue accepts
            assert!(p.push(1).is_ok()); // second slot accepts
            // Third push: either the queue is still full (Err returns the value)
            // or the consumer already freed a slot (Ok). Never loses the value.
            match p.push(2) {
                Ok(()) => true,
                Err(v) => {
                    assert_eq!(v, 2);
                    false
                }
            }
        });
        let mut got = Vec::new();
        // Empty queue must report None, never a stale or uninitialized value.
        while got.len() < 2 {
            match c.pop() {
                Some(v) => got.push(v),
                None => loom::thread::yield_now(),
            }
        }
        let third_pushed = producer.join().unwrap();
        assert_eq!(got, vec![0, 1]);
        if third_pushed {
            assert_eq!(c.pop(), Some(2));
        }
        assert_eq!(c.pop(), None);
    });
}

#[test]
fn loom_full_and_empty() {
    full_and_empty_concurrent::<Padded, false>();
    full_and_empty_concurrent::<Padded, true>();
}

/// Every value pushed is dropped exactly once, whether the consumer popped it
/// or it was still inside the queue when the queue was destroyed.
fn dropped_exactly_once<L: Indices, const CACHE: bool>() {
    use loom::sync::atomic::{AtomicUsize, Ordering};
    use loom::sync::Arc;

    struct DropCounter(Arc<AtomicUsize>);
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    loom::model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut p, mut c) = channel_with::<DropCounter, L, CACHE>(2);
        let d = drops.clone();
        let producer = loom::thread::spawn(move || {
            assert!(p.push(DropCounter(d.clone())).is_ok());
            assert!(p.push(DropCounter(d)).is_ok());
        });
        // Pop exactly one value; the other is dropped with the queue,
        // or has not been consumed yet, depending on the interleaving.
        loop {
            if let Some(v) = c.pop() {
                drop(v);
                break;
            }
            loom::thread::yield_now();
        }
        producer.join().unwrap();
        drop(c); // last handle: the queue's Drop frees what is left
        assert_eq!(drops.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn loom_dropped_exactly_once() {
    dropped_exactly_once::<Packed, false>();
    dropped_exactly_once::<Padded, true>();
}

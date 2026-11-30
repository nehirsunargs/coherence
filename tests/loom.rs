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

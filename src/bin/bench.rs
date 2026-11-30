//! cargo run --release --bin bench
//! Prints median throughput for packed vs padded layouts and writes results.csv.

use coherence::ring::{channel_with, Indices, Packed, Padded};
use std::time::Instant;

const ITEMS: u64 = 20_000_000;
const CAPACITY: usize = 1024;
const RUNS: usize = 15;

/// Items per second for one run: one producer thread, one consumer thread.
fn one_run<L: Indices, const CACHE: bool>() -> f64 {
    let (mut p, mut c) = channel_with::<u64, L, CACHE>(CAPACITY);
    let start = Instant::now();
    let producer = std::thread::spawn(move || {
        for i in 0..ITEMS {
            let mut v = i;
            while let Err(back) = p.push(v) {
                v = back;
                std::hint::spin_loop();
            }
        }
    });
    let mut sum = 0u64;
    let mut got = 0;
    while got < ITEMS {
        if let Some(v) = c.pop() {
            sum = sum.wrapping_add(v);
            got += 1;
        } else {
            std::hint::spin_loop();
        }
    }
    producer.join().unwrap();
    let secs = start.elapsed().as_secs_f64();
    assert_eq!(sum, ITEMS * (ITEMS - 1) / 2); // nothing lost or duplicated
    ITEMS as f64 / secs
}

fn measure<L: Indices, const CACHE: bool>() -> Vec<f64> {
    one_run::<L, CACHE>(); // warm-up, not counted
    let mut v: Vec<f64> = (0..RUNS).map(|_| one_run::<L, CACHE>()).collect();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v
}

fn main() {
    println!("{ITEMS} items, capacity {CAPACITY}, {RUNS} runs each\n");
    let mut csv = String::from("layout,run,items_per_sec\n");
    let configs = [
        ("packed", measure::<Packed, false>()),
        ("padded", measure::<Padded, false>()),
        ("packed+cached", measure::<Packed, true>()),
        ("padded+cached", measure::<Padded, true>()),
    ];
    for (name, results) in configs {
        let median = results[results.len() / 2];
        println!(
            "{name:<14} median {:>7.1} M items/s   (min {:.1}, max {:.1})",
            median / 1e6,
            results[0] / 1e6,
            results[results.len() - 1] / 1e6
        );
        for (i, r) in results.iter().enumerate() {
            csv += &format!("{name},{i},{r:.0}\n");
        }
    }
    std::fs::write("results.csv", csv).unwrap();
    println!("wrote results.csv");
}

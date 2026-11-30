# Multicore Cache Coherence and Lock-Free Queues in Rust

Ria Saheta and Nehir Sunar, CIS 1905 Final Project

**Research question:** How does placing the read and write indices of a lock-free
queue on separate cache lines affect cache invalidations and real-world throughput?

## What's here

| Part | File | What it does |
| --- | --- | --- |
| SPSC ring buffer | `src/ring.rs` | Lock-free single-producer/single-consumer queue built with `unsafe` and acquire/release atomics, behind safe `Producer`/`Consumer` handles. Two layouts (`Packed`, `Padded`) and an optional cached-index optimization. |
| Loom checks | `tests/loom.rs` | Explores every thread interleaving of a small queue (capacity 2, 3 items) and checks FIFO order. |
| MESI simulator | `src/sim.rs`, `src/bin/sim.rs` | Two-core, trace-driven MESI simulator with an explicit cost model. Runs true sharing, false sharing, padding, and the queue's own access pattern. |
| Mac benchmark | `src/bin/bench.rs` | Runs the real queue on two threads in each configuration and reports median throughput over 15 runs. |
| Graph | `plot.py` | Puts simulated invalidations next to measured throughput in `results.png`. |

## How to run

```sh
# 1. Unit tests: FIFO, full/empty, wraparound, drop-exactly-once, layout, 2-thread stress, MESI
cargo test --release

# 2. Loom model checking
RUSTFLAGS="--cfg loom" cargo test --test loom --release

# 3. Simulator (128-byte lines like Apple Silicon; pass 64 for x86)  -> sim.csv
cargo run --release --bin sim
cargo run --release --bin sim -- 64

# 4. Real benchmark -> results.csv (takes a minute or two; close other apps)
cargo run --release --bin bench

# 5. Graph -> results.png
pip3 install matplotlib
python3 plot.py
```

## Design

**Ring buffer.** Slots are `UnsafeCell<MaybeUninit<T>>`. Only the producer writes
`tail`, only the consumer writes `head`. The producer writes a slot, then publishes it
with a `Release` store to `tail`; the consumer `Acquire`-loads `tail` before reading
the slot. The same pairing on `head` tells the producer when a slot can be reused.
`Producer` and `Consumer` are not `Clone`, so the type system guarantees one of each.
Each `unsafe` block has a `// SAFETY:` comment. `Drop` frees items still in the queue.

**Layouts.** `Packed` puts `head` and `tail` 8 bytes apart (same cache line).
`Padded` puts each in its own 128-byte-aligned block. A test checks both with `offset_of!`.

**Cached indices.** With `CACHE = true`, the producer keeps a private copy of `head`
and reads the shared one only when the queue looks full (the consumer does the same
with `tail`). This is the trick fast SPSC crates like `rtrb` use.

**Simulator.** Each cache line is `Modified`, `Exclusive`, `Shared` or `Invalid`;
transitions are a `match` on (operation, state). Cost model: hit 1 cycle,
cache-to-cache transfer 40, memory 100, invalidation 20 (estimates, not measurements).
Simplifications: two cores, unlimited cache size (no evictions), and the queue trace
interleaves the two threads with a seeded coin flip instead of true parallelism.
Tests check the simulator against hand-worked counts (2n-1 invalidations for n
alternating writes per core; 0 when padded).

## Results

Machine: MacBook Air, Apple M2, macOS [version], rustc 1.100.1 (20ddd0171 2026-11-25)

![results](results.png)

| Configuration | Simulated invalidations (100k items) | Median throughput (M items/s) | Speedup vs packed |
| --- | --- | --- | --- |
| packed | 108,467 | 68.0 (min 60.5, max 76.1) | 1.00x |
| padded | 108,467 | 131.1 (min 112.4, max 141.4) | 1.93x |
| packed + cached | 108,467 | 72.2 (min 55.3, max 89.0) | 1.06x |
| padded + cached | 10,975 | 171.7 (min 139.0, max 230.1) | 2.53x |

**What the simulator says:** Padding alone does not reduce invalidations, because in
the basic queue every push still reads `head` and every pop still reads `tail`, so
each index write invalidates the other core's copy whatever the layout. Padding only
pays off when combined with cached indices: then each core mostly touches its own
line, and invalidations drop about 10x.

**What the hardware says:** On the M2, padding alone almost doubled throughput
(68.0 -> 131.1 M items/s, 1.93x), and padding with cached indices was fastest at
171.7 M items/s, 2.53x the packed layout. Caching without padding barely helped
(72.2 M items/s, 1.06x).

**Where the simulator and hardware agree:** Caching only helps when the indices
are on separate cache lines. In the packed layout, the consumer's writes to `head`
still invalidate the line holding the producer's `tail`, so a private copy of the
other index saves little. The simulator predicts no change in invalidations for
packed + cached, and the hardware shows only a 6% gain. Padded + cached is the best
configuration in both.

**Where they disagree:** The simulator predicts that padding alone changes nothing,
but on the M2 it gave a 1.93x speedup. Our simulator counts invalidations but does
not model *who writes* a line. In the packed layout both threads write the same
line, so ownership moves back and forth on every push and pop. In the padded layout
each line has a single writer, and the other core only reads it, which real
hardware handles more cheaply. Our simulator also interleaves the two threads one
step at a time instead of running them truly in parallel, and its cost model is
an estimate. A better model would charge more for write-write contention than for
a reader fetching a line.

**Variance:** Runs varied noticeably (padded + cached ranged from 139 to 230 M
items/s), likely because macOS does not let us pin threads to cores and the M2
mixes performance and efficiency cores. We report the median of 15 runs to reduce
this effect.

## Verifying the checks catch bugs

Change the `Release` store to `tail` in `push` to `Relaxed` and rerun Loom: all three
Loom tests fail with `Causality violation: Concurrent write accesses to UnsafeCell`.
# Multicore Cache Coherence and Lock-Free Queues in Rust

Ria Saheta and Nehir Sunar, CIS 1905 Final Project

**Research question:** How does placing the read and write indices of a lock-free
queue on separate cache lines affect cache invalidations and real-world throughput?

## What's here

| Part | File | What it does |
| --- | --- | --- |
| SPSC ring buffer | `src/ring.rs` | Lock-free single-producer/single-consumer queue built with `unsafe` and acquire/release atomics, behind safe `Producer`/`Consumer` handles. Two layouts (`Packed`, `Padded`) and an optional cached-index optimization. |
| Loom checks | `tests/loom.rs` | Explores every thread interleaving of a small queue (capacity 2) in all layouts: FIFO order with wraparound, full/empty behavior while the other thread runs, and every value dropped exactly once. |
| MESI simulator | `src/sim.rs`, `src/bin/sim.rs` | Two-core, trace-driven MESI simulator with an explicit cost model. Runs true sharing, false sharing, padding, and the queue's own access pattern. |
| Simulator demo | `src/bin/demo.rs` | Prints each access and both cores' MESI state step by step for MESI basics, true sharing, false sharing and padding. |
| Mac benchmark | `src/bin/bench.rs` | Runs the real queue on two threads in each configuration and reports median throughput over 15 runs. |
| Graph | `src/bin/plot.rs` | Plain-Rust SVG chart: simulated invalidations and cycles next to measured throughput (`results.svg`). |

## How to run

```sh
# 1. Unit tests: FIFO, full/empty, wraparound, drop-exactly-once, layout, 2-thread stress, MESI
cargo test --release

# 2. Loom model checking
RUSTFLAGS="--cfg loom" cargo test --test loom --release

# 3. Simulator (128-byte lines like Apple Silicon; pass 64 for x86)  -> sim.csv
cargo run --release --bin sim
cargo run --release --bin sim -- 64

# 3b. Step-by-step MESI demo (watch lines go M/E/S/I)
cargo run --release --bin demo

# 4. Real benchmark -> results.csv (takes a minute or two; close other apps)
cargo run --release --bin bench

# 5. Graph -> results.svg (needs sim.csv and results.csv from steps 3 and 4)
cargo run --release --bin plot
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
cache-to-cache transfer 40, memory 100, invalidation 20, plus a 40-cycle write-contention
penalty when a core writes a line whose previous writer was the other core (estimates,
not measurements). The penalty is why two writers fighting over one line cost more than
one writer and one reader, which plain invalidation counts cannot show.
Simplifications: two cores, unlimited cache size (no evictions), and the queue trace
interleaves the two threads with a seeded coin flip instead of true parallelism.
Tests check the simulator against hand-worked counts (2n-1 invalidations for n
alternating writes per core; 0 when padded), every (operation, state) entry of the
MESI table, the cycle total against the cost model, and that traces are reproducible.

## Results

Machine: MacBook Air, Apple M2, macOS [version], rustc 1.100.1 (20ddd0171 2026-11-25)

![results](results.png)

(`results.png` is the M2 run reported below. `cargo run --release --bin plot` regenerates the same three panels as `results.svg` from your own `sim.csv` and `results.csv`.)

| Configuration | Simulated invalidations (100k items) | Simulated cycles | Median throughput (M items/s) | Speedup vs packed |
| --- | --- | --- | --- | --- |
| packed | 108,467 | 11.2M | 68.0 (min 60.5, max 76.1) | 1.00x |
| padded | 108,467 | 7.2M (1.56x fewer) | 131.1 (min 112.4, max 141.4) | 1.93x |
| packed + cached | 108,467 | 11.0M (1.02x fewer) | 72.2 (min 55.3, max 89.0) | 1.06x |
| padded + cached | 10,975 | 1.3M (8.9x fewer) | 171.7 (min 139.0, max 230.1) | 2.53x |

Simulator numbers use seed 42. Over 20 seeds (`sim_seeds.csv`) invalidations for padded + cached range 6.7k to 14.6k versus 105k to 110k for the other three, so the result is not an accident of one interleaving.

**What the simulator says:** Padding alone does not reduce invalidations, because in
the basic queue every push still reads `head` and every pop still reads `tail`, so
each index write invalidates the other core's copy whatever the layout. But the
simulator does charge more for the packed layout (1.56x the cycles of padded):
with both indices on one line the two cores keep writing the same line, and each
handoff of dirty data costs the write-contention penalty. Padding with cached
indices is best of all: each core mostly touches its own line, and invalidations
drop about 10x.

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

**Where they disagree:** Invalidation counts alone predicted that padding changes
nothing, but the M2 gave a 1.93x speedup. Adding write-write contention to the cost
model fixes the direction: padded now costs 1.56x less than packed. The size is still
off, and the simulator overstates the benefit of padded + cached (8.9x fewer cycles
versus 2.53x measured). Reasons: our cost numbers are estimates; the simulator
interleaves the two threads one step at a time instead of running them truly in
parallel; and it ignores real effects such as store buffers, prefetching, and the
cost of the slot data itself. We trust the ranking of configurations, not the
magnitudes.

**Variance:** Runs varied noticeably (padded + cached ranged from 139 to 230 M
items/s), likely because macOS does not let us pin threads to cores and the M2
mixes performance and efficiency cores. We report the median of 15 runs to reduce
this effect.

## Verifying the checks catch bugs

Change the `Release` store to `tail` in `push` to `Relaxed` and rerun Loom: all three
Loom tests fail with `Causality violation: Concurrent write accesses to UnsafeCell`.
//! Trace-driven, two-core MESI cache-coherence simulator.
//!
//! Simplifications (say these in the README):
//! - Two cores, each with a private cache of unlimited size (no evictions),
//!   so every miss after the first touch is a *coherence* miss.
//! - A snooping bus: each core instantly sees the other core's requests.
//! - Cycle counts come from the explicit `CostModel`, not from real hardware.

use crate::ring::Indices;
use std::collections::HashMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Modified,
    Exclusive,
    Shared,
    Invalid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Read,
    Write,
}

#[derive(Clone, Copy, Debug)]
pub struct Access {
    pub core: usize, // 0 or 1
    pub addr: u64,
    pub op: Op,
}

/// Explicit, adjustable cost model (estimates, not measurements).
#[derive(Clone, Copy, Debug)]
pub struct CostModel {
    pub hit: u64,
    pub cache_to_cache: u64,
    pub memory: u64,
    pub invalidation: u64,
}

impl Default for CostModel {
    fn default() -> Self {
        CostModel { hit: 1, cache_to_cache: 40, memory: 100, invalidation: 20 }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub hits: u64,
    pub misses: u64,
    pub invalidations: u64,
    pub cache_to_cache: u64,
    pub memory_fetches: u64,
    pub cycles: u64,
}

pub struct Simulator {
    line_size: u64,
    caches: [HashMap<u64, State>; 2],
    cost: CostModel,
    pub stats: Stats,
}

impl Simulator {
    pub fn new(line_size: u64, cost: CostModel) -> Self {
        assert!(line_size.is_power_of_two());
        Simulator { line_size, caches: [HashMap::new(), HashMap::new()], cost, stats: Stats::default() }
    }

    fn state(&self, core: usize, line: u64) -> State {
        *self.caches[core].get(&line).unwrap_or(&State::Invalid)
    }

    fn set(&mut self, core: usize, line: u64, s: State) {
        self.caches[core].insert(line, s);
    }

    /// Fetch a line on a miss: from the other cache if it has it, else memory.
    fn fetch(&mut self, other_has_it: bool) {
        self.stats.misses += 1;
        if other_has_it {
            self.stats.cache_to_cache += 1;
            self.stats.cycles += self.cost.cache_to_cache;
        } else {
            self.stats.memory_fetches += 1;
            self.stats.cycles += self.cost.memory;
        }
    }

    fn invalidate_other(&mut self, other: usize, line: u64) {
        self.stats.invalidations += 1;
        self.stats.cycles += self.cost.invalidation;
        self.set(other, line, State::Invalid);
    }

    pub fn access(&mut self, a: Access) {
        use State::*;
        let line = a.addr / self.line_size;
        let me = a.core;
        let other = 1 - me;
        let mine = self.state(me, line);
        let theirs = self.state(other, line);

        match (a.op, mine) {
            // Read hit in any valid state.
            (Op::Read, Modified | Exclusive | Shared) => {
                self.stats.hits += 1;
                self.stats.cycles += self.cost.hit;
            }
            // Read miss: other cache supplies the data and both end Shared,
            // or memory supplies it and we get Exclusive.
            (Op::Read, Invalid) => {
                if theirs == Invalid {
                    self.fetch(false);
                    self.set(me, line, Exclusive);
                } else {
                    self.fetch(true); // a Modified owner writes back as it shares
                    self.set(other, line, Shared);
                    self.set(me, line, Shared);
                }
            }
            // Write hit with ownership: Exclusive upgrades to Modified silently.
            (Op::Write, Modified | Exclusive) => {
                self.stats.hits += 1;
                self.stats.cycles += self.cost.hit;
                self.set(me, line, Modified);
            }
            // Write to a Shared line: we have the data but must invalidate the other copy.
            (Op::Write, Shared) => {
                self.stats.hits += 1;
                self.stats.cycles += self.cost.hit;
                if theirs != Invalid {
                    self.invalidate_other(other, line);
                }
                self.set(me, line, Modified);
            }
            // Write miss (read-for-ownership): fetch, invalidate any other copy.
            (Op::Write, Invalid) => {
                self.fetch(theirs != Invalid);
                if theirs != Invalid {
                    self.invalidate_other(other, line);
                }
                self.set(me, line, Modified);
            }
        }
    }

    pub fn run(line_size: u64, trace: &[Access]) -> Stats {
        let mut sim = Simulator::new(line_size, CostModel::default());
        for &a in trace {
            sim.access(a);
        }
        sim.stats
    }
}

// ---------------------------------------------------------------- workloads

/// Both cores take turns writing the same 8-byte variable.
pub fn true_sharing(n: usize) -> Vec<Access> {
    (0..2 * n).map(|i| Access { core: i % 2, addr: 0, op: Op::Write }).collect()
}

/// Core 0 writes address 0, core 1 writes address `gap`.
/// gap = 8 -> same cache line (false sharing); gap = 128 -> separate lines.
pub fn two_variables(n: usize, gap: u64) -> Vec<Access> {
    (0..2 * n)
        .map(|i| {
            let core = i % 2;
            Access { core, addr: if core == 0 { 0 } else { gap }, op: Op::Write }
        })
        .collect()
}

/// Tiny deterministic PRNG so traces are reproducible without extra crates.
struct Lcg(u64);
impl Lcg {
    fn next_bool(&mut self) -> bool {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (self.0 >> 33) & 1 == 1
    }
}

/// The memory accesses the real ring buffer makes, laid out with layout `L`.
///
/// push (core 0): read tail, read head, write slot, write tail
/// pop  (core 1): read head, read tail, read slot,  write head
///
/// With `cached = true`, the read of the *other* side's index only happens
/// when the private copy says the queue is full (push) or empty (pop).
///
/// At each step a coin flip picks which thread runs next (seeded, so runs
/// are reproducible). A thread that can't make progress (full/empty) still
/// makes its index reads, like the real spin loops do.
pub fn ring_buffer<L: Indices>(items: usize, capacity: usize, cached: bool, seed: u64) -> Vec<Access> {
    const IDX_BASE: u64 = 0x1000;
    const SLOT_BASE: u64 = 0x10_0000; // slots live in a separate allocation
    let head_addr = IDX_BASE + L::HEAD_OFFSET as u64;
    let tail_addr = IDX_BASE + L::TAIL_OFFSET as u64;
    let slot = |i: usize| SLOT_BASE + 8 * (i % capacity) as u64;

    let (mut head, mut tail) = (0usize, 0usize);
    let (mut cached_head, mut cached_tail) = (0usize, 0usize);
    let mut rng = Lcg(seed);
    let mut t = Vec::new();
    let r = |core, addr| Access { core, addr, op: Op::Read };
    let w = |core, addr| Access { core, addr, op: Op::Write };

    while head < items {
        if rng.next_bool() && tail < items {
            // producer step
            t.push(r(0, tail_addr));
            if !cached || tail - cached_head == capacity {
                t.push(r(0, head_addr));
                cached_head = head;
            }
            if tail - cached_head < capacity {
                t.push(w(0, slot(tail)));
                t.push(w(0, tail_addr));
                tail += 1;
            }
        } else {
            // consumer step
            t.push(r(1, head_addr));
            if !cached || head == cached_tail {
                t.push(r(1, tail_addr));
                cached_tail = tail;
            }
            if head < cached_tail {
                t.push(r(1, slot(head)));
                t.push(w(1, head_addr));
                head += 1;
            }
        }
    }
    t
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ring::{Packed, Padded};

    // Hand-worked: the first write misses to memory; each of the remaining
    // 2n-1 writes finds the line Modified in the other core, so it is a
    // cache-to-cache miss plus one invalidation.
    #[test]
    fn true_sharing_matches_hand_count() {
        let n = 1000;
        let s = Simulator::run(64, &true_sharing(n));
        assert_eq!(s.memory_fetches, 1);
        assert_eq!(s.invalidations, 2 * n as u64 - 1);
        assert_eq!(s.cache_to_cache, 2 * n as u64 - 1);
    }

    #[test]
    fn false_sharing_behaves_like_true_sharing() {
        let n = 1000;
        let s = Simulator::run(64, &two_variables(n, 8));
        assert_eq!(s.invalidations, 2 * n as u64 - 1);
    }

    // Separate lines: two cold misses, then every write is a hit.
    #[test]
    fn padding_removes_invalidations() {
        let n = 1000;
        let s = Simulator::run(64, &two_variables(n, 128));
        assert_eq!(s.invalidations, 0);
        assert_eq!(s.misses, 2);
        assert_eq!(s.hits, 2 * n as u64 - 2);
    }

    #[test]
    fn mesi_read_then_remote_read_is_shared() {
        let mut sim = Simulator::new(64, CostModel::default());
        sim.access(Access { core: 0, addr: 0, op: Op::Read });
        assert_eq!(sim.state(0, 0), State::Exclusive);
        sim.access(Access { core: 1, addr: 0, op: Op::Read });
        assert_eq!(sim.state(0, 0), State::Shared);
        assert_eq!(sim.state(1, 0), State::Shared);
        sim.access(Access { core: 1, addr: 0, op: Op::Write });
        assert_eq!(sim.state(0, 0), State::Invalid);
        assert_eq!(sim.state(1, 0), State::Modified);
    }

    // With cached indices, padding should cut coherence traffic a lot.
    #[test]
    fn padding_helps_cached_queue() {
        let packed = Simulator::run(128, &ring_buffer::<Packed>(10_000, 1024, true, 42));
        let padded = Simulator::run(128, &ring_buffer::<Padded>(10_000, 1024, true, 42));
        assert!(padded.invalidations < packed.invalidations);
    }
}

//! cargo run --release --bin sim            (128-byte lines, Apple Silicon)
//! cargo run --release --bin sim -- 64      (64-byte lines, typical x86)

use coherence::ring::{Packed, Padded};
use coherence::sim::{ring_buffer, true_sharing, two_variables, Simulator, Stats};

fn row(csv: &mut String, name: &str, s: Stats) {
    csv.push_str(&format!(
        "{name},{},{},{},{},{}\n",
        s.hits, s.misses, s.invalidations, s.cache_to_cache, s.cycles
    ));
    println!(
        "{:<26} {:>10} {:>10} {:>14} {:>12} {:>12}",
        name, s.hits, s.misses, s.invalidations, s.cache_to_cache, s.cycles
    );
}

fn main() {
    let line: u64 = std::env::args().nth(1).map(|s| s.parse().unwrap()).unwrap_or(128);
    let n = 100_000;
    println!("Line size: {line} bytes, {n} operations per core / items\n");
    println!(
        "{:<26} {:>10} {:>10} {:>14} {:>12} {:>12}",
        "workload", "hits", "misses", "invalidations", "c2c", "est_cycles"
    );
    let mut csv = String::from("workload,hits,misses,invalidations,cache_to_cache,est_cycles\n");
    let c = &mut csv;
    row(c, "true sharing", Simulator::run(line, &true_sharing(n)));
    row(c, "false sharing (8B apart)", Simulator::run(line, &two_variables(n, 8)));
    row(c, "padded (128B apart)", Simulator::run(line, &two_variables(n, 128)));
    row(c, "queue packed", Simulator::run(line, &ring_buffer::<Packed>(n, 1024, false, 42)));
    row(c, "queue padded", Simulator::run(line, &ring_buffer::<Padded>(n, 1024, false, 42)));
    row(c, "queue packed + cached", Simulator::run(line, &ring_buffer::<Packed>(n, 1024, true, 42)));
    row(c, "queue padded + cached", Simulator::run(line, &ring_buffer::<Padded>(n, 1024, true, 42)));
    std::fs::write("sim.csv", csv).unwrap();
    println!("\nwrote sim.csv");
}

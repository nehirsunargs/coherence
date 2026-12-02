//! cargo run --release --bin sim            (128-byte lines, Apple Silicon)
//! cargo run --release --bin sim -- 64      (64-byte lines, typical x86)

use coherence::ring::{Packed, Padded};
use coherence::sim::{ring_buffer, true_sharing, two_variables, Simulator, Stats};

fn row(csv: &mut String, name: &str, s: Stats) {
    csv.push_str(&format!(
        "{name},{},{},{},{},{},{}\n",
        s.hits, s.misses, s.invalidations, s.cache_to_cache, s.write_contention, s.cycles
    ));
    println!(
        "{:<26} {:>10} {:>10} {:>14} {:>12} {:>12} {:>12}",
        name, s.hits, s.misses, s.invalidations, s.cache_to_cache, s.write_contention, s.cycles
    );
}

fn main() {
    let line: u64 = std::env::args().nth(1).map(|s| s.parse().unwrap()).unwrap_or(128);
    let n = 100_000;
    println!("Line size: {line} bytes, {n} operations per core / items\n");
    println!(
        "{:<26} {:>10} {:>10} {:>14} {:>12} {:>12} {:>12}",
        "workload", "hits", "misses", "invalidations", "c2c", "w-w contend", "est_cycles"
    );
    let mut csv = String::from("workload,hits,misses,invalidations,cache_to_cache,write_contention,est_cycles\n");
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

    // The queue trace uses a seeded coin flip to interleave the two threads, so
    // check the result is not an accident of one seed: repeat with 20 seeds.
    println!("\nQueue workloads over 20 seeds (invalidations, est. cycles): min / median / max");
    let mut seeds_csv = String::from("workload,seed,invalidations,est_cycles\n");
    for (name, run) in [
        ("packed", &(|seed| Simulator::run(line, &ring_buffer::<Packed>(n, 1024, false, seed))) as &dyn Fn(u64) -> Stats),
        ("padded", &|seed| Simulator::run(line, &ring_buffer::<Padded>(n, 1024, false, seed))),
        ("packed + cached", &|seed| Simulator::run(line, &ring_buffer::<Packed>(n, 1024, true, seed))),
        ("padded + cached", &|seed| Simulator::run(line, &ring_buffer::<Padded>(n, 1024, true, seed))),
    ] {
        let mut inv = Vec::new();
        let mut cyc = Vec::new();
        for seed in 1..=20u64 {
            let s = run(seed);
            seeds_csv.push_str(&format!("{name},{seed},{},{}\n", s.invalidations, s.cycles));
            inv.push(s.invalidations);
            cyc.push(s.cycles);
        }
        inv.sort();
        cyc.sort();
        println!(
            "{:<18} inval {:>7} / {:>7} / {:>7}   cycles {:>9} / {:>9} / {:>9}",
            name, inv[0], inv[10], inv[19], cyc[0], cyc[10], cyc[19]
        );
    }
    std::fs::write("sim_seeds.csv", seeds_csv).unwrap();
    println!("wrote sim_seeds.csv");
}

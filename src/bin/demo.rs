//! Step-by-step MESI demo:  cargo run --release --bin demo
//! Prints each access and both cores' state for the line, so you can watch
//! true sharing, false sharing, and padding happen.

use coherence::sim::{Access, CostModel, Op, Simulator, State};

fn tag(s: State) -> char {
    match s {
        State::Modified => 'M',
        State::Exclusive => 'E',
        State::Shared => 'S',
        State::Invalid => 'I',
    }
}

fn show(title: &str, line: u64, trace: &[Access]) {
    println!("\n== {title} ({line}-byte lines) ==");
    println!("step core  op    addr | line0 c0 c1 | line1 c0 c1 | invalidations cycles");
    let mut sim = Simulator::new(line, CostModel::default());
    for (i, &a) in trace.iter().enumerate() {
        sim.access(a);
        println!(
            "{:<4} core{} {:<5} {:>4} |       {}  {} |       {}  {} | {:>13} {:>6}",
            i + 1,
            a.core,
            if a.op == Op::Write { "write" } else { "read" },
            a.addr,
            tag(sim.state(0, 0)), tag(sim.state(1, 0)),
            tag(sim.state(0, 1)), tag(sim.state(1, 1)),
            sim.stats.invalidations, sim.stats.cycles,
        );
    }
    let s = sim.stats;
    println!("total: {} hits, {} misses, {} invalidations, {} est. cycles", s.hits, s.misses, s.invalidations, s.cycles);
}

fn main() {
    let line = std::env::args().nth(1).map(|s| s.parse().unwrap()).unwrap_or(128);
    let w = |core, addr| Access { core, addr, op: Op::Write };
    let r = |core, addr| Access { core, addr, op: Op::Read };

    show("MESI basics: read, remote read, remote write", line, &[r(0, 0), r(1, 0), w(1, 0), r(0, 0)]);
    show("True sharing: both cores write address 0", line, &[w(0, 0), w(1, 0), w(0, 0), w(1, 0)]);
    show("False sharing: different variables, same line", line, &[w(0, 0), w(1, 8), w(0, 0), w(1, 8)]);
    show("Padding: different variables, separate lines", line, &[w(0, 0), w(1, line), w(0, 0), w(1, line)]);
}

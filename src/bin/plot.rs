//! cargo run --release --bin plot
//! Reads sim.csv (from `--bin sim`) and results.csv (from `--bin bench`) and
//! writes results.svg: simulated invalidations and cycles next to measured
//! throughput. Plain Rust, no plotting crates.

use std::collections::HashMap;

const ORDER: [&str; 4] = ["packed", "padded", "packed+cached", "padded+cached"];
const SIM_NAMES: [&str; 4] =
    ["queue packed", "queue padded", "queue packed + cached", "queue padded + cached"];

fn read(path: &str) -> Vec<Vec<String>> {
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|_| panic!("cannot read {path}; run the sim and bench binaries first"));
    text.lines().skip(1).map(|l| l.split(',').map(str::to_string).collect()).collect()
}

fn median(v: &mut Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

/// One bar chart panel drawn at (x0, 0) in a 520 x 340 area.
fn panel(svg: &mut String, x0: f64, title: &str, ylabel: &str, values: &[f64], color: &str) {
    let (w, h, left, bottom, top) = (520.0, 340.0, 70.0, 60.0, 50.0);
    let max = values.iter().cloned().fold(0.0, f64::max) * 1.1;
    let plot_h = h - bottom - top;
    svg.push_str(&format!(
        "<text x='{}' y='24' font-size='15' font-weight='bold' text-anchor='middle'>{title}</text>\n",
        x0 + w / 2.0
    ));
    svg.push_str(&format!(
        "<text transform='translate({},{}) rotate(-90)' font-size='12' text-anchor='middle'>{ylabel}</text>\n",
        x0 + 14.0, top + plot_h / 2.0
    ));
    for t in 0..=4 {
        let v = max * t as f64 / 4.0;
        let y = top + plot_h * (1.0 - t as f64 / 4.0);
        svg.push_str(&format!(
            "<line x1='{}' y1='{y}' x2='{}' y2='{y}' stroke='#ddd'/>\n<text x='{}' y='{}' font-size='11' text-anchor='end'>{}</text>\n",
            x0 + left, x0 + w - 10.0, x0 + left - 6.0, y + 4.0, short(v)
        ));
    }
    let slot = (w - left - 10.0) / values.len() as f64;
    for (i, v) in values.iter().enumerate() {
        let bh = plot_h * v / max;
        let x = x0 + left + slot * i as f64 + slot * 0.15;
        svg.push_str(&format!(
            "<rect x='{x}' y='{}' width='{}' height='{bh}' fill='{color}'/>\n",
            top + plot_h - bh, slot * 0.7
        ));
        svg.push_str(&format!(
            "<text x='{}' y='{}' font-size='11' text-anchor='middle'>{}</text>\n",
            x + slot * 0.35, top + plot_h - bh - 5.0, short(*v)
        ));
        svg.push_str(&format!(
            "<text x='{}' y='{}' font-size='12' text-anchor='middle'>{}</text>\n",
            x + slot * 0.35, h - bottom + 20.0, ORDER[i]
        ));
    }
}

fn short(v: f64) -> String {
    if v >= 1e6 { format!("{:.1}M", v / 1e6) } else if v >= 1e3 { format!("{:.0}k", v / 1e3) } else { format!("{v:.0}") }
}

fn main() {
    let mut sim: HashMap<String, (f64, f64)> = HashMap::new(); // name -> (invalidations, cycles)
    for r in read("sim.csv") {
        // workload,hits,misses,invalidations,cache_to_cache,write_contention,est_cycles
        sim.insert(r[0].clone(), (r[3].parse().unwrap(), r[6].parse().unwrap()));
    }
    let mut runs: HashMap<String, Vec<f64>> = HashMap::new();
    for r in read("results.csv") {
        runs.entry(r[0].clone()).or_default().push(r[2].parse::<f64>().unwrap() / 1e6);
    }
    let inval: Vec<f64> = SIM_NAMES.iter().map(|n| sim[*n].0).collect();
    let cycles: Vec<f64> = SIM_NAMES.iter().map(|n| sim[*n].1).collect();
    let thru: Vec<f64> = ORDER.iter().map(|n| median(runs.get_mut(*n).expect("missing layout in results.csv"))).collect();

    let mut svg = String::from("<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 1560 340' font-family='Helvetica, Arial, sans-serif'>\n<rect width='1560' height='340' fill='white'/>\n");
    panel(&mut svg, 0.0, "Simulated invalidations (lower is better)", "invalidations per 100k items", &inval, "#888888");
    panel(&mut svg, 520.0, "Simulated cost (lower is better)", "estimated cycles", &cycles, "#b5651d");
    panel(&mut svg, 1040.0, "Measured throughput on Mac (higher is better)", "median million items / second", &thru, "#3a6ea5");
    svg.push_str("</svg>\n");
    std::fs::write("results.svg", svg).unwrap();
    println!("wrote results.svg");
}

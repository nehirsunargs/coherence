"""Make the results graph:  python3 plot.py   (needs: pip3 install matplotlib)
Reads sim.csv (from `cargo run --release --bin sim`) and
results.csv (from `cargo run --release --bin bench`). Writes results.png."""
import csv, statistics
import matplotlib.pyplot as plt

order = ["packed", "padded", "packed+cached", "padded+cached"]
sim_names = {"queue packed": "packed", "queue padded": "padded",
             "queue packed + cached": "packed+cached", "queue padded + cached": "padded+cached"}

inval = {}
for r in csv.DictReader(open("sim.csv")):
    if r["workload"] in sim_names:
        inval[sim_names[r["workload"]]] = int(r["invalidations"])

runs = {k: [] for k in order}
for r in csv.DictReader(open("results.csv")):
    runs[r["layout"]].append(float(r["items_per_sec"]) / 1e6)
median = {k: statistics.median(v) for k, v in runs.items()}

fig, (a, b) = plt.subplots(1, 2, figsize=(11, 4))
a.bar(order, [inval[k] for k in order], color="#888")
a.set_title("Simulated invalidations (lower is better)")
a.set_ylabel("invalidations per 100k items")
b.bar(order, [median[k] for k in order], color="#3a6ea5")
b.set_title("Measured throughput on Mac (higher is better)")
b.set_ylabel("median million items / second")
for ax in (a, b):
    ax.tick_params(axis="x", rotation=15)
fig.tight_layout()
fig.savefig("results.png", dpi=200)
print("wrote results.png")

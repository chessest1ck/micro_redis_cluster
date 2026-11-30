"""Plot the experiment CSVs. Usage: python3 -I scripts/plot_experiments.py docs/experiments"""
import csv
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

d = sys.argv[1] if len(sys.argv) > 1 else "docs/experiments"
DPI = 100
W = 10  # inches -> 1000 px
plt.rcParams.update({"font.size": 12})


def rows(name):
    with open(os.path.join(d, name)) as f:
        return list(csv.DictReader(f))


def save(fig, name):
    fig.tight_layout()
    fig.savefig(os.path.join(d, name), dpi=DPI)
    plt.close(fig)


# balance
b = rows("balance.csv")
v = [int(r["vnodes"]) for r in b]
fig, ax = plt.subplots(figsize=(W, 5))
ax.plot(v, [float(r["max_over_avg"]) for r in b], "o-", label="max / avg")
ax.plot(v, [float(r["min_over_avg"]) for r in b], "s-", label="min / avg")
ax.axhline(1.0, ls="--", color="gray", label="perfect balance (1.0)")
ax.set_xscale("log")
ax.set_xlabel("virtual nodes per node (log scale)")
ax.set_ylabel("keys per node / average")
ax.set_title("Load balance vs virtual nodes (5 nodes, 100000 keys)")
ax.legend()
ax.grid(alpha=0.3)
save(fig, "balance.png")

# movement
m = rows("movement.csv")
fig, ax = plt.subplots(figsize=(W, 5))
width = 0.25
xs = range(len(m))
for i, (key, label) in enumerate([("ring", "consistent ring"), ("ideal", "ideal"), ("naive", "naive hash mod N")]):
    pos = [x + (i - 1) * width for x in xs]
    vals = [float(r[key]) * 100 for r in m]
    bars = ax.bar(pos, vals, width, label=label)
    ax.bar_label(bars, fmt="%.1f%%", fontsize=10)
ax.set_xticks(list(xs))
ax.set_xticklabels(["add 6th node (5 to 6)" if r["change"] == "add" else "remove a node (5 to 4)" for r in m])
ax.set_ylabel("keys that change owner (%)")
ax.set_title("Keys moved by a membership change (100 vnodes, 100000 keys)")
ax.legend()
ax.grid(axis="y", alpha=0.3)
save(fig, "movement.png")

# latency
with open(os.path.join(d, "latency-window.csv")) as f:
    win = next(csv.DictReader(f))
w0, w1 = float(win["add_start_ms"]) / 1000, float(win["add_end_ms"]) / 1000
pts = {"moving": ([], []), "stable": ([], [])}
for r in rows("latency.csv"):
    pts[r["class"]][0].append(float(r["t_ms"]) / 1000)
    pts[r["class"]][1].append(max(float(r["latency_us"]), 1.0) / 1000)
# Left: the whole run. Right: zoomed to the add-node window (+/- 3x its length, at least 100 ms),
# since at full scale the window is only a few pixels wide.
pad = max(3 * (w1 - w0), 0.1)
fig, (ax, zx) = plt.subplots(1, 2, figsize=(W, 5.5), gridspec_kw={"width_ratios": [3, 2]}, sharey=True)
for a, alpha in ((ax, 0.15), (zx, 0.5)):
    a.axvspan(w0, w1, color="gold", alpha=0.3, label="add-node window")
    a.scatter(*pts["stable"], s=3, alpha=alpha, color="tab:blue", label="stable keys", rasterized=True)
    a.scatter(*pts["moving"], s=3, alpha=alpha, color="tab:red", label="moving keys", rasterized=True)
    a.set_yscale("log")
    a.grid(alpha=0.3)
ax.set_xlabel("time since load start (s)")
ax.set_ylabel("request latency (ms, log scale)")
ax.set_title("Whole run")
zx.set_xlim(w0 - pad, w1 + pad)
zx.set_xlabel("time since load start (s)")
zx.set_title("Zoomed to the add-node window")
fig.suptitle("Request latency during CLUSTER.ADDNODE")
leg = ax.legend(markerscale=5, loc="upper left")
for h in leg.legend_handles:
    h.set_alpha(1)
save(fig, "latency.png")

# router overhead
o = rows("router-overhead.csv")
cmds = []
for r in o:
    if r["command"] not in cmds:
        cmds.append(r["command"])
targets = [("direct", "direct (micro-redis)"), ("router1", "router, 1 node"), ("router3", "router, 3 nodes")]
fig, ax = plt.subplots(figsize=(W, 5.5))
width = 0.27
for i, (t, label) in enumerate(targets):
    vals = [next(float(r["rps"]) for r in o if r["target"] == t and r["command"] == c) / 1000 for c in cmds]
    pos = [x + (i - 1) * width for x in range(len(cmds))]
    bars = ax.bar(pos, vals, width, label=label)
    ax.bar_label(bars, fmt="%.0f", fontsize=9)
ax.set_xticks(range(len(cmds)))
ax.set_xticklabels(cmds)
ax.set_ylabel("throughput (thousand requests/s)")
ax.set_title("redis-benchmark throughput: direct vs through the router (c=50, n=100000)")
ax.legend()
ax.grid(axis="y", alpha=0.3)
save(fig, "router-overhead.png")

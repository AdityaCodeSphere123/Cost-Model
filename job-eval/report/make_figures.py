#!/usr/bin/env python3
"""Figures for tpch_report.tex, from ../results/tpch_compare.csv and ../results/tpch_operators.csv."""
import csv
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
RES = os.path.join(HERE, "..", "results")
OUT = os.path.join(HERE, "figures")
os.makedirs(OUT, exist_ok=True)

CFGS = ["wayang-default", "wayang-machine", "learned-local", "kaggle", "kaggle-uncalibrated"]
LABEL = {"wayang-default": "Wayang (shipped)", "wayang-machine": "Wayang (tuned)",
         "learned-local": "Learned (local)", "kaggle": "Kaggle", "kaggle-uncalibrated": "Kaggle (uncal.)"}
COLOR = dict(zip(CFGS, ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac"]))  # fixed slot order
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"

plt.rcParams.update({"font.size": 8.5, "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2,
                     "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
                     "font.family": "DejaVu Sans"})

rows = list(csv.DictReader(open(os.path.join(RES, "tpch_compare.csv"))))
ops = list(csv.DictReader(open(os.path.join(RES, "tpch_operators.csv"))))


def get(q, p, c):
    return next(r for r in rows if (r["query"], r["platforms_allowed"], r["config"]) == (q, p, c))


def style(ax):
    ax.grid(axis="y", color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)


# ---- Figure 1: estimate vs measured, single-platform plans
fig, axes = plt.subplots(1, 4, figsize=(7.2, 2.6), sharey=False)
for ax, (q, p, title) in zip(axes, [("Q1", "java", "Q1, Java only"), ("Q1", "spark", "Q1, Spark only"),
                                     ("Q3", "java", "Q3, Java only"), ("Q3", "spark", "Q3, Spark only")]):
    est = [int(get(q, p, c)["estimate_ms"]) / 1000 for c in CFGS]
    meas = int(get(q, p, CFGS[0])["measured_ms"]) / 1000
    bars = ax.bar(range(5), est, width=0.78, color=[COLOR[c] for c in CFGS], edgecolor="white", linewidth=1)
    ax.axhline(meas, color=INK, linestyle="--", linewidth=1.2)
    for b, c in zip(bars, CFGS):
        ax.text(b.get_x() + b.get_width() / 2, b.get_height(), f"{float(get(q, p, c)['q_error']):.1f}",
                ha="center", va="bottom", fontsize=6.5, color=INK2)
    ax.set_title(f"{title}\nmeasured {meas:.1f} s", fontsize=8.5, color=INK)
    ax.set_xticks([])
    ax.set_ylim(0, max(max(est), meas) * 1.22)
    style(ax)
axes[0].set_ylabel("Estimated runtime (s)")
fig.legend([plt.Rectangle((0, 0), 1, 1, color=COLOR[c]) for c in CFGS] + [plt.Line2D([], [], color=INK, ls="--")],
           [LABEL[c] for c in CFGS] + ["measured"], loc="lower center", ncol=6, frameon=False, fontsize=7.5,
           bbox_to_anchor=(0.5, -0.02))
fig.tight_layout(rect=(0, 0.08, 1, 1))
fig.savefig(os.path.join(OUT, "estimate_vs_measured.pdf"))
plt.close(fig)

# ---- Figure 2: plan chosen when Java and Spark are both allowed
best = {q: min(int(r["measured_ms"]) for r in rows if r["query"] == q) / 1000 for q in ("Q1", "Q3")}
fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.8))
for ax, q in zip(axes, ("Q1", "Q3")):
    vals = [int(get(q, "java,spark", c)["measured_ms"]) / 1000 for c in CFGS]
    picks = [get(q, "java,spark", c)["picked_platforms"].replace("Apache ", "").replace(" Streams", "")
             for c in CFGS]
    bars = ax.bar(range(5), vals, width=0.78, color=[COLOR[c] for c in CFGS], edgecolor="white", linewidth=1)
    ax.axhline(best[q], color=INK, linestyle="--", linewidth=1.2)
    for b, v, pk in zip(bars, vals, picks):
        ax.text(b.get_x() + b.get_width() / 2, v, f"{pk}\n{v:.1f} s", ha="center", va="bottom", fontsize=6.5,
                color=INK2)
    ax.set_title(f"{q}: Java and Spark allowed\nfastest plan seen {best[q]:.1f} s", fontsize=8.5, color=INK)
    ax.set_xticks([])
    ax.set_ylim(0, max(vals) * 1.3)
    style(ax)
axes[0].set_ylabel("Measured runtime of picked plan (s)")
fig.legend([plt.Rectangle((0, 0), 1, 1, color=COLOR[c]) for c in CFGS] + [plt.Line2D([], [], color=INK, ls="--")],
           [LABEL[c] for c in CFGS] + ["fastest plan seen"], loc="lower center", ncol=3, frameon=False, fontsize=7.5,
           bbox_to_anchor=(0.5, -0.02))
fig.tight_layout(rect=(0, 0.14, 1, 1))
fig.savefig(os.path.join(OUT, "plan_choice.pdf"))
plt.close(fig)

# ---- Figure 3: per-operator estimates, Q1 Java and Q3 Spark
SHOW = ["wayang-machine", "learned-local", "kaggle"]
fig, axes = plt.subplots(1, 2, figsize=(7.2, 4.0), gridspec_kw={"width_ratios": [1, 1.25]})
for ax, (q, p, title) in zip(axes, [("Q1", "java", "Q1, Java only"), ("Q3", "spark", "Q3, Spark only")]):
    names = []
    for r in ops:
        if (r["query"], r["platforms_allowed"], r["config"]) == (q, p, "wayang-machine"):
            names.append(r["operator"])
    names = sorted(set(names), key=lambda o: -int(next(
        x["estimate_hi_ms"] for x in ops if (x["query"], x["platforms_allowed"], x["config"], x["operator"]) ==
        (q, p, "wayang-machine", o))))
    h = 0.27
    for k, c in enumerate(SHOW):
        v = []
        for o in names:
            x = next(x for x in ops if (x["query"], x["platforms_allowed"], x["config"], x["operator"]) == (q, p, c, o))
            v.append(max(1, (int(x["estimate_lo_ms"]) + int(x["estimate_hi_ms"])) / 2))
        ax.barh([i + (k - 1) * h for i in range(len(names))], v, height=h * 0.92, color=COLOR[c],
                label=LABEL[c], edgecolor="white", linewidth=0.5)
    ax.set_yticks(range(len(names)))
    ax.set_yticklabels([n.replace("Java", "").replace("Spark", "") for n in names], fontsize=6.5)
    ax.invert_yaxis()
    ax.set_xscale("log")
    ax.set_xlabel("Estimated time, ms (log scale)")
    ax.set_title(title, fontsize=8.5, color=INK)
    ax.grid(axis="x", color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)
axes[1].legend(frameon=False, fontsize=7.5, loc="lower right")
fig.tight_layout()
fig.savefig(os.path.join(OUT, "per_operator.pdf"))
plt.close(fig)
print("wrote", OUT)

#!/usr/bin/env python3
"""Trains the Java two-layer cost model with the UDF-cost feature and exports it for Wayang.

Same pipeline as wayang-java-cost-model.ipynb (layer 1: 5 GroupKFold MultiHeadNets predicting cpu, held memory,
allocation and disk writes; layer 2: time from the features + out-of-fold layer-1 predictions; SmoothL1 in
z = log1p(y/scale); AdamW, early stopping), with one more numeric input:

    log_udf_ns = log2(1 + udf_ns_per_row)   for map / filter / flatmap; 0 for every other operator

udf_ns_per_row is the function's cost per row on a 1,000-row sample, measured by UdfCostProbe in the profiler, and
by the same code in Wayang's optimizer at prediction time.

Needs numpy and torch only (no pandas / scikit-learn: the scalers are written out directly):
    .venv/bin/python train_udf_local.py ../java-profiler/results-udf-local/pairs.csv runs/udf-local

Writes <out>/model.json (format wayang-two-layer/1, readable by TwoLayerTimeModel), <out>/evaluation.json and
<out>/evaluation.txt: held-out-family tests (train without one UDF family, test on it), each with and without the
feature, so the effect of the feature is measured on functions the model has never seen.
"""
import argparse
import copy
import csv
import json
import math
import os
import random
import re
import statistics
import sys
from collections import defaultdict

import numpy as np
import torch
import torch.nn as nn

SEED = 42
N_FOLDS = 5
MAX_EPOCHS = 300
PATIENCE = 25
BATCH_SIZE = 512
LEARNING_RATE = 1e-3
WEIGHT_DECAY = 1e-4

TARGETS = {  # name: (column, scale)
    "time_ns": ("wall_exec_ns", 1e6),
    "cpu_ns": ("thread_cpu_exec_ns", 1e6),
    "mem_held_bytes": ("mem_held_bytes", 1e6),
    "alloc_bytes": ("thread_alloc_exec_bytes", 1e6),
    "disk_write_bytes": ("os_disk_write_bytes", 1e5),
}
RESOURCE_TARGETS = ["cpu_ns", "mem_held_bytes", "alloc_bytes", "disk_write_bytes"]
BASE_NUMERIC = ["log_rows", "log_right_rows", "log_bytes_per_row", "log_right_bytes", "log_out_rows_wayang",
                "heap_gb", "cpus"]
UDF_FEATURE = "log_udf_ns"
CATEGORICAL = ["operator", "source", "gc"]
UDF_OPS = {"map", "filter", "flatmap"}
JAVA_CPUS = 2.0  # what TwoLayerTimeModel passes for Java (capped at 2; a Java operator runs on one thread)


def fnum(x, default=float("nan")):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


# ------------------------------------------------------------------------------------------------
# Data: one row per config = median over its pairs (operator run - baseline run)
# ------------------------------------------------------------------------------------------------
def load_configs(path, keep_disturbed=False):
    by_cfg = defaultdict(list)
    dropped = 0
    for r in csv.DictReader(open(path, newline="")):
        if not keep_disturbed and r.get("disturbed") in ("1", "1.0", "True"):
            dropped += 1
            continue
        by_cfg[r["config_id"]].append(r)
    cfgs = []
    for cid, rows in by_cfg.items():
        r0 = rows[0]
        c = {"config_id": cid, "workload": cid.split("|", 1)[1], "operator": r0["operator"],
             "source": r0["source"], "n_pairs": len(rows)}
        spec = cid.split("|")[1]
        c["family"] = spec.split(":")[1] if ":" in spec else "plain"
        c["spec"] = spec
        for name, (col, _) in TARGETS.items():
            vals = [fnum(x.get(col)) for x in rows]
            vals = [v for v in vals if math.isfinite(v)]
            c[name] = statistics.median(vals) if vals else float("nan")
        if "g1" not in (r0.get("gc_name") or "").lower():
            c["mem_held_bytes"] = float("nan")  # only G1's held-memory measurement is clean (data audit)
        rows_n = max(1.0, fnum(r0["rows"], 1.0))
        out_w = (fnum(r0.get("wayang_est_out_rows_lower"), 0) + fnum(r0.get("wayang_est_out_rows_upper"), 0)) / 2
        m = re.search(r"heap(\d+(?:\.\d+)?)g", r0["resource"])
        udf_ns = fnum(r0.get("udf_ns_per_row"))
        c.update(
            rows=rows_n,
            log_rows=math.log2(rows_n),
            log_right_rows=math.log2(1 + max(0.0, fnum(r0.get("right_rows"), 0))),
            log_bytes_per_row=math.log2(max(1.0, fnum(r0.get("in_bytes"), rows_n) / rows_n)),
            log_right_bytes=math.log2(1 + max(0.0, fnum(r0.get("right_in_bytes"), 0))),
            log_out_rows_wayang=math.log2(1 + max(0.0, out_w)),
            heap_gb=float(m.group(1)) if m else 4.0,
            cpus=JAVA_CPUS,
            gc="G1" if "g1" in (r0.get("gc_name") or "").lower() else "other",
            udf_ns_per_row=udf_ns,
        )
        c[UDF_FEATURE] = (math.log2(1 + udf_ns) if c["operator"] in UDF_OPS and math.isfinite(udf_ns) and udf_ns > 0
                          else 0.0)
        cfgs.append(c)
    print(f"{len(cfgs)} configs from {path} ({dropped} disturbed pairs dropped)")
    return cfgs


def to_z(y, scale):
    return np.log1p(np.clip(np.asarray(y, dtype=float), 0, None) / scale)


def from_z(z, scale):
    return scale * np.expm1(np.clip(np.asarray(z, dtype=float), 0, None))


# ------------------------------------------------------------------------------------------------
# Preprocessing: StandardScaler(numeric) ++ OneHot(categorical, unknown -> zeros), as the notebook
# ------------------------------------------------------------------------------------------------
class Pre:
    def __init__(self, numeric):
        self.numeric = list(numeric)

    def fit(self, cfgs):
        X = np.array([[c[n] for n in self.numeric] for c in cfgs], dtype=float)
        self.mean = X.mean(axis=0)
        sd = X.std(axis=0)
        self.scale = np.where(sd > 0, sd, 1.0)  # sklearn: constant column -> scale 1
        self.categories = [sorted({c[n] for c in cfgs}) for n in CATEGORICAL]
        return self

    def transform(self, cfgs):
        out = []
        for c in cfgs:
            x = [(c[n] - m) / s for n, m, s in zip(self.numeric, self.mean, self.scale)]
            for n, cats in zip(CATEGORICAL, self.categories):
                x += [1.0 if c[n] == v else 0.0 for v in cats]
            out.append(x)
        return np.array(out, dtype=np.float32)

    def json(self):
        return {"numeric": self.numeric, "mean": self.mean.tolist(), "scale": self.scale.tolist(),
                "categorical": CATEGORICAL, "categories": self.categories}


class MultiHeadNet(nn.Module):
    def __init__(self, input_dim, n_out, hidden=(256, 128), head=64, dropout=0.1):
        super().__init__()
        layers, d = [], input_dim
        for h in hidden:
            layers += [nn.Linear(d, h), nn.ReLU(), nn.Dropout(dropout)]
            d = h
        self.trunk = nn.Sequential(*layers)
        self.heads = nn.ModuleList([nn.Sequential(nn.Linear(d, head), nn.ReLU(), nn.Linear(head, 1))
                                    for _ in range(n_out)])

    def forward(self, x):
        h = self.trunk(x)
        return torch.cat([hd(h) for hd in self.heads], dim=1)


def set_seed(seed):
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)


def masked_loss(pred, target):
    mask = torch.isfinite(target)
    if mask.sum() == 0:
        return (pred * 0).sum()
    return nn.functional.smooth_l1_loss(pred[mask], target[mask], beta=0.5)


def predict(model, X):
    model.eval()
    with torch.no_grad():
        return model(torch.as_tensor(X, dtype=torch.float32)).numpy()


def group_split(groups, frac, seed):
    """GroupShuffleSplit(test_size=frac): indices (train, val) with whole groups on one side."""
    uniq = sorted(set(groups))
    rnd = random.Random(seed)
    rnd.shuffle(uniq)
    n_val = max(1, int(round(len(uniq) * frac)))
    val = set(uniq[:n_val])
    tr = [i for i, g in enumerate(groups) if g not in val]
    va = [i for i, g in enumerate(groups) if g in val]
    return np.array(tr), np.array(va)


def group_kfold(groups, k):
    """GroupKFold: groups assigned to folds by size, largest first (as scikit-learn)."""
    sizes = defaultdict(int)
    for g in groups:
        sizes[g] += 1
    fold_of, load = {}, [0] * k
    for g in sorted(sizes, key=lambda g: (-sizes[g], g)):
        f = int(np.argmin(load))
        fold_of[g] = f
        load[f] += sizes[g]
    for f in range(k):
        b = np.array([i for i, g in enumerate(groups) if fold_of[g] == f])
        a = np.array([i for i, g in enumerate(groups) if fold_of[g] != f])
        yield a, b


def fit_net(X, Z, groups, seed):
    set_seed(seed)
    Z = Z.reshape(len(Z), -1).astype(np.float32)
    tr, va = group_split(groups, 0.1, seed)
    model = MultiHeadNet(X.shape[1], Z.shape[1])
    opt = torch.optim.AdamW(model.parameters(), lr=LEARNING_RATE, weight_decay=WEIGHT_DECAY)
    sched = torch.optim.lr_scheduler.ReduceLROnPlateau(opt, factor=0.5, patience=max(2, PATIENCE // 3))
    Xtr, Ztr = torch.as_tensor(X[tr]), torch.as_tensor(Z[tr])
    Xva, Zva = torch.as_tensor(X[va]), torch.as_tensor(Z[va])
    best, best_state, bad = np.inf, copy.deepcopy(model.state_dict()), 0
    for _ in range(MAX_EPOCHS):
        model.train()
        perm = torch.randperm(len(Xtr))
        for i in range(0, len(perm), BATCH_SIZE):
            idx = perm[i:i + BATCH_SIZE]
            opt.zero_grad()
            loss = masked_loss(model(Xtr[idx]), Ztr[idx])
            loss.backward()
            nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
        model.eval()
        with torch.no_grad():
            val = masked_loss(model(Xva), Zva).item()
        sched.step(val)
        if val < best - 1e-5:
            best, best_state, bad = val, copy.deepcopy(model.state_dict()), 0
        else:
            bad += 1
            if bad >= PATIENCE:
                break
    model.load_state_dict(best_state)
    model.eval()
    return model


# ------------------------------------------------------------------------------------------------
# Two-layer model
# ------------------------------------------------------------------------------------------------
class TwoLayer:
    def __init__(self, numeric):
        self.numeric = numeric

    def fit(self, train):
        groups = [c["workload"] for c in train]
        Zres = np.column_stack([to_z([c[t] for c in train], TARGETS[t][1]) for t in RESOURCE_TARGETS])
        Zres[~np.isfinite(Zres)] = np.nan
        ztime = to_z([c["time_ns"] for c in train], TARGETS["time_ns"][1]).astype(np.float32)
        oof = np.full_like(Zres, np.nan, dtype=np.float32)
        self.folds = []
        k = min(N_FOLDS, len(set(groups)))
        for f, (a, b) in enumerate(group_kfold(groups, k), start=1):
            pre = Pre(self.numeric).fit([train[i] for i in a])
            net = fit_net(pre.transform([train[i] for i in a]), Zres[a], [groups[i] for i in a], SEED + f)
            oof[b] = predict(net, pre.transform([train[i] for i in b]))
            self.folds.append((pre, net))
        self.pre2 = Pre(self.numeric).fit(train)
        self.res_mean = oof.mean(axis=0)
        sd = oof.std(axis=0)
        self.res_scale = np.where(sd > 0, sd, 1.0)
        X2 = np.hstack([self.pre2.transform(train), (oof - self.res_mean) / self.res_scale]).astype(np.float32)
        self.time_net = fit_net(X2, ztime, groups, SEED + 100)
        return self

    def predict_ns(self, cfgs):
        zres = np.mean([predict(net, pre.transform(cfgs)) for pre, net in self.folds], axis=0)
        X2 = np.hstack([self.pre2.transform(cfgs), (zres - self.res_mean) / self.res_scale]).astype(np.float32)
        return from_z(predict(self.time_net, X2)[:, 0], TARGETS["time_ns"][1])

    def export(self, path, data_path, extra):
        def net_json(net):
            return {k: v.detach().numpy().astype(float).tolist() for k, v in net.state_dict().items()}
        doc = {"format": "wayang-two-layer/1", "source": os.path.abspath(os.path.dirname(path)),
               "trained_on": os.path.abspath(data_path), "platform": "java",
               "folds": [{"preprocessor": pre.json(), "net": net_json(net)} for pre, net in self.folds],
               "layer2": {"preprocessor": self.pre2.json(), "net": net_json(self.time_net),
                          "resource_scaler": {"mean": self.res_mean.tolist(), "scale": self.res_scale.tolist()}},
               "time_scale": TARGETS["time_ns"][1]}
        rnd = random.Random(3)
        ref = []
        for _ in range(64):
            f = {n: rnd.gauss(m, s) for n, m, s in zip(self.pre2.numeric, self.pre2.mean, self.pre2.scale)}
            for n, cats in zip(CATEGORICAL, self.pre2.categories):
                f[n] = rnd.choice(cats)
            ref.append(f)
        doc["reference"] = [{"features": f, "expected_time_ns": float(v)} for f, v in zip(ref, self.predict_ns(ref))]
        doc.update(extra)
        with open(path, "w") as fh:
            json.dump(doc, fh)


def qerr(p, a, floor=1e6):
    p, a = max(p, 0) + floor, max(a, 0) + floor
    return max(p / a, a / p)


def summarize(pred, test):
    q = [qerr(p, c["time_ns"]) for p, c in zip(pred, test)]
    return {"n": len(q), "q50": float(np.median(q)), "q90": float(np.quantile(q, 0.9)), "max": float(max(q))}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("pairs")
    ap.add_argument("out_dir")
    ap.add_argument("--no-eval", action="store_true")
    ap.add_argument("--keep-disturbed", action="store_true",
                    help="keep pairs flagged disturbed (e.g. a laptop where the IDE uses > 1 core in the background)")
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    torch.set_num_threads(4)
    cfgs = load_configs(args.pairs, args.keep_disturbed)
    cfgs = [c for c in cfgs if math.isfinite(c["time_ns"])]
    with_udf = BASE_NUMERIC + [UDF_FEATURE]
    lines, evaluation = [], {}

    def say(s=""):
        print(s)
        lines.append(s)

    if not args.no_eval:
        # Held-out families: the model never sees the family it is tested on (like TPC-H's parse function).
        families = sorted({c["family"] for c in cfgs if c["family"] != "plain"})
        say("Held-out UDF family (train on all other configs, test on this family), wall time q-error:")
        say(f"{'family':8s} {'n':>3s} | {'without feature q50 / q90':>26s} | {'with feature q50 / q90':>23s}")
        per_cfg = []
        for fam in families:
            train = [c for c in cfgs if c["family"] != fam]
            test = [c for c in cfgs if c["family"] == fam]
            res = {}
            for label, num in [("without", BASE_NUMERIC), ("with", with_udf)]:
                pred = TwoLayer(num).fit(train).predict_ns(test)
                res[label] = summarize(pred, test)
                for p, c in zip(pred, test):
                    per_cfg.append({"family": fam, "model": label, "config": c["spec"], "rows": c["rows"],
                                    "udf_ns_per_row": c["udf_ns_per_row"], "measured_ms": c["time_ns"] / 1e6,
                                    "predicted_ms": float(p) / 1e6})
            evaluation[fam] = res
            say(f"{fam:8s} {res['with']['n']:3d} | {res['without']['q50']:12.2f} / {res['without']['q90']:9.2f}  "
                f"| {res['with']['q50']:10.2f} / {res['with']['q90']:9.2f}")
        with open(os.path.join(args.out_dir, "heldout_predictions.csv"), "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(per_cfg[0]))
            w.writeheader()
            w.writerows(per_cfg)

    say("\nFinal model on all configs (exported):")
    model = TwoLayer(with_udf).fit(cfgs)
    fit = summarize(model.predict_ns(cfgs), cfgs)
    say(f"  training fit q50 {fit['q50']:.2f}, q90 {fit['q90']:.2f} on {fit['n']} configs")
    ops = defaultdict(int)
    for c in cfgs:
        ops[c["spec"].split(":")[0] + ("" if c["family"] == "plain" else ":" + c["family"])] += 1
    say("  configs per operator/family: " + ", ".join(f"{k}={v}" for k, v in sorted(ops.items())))
    model.export(os.path.join(args.out_dir, "model.json"), args.pairs,
                 {"udf_feature": "log_udf_ns = log2(1 + ns per row of the function on a 1000-row sample, "
                                 "UdfCostProbe); 0 for operators without a function",
                  "evaluation": evaluation})
    say(f"  wrote {os.path.join(args.out_dir, 'model.json')}")
    with open(os.path.join(args.out_dir, "evaluation.json"), "w") as fh:
        json.dump({"heldout_family": evaluation, "train_fit": fit}, fh, indent=1)
    with open(os.path.join(args.out_dir, "evaluation.txt"), "w") as fh:
        fh.write("\n".join(lines) + "\n")


if __name__ == "__main__":
    sys.exit(main())

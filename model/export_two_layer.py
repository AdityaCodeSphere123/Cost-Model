#!/usr/bin/env python3
"""Exports a Kaggle two-layer cost model (Java or Spark) to JSON for Wayang, and calibrates it to this machine.

    java:  wayang-java-cost-model-data.zip           (wayang-java-cost-model.ipynb)
    spark: wayang-spark-combined-cost-model-data.zip (wayang-spark-combined-cost-model.ipynb, deploy = local here)

Needs scikit-learn 1.6.1 (the version the preprocessors were pickled with) and torch:
    python3.11 -m venv v && v/bin/pip install scikit-learn==1.6.1 joblib torch
    v/bin/python export_two_layer.py <unzipped>/wayang_cost_model out.json --platform java \
        --mac-pairs ../java-profiler/results-2026-11-02/pairs.csv
    v/bin/python export_two_layer.py <unzipped>/wayang_spark_combined_cost_model out.json --platform spark \
        --mac-pairs ../spark-profiler/results/pairs.csv

Pipeline (as load_and_predict in wayang-java-cost-model.ipynb):
    x  = ColumnTransformer[StandardScaler(7 numeric), OneHot(operator, source, gc)]
    z1 = mean over 5 folds of MultiHeadNet_k(pre_k(x))           (z of cpu_ns, mem_held, alloc, disk_write)
    z2 = MultiHeadNet_time([pre(x), res_scaler(z1)])
    time_ns = 1e6 * expm1(max(z2, 0))

Machine calibration: the models were trained on an Intel Xeon Silver 4314 server. Their predictions for the
operator configs measured on this Mac (G1, 4 GB heap, P-cores >= 3.3 GHz, not disturbed) are compared with the
measured times; the geometric mean of measured / predicted is `machine_factor`.
"""
import argparse
import csv
import json
import math
import os
import random
import statistics
from collections import defaultdict

import joblib
import numpy as np
import torch
import torch.nn as nn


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


def load_net(path):
    ck = torch.load(path, map_location="cpu")
    net = MultiHeadNet(ck["input_dim"], ck["n_out"])
    net.load_state_dict(ck["state_dict"])
    net.eval()
    return net, ck


def net_json(ck):
    return {k: v.detach().numpy().astype(float).tolist() for k, v in ck["state_dict"].items()}


def pre_json(pre):
    num = dict((n, (t, c)) for n, t, c in pre.transformers_)["num"]
    cat = dict((n, (t, c)) for n, t, c in pre.transformers_)["cat"]
    return {"numeric": list(num[1]), "mean": num[0].mean_.tolist(), "scale": num[0].scale_.tolist(),
            "categorical": list(cat[1]), "categories": [c.tolist() for c in cat[0].categories_]}


class Pipeline:
    def __init__(self, d):
        self.meta = json.load(open(os.path.join(d, "metadata.json")))
        self.feats = self.meta["features_numeric"] + self.meta["features_categorical"]
        self.folds = []
        for fp in sorted(f for f in os.listdir(os.path.join(d, "layer1")) if f.endswith(".pt")):
            net, ck = load_net(os.path.join(d, "layer1", fp))
            pre = joblib.load(os.path.join(d, "layer1", fp.replace(".pt", "_preprocessor.joblib")))
            self.folds.append((net, ck, pre))
        self.pre2 = joblib.load(os.path.join(d, "layer2_feature_preprocessor.joblib"))
        self.rs = joblib.load(os.path.join(d, "layer2_resource_scaler.joblib"))
        self.tnet, self.tck = load_net(os.path.join(d, "layer2_time.pt"))

    def predict_time_ns(self, df):
        import pandas as pd  # noqa: F401  (ColumnTransformer needs a DataFrame with column names)
        with torch.no_grad():
            zs = [net(torch.from_numpy(pre.transform(df[self.feats]).astype(np.float32))).numpy()
                  for net, _, pre in self.folds]
            z_res = np.mean(zs, axis=0)
            x2 = np.hstack([self.pre2.transform(df[self.feats]), self.rs.transform(z_res)]).astype(np.float32)
            z = self.tnet(torch.from_numpy(x2)).numpy()[:, 0]
        return 1e6 * np.expm1(np.clip(z, 0, None)), z_res


def nominal_heap_gb(r):
    import re
    m = re.search(r"-Xmx(\d+)g", r.get("jvm_args") or "")
    return float(m.group(1)) if m else 4.0


def mac_features(r, platform):
    """Features of one of this Mac's profiler rows, as the notebooks derive them (cardinalities = wayang)."""
    rows = max(1.0, float(r["rows"]))
    right = float(r.get("right_rows") or 0)
    in_bytes = float(r.get("in_bytes") or rows)
    right_bytes = float(r.get("right_in_bytes") or 0)
    out = (float(r["wayang_est_out_rows_lower"] or 0) + float(r["wayang_est_out_rows_upper"] or 0)) / 2
    f = {"log_rows": math.log2(rows), "log_right_rows": math.log2(1 + right),
         "log_bytes_per_row": math.log2(max(1.0, in_bytes / rows)), "log_right_bytes": math.log2(1 + right_bytes),
         "log_out_rows_wayang": math.log2(1 + max(0.0, out)),
         "operator": r["operator"], "source": r["source"], "gc": "G1"}
    heap = nominal_heap_gb(r)
    if platform == "java":
        f.update(heap_gb=heap, cpus=2.0)       # Java operators run on one thread; training had 1-2 CPUs
    else:
        slots = max(1.0, float(r.get("task_slots") or 1))
        inp = float(r.get("in_partitions") or 1)
        rinp = float(r.get("right_in_partitions") or 0)
        f.update(log_slots=math.log2(slots), log_in_partitions=math.log2(max(1.0, inp)),
                 log_right_in_partitions=math.log2(1 + rinp),
                 log_input_parallelism=math.log2(max(1.0, min(slots, inp + rinp))),
                 remote_share=0.0, heap_gb_per_slot=heap / slots, deploy="local")
    return f


def main():
    import pandas as pd
    ap = argparse.ArgumentParser()
    ap.add_argument("model_dir")
    ap.add_argument("out")
    ap.add_argument("--platform", choices=["java", "spark"], required=True)
    ap.add_argument("--mac-pairs", default=None)
    ap.add_argument("--min-ghz", type=float, default=3.3)
    args = ap.parse_args()
    p = Pipeline(args.model_dir)

    doc = {
        "format": "wayang-two-layer/1",
        "source": os.path.abspath(args.model_dir),
        "trained_on": p.meta["data"],
        "platform": args.platform,
        "folds": [{"preprocessor": pre_json(pre), "net": net_json(ck)} for _, ck, pre in p.folds],
        "layer2": {"preprocessor": pre_json(p.pre2), "net": net_json(p.tck),
                   "resource_scaler": {"mean": p.rs.mean_.tolist(), "scale": p.rs.scale_.tolist()}},
        "time_scale": p.meta["layer2_target"]["scale"],
    }

    # Reference rows: random feature vectors inside the training ranges, with the Python pipeline's output.
    rnd = random.Random(3)
    pre = doc["layer2"]["preprocessor"]
    ref = []
    for _ in range(64):
        f = {n: rnd.gauss(m, s) for n, m, s in zip(pre["numeric"], pre["mean"], pre["scale"])}
        for name, cats in zip(pre["categorical"], pre["categories"]):
            f[name] = rnd.choice(cats)
        ref.append(f)
    t, _ = p.predict_time_ns(pd.DataFrame(ref))
    doc["reference"] = [{"features": f, "expected_time_ns": float(v)} for f, v in zip(ref, t)]

    # Machine calibration against this Mac's measurements.
    if args.mac_pairs:
        by_cfg = defaultdict(list)
        for r in csv.DictReader(open(args.mac_pairs)):
            if "G1" not in r["gc_name"] or "-Xmx4g" not in r["jvm_args"] or r.get("disturbed") == "1":
                continue
            if not r.get("pcore_ghz") or float(r["pcore_ghz"]) < args.min_ghz:
                continue
            by_cfg[r["config_id"]].append(r)
        cfgs = [(rows[0], statistics.median(float(x["wall_exec_ns"]) for x in rows)) for rows in by_cfg.values()]
        cfgs = [(r, m) for r, m in cfgs if m > 2e6]        # above the noise floor (2 ms)
        pred, _ = p.predict_time_ns(pd.DataFrame([mac_features(r, args.platform) for r, _ in cfgs]))
        ratios = [float(m / max(float(pv), 1.0)) for (_, m), pv in zip(cfgs, pred)]
        per_op = defaultdict(list)
        for (r, _), q in zip(cfgs, ratios):
            per_op[r["operator"]].append(q)
        gm = math.exp(statistics.mean(math.log(q) for q in ratios))
        doc["machine_factor"] = gm
        doc["machine_calibration"] = {
            "configs": len(cfgs), "geometric_mean": gm, "median": statistics.median(ratios),
            "p10": float(np.quantile(ratios, 0.1)), "p90": float(np.quantile(ratios, 0.9)),
            "per_operator_median": {k: statistics.median(v) for k, v in sorted(per_op.items())},
            "rule": f"Mac G1 4g, P-cores >= {args.min_ghz} GHz, not disturbed, median per config, > 2 ms",
            "per_operator_configs": {k: len(v) for k, v in sorted(per_op.items())},
        }
        print(json.dumps(doc["machine_calibration"], indent=1))
    with open(args.out, "w") as f:
        json.dump(doc, f)
    print("wrote", args.out)


if __name__ == "__main__":
    main()

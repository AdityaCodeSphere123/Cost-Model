#!/usr/bin/env python3
"""TPC-H Q1 (SF1) on Wayang's Java platform: estimate vs measured for Wayang's own cost model, the old learned
model (Kaggle, server data, no UDF feature) and the new learned model with the UDF-cost feature.

    python3 tpch_q1_udf.py --udf-model ../model/runs/udf-local/model.json [--repeats 3]

Uses tpch_compare.py's runner (same JVM, classpath, plain scalar optimizer, answer check against the official
TPC-H SF1 result). Writes results/tpch_q1_udf.csv and results/tpch_q1_udf_operators.csv.
"""
import argparse
import csv
import os
import re
import statistics
import sys

import tpch_compare as tc


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--udf-model", required=True)
    ap.add_argument("--kaggle-java", default=os.path.join(tc.ROOT, "Cost-Model/model/runs/kaggle-java/model.json"))
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--cpu-mhz", type=int, default=4000)
    ap.add_argument("--tag", default="udf")
    args = ap.parse_args()

    machine = {"wayang.java.cpu.mhz": str(args.cpu_mhz), "wayang.java.cores": "1"}
    configs = {
        "wayang-tuned": {**tc.BASE, **machine},
        "learned-old": {**tc.BASE, **machine, "wayang.core.optimizer.learned-cost-model": args.kaggle_java},
        "learned-udf": {**tc.BASE, **machine, "wayang.core.optimizer.learned-cost-model": os.path.abspath(args.udf_model)},
    }
    main_class, qargs = tc.QUERIES["Q1"]
    plans = {}
    for cfg, props in configs.items():
        r = tc.run(f"Q1-java-{cfg}-{args.tag}-opt", main_class, qargs, {**props, "wayang.core.debug.skipexecution": "true"}, "java")
        text = open(r["log"]).read()
        r["udf_lines"] = re.findall(r"UDF cost of (.*?): ([\d.NaInfity]+) ns/row \(sample of (\d+) rows\)", text)
        plans[cfg] = r
        print(f"{cfg:13s} plan {r['plan']}: estimate {r['est_ms']:.0f} ms")
        for op, ns, n in r["udf_lines"]:
            print(f"    UDF cost of {op}: {ns} ns/row (sample {n})")

    # All three pick the same Java plan (only one platform); execute it once per distinct plan.
    measured = {}
    for cfg, r in plans.items():
        if r["plan"] in measured:
            continue
        runs = [tc.run(f"Q1-java-{r['plan']}-{args.tag}-exec{i}", main_class, qargs, configs[cfg], "java")
                for i in range(args.repeats + 1)]       # first run warms the page cache, dropped
        times = [x["exec_ms"] for x in runs[1:]]
        measured[r["plan"]] = (statistics.median(times), times)
        print(f"executed plan {r['plan']}: {times} ms (answer checked)")

    os.makedirs(tc.OUT, exist_ok=True)
    rows = []
    for cfg, r in plans.items():
        m, times = measured[r["plan"]]
        q = max(r["est_ms"], m) / max(1, min(r["est_ms"], m))
        rows.append({"config": cfg, "plan": r["plan"], "estimate_ms": round(r["est_ms"]), "measured_ms": round(m),
                     "measured_runs_ms": " ".join(map(str, times)), "q_error": round(q, 2),
                     "over_under": "over" if r["est_ms"] > m else "under"})
    out = os.path.join(tc.OUT, f"tpch_q1_{args.tag}.csv")
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    with open(os.path.join(tc.OUT, f"tpch_q1_{args.tag}_operators.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["config", "operator", "estimate_lo_ms", "estimate_hi_ms"])
        for cfg, r in plans.items():
            for o, lo, hi in r["ops"]:
                w.writerow([cfg, o, lo, hi])
    for x in rows:
        print(f"{x['config']:13s} estimate {x['estimate_ms']:6d} ms  measured {x['measured_ms']:6d} ms  "
              f"q-error {x['q_error']:.2f} ({x['over_under']})")
    print("wrote", out)


if __name__ == "__main__":
    sys.exit(main())

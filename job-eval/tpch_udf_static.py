#!/usr/bin/env python3
"""Static UDF analysis + profiling, on TPC-H Q1 and Q3 (SF1, Wayang Java platform, learned model with the UDF feature).

For each query, optimizer-only runs with the UDF cost obtained
  probe        always by profiling (the earlier behaviour),
  static-cold  by static analysis first: trivial UDFs estimated from bytecode, others profiled and stored in a
               fresh cache file,
  static-warm  as static-cold, with the cache file of the cold run (as in a repeated query),
  compare      static analysis and profiling for every UDF (to check the static estimates),
plus Wayang's own cost model for reference; then the chosen plan is executed (repeats + 1 warm-up) and every
estimate is compared with the measured time.

    python3 tpch_udf_static.py --udf-model ../model/runs/udf-local/model.json [--repeats 3] [--opt-repeats 3]

Writes results/tpch_udf_static.csv (per query and configuration) and results/tpch_udf_static_udfs.csv (per UDF).
"""
import argparse
import csv
import os
import re
import statistics
import sys

import tpch_compare as tc

MODE = "wayang.core.optimizer.learned-cost-model.udf-cost"
CACHE = "wayang.core.optimizer.learned-cost-model.udf-cache"
UDF_LINE = re.compile(r"UDF cost of (.*?): ([\d.NaInfity-]+) ns/row via (\w+) \| kind ([\w-]+) \| (.*?) \| "
                      r"probe ([\d.NaInfity-]+) ns/row on (\d+) rows \| analysis ([\d.]+) ms, probe ([\d.]+) ms")
OPT = re.compile(r"^\* Optimization\s+- ([\d:.]+)", re.M)


def opt_run(name, main_class, qargs, props):
    r = tc.run(name, main_class, qargs, {**props, "wayang.core.debug.skipexecution": "true"}, "java")
    text = open(r["log"]).read()
    r["opt_ms"] = tc.ms(OPT.search(text).group(1))
    r["udfs"] = [dict(zip(["op", "ns", "via", "kind", "analysis", "probe_ns", "rows", "analysis_ms", "probe_ms"], m))
                 for m in UDF_LINE.findall(text)]
    return r


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--udf-model", required=True)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--opt-repeats", type=int, default=3)
    ap.add_argument("--cpu-mhz", type=int, default=4000)
    ap.add_argument("--queries", default="Q1,Q3")
    args = ap.parse_args()

    machine = {"wayang.java.cpu.mhz": str(args.cpu_mhz), "wayang.java.cores": "1"}
    learned = {**tc.BASE, **machine, "wayang.core.optimizer.learned-cost-model": os.path.abspath(args.udf_model)}
    cache_dir = os.path.join(tc.WORK, "udf-cache")
    os.makedirs(cache_dir, exist_ok=True)

    summary, udf_rows, op_rows = [], [], []
    for q in args.queries.split(","):
        main_class, qargs = tc.QUERIES[q]
        runs = {"wayang-tuned": [], "probe": [], "static-cold": [], "static-warm": [], "compare": []}
        for i in range(args.opt_repeats):
            cache = os.path.join(cache_dir, f"{q}-{i}.tsv")
            if os.path.exists(cache):
                os.remove(cache)
            configs = {
                "wayang-tuned": {**tc.BASE, **machine},
                "probe": {**learned, MODE: "probe"},
                "static-cold": {**learned, MODE: "static", CACHE: cache},
                "static-warm": {**learned, MODE: "static", CACHE: cache},
                "compare": {**learned, MODE: "compare"},
            }
            for cfg, props in configs.items():
                r = opt_run(f"{q}-java-static-{cfg}-{i}", main_class, qargs, props)
                runs[cfg].append(r)
                print(f"{q} {cfg:12s} run {i}: plan {r['plan']} estimate {r['est_ms']:.0f} ms, "
                      f"optimizer {r['opt_ms']} ms, probes {sum(u['via'] == 'probe' for u in r['udfs'])}", flush=True)

        # Execute every distinct plan picked (Java only: normally one).
        measured = {}
        for cfg, rs in runs.items():
            plan = rs[0]["plan"]
            if plan in measured:
                continue
            props = {**tc.BASE, **machine}
            ex = [tc.run(f"{q}-java-static-{plan}-exec{i}", main_class, qargs, props, "java")
                  for i in range(args.repeats + 1)]
            times = [x["exec_ms"] for x in ex[1:]]
            measured[plan] = (statistics.median(times), times)
            print(f"{q} executed plan {plan}: {times} ms", flush=True)

        for cfg, rs in runs.items():
            r = rs[0]
            m, times = measured[r["plan"]]
            est = statistics.median(x["est_ms"] for x in rs)
            udfs = r["udfs"]
            summary.append({
                "query": q, "config": cfg, "plan": r["plan"], "estimate_ms": round(est), "measured_ms": round(m),
                "measured_runs_ms": " ".join(map(str, times)),
                "q_error": round(max(est, m) / max(1, min(est, m)), 2), "over_under": "over" if est > m else "under",
                "optimizer_ms_median": statistics.median(x["opt_ms"] for x in rs),
                "optimizer_ms_runs": " ".join(str(x["opt_ms"]) for x in rs),
                "udfs": len(udfs), "probed": sum(u["via"] == "probe" for u in udfs),
                "static": sum(u["via"] == "static" for u in udfs), "cached": sum(u["via"] == "cache" for u in udfs),
                "probe_ms_total": round(statistics.median(sum(float(u["probe_ms"]) for u in x["udfs"]) for x in rs), 1),
                "analysis_ms_total": round(statistics.median(sum(float(u["analysis_ms"]) for u in x["udfs"]) for x in rs), 1),
            })
            for u in udfs:
                udf_rows.append({"query": q, "config": cfg, **u})
            for o, lo, hi in r["ops"]:
                op_rows.append({"query": q, "config": cfg, "operator": o, "estimate_lo_ms": lo, "estimate_hi_ms": hi})

    os.makedirs(tc.OUT, exist_ok=True)
    out = os.path.join(tc.OUT, "tpch_udf_static.csv")
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(summary[0]))
        w.writeheader()
        w.writerows(summary)
    with open(os.path.join(tc.OUT, "tpch_udf_static_udfs.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(udf_rows[0]))
        w.writeheader()
        w.writerows(udf_rows)
    with open(os.path.join(tc.OUT, "tpch_udf_static_operators.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(op_rows[0]))
        w.writeheader()
        w.writerows(op_rows)
    for x in summary:
        print(f"{x['query']} {x['config']:12s} est {x['estimate_ms']:6d} meas {x['measured_ms']:6d} q {x['q_error']:.2f} "
              f"| optimizer {x['optimizer_ms_median']:6.0f} ms | UDFs {x['udfs']}: probed {x['probed']}, "
              f"static {x['static']}, cached {x['cached']} | probe {x['probe_ms_total']} ms")
    print("wrote", out)


if __name__ == "__main__":
    sys.exit(main())

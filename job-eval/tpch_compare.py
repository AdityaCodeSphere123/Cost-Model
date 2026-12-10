#!/usr/bin/env python3
"""TPC-H on plain Wayang (scalar optimizer, no Pareto): original cost model vs the learned cost model.

For every query and platform setting (java, spark, java+spark) and every cost configuration it records the plan
Wayang picks and its estimated latency (optimizer only), then executes each distinct plan and measures it.

Cost configurations (all with the same JVM and Spark setup as the profilers that produced the training data:
-Xms4g -Xmx4g G1, Spark local[*] = 12 task slots):
    wayang-default   Wayang's shipped parameters (2700 MHz, Spark 1 machine x 2 cores, start-up 4500 ms)
    wayang-machine   Wayang's cost model with this machine's parameters (CPU clock, 12 Spark cores, measured
                     Spark start-up)
    learned-local    machine parameters + the local learned model (this Mac's data, Java + Spark) replacing Wayang's
                     per-operator time estimates; conversions/collect keep Wayang's estimate
    kaggle           machine parameters + the Kaggle two-layer models (server data): Java model for Java operators,
                     Spark combined model (deploy=local) for Spark operators, each times its measured Xeon -> Mac
                     factor; sources, collect and conversions keep Wayang's estimate
    kaggle-uncalibrated   the same with machine factors 1 (raw Xeon predictions)

    python3 tpch_compare.py --model ../model/runs/C-all-data/model.json --repeats 3
Writes results/tpch_compare.csv, results/tpch_operators.csv and results/tpch_compare.md.
"""
import argparse
import collections
import csv
import hashlib
import math
import os
import re
import statistics
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
WAYANG = os.path.join(ROOT, "wayang")
DIST = os.path.join(WAYANG, "wayang-assembly/target/apache-wayang-assembly-1.1.2-SNAPSHOT-dist/wayang-1.1.2-SNAPSHOT")
CORE = os.environ.get("WAYANG_CORE_CLASSES", os.path.join(WAYANG, "wayang-commons/wayang-core/target/classes"))
SPARK_JARS = os.environ.get("SPARK_HOME", "/opt/spark") + "/jars/*"
DATA = os.path.join(ROOT, "benchmark-run/data/sf1")
OUT = os.path.join(HERE, "results")
WORK = os.path.join(OUT, "tpch-runs")

JVM = ["-Xms4g", "-Xmx4g", "-XX:+UseG1GC"]           # the profilers' main setting (training data)
SPARK_MASTER = "local[*]"                            # 12 task slots on this machine, as in training

BASE = {
    # plain Wayang: scalar cost model + latent-operator pruning (no Pareto set)
    "wayang.core.optimizer.pruning.strategies": "org.apache.wayang.core.optimizer.enumeration.LatentOperatorPruningStrategy",
    "wayang.core.optimizer.cost.model": "default",
    # wayang-core-defaults.properties now ships objectives.vector=true, which makes LatentOperatorPruningStrategy
    # delegate to the Pareto prune: pin it off so every configuration runs the original scalar optimizer.
    "wayang.core.optimizer.objectives.vector": "false",
    "wayang.java.costs.per-ms": "1.0",
    "wayang.spark.costs.per-ms": "1.0",
    "spark.master": SPARK_MASTER,
    "spark.driver.memory": "4g",
    "wayang.apps.tpch.csv.customer": f"file://{DATA}/customer.tbl",
    "wayang.apps.tpch.csv.orders": f"file://{DATA}/orders.tbl",
    "wayang.apps.tpch.csv.lineitem": f"file://{DATA}/lineitem.tbl",
}

QUERIES = {
    "Q1": ("org.apache.wayang.apps.tpch.TPCHQ1WithPlanBuilder", ["PLATFORMS", "1", f"file://{DATA}/lineitem_q1.csv", "90"]),
    "Q3": ("org.apache.wayang.apps.tpch.TpcH", ["exp(q3)", "PLATFORMS", "file://PROPS", "Q3File"]),
}
TINY = ("org.apache.wayang.apps.wordcount.WordCountScala", ["exp(wc)", "PLATFORMS", f"file://{WAYANG}/README.md"])
PLATFORM_SETS = ["java", "spark", "java,spark"]

DUR = re.compile(r"(\d+):(\d+):(\d+)\.(\d+)")

# Official TPC-H SF1 answers (Q1 with DELTA = 90: returnflag, linestatus -> sum_qty, count_order;
# Q3 without LIMIT: number of (orderkey, orderdate, shippriority) groups).
Q1_ANSWER = {("A", "F"): (37734107, 1478493), ("N", "F"): (991417, 38854),
             ("N", "O"): (74476040, 2920374), ("R", "F"): (37719753, 1478870)}
Q3_ROWS = 11620
Q1_ROW = re.compile(r"ReturnTuple\{L_RETURNFLAG=(\w), L_LINESTATUS=(\w), SUM_QTY=([\d.E]+),.*COUNT_ORDER=(\d+)\}")


def check_answer(query, text, log):
    """Exits if an executed query's result is not the official TPC-H SF1 answer."""
    if query == "Q1":
        got = {(f, s): (round(float(q)), int(c)) for f, s, q, c in Q1_ROW.findall(text)}
        if got != Q1_ANSWER:
            sys.exit(f"Q1 result differs from the TPC-H SF1 answer: {got} ({log})")
    elif query == "Q3":
        rows = parse(text, 0, log)["result_rows"]
        if rows != Q3_ROWS:
            sys.exit(f"Q3 returned {rows} groups, expected {Q3_ROWS} ({log})")


def ms(text):
    h, m, s, f = DUR.match(text).groups()
    return ((int(h) * 60 + int(m)) * 60 + int(s)) * 1000 + int(f)


def write_props(path, props):
    with open(path, "w") as f:
        for k, v in props.items():
            f.write(f"{k} = {v}\n")


def log4j(path):
    with open(path, "w") as f:
        f.write("""<?xml version="1.0" encoding="UTF-8"?>
<Configuration status="WARN">
  <Appenders><Console name="C" target="SYSTEM_ERR"><PatternLayout pattern="%-5level %c{1} - %msg%n"/></Console></Appenders>
  <Loggers>
    <Logger name="org.apache.wayang.core.api.Job" level="info" additivity="false"><AppenderRef ref="C"/></Logger>
    <Logger name="org.apache.wayang.core.optimizer.enumeration.PlanImplementation" level="debug" additivity="false"><AppenderRef ref="C"/></Logger>
    <Logger name="org.apache.wayang.core.optimizer.costs.learned" level="info" additivity="false"><AppenderRef ref="C"/></Logger>
    <Root level="error"><AppenderRef ref="C"/></Root>
  </Loggers>
</Configuration>
""")


def run(name, main, args, props, platforms):
    """Runs one job; returns the parsed log."""
    os.makedirs(WORK, exist_ok=True)
    ppath = os.path.join(WORK, name + ".properties")
    write_props(ppath, props)
    lpath = os.path.join(WORK, "log4j2.xml")
    if not os.path.exists(lpath):
        log4j(lpath)
    cp = ":".join([CORE, f"{DIST}/conf/*", f"{DIST}/jars/*", f"{DIST}/libs/*", SPARK_JARS])
    argv = [a.replace("PLATFORMS", platforms).replace("PROPS", ppath) for a in args]
    cmd = ["java"] + JVM + [
        "--add-opens=java.base/java.lang=ALL-UNNAMED", "--add-opens=java.base/java.util=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
        f"-Dwayang.configuration=file://{ppath}", f"-Dspark.master={SPARK_MASTER}",
        f"-Dlog4j.configurationFile=file://{lpath}", "-cp", cp, main] + argv
    log = os.path.join(WORK, name + ".log")
    t0 = time.perf_counter()
    with open(log, "w") as f:
        rc = subprocess.call(cmd, stdout=f, stderr=subprocess.STDOUT)
    wall = time.perf_counter() - t0
    text = open(log).read()
    if rc != 0:
        sys.exit(f"{name} failed (rc={rc}); see {log}")
    if props.get("wayang.core.optimizer.learned-cost-model"):
        n_models = len(props["wayang.core.optimizer.learned-cost-model"].split(","))
        if len(re.findall(r"Loaded learned cost model", text)) < n_models:
            sys.exit(f"{name}: learned cost model not loaded ({log})")
    if props.get("wayang.core.debug.skipexecution") != "true" and main != TINY[0]:
        check_answer(name.split("-")[0], text, log)
    return parse(text, wall, log)


def parse(text, wall, log):
    res = {"wall_s": wall, "log": log}
    m = re.search(r"Picked PlanImplementation\[\[(.*?)\]\], \(([\d:.]+) \.\. ([\d:.]+),", text)
    if m:
        res["platforms"] = "+".join(sorted(re.findall(r"Platform\[([^\]]+)\]", m.group(0))))
        lo, hi = ms(m.group(2)), ms(m.group(3))
        res["est_lo_ms"], res["est_hi_ms"] = lo, hi
        res["est_ms"] = math.sqrt(max(lo, 1) * max(hi, 1))           # Wayang's squash: geometric mean
    ex = re.search(r"^\* Execution\s+- ([\d:.]+)", text, re.M)
    res["exec_ms"] = ms(ex.group(1)) if ex else None
    ops = re.findall(r"Estimated execution time of (.*?): \(([\d:.]+) \.\. ([\d:.]+),", text)
    res["ops"] = [(o, ms(a), ms(b)) for o, a, b in ops]
    names = sorted(re.sub(r"\[.*", "", o) for o, _, _ in ops)
    res["plan"] = hashlib.md5("|".join(sorted(o for o, _, _ in ops)).encode()).hexdigest()[:8]
    res["plan_ops"] = " ".join(f"{k}x{v}" if v > 1 else k for k, v in collections.Counter(names).items())
    loaded = re.search(r"max relative error vs PyTorch on (\d+) reference rows: ([\d.eE-]+)", text)
    if loaded:
        res["model_check"] = f"{loaded.group(2)} on {loaded.group(1)} rows"
    rows = re.search(r"and ([\d,]+) more", text)
    printed = len(re.findall(r"^(?:Query3Result|ReturnTuple)", text, re.M))
    res["result_rows"] = printed + (int(rows.group(1).replace(",", "")) if rows else 0)
    return res


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--model", default=os.path.join(ROOT, "Cost-Model/model/runs/C-all-data/model.json"))
    ap.add_argument("--kaggle-java", default=os.path.join(ROOT, "Cost-Model/model/runs/kaggle-java/model.json"),
                    help="two-layer Java model (wayang-java-cost-model-data.zip, export_two_layer.py)")
    ap.add_argument("--kaggle-spark", default=os.path.join(ROOT, "Cost-Model/model/runs/kaggle-spark-combined/model.json"),
                    help="two-layer Spark combined model (wayang-spark-combined-cost-model-data.zip, export_two_layer.py)")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--cpu-mhz", type=int, default=4000,
                    help="performance-core clock of this machine on mains power (Cost-Model/README.md)")
    args = ap.parse_args()

    # ---- 0) Spark start-up on this machine: Spark-only minus Java-only on a tiny input (median of 3)
    tiny = {}
    for p in ("java", "spark"):
        tiny[p] = statistics.median(run(f"tiny-{p}-{i}", *TINY, dict(BASE), p)["exec_ms"] for i in range(3))
    spark_init = max(0, round(tiny["spark"] - tiny["java"]))
    print(f"Spark start-up on this machine: {spark_init} ms (tiny job: java {tiny['java']} ms, spark {tiny['spark']} ms)")

    machine = {"wayang.java.cpu.mhz": str(args.cpu_mhz), "wayang.java.cores": "1",
               "wayang.spark.cpu.mhz": str(args.cpu_mhz), "wayang.spark.machines": "1",
               "wayang.spark.cores-per-machine": str(os.cpu_count()), "wayang.spark.init.ms": str(spark_init)}
    kaggle = f"{args.kaggle_java},{args.kaggle_spark}"
    configs = {
        "wayang-default": dict(BASE),
        "wayang-machine": {**BASE, **machine},
        "learned-local": {**BASE, **machine, "wayang.core.optimizer.learned-cost-model": args.model},
        "kaggle": {**BASE, **machine, "wayang.core.optimizer.learned-cost-model": kaggle},
        "kaggle-uncalibrated": {**BASE, **machine, "wayang.core.optimizer.learned-cost-model": kaggle,
                                "wayang.core.optimizer.learned-cost-model.machine-factor.java": "1.0",
                                "wayang.core.optimizer.learned-cost-model.machine-factor.spark": "1.0"},
    }

    # ---- 1) optimizer only: plan + estimate per (query, platforms, config)
    plans = []
    for q, (main_class, qargs) in QUERIES.items():
        for plats in PLATFORM_SETS:
            for cfg, props in configs.items():
                r = run(f"{q}-{plats.replace(',', '+')}-{cfg}-opt", main_class, qargs,
                        {**props, "wayang.core.debug.skipexecution": "true"}, plats)
                r.update(query=q, platforms_allowed=plats, config=cfg)
                plans.append(r)
                print(f"{q} {plats:10s} {cfg:15s} plan {r['plan']} on {r.get('platforms')}: estimate {r['est_ms']:.0f} ms")

    # ---- 2) execute every distinct plan (same plan = same operators, measured once per config that picks it)
    measured = {}
    for r in plans:
        key = (r["query"], r["platforms_allowed"], r["plan"])
        if key in measured:
            continue
        props = configs[r["config"]]
        runs = [run(f"{r['query']}-{r['platforms_allowed'].replace(',', '+')}-{r['plan']}-exec{i}",
                    QUERIES[r["query"]][0], QUERIES[r["query"]][1], props, r["platforms_allowed"])
                for i in range(args.repeats + 1)]                 # first run = warm-up (page cache), dropped
        for x in runs[1:]:
            if x["plan"] != r["plan"]:
                sys.exit(f"executed plan {x['plan']} differs from optimized plan {r['plan']} ({x['log']})")
        times = [x["exec_ms"] for x in runs[1:]]
        measured[key] = {"exec_ms": statistics.median(times), "exec_runs": times, "rows": runs[1]["result_rows"]}
        print(f"executed {key}: {times} ms, {runs[1]['result_rows']} rows")

    os.makedirs(OUT, exist_ok=True)
    out_rows = []
    for r in plans:
        m = measured[(r["query"], r["platforms_allowed"], r["plan"])]
        q_err = max(r["est_ms"], m["exec_ms"]) / max(1, min(r["est_ms"], m["exec_ms"]))
        out_rows.append({
            "query": r["query"], "platforms_allowed": r["platforms_allowed"], "config": r["config"],
            "picked_platforms": r.get("platforms"), "plan": r["plan"], "plan_ops": r["plan_ops"],
            "estimate_ms": round(r["est_ms"]), "estimate_lo_ms": r["est_lo_ms"], "estimate_hi_ms": r["est_hi_ms"],
            "measured_ms": round(m["exec_ms"]), "measured_runs_ms": " ".join(str(t) for t in m["exec_runs"]),
            "q_error": round(q_err, 3), "over_under": "over" if r["est_ms"] > m["exec_ms"] else "under",
            "result_rows": m["rows"], "model_check": r.get("model_check", ""),
        })
    with open(os.path.join(OUT, "tpch_compare.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(out_rows[0]))
        w.writeheader()
        w.writerows(out_rows)
    with open(os.path.join(OUT, "tpch_operators.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["query", "platforms_allowed", "config", "operator", "estimate_lo_ms", "estimate_hi_ms"])
        for r in plans:
            for o, lo, hi in r["ops"]:
                w.writerow([r["query"], r["platforms_allowed"], r["config"], o, lo, hi])
    with open(os.path.join(OUT, "tpch_machine.txt"), "w") as f:
        f.write(f"spark_init_ms={spark_init}\ntiny_java_ms={tiny['java']}\ntiny_spark_ms={tiny['spark']}\n"
                f"cpu_mhz={args.cpu_mhz}\ncpus={os.cpu_count()}\njvm={' '.join(JVM)}\nspark_master={SPARK_MASTER}\n")
    print(f"wrote {OUT}/tpch_compare.csv, tpch_operators.csv, tpch_machine.txt")


if __name__ == "__main__":
    main()

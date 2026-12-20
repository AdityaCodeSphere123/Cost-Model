#!/usr/bin/env python3
"""Checks profiler data for impossible or suspicious values. Run on a raw.csv (Java, Spark local or Spark on Kubernetes):

    python3 validate_data.py ../collect/data/java/raw.csv ../collect/data/spark/raw.csv ../collect/data/spark-k8s/raw.csv

Every check prints how many runs fail it. "ERROR" checks must be 0 (a bug or a broken run); "WARN" checks are
allowed to be small (noise, a busy machine). Exit code 1 if any ERROR check fails.
"""
import csv
import math
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common"))
import run_checks  # noqa: E402

BINARY = {"join", "union", "cartesian"}


def num(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return float("nan")
    return x


def check_file(path):
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        print(f"{path}: no rows")
        return True
    spark = "spark_execution_operator" in rows[0]
    # An executor pod that died during a run: analyze.py drops these pairs, so they are no error in the dataset.
    n_before = len(rows)
    lost = [r for r in rows if r.get("deploy_mode") == "kubernetes-client" and r.get("os_probe") == "linux-procfs"
            and (num(r.get("executors_used")) > num(r.get("executors")) or r.get("executors_cgroup_cpu_ns", "") == "")]
    if len(lost) <= 0.01 * n_before:      # more than that is a broken set-up: let the checks below fail
        gone = set(map(id, lost))
        rows = [r for r in rows if id(r) not in gone]
    name = "spark" if spark else "java"
    results = []  # (level, description, failing, total)

    def check(level, desc, rs, bad):
        n_bad = sum(1 for r in rs if bad(r))
        results.append((level, desc, n_bad, len(rs)))

    if lost:
        results.append(("WARN", "kubernetes: executor pod lost during the run (pair dropped by analyze.py)", len(lost), n_before))
    f = num
    check("ERROR", "no first-row marker (wall_exec_ns empty)", rows, lambda r: r.get("wall_exec_ns", "") == "")
    check("ERROR", "wall_exec_ns > wall_total_ns", rows, lambda r: f(r["wall_exec_ns"]) > f(r["wall_total_ns"]))
    # Baselines that read every input row into the sink (not the source op: its baseline reads a 1-row input).
    text_base = [r for r in rows if r["plan"] == "baseline" and r["source"] == "text" and r["operator"] != "source"]
    expected = lambda r: f(r["rows"]) + (f(r["right_rows"]) if r["operator"] in BINARY else 0)
    check("ERROR", "baseline sink did not see every input row", text_base,
          lambda r: abs(f(r["out_rows"]) - expected(r)) > 0)
    filt = [r for r in rows if r["plan"] == "operator" and r["operator"] == "filter"]
    check("ERROR", "filter output off by > 2% from sel x rows", filt,
          lambda r: abs(f(r["out_rows"]) - f(r["sel"]) * f(r["rows"])) > 0.02 * f(r["rows"]) + 5)
    ops = [r for r in rows if r["plan"] == "operator"]
    check("ERROR", "operator run without Wayang's estimate", ops, lambda r: r.get("wayang_est_time_ms_gmean", "") == "")
    src = [r for r in rows if r["operator"] == "source"]
    check("ERROR", "source op: operator plan did not read every row / baseline not 1 row", src,
          lambda r: f(r["out_rows"]) != (f(r["rows"]) if r["plan"] == "operator" else 1))
    if "udf" in rows[0]:
        check("ERROR", "UDF config without the measured UDF cost (udf_ns_per_row empty)",
              [r for r in ops if r.get("udf", "plain") not in ("", "plain")], lambda r: r.get("udf_ns_per_row", "") == "")
    if "udf_kind" in rows[0]:
        fn_ops = [r for r in ops if r["operator"] in ("map", "filter", "flatmap")]
        check("ERROR", "map / filter / flatmap without the static UDF analysis (udf_kind empty)", fn_ops,
              lambda r: r.get("udf_kind", "") == "")
        check("WARN", "static UDF analysis could not read the function (udf_kind unknown / error)", fn_ops,
              lambda r: r.get("udf_kind", "") in ("unknown", "error"))
    if "warmup_jit_quiet" in rows[0]:
        check("WARN", "warm-up ended before the JIT was quiet (warmup_jit_quiet = 0; time or round limit hit)", rows,
              lambda r: r.get("warmup_jit_quiet") == "0")
    if spark:
        check("ERROR", "Spark task metrics incomplete (spark_listener_drained = 0)", rows,
              lambda r: r.get("spark_listener_drained") == "0")
        # executorRunTime is whole ms per task (rounded down), so allow 1 ms per task
        check("ERROR", "task CPU > task run time (+1 ms per task)", rows,
              lambda r: f(r["task_cpu_ns"]) / 1e6 > f(r["task_run_ms"]) + f(r["spark_tasks"]) + 5)
        check("ERROR", "task run time > task threads x wall time", rows,
              lambda r: f(r["task_run_ms"]) > f(r["task_slots"]) * f(r["wall_total_ns"]) / 1e6 * 1.05 + 50)
        check("ERROR", "shuffle records read != written", rows,
              lambda r: abs(f(r["shuffle_read_records"]) - f(r["shuffle_write_records"])) > 0)
        clus = [r for r in rows if r.get("deploy_mode") in ("standalone-cluster", "kubernetes-client")]
        if clus:
            shuf = [r for r in clus if f(r.get("executors")) >= 2
                    and f(r.get("shuffle_read_local_bytes")) + f(r.get("shuffle_read_remote_bytes")) > 1e6]
            check("ERROR", "cluster: >1 MB shuffled between >= 2 executors but network_bytes = 0 (readHostLocalDisk on?)",
                  shuf, lambda r: not f(r.get("network_bytes")) > 0)
            check("WARN", "cluster: not every executor ran a task (few input partitions; real Wayang behaviour)",
                  [r for r in clus if r["plan"] == "operator"],
                  lambda r: f(r.get("executors_used")) < f(r.get("executors")))
        k8s = [r for r in rows if r.get("deploy_mode") == "kubernetes-client"]
        if k8s and k8s[0].get("os_probe") == "linux-procfs":
            check("ERROR", "kubernetes: executor pod CPU not read from its cgroup (executors_cgroup_cpu_ns empty)", k8s,
                  lambda r: r.get("executors_cgroup_cpu_ns", "") == "")
            check("WARN", "kubernetes: executor pods throttled by their CPU limit (> 5% of wall time)", k8s,
                  lambda r: f(r.get("executors_cgroup_throttled_ns")) > 0.05 * f(r["wall_exec_ns"]) * f(r.get("executors")))
        coll = [r for r in rows if r["plan"] == "operator" and r["source"] == "collection" and f(r["wall_exec_ns"]) > 20e6]
        check("WARN", "collection input: wall time > 3 x task CPU (the driver serializes the collection: "
                      "task_cpu_ns misses it, use wall or process CPU)", coll,
              lambda r: f(r["wall_exec_ns"]) > 3 * f(r["task_cpu_ns"]) / max(1, f(r.get("task_slots"))))
    else:
        check("ERROR", "operator not on one thread (same_thread = 0)", rows, lambda r: r.get("same_thread") == "0")
        check("ERROR", "thread CPU > wall time (one thread)", rows,
              lambda r: f(r["thread_cpu_exec_ns"]) > f(r["wall_exec_ns"]) * 1.02 + 2e6)
        check("WARN", "held memory not measured (mem_held_bytes empty)", rows, lambda r: r.get("mem_held_bytes", "") == "")
    if "jit_compile_exec_ms" in rows[0]:
        jr = [r for r in rows if r.get("jit_compile_exec_ms") not in ("", None) and f(r["wall_exec_ns"]) >= 20e6]
        # JIT time is CPU time summed over the compiler threads: mostly on other cores, so it rarely slows wall time
        # (steady wall across pairs = no harm). It matters on 1-CPU settings and for process-CPU metrics.
        check("WARN", "JIT compiler busy during the measured part (> 10% of wall_exec_ns, runs >= 20 ms; CPU time, other cores)", jr,
              lambda r: f(r["jit_compile_exec_ms"]) * 1e6 > 0.1 * f(r["wall_exec_ns"]))
    if "os_sys_steal_ns" in rows[0]:
        share = lambda r: f(r["os_sys_steal_ns"]) / (f(r["wall_total_ns"]) * f(r["os_sys_cpus_after"]) or float("nan"))
        check("WARN", "VM steal time > 2% of the machine's CPU (pair dropped by analyze.py)", rows,
              lambda r: share(r) > 0.02)
    if "os_energy_pkg_nj" in rows[0] or "os_energy_nj" in rows[0]:
        col = "os_energy_pkg_nj" if "os_energy_pkg_nj" in rows[0] else "os_energy_nj"
        check("WARN", f"energy not measured ({col} empty)", rows, lambda r: r.get(col, "") == "")
    else:
        results.append(("WARN", "no energy counter on this machine (RAPL not readable)", len(rows), len(rows)))

    # Disturbed runs (../common/run_checks.py): low CPU clock (battery, Low Power Mode, throttling) or other processes
    # busy during the run (on a lane's own CPUs when pinned, else on the whole machine). analyze.py leaves such pairs
    # out of operator_costs.csv.
    run_checks.annotate(rows)
    judged = [r for r in rows if r["clock_ok"] in ("0", "1")]
    if judged:
        check("WARN", "CPU clock < 80% of what this CPU reaches (battery, Low Power Mode, throttling)", judged,
              lambda r: r["clock_ok"] == "0")
    judged = [r for r in rows if r["quiet_ok"] in ("0", "1")]
    if "os_sys_busy_ns" in rows[0]:
        check("WARN", "no verdict whether other processes disturbed the run (too short for the counters; "
                      "with os_lane_run_ns runs >= ~0.1 s are judged)", rows, lambda r: r["quiet_ok"] == "")
    if judged:
        lane = any(r.get("os_lane_busy_ns") for r in judged)
        check("WARN", "other processes busy on this run's own CPUs (> 0.25 cores; lanes: not another lane)" if lane
              else "other processes busy on the machine during the run (> 1 core)", judged, lambda r: r["quiet_ok"] == "0")
    elif "os_sys_busy_ns" not in rows[0]:
        results.append(("WARN", "no machine busy-time counter (old profiler): other processes cannot be detected",
                        len(rows), len(rows)))

    # Noise: spread of the main CPU metric between the pairs of one config (operator - baseline).
    cpu_col = "task_cpu_ns" if spark else "thread_cpu_exec_ns"
    by = defaultdict(lambda: defaultdict(dict))
    for r in rows:
        by[r["config_id"]][(r["run_id"], r["pair"])][r["plan"]] = f(r[cpu_col])
    noisy = total = 0
    for cid, pairs in by.items():
        d = sorted(p["operator"] - p["baseline"] for p in pairs.values() if "operator" in p and "baseline" in p)
        if len(d) < 3 or abs(d[len(d) // 2]) < 20e6:  # skip tiny operators (< 20 ms CPU): mostly noise anyway
            continue
        total += 1
        iqr = d[(3 * len(d)) // 4] - d[len(d) // 4]
        noisy += iqr > 0.25 * abs(d[len(d) // 2])
    results.append(("WARN", f"configs (>= 20 ms CPU) whose pairs spread > 25% of the median ({cpu_col})", noisy, total))

    ok = True
    machine = rows[0].get("cpu_model") or rows[0].get("host", "")
    print(f"== {name}: {len(rows)} runs, {len({r['config_id'] for r in rows})} configs, {machine}, {rows[0].get('os_probe', '')}")
    for level, desc, bad, n in results:
        share = bad / n if n else 0
        flag = "ok" if bad == 0 else ("FAIL" if level == "ERROR" else f"{share:.1%}")
        print(f"  {level:5} {flag:>6}  {bad:6} of {n:<6} {desc}")
        ok &= not (level == "ERROR" and bad > 0)
    return ok


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    ok = all([check_file(p) for p in sys.argv[1:]])
    print("DATA OK" if ok else "DATA HAS ERRORS")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()

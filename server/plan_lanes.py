#!/usr/bin/env python3
"""Splits the machine into profiling lanes that run at the same time without sharing CPUs, and plans the
Kubernetes phase that runs alone in between.

    python3 plan_lanes.py --cpus 0-63 --mem-gb 200                 # automatic plan, as JSON
    python3 plan_lanes.py --cpus 0-63 --mem-gb 200 --plan "java=10x2 spark=5x8" --k8s-shapes "1x4 2x4 4x4"
    python3 plan_lanes.py ... --text                                # human-readable

Lanes (lanes phase, all at once; each lane is one profiler loop pinned with taskset to its own CPUs):
  java      one JVM at a time (Wayang's Java platform runs the operator on one thread; the 2nd CPU takes GC/JIT)
  spark     Spark local mode, local[1..lane CPUs]

Kubernetes phase (alone, the lanes are stopped; see collect.sh): Spark on Kubernetes in client mode, executor pods
of N executors x C CPUs (one shape at a time, all shapes on the same data configs). Pods cannot be pinned with
taskset, so they never run next to the lanes. Default shapes: N = 1, 2, 4, 8 executors of C0 CPUs, plus a fixed total
of 4 x C0 CPUs split differently (16x1 .. 1x16 for C0 = 4), as far as they fit next to the driver's CPUs.

Housekeeping: the last CPUs (one physical core by default, --housekeeping) belong to no lane. collect.sh runs
itself, the merges and the status there, so that work never lands on a lane's CPUs during a measurement.

CPUs are handed out by physical core (both hyperthreads of a core go to the same lane) and NUMA node in order,
so lanes do not share a core's execution units. Memory is split between the lanes in proportion to their CPUs
(Java CPUs count double: the big sort / group / join inputs need a large heap); each lane's largest heap is ~60% of
its share. The Kubernetes phase has the whole memory budget.
"""
import argparse
import json
import subprocess
import sys


def expand(spec):
    out = []
    for part in spec.split(","):
        a, _, b = part.strip().partition("-")
        out += list(range(int(a), int(b or a) + 1))
    return out


def topology(cpus):
    """Logical CPUs ordered so that hyperthread siblings and NUMA nodes are adjacent."""
    key = {c: (0, 0, c) for c in cpus}
    try:
        out = subprocess.run(["lscpu", "-p=CPU,CORE,NODE"], capture_output=True, text=True, timeout=10).stdout
        for line in out.splitlines():
            if line.startswith("#"):
                continue
            f = line.split(",")
            c, core = int(f[0]), int(f[1] or 0)
            node = int(f[2]) if len(f) > 2 and f[2] else 0
            if c in key:
                key[c] = (node, core, c)
    except (OSError, subprocess.SubprocessError, ValueError):
        pass
    return sorted(cpus, key=lambda c: key[c])


def heap_for(mem_gb):
    """Largest heap level (GB) that fits ~60% of a lane's memory."""
    best = 1
    for h in (2, 4, 8, 16, 32):
        if h <= 0.6 * mem_gb:
            best = h
    return best


def auto_lanes(k):
    """[(platform, lanes, cpus per lane)] for k CPUs: ~30% in 2-CPU Java lanes, the rest in Spark lanes of 8 (or 4, 2)."""
    n_java = max(1, round(k * 0.3 / 2))
    rest = k - 2 * n_java
    spark_c = 8 if rest >= 16 else 4 if rest >= 8 else 2
    n_spark = max(0, rest // spark_c)
    n_java += (rest - n_spark * spark_c) // 2     # left-over CPUs: more Java lanes
    return [("java", n_java, 2)] + ([("spark", n_spark, spark_c)] if n_spark else [])


def auto_shapes(usable):
    c0 = 4 if usable >= 32 else 2 if usable >= 16 else 1
    total = 4 * c0
    shapes = [(n, c0) for n in (1, 2, 4, 8) if n * c0 <= usable]
    shapes += [(n, total // n) for n in (1, 2, 4, 8, 16) if n <= total and total % n == 0 and total <= usable]
    out = []
    for s in shapes:
        if s not in out and s[0] * s[1] >= 2:
            out.append(s)
    return sorted(out, key=lambda s: (s[0] * s[1], s[0]))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cpus", required=True, help='logical CPUs to use, e.g. "0-63"')
    ap.add_argument("--mem-gb", type=float, required=True, help="memory to use in GB")
    ap.add_argument("--plan", default="", help='lanes by hand, e.g. "java=10x2 spark=5x8" (lanes x CPUs)')
    ap.add_argument("--k8s-shapes", default="", help='Kubernetes shapes "NxC ...", "0" = no Kubernetes phase (default: automatic)')
    ap.add_argument("--k8s-reserve", type=int, default=-1, help="CPUs for the driver in the Kubernetes phase (default 4, 2 below 24 CPUs)")
    ap.add_argument("--housekeeping", type=int, default=-1,
                    help="CPUs kept free of lanes for collect.sh, merges and the OS (default: 2 on 24+ CPUs, 1 on 8+, else 0)")
    ap.add_argument("--text", action="store_true")
    a = ap.parse_args()

    cpus = topology(expand(a.cpus))
    hk_n = a.housekeeping if a.housekeeping >= 0 else (2 if len(cpus) >= 24 else 1 if len(cpus) >= 8 else 0)
    housekeeping = cpus[len(cpus) - hk_n:] if hk_n else []  # last in topology order: siblings of one core
    cpus = cpus[:len(cpus) - hk_n]
    k = len(cpus)
    if a.plan:
        lanes = []
        for item in a.plan.split():
            name, _, val = item.partition("=")
            if name not in ("java", "spark"):
                sys.exit(f"unknown lane type '{name}' in --plan (java, spark)")
            n, per = (int(x) for x in val.split("x"))
            if n:
                lanes.append((name, n, per))
    else:
        lanes = auto_lanes(k)
    need = sum(n * per for _, n, per in lanes)
    if need > k:
        sys.exit(f"the plan needs {need} CPUs but only {k} are available ({len(housekeeping)} more kept for "
                 f"housekeeping): use --plan with fewer lanes")

    mem = a.mem_gb
    plan = {"cpus_total": k + len(housekeeping), "mem_gb": mem, "housekeeping_cpus": housekeeping, "lanes": []}
    weight = {"java": 2.0, "spark": 1.0}
    total_w = sum(n * per * weight[p] for p, n, per in lanes)
    pos = 0
    for platform, n, per in lanes:
        for i in range(1, n + 1):
            take = cpus[pos:pos + per]
            pos += per
            lane_mem = mem * per * weight[platform] / max(1, total_w)
            plan["lanes"].append({"name": f"{platform}-{i}", "platform": platform, "cpus": take,
                                  "mem_gb": round(lane_mem, 1), "max_heap_gb": heap_for(lane_mem)})
    plan["cpus_used"] = pos

    # Kubernetes phase: all CPUs of this run (the lanes are stopped); the driver pinned to the first `reserve` of them.
    if a.k8s_shapes.strip() != "0":
        reserve = a.k8s_reserve if a.k8s_reserve >= 0 else (4 if k >= 24 else 2)
        usable = k - reserve
        if a.k8s_shapes.strip():
            shapes = [tuple(int(x) for x in s.split("x")) for s in a.k8s_shapes.split()]
        else:
            shapes = auto_shapes(usable)
        bad = [f"{n}x{c}" for n, c in shapes if n * c > usable]
        if bad:
            sys.exit(f"Kubernetes shapes {' '.join(bad)} need more than the {usable} CPUs left after the driver's {reserve}")
        if shapes:
            n_max = max(n for n, _ in shapes)
            driver = 8 if mem >= 64 else 4
            # 75% of memory for JVMs: the driver and per executor pod its heap + Spark's pod overhead (10%, >= 384 MB)
            # + ~15% for the JVM itself. Every shape gets the same executor heap, so shapes compare directly.
            heap = int((mem * 0.75 - driver - 2) / (n_max * 1.3))
            if heap < 1:
                sys.exit(f"{mem:.0f} GB is not enough for {n_max} executor pods next to a {driver} GB driver: "
                         f"use --k8s-shapes with fewer executors")
            plan["k8s"] = {"shapes": " ".join(f"{n}x{c}" for n, c in shapes), "reserve": reserve,
                           "cpus": cpus, "driver_heap": f"{driver}g", "executor_heap_gb": min(8, heap),
                           "mem_gb": round(mem, 1)}
    if a.text:
        print(f"{k + len(housekeeping)} CPUs, {mem:.0f} GB memory -> {len(plan['lanes'])} lanes, {pos} CPUs used, "
              f"housekeeping on CPUs {','.join(map(str, housekeeping)) or 'none'}")
        for l in plan["lanes"]:
            print(f"  {l['name']:9} CPUs {len(l['cpus']):3}  memory {l['mem_gb']:6.1f} GB  heaps up to {l['max_heap_gb']}g")
        if "k8s" in plan:
            q = plan["k8s"]
            print(f"  kubernetes phase (alone): shapes {q['shapes']}; executor heap {q['executor_heap_gb']}g each, "
                  f"driver {q['driver_heap']} on {q['reserve']} CPUs")
        else:
            print("  no Kubernetes phase")
    else:
        print(json.dumps(plan, indent=1))


if __name__ == "__main__":
    main()

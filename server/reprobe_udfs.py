#!/usr/bin/env python3
"""Measures udf_ns_per_row again for every UDF in a collection, and corrects the merged data with it.

Until 20 Dec 2026 the UDF cost probe stopped before the JIT had finished compiling most functions (values 2-5x too
high). The operator measurements are not affected, only the columns about the function itself, so each different
function is measured once more, without running any plan.

    reprobe_udfs.py measure RUN [--workers N]     RUN = the collection's folder, with the collection STOPPED.
                                                  Writes RUN/udf_reprobe.csv; can be stopped and started again.
    reprobe_udfs.py apply RAW_CSV REPROBE_CSV     corrects the rows of RAW_CSV measured before the re-measuring
                                                  started (done by every merge of collect.sh)
"""
import argparse
import csv
import glob
import json
import os
import queue
import shutil
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
CM = os.path.dirname(HERE)
KEY = ["operator", "udf", "work", "words", "sel", "keys"]
VALUES = ["udf_ns_per_row", "udf_kind", "udf_static_ns", "udf_calls_cheap", "udf_calls_library"]
csv.field_size_limit(1 << 30)


def norm(v):
    v = (v or "").strip()
    try:
        return repr(float(v))
    except ValueError:
        return v


def key(r):
    return tuple(norm(r.get(k)) for k in KEY)


def functions(raws):
    out = {}
    for p in raws:
        with open(p, newline="", errors="replace") as f:
            for r in csv.DictReader(f):
                if r.get("operator") in ("map", "filter", "flatmap") and r.get("udf_ns_per_row"):
                    out.setdefault(key(r), {k: r.get(k, "") for k in KEY})
    return out


def java_setup(build):
    """Compiles the profiler, the probe and UdfReprobe into their own folder; returns (java, classpath)."""
    sh = (f'source "{HERE}/env.sh" >/dev/null 2>&1; echo "JH=${{JAVA_HOME:-}}"; echo "WH=${{WAYANG_HOME:-}}"')
    env = dict(l.split("=", 1) for l in subprocess.run(["bash", "-c", sh], capture_output=True, text=True)
               .stdout.splitlines() if l.startswith(("JH=", "WH=")))
    jh, wh = env.get("JH") or os.environ.get("JAVA_HOME", ""), env.get("WH") or os.environ.get("WAYANG_HOME", "")
    if not os.path.isdir(os.path.join(wh, "jars")):
        sys.exit(f"Wayang distribution not found ('{wh}'): set WAYANG_HOME")
    exe = lambda n: os.path.join(jh, "bin", n) if jh else n
    os.makedirs(build, exist_ok=True)
    cp = f"{wh}/jars/*:{wh}/libs/*"
    src = [f"{CM}/java-profiler/src/wayangprof/{n}.java" for n in ("JavaOperatorProfiler", "UdfReprobe")]
    src += [f"{CM}/common/java/{n}.java" for n in ("UdfCostProbe", "UdfStaticAnalysis")]
    subprocess.run([exe("javac"), "-nowarn", "-d", build, "-cp", cp] + src, check=True, stderr=subprocess.DEVNULL)
    return exe("java"), f"{build}:{cp}"


def measure(run, workers):
    pid = os.path.join(run, "collect.pid")
    if os.path.exists(pid):
        try:
            os.kill(int(open(pid).read()), 0)
            sys.exit("the collection is running: stop it first (./collect.sh stop --out ...)")
        except (OSError, ValueError):
            pass
    raws = glob.glob(f"{run}/lanes/*/raw.csv") + glob.glob(f"{run}/lanes/*/spark-k8s/raw.csv")
    out, stamp = os.path.join(run, "udf_reprobe.csv"), os.path.join(run, "udf_reprobe.start")
    print("reading the collected data ...", flush=True)
    todo = functions(raws)
    n_all = len(todo)
    if os.path.exists(out):
        with open(out, newline="") as f:
            for r in csv.DictReader(f):
                todo.pop(key(r), None)
    if not todo:
        print(f"all {n_all} functions are measured already: {out}")
        return
    java, cp = java_setup(os.path.join(run, "reprobe-build"))
    if not os.path.exists(stamp):          # rows measured before this moment get the new values
        with open(stamp, "w") as f:
            f.write(datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + "\n")
    # The same conditions as in the collection: one worker per lane, on that lane's CPUs.
    cpus = []
    try:
        cpus = [",".join(map(str, l["cpus"])) if isinstance(l["cpus"], list) else str(l["cpus"])
                for l in json.load(open(f"{run}/plan.json"))["lanes"]]
    except (OSError, KeyError, TypeError, ValueError):
        pass
    if not shutil.which("taskset"):
        cpus = []
    workers = workers or len(cpus) or max(1, (os.cpu_count() or 4) // 3)
    print(f"{len(todo)} of {n_all} functions to measure, {workers} at a time", flush=True)
    jobs, lock, done, failed, t0 = queue.Queue(), threading.Lock(), [0], [], time.time()
    for k in todo.values():
        jobs.put(k)
    new = not os.path.exists(out)
    f = open(out, "a", newline="")
    w = csv.DictWriter(f, KEY + VALUES)
    if new:
        w.writeheader()

    def worker(i):
        pin = ["taskset", "-c", cpus[i % len(cpus)]] if cpus else []
        while True:
            try:
                k = jobs.get_nowait()
            except queue.Empty:
                return
            cmd = pin + [java, "-Xms2g", "-Xmx2g", "-XX:+UseG1GC", "-cp", cp, "wayangprof.UdfReprobe", "--op", k["operator"],
                         "--udf", k["udf"] or "plain", "--work", str(int(float(k["work"] or 1))), "--source", "collection",
                         "--rows", "1000", "--words", k["words"], "--keys", k["keys"]]
            if not cpus:
                cmd.insert(1, "-XX:ActiveProcessorCount=2")
            if k["sel"]:
                cmd += ["--sel", k["sel"]]
            try:
                p = subprocess.run(cmd, capture_output=True, text=True, timeout=120, stdin=subprocess.DEVNULL)
                line = [l for l in p.stdout.splitlines() if l.startswith("REPROBE ")]
                vals = dict(x.split("=", 1) for x in line[0].split()[1:])
                assert float(vals["udf_ns_per_row"]) > 0
            except (subprocess.TimeoutExpired, IndexError, KeyError, ValueError, AssertionError):
                with lock:
                    failed.append(k)
                continue
            with lock:
                w.writerow({**k, **{v: vals.get(v, "") for v in VALUES}})
                f.flush()
                done[0] += 1
                if done[0] % 200 == 0:
                    left = (time.time() - t0) / done[0] * (len(todo) - done[0] - len(failed)) / 60
                    print(f"  {done[0]} of {len(todo)} done, about {left:.0f} min left", flush=True)

    ts = [threading.Thread(target=worker, args=(i,)) for i in range(workers)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    f.close()
    print(f"REPROBE DONE: {done[0]} functions measured, {len(failed)} failed, {(time.time() - t0) / 60:.0f} min -> {out}")
    if failed:
        print("failed (their rows get an empty udf_ns_per_row):", failed[:5])


def apply(raw, rep):
    start = open(os.path.join(os.path.dirname(rep), "udf_reprobe.start")).read().strip()
    with open(rep, newline="") as f:
        new = {key(r): r for r in csv.DictReader(f)}
    fixed = missing = 0
    tmp = raw + ".tmp"
    with open(raw, newline="") as f, open(tmp, "w", newline="") as g:
        rd = csv.DictReader(f)
        wr = csv.DictWriter(g, rd.fieldnames, lineterminator="\n")
        wr.writeheader()
        for r in rd:
            # ISO timestamps in UTC: comparable as text
            if r.get("operator") in ("map", "filter", "flatmap") and r.get("udf_ns_per_row") and r["timestamp"][:19] < start:
                n = new.get(key(r))
                if n is None:
                    r["udf_ns_per_row"] = ""       # never leave a known-wrong value in the dataset
                    missing += 1
                else:
                    r.update({v: n[v] for v in VALUES if v in r})
                    fixed += 1
            wr.writerow(r)
    os.replace(tmp, raw)
    print(f"UDF cost corrected in {raw}: {fixed} runs" + (f", {missing} runs without a new value (left empty)" if missing else ""))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    m = sub.add_parser("measure")
    m.add_argument("run")
    m.add_argument("--workers", type=int, default=0)
    a = sub.add_parser("apply")
    a.add_argument("raw")
    a.add_argument("reprobe")
    args = ap.parse_args()
    if args.cmd == "measure":
        measure(os.path.abspath(os.path.expanduser(args.run)), args.workers)
    else:
        apply(args.raw, os.path.abspath(args.reprobe))


if __name__ == "__main__":
    main()

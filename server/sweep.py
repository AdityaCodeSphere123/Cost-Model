#!/usr/bin/env python3
"""Random configs for a long profiling run, in the format run-profiling.sh --config-list reads.

    python3 sweep.py --platform java  --cores 2 --mem-gb 16 --count 60000 --seed 1 > java.list
    python3 sweep.py --platform spark --cores 8 --mem-gb 32 --count 60000 --seed 2 > spark.list
    python3 sweep.py --platform spark-k8s --shapes "1x4 2x4 4x4" --executor-memory-gb 6 --count 3000 > k8s.list

Each line: HEAP:GC:CPUS|op|source|rows|right_rows|keys|sel|words. op is an operator name or, for map / filter /
flatmap, an op spec op:udf:work (e.g. map:csv:4: the map runs a CSV-parse UDF 4 times per row).

No near-duplicates: each operator's parameter space is cut into cells (log scale for counts), and a config is only
taken if its cell is still empty. When an operator's cells are full, the cells are halved (x4 bins, then x2, x1.4,
x1.2) and filling goes on. So every prefix of the list is spread over the whole space (a run that stops early still
covers it evenly) and two configs never differ by only one small step until the coarse grid is used up.

    levels      every config is easy (35%), moderate (40%) or difficult (25%): input rows 10k-100k / 100k-1M / 1M-10M,
                words 1-8 / 4-32 / 16-64, functions cheap / any / heavy, join output and cartesian size small / mid /
                large; difficult runs may take up to ~20 s (others ~6 s)
    rows        10,000 .. 10,000,000, log-uniform (x1.25 steps); collection inputs up to 2,000,000; one input <= 4 GB
    words       1 .. 64 words of text per row, every operator (row width; flatmap fan-out = words)
    keys        reduceby, groupby, distinct: 1 .. rows distinct keys, log-uniform (output / input = keys / rows)
    sel         filter: 0.03 .. 1.0 (steps of 0.01), and 20% very selective: 0, 0.001, 0.002, 0.005, 0.01, 0.02
    udf         75% of map / filter / flatmap configs: 21 families: arithmetic, comparisons, math, BigDecimal, lookups,
                number / CSV / date / JSON parsing, regex search and split, string split / substr / build / format,
                hashing, edit distance, sums, and composite TPC-H-like records and word statistics; work 1 .. 16
    weight      map, filter and flatmap get 3 turns per round, every other operator 1
    source      the source operator alone (text file or in-memory collection), N rows vs 1 row
    join        right input 0.1 .. 10 x the left; output / larger input 0.01 (most rows find no partner) .. 100
                (every row matches 100), log-uniform; output <= 20M rows
    union       right input 10k .. 10M (0.001 .. 1000 x the left)
    cartesian   10k .. 100k  x  10 .. 1,000; output <= 20M rows (Spark text input: <= 2M, it re-reads the right input per left row)
    settings    the main setting (largest heap, G1, all lane CPUs) for ~50% of configs, the rest random heap / GC / CPUs

spark-k8s: every data config is written once per cluster shape (NxC = N executor pods with C CPUs each), next to
each other in random shape order, so all shapes are measured on the same configs and any prefix of the list is
balanced across shapes. --count is the number of data configs (lines = count x shapes). Lines look like
DRIVERHEAP:G1:NxC|op|...; heap checks use the executor memory, since the executors hold the data.
"""
import argparse
import math
import random
import sys

OPS = ["source", "map", "filter", "flatmap", "reduceby", "groupby", "globalreduce", "count", "distinct", "sort",
       "textsink", "join", "union", "cartesian"]
BINARY = {"join", "union", "cartesian"}
UDF_OPS = {"map", "filter", "flatmap"}
# UDF families, covering every kind of the static analysis (UdfStaticAnalysis): trivial arith / cmp / math, fixed
# decimal (and arith / cmp / math at 16 unrolled terms), data-dependent csv / date / regex / split / burn / substr /
# concat / lookup.
UDFS = ["csv", "date", "regex", "split", "burn", "arith", "cmp", "math", "decimal", "substr", "concat", "lookup",
        "record", "wordstats", "resplit", "numparse", "json", "hash", "format", "editdist", "accum"]
# Difficulty levels: each config is drawn from one level, so every part of the list mixes easy, moderate and
# difficult cases of every operator: input size, row width, the function's cost, join / cartesian output.
TIERS = [("easy", 0.35), ("moderate", 0.40), ("hard", 0.25)]
TIER_ROWS = {"easy": (10_000, 100_000), "moderate": (100_000, 1_000_000), "hard": (1_000_000, 10_000_000)}
TIER_WORDS = {"easy": [1, 2, 4, 8], "moderate": [4, 8, 16, 32], "hard": [16, 32, 64]}
CHEAP_UDFS = ["arith", "cmp", "math", "lookup", "substr", "numparse", "accum"]
HEAVY_UDFS = ["record", "wordstats", "csv", "date", "regex", "resplit", "split", "json", "hash", "format", "editdist",
              "decimal", "concat", "burn"]
TIER_UDFS = {"easy": (CHEAP_UDFS, [1, 2, 4]), "moderate": (UDFS, [1, 2, 4, 8]), "hard": (HEAVY_UDFS, [4, 8, 16])}
TIER_JOIN_RATIO = {"easy": (0.01, 1), "moderate": (0.1, 10), "hard": (1, 100)}     # join output / larger input
TIER_CARTESIAN = {"easy": (20_000, [10, 20, 50]), "moderate": (50_000, [50, 100, 200]), "hard": (100_000, [200, 500, 1000])}
TIER_MAX_RUN_NS = {"easy": 6e9, "moderate": 6e9, "hard": 20e9}
UDF_WORK = [1, 2, 4, 8, 16]
P_UDF = 0.75          # share of map / filter / flatmap configs that run a UDF family (the rest: the plain function)
FN_WEIGHT = 3         # map / filter / flatmap get this many turns per round (other operators one)
ROTATION = OPS + [op for op in sorted(UDF_OPS) for _ in range(FN_WEIGHT - 1)]
WORDS = [1, 2, 4, 8, 16, 32, 64]
LOW_SEL = [0.0, 0.001, 0.002, 0.005, 0.01, 0.02]
KEYED = {"reduceby", "groupby", "distinct"}
# Java ns per row of a family at 8 words, measured on a laptop with UdfCostProbe: (fixed, per unit of work, grows
# with the row's text). Only used to keep one run below MAX_RUN_NS, so rough numbers are enough.
UDF_NS = {"csv": (800, 330, False), "date": (0, 340, False), "regex": (0, 540, True), "split": (0, 275, True),
          "burn": (0, 600, False), "arith": (10, 1, False), "cmp": (10, 3, False), "math": (10, 16, False),
          "decimal": (0, 110, False), "substr": (0, 62, True), "concat": (0, 225, True), "lookup": (0, 8, False),
          "record": (1500, 900, False), "wordstats": (1500, 450, True),
          "resplit": (0, 1200, True), "numparse": (0, 190, False), "json": (800, 90, True), "hash": (800, 280, True),
          "format": (3000, 1200, False), "editdist": (0, 2200, True), "accum": (0, 60, True)}
MAX_RUN_NS = 6e9      # estimated single-thread time of one run of a map / filter / flatmap plan
# UDF_NS was measured on an Apple M4 Pro; one core of the datasys server (Xeon Silver 4314, 2.4-3.4 GHz) is about this
# much slower per thread, so the run cap holds on the machine that collects the data.
SERVER_SLOWDOWN = 1.7
MIN_ROWS = 10_000
MAX_ROWS = 10_000_000
MAX_COLLECTION_ROWS = 2_000_000   # the collection is built in the driver's heap (and serialized by Spark's parallelize)
ROW_LEVELS = sorted({int(round(MIN_ROWS * 1.25 ** i)) for i in range(60) if MIN_ROWS * 1.25 ** i <= MAX_ROWS})
MAX_OUT = 20_000_000
MAX_INPUT_BYTES = 4e9  # one input file / collection (10M rows x 64 words would be ~10 GB, read in every run)


def heap_bytes(h):
    return int(h[:-1]) * (1 << 30 if h[-1] == "g" else 1 << 20)


def row_bytes(words):
    return 120 + words * 14


def fits_heap(op, source, rows, right, words, heap):
    """Operators that hold their whole input, and in-memory sources, must fit in 60% of the heap."""
    per = row_bytes(words)
    base = op.split(":")[0]
    need = {"sort": rows, "groupby": rows, "globalreduce": rows, "join": right, "cartesian": right}.get(base, 0) * per * 3
    if source == "collection":
        need += (rows + right) * per * 2      # the input lists live in the heap for the whole run
    return need < heap_bytes(heap) * 0.6


def settings(platform, cores, mem_gb, max_heap_gb=None):
    # Each heap must leave room for the OS, Spark's off-heap memory and the page cache: at most a third of RAM
    # (or --max-heap-gb, when several profiling lanes share the machine and each has its own memory budget).
    limit = max_heap_gb if max_heap_gb else mem_gb / 3
    heaps = [h for h in ("2g", "4g", "8g", "16g", "32g") if int(h[:-1]) <= limit] or ["1g"]
    main_heap = heaps[-1]
    core_opts = sorted({c for c in (1, 2, 4, 8, 16, 32, 64) if c <= cores} | {cores})
    gcs = ["G1", "Parallel", "Serial"]
    main = f"{main_heap}:G1:{cores}"
    others = [f"{h}:{g}:{c}" for h in heaps for g in gcs for c in core_opts if f"{h}:{g}:{c}" != main]
    return main, others


def sample(rng, op, main, others, p_main=0.5):
    res = main if rng.random() < p_main else rng.choice(others)
    data = sample_data(rng, op, res.split(":")[0])
    return f"{res}|{data}" if data else None


def log_uniform(rng, lo, hi):
    return 2 ** rng.uniform(math.log2(lo), math.log2(hi))


def sample_data(rng, op, heap, tier=None):
    """A data config without the setting: op|source|rows|right_rows|keys|sel|words, or None if it does not fit."""
    if tier is None:
        tier = rng.choices([t for t, _ in TIERS], [w for _, w in TIERS])[0]
    p_collection = 0.5 if op == "source" else 0.15
    source = "collection" if rng.random() < p_collection else "text"
    lo, hi = TIER_ROWS[tier]
    levels = [r for r in (ROW_LEVELS if source == "text" else [r for r in ROW_LEVELS if r <= MAX_COLLECTION_ROWS])
              if lo <= r <= hi]
    if not levels:
        return None
    rows = rng.choice(levels)
    right, keys, sel = 0, 1000, 0.5
    words = rng.choice(TIER_WORDS[tier])
    spec = op
    if op in UDF_OPS and rng.random() < P_UDF:
        fams, works = TIER_UDFS[tier]
        spec = f"{op}:{rng.choice(fams)}:{rng.choice(works)}"
    if op == "filter":
        # keys stay 1000: the filter keeps key < round(sel x 1000), so sel has a resolution of 0.001
        sel = rng.choice(LOW_SEL) if rng.random() < 0.2 else round(rng.uniform(0.03, 1.0), 2)
    elif op in KEYED:
        keys = max(1, min(rows, int(round(log_uniform(rng, 1, rows)))))
    elif op == "join":
        right = rng.choice([r for r in ROW_LEVELS if rows / 10 <= r <= rows * 10
                            and (source == "text" or r <= MAX_COLLECTION_ROWS)])
        ratio = log_uniform(rng, *TIER_JOIN_RATIO[tier])      # output rows / larger input
        keys = max(1, int(round(rows * right / (ratio * max(rows, right)))))
        if rows * right / keys > MAX_OUT:
            return None
    elif op == "union":
        right = rng.choice(levels)
    elif op == "cartesian":
        max_left, rights = TIER_CARTESIAN[tier]
        rows = rng.choice([r for r in ROW_LEVELS if r <= max_left and (tier == "easy" or r > max_left // 5)])
        right = rng.choice(rights)
        if rows * right > MAX_OUT:
            return None
    if op in UDF_OPS and rows * est_ns_per_row(spec, words) > TIER_MAX_RUN_NS[tier]:
        return None
    if max(rows, right) * row_bytes(words) > MAX_INPUT_BYTES:
        return None
    if not fits_heap(op, source, rows, right, words, heap):
        return None
    return f"{spec}|{source}|{rows}|{right}|{keys}|{sel}|{words}"


LEVELS = 5   # cell sizes: 0 (coarsest) .. 3, then 4 = any config not seen before


def cell(config, level, main_res=None):
    """The cell of a config at a grid level: configs in the same cell are near-duplicates at that resolution."""
    res, spec, source, rows, right, keys, sel, words = config.split("|")
    if level >= 4:
        return config
    parts = spec.split(":")
    op = parts[0]
    rows, right, keys, sel, words = int(rows), int(right), int(keys), float(sel), int(words)
    w = (2.0, 1.0, 0.5, 0.25)[level]                     # bin width in log2 units: x4, x2, x1.41, x1.19
    lb = lambda x, f=1.0: math.floor(math.log2(max(1e-9, x)) / (w * f))
    key = [op, source, parts[1] if len(parts) == 3 else "", lb(rows), lb(words, 1.5)]
    if len(parts) == 3:
        key.append(lb(int(parts[2])))
    if op == "filter":
        key.append(("low", sel) if sel < 0.03 else math.floor(sel / (0.25, 0.1, 0.05, 0.02)[level]))
    if op in KEYED:
        key.append(lb(rows / keys, 2))                    # input rows per key
    if op == "join":
        key += [lb(right / rows), lb(rows * right / keys / max(rows, right), 2)]
    if op in ("union", "cartesian"):
        key.append(lb(right))
    # the setting: main vs. other at the coarse levels, the exact setting at the fine ones
    key.append(res if level >= 2 else (res == main_res))
    return tuple(key)


class Spread:
    """Accepts a config only if its cell is empty at the operator's current level; refines when an operator is full."""

    def __init__(self, main_res=None):
        self.main_res = main_res
        self.taken = [set() for _ in range(LEVELS)]
        self.level = {}

    def try_add(self, op, config):
        lvl = self.level.get(op, 0)
        if cell(config, lvl, self.main_res) in self.taken[lvl]:
            return False
        for l in range(LEVELS):
            self.taken[l].add(cell(config, l, self.main_res))
        return True

    def refine(self, op):
        """Called when no new config was found for op; False when op is exhausted at the finest level."""
        lvl = self.level.get(op, 0)
        if lvl + 1 >= LEVELS:
            return False
        self.level[op] = lvl + 1
        return True


def est_ns_per_row(spec, words):
    """Rough single-thread ns per input row of a map / filter / flatmap plan (scan + parse + operator + UDF)."""
    parts = spec.split(":")
    ns = 200.0 + (40.0 * words if parts[0] == "flatmap" else 20.0)
    if len(parts) == 3:
        fixed, per, text = UDF_NS[parts[1]]
        ns += fixed + per * int(parts[2]) * (words / 8 if text else 1)
    return ns * SERVER_SLOWDOWN


def skip(platform, config):
    # Java: count over a collection source is answered from the collection's size (Stream.count() of a SIZED stream
    # runs no element through the plan), so no row reaches the operator and there is nothing to measure.
    if platform == "java" and "|count|collection|" in config:
        return True
    # Spark: cartesian re-reads and re-parses its right input once per left row (CartesianRDD recomputes the right
    # partition for every left element; Wayang does not cache it), so a text input costs left x right reads. Old data:
    # 1.5M re-read rows = 2.3 s per run. Keep text cartesians on Spark to <= 2M output rows.
    f = config.split("|")
    if platform != "java" and f[1] == "cartesian" and f[2] == "text" and int(f[3]) * int(f[4]) > 2_000_000:
        return True
    return False


def shape_list(rng, shapes, driver_heap, exec_heap, count):
    """count data configs, each once per shape (shape order shuffled per config), operators round-robin."""
    spread, done, out, n = Spread("x"), set(), [], 0
    while n < count:
        before = n
        for op in rng.sample(ROTATION, len(ROTATION)):
            while op not in done:
                for _ in range(300):
                    d = sample_data(rng, op, exec_heap)
                    if d and not skip("spark-k8s", "x|" + d) and spread.try_add(op, "x|" + d):
                        out += [f"{driver_heap}:G1:{s}|{d}" for s in rng.sample(shapes, len(shapes))]
                        n += 1
                        break
                else:
                    if not spread.refine(op):
                        done.add(op)
                    continue
                break
            if n >= count:
                break
        if n == before:
            break
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--platform", choices=["java", "spark", "spark-k8s"], required=True)
    ap.add_argument("--cores", type=int, help="CPUs of one lane (java, spark)")
    ap.add_argument("--mem-gb", type=int, help="memory of one lane in GB (java, spark)")
    ap.add_argument("--count", type=int, default=60000)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--shapes", help='spark-k8s: cluster shapes "NxC ...", e.g. "1x4 2x4 4x4"')
    ap.add_argument("--driver-heap", default="8g", help="spark-k8s: heap of the driver (default 8g)")
    ap.add_argument("--executor-memory-gb", type=int, default=4, help="spark-k8s: heap of each executor")
    ap.add_argument("--max-heap-gb", type=float, help="java, spark: largest heap to use (default: a third of --mem-gb)")
    args = ap.parse_args()
    rng = random.Random(args.seed)
    if args.platform == "spark-k8s":
        shapes = (args.shapes or "").split()
        if not shapes or not all(s.count("x") == 1 and all(p.isdigit() and int(p) > 0 for p in s.split("x")) for s in shapes):
            ap.error('--shapes "NxC ..." is needed for spark-k8s')
        out = shape_list(rng, shapes, args.driver_heap, f"{args.executor_memory_gb}g", args.count)
        print(f"# spark-k8s: {len(out) // len(shapes)} data configs x {len(shapes)} shapes, seed {args.seed}", file=sys.stderr)
        print("\n".join(out))
        return
    if args.cores is None or args.mem_gb is None:
        ap.error("--cores and --mem-gb are needed")
    main_res, others = settings(args.platform, args.cores, args.mem_gb, args.max_heap_gb)
    spread, done, out = Spread(main_res), set(), []
    # Operators round-robin (reshuffled each round), so every prefix of the list is balanced across operators.
    while len(out) < args.count:
        before = len(out)
        for op in rng.sample(ROTATION, len(ROTATION)):
            while op not in done:
                for attempt in range(300):
                    # Prefer the main setting; once its free cells for this operator run out, use others.
                    c = sample(rng, op, main_res, others, p_main=0.5 if attempt < 100 else 0.0)
                    if c and not skip(args.platform, c) and spread.try_add(op, c):
                        out.append(c)
                        break
                else:
                    if not spread.refine(op):   # every cell full at the finest level: op is exhausted
                        done.add(op)
                    continue
                break
            if len(out) >= args.count:
                break
        if len(out) == before:
            break  # the space is exhausted
    print(f"# {args.platform}: {len(out)} configs, main setting {main_res}, seed {args.seed}", file=sys.stderr)
    print("\n".join(out))


if __name__ == "__main__":
    main()

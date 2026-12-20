#!/usr/bin/env python3
"""Reorders the per-shape lists of run-k8s.sh so that each new data config runs on K of the shapes first, not on all.

    thin_shapes.py K8S_LIST LISTS_DIR DONE_IDS K

With every data config on all 7 shapes, few different data configs are measured. Here each one gets K shapes, drawn at
random so that all shapes and all shape combinations are used equally often. Data configs already started (done on at
least one shape) stay on all shapes: they are the fully crossed part that shows how an operator scales with the shape.
Operators that cost next to nothing on Spark (count, union, globalreduce: within the noise in 86-100% of 417 configs)
get one shape. Nothing is dropped: the remaining (data config, shape) pairs follow at the end of each list.
"""
import itertools
import os
import random
import sys

from next_chunk import config_id

NEARLY_FREE = {"count", "union", "globalreduce"}


def main():
    k8s_list, lists_dir, done_path, k = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
    done = {l.strip() for l in open(done_path)} if os.path.exists(done_path) else set()
    configs, started = {}, set()       # data config -> {shape: line}, in list order
    for line in open(k8s_list):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        res, data = line.split("|", 1)
        configs.setdefault(data, {})[res.split(":")[2]] = line
        if config_id(line) in done:
            started.add(data)
    shapes = sorted({s for by in configs.values() for s in by})
    rng = random.Random(7)
    first, rest, pool = {s: [] for s in shapes}, {s: [] for s in shapes}, []
    for data, by in configs.items():
        if data in started:
            pick = shapes
        else:
            if not pool:
                pool = list(itertools.combinations(shapes, min(k, len(shapes))))
                rng.shuffle(pool)
            pick = pool.pop()
            if data.split("|")[0].split(":")[0] in NEARLY_FREE:
                pick = (rng.choice(pick),)
        for s, line in by.items():
            (first if s in pick else rest)[s].append(line)
    for s in shapes:
        tmp = os.path.join(lists_dir, f".{s}.tmp")
        with open(tmp, "w") as f:
            f.write("\n".join(first[s] + rest[s]) + "\n")
        os.replace(tmp, os.path.join(lists_dir, f"{s}.list"))
    print(f"{len(started)} started data configs stay on all {len(shapes)} shapes, "
          f"{len(configs) - len(started)} new ones run on {k} shapes first (nearly free operators on 1)")


if __name__ == "__main__":
    main()

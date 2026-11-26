#!/usr/bin/env python3
"""Exports a trained cost model (model.pt) to JSON so Wayang can run it in plain Java.

    .venv/bin/python export_weights.py runs/C-all-data/model.pt runs/C-all-data/model.json

The JSON holds: vocab (category -> index), normalizer, all weights, the formula constants, and `reference`
rows: raw model inputs (before normalization) with PyTorch's outputs, so the Java side can check that it
computes the same numbers.
"""
import argparse
import json
import random

import numpy as np
import torch

from features import CATEGORIES, CFG_COLS, CTX_COLS, N_BASIS, RESOURCES, build_arrays, load_rows
from model import BASIS_UNIT, EMB
from train import load_checkpoint, predict_np, to_tensors


def tolist(t):
    return t.detach().cpu().numpy().astype(float).tolist()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("model")
    ap.add_argument("out")
    ap.add_argument("--reference-data", nargs="*", default=["../java-profiler/results-2026-11-02/pairs.csv",
                                                             "../spark-profiler/results/pairs.csv"])
    ap.add_argument("--reference-rows", type=int, default=64)
    args = ap.parse_args()

    model, vocab, norm, ck = load_checkpoint(args.model)
    sd = model.state_dict()
    doc = {
        "format": "wayang-learned-cost-model/1",
        "source": args.model,
        "categories": CATEGORIES,
        "cfg_cols": CFG_COLS,
        "ctx_cols": CTX_COLS,
        "resources": RESOURCES,
        "n_basis": N_BASIS,
        "basis_unit": BASIS_UNIT,
        "emb_dims": EMB,
        "hidden": ck["hidden"],
        "wayang_only": list(model.wayang_only),
        "vocab": vocab.maps,
        "norm": {"mean": norm.mean, "std": norm.std},
        "weights": {k: tolist(v) for k, v in sd.items()},
    }

    # Reference rows: raw inputs (unnormalized) and PyTorch outputs.
    rows = load_rows(args.reference_data)
    random.Random(7).shuffle(rows)
    rows = rows[: args.reference_rows]
    raw = build_arrays(rows, vocab, cards="true")
    pred, _ = predict_np(model, to_tensors(norm.apply(raw)))
    ref = []
    for i in range(len(rows)):
        ref.append({
            "cat": raw["cat"][i].tolist(), "cfg": raw["cfg"][i].tolist(), "ctx": raw["ctx"][i].tolist(),
            "basis": raw["basis"][i].tolist(), "wayang": raw["wayang"][i].tolist(), "aux": raw["aux"][i].tolist(),
            "expected": {k: float(pred[k][i]) for k in RESOURCES + ["runtime"]},
        })
    doc["reference"] = ref
    with open(args.out, "w") as f:
        json.dump(doc, f)
    print(f"wrote {args.out}: {sum(np.prod(v.shape) for v in sd.values())} weights, {len(ref)} reference rows")
    print("weights:", {k: list(v.shape) for k, v in sd.items()})


if __name__ == "__main__":
    main()

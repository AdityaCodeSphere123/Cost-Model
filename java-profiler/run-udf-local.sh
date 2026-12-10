#!/usr/bin/env bash
# Small local Java collection for the UDF-cost feature (udf_ns_per_row): the plain operators of the default
# profile plus map/filter/flatmap with realistic function families (see rowWork() in JavaOperatorProfiler.java).
# One resource setting (4g heap, G1, all cores) = the setting the TPC-H Q1 test runs with.
#
#   ./run-udf-local.sh            # ~2-3 h on an M4 Pro; resumable (rerun to continue)
#
# The server run would use the same op specs with more rows, resources and repetitions.
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"
OUT="${OUT:-$HERE/results-udf-local}"

PLAIN="map filter flatmap reduceby groupby globalreduce count distinct sort join"
UDF="map:csv:1 map:csv:4 map:csv:16 map:date:1 map:date:8 map:regex:1 map:regex:4 map:split:1 map:split:4
     map:burn:200 map:burn:2000 filter:csv:4 filter:date:4 filter:regex:1 filter:split:1 flatmap:regex:1 flatmap:csv:2"

# 1) everything at 10k-1M rows
"$HERE/run-profiling.sh" --profile default --resources "4g:G1:all" --out "$OUT" \
  --ops "$PLAIN $UDF" --rows "10000 100000 1000000" --warmup 2 --reps 5 || exit 1
# 2) the operators of TPC-H Q1 at 3M rows (Q1 reads 6M lineitem rows), so the model is not only extrapolating
"$HERE/run-profiling.sh" --profile default --resources "4g:G1:all" --out "$OUT" \
  --ops "map filter reduceby map:csv:4 map:csv:16 map:date:8 filter:date:4 filter:csv:4" --rows "3000000" \
  --warmup 2 --reps 5

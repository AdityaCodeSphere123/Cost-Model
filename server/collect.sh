#!/usr/bin/env bash
# The big data collection, for days, offline (run ./prepare.sh once before, with internet), no root. Two phases take
# turns until the data must be ready:
#
#   lanes phase  (--lanes-hours, default 4 h)  every java and spark lane at once, each pinned to its own CPUs
#   k8s phase    (--k8s-hours, default 2 h)    Spark on Kubernetes alone (run-k8s.sh), the lanes stopped
#
# The Kubernetes pods cannot be pinned with taskset, so they never run next to the lanes.
# One job at a time on the whole machine (most accurate): --plan "java=1x2" (one Java lane, no Spark local lane).
# The k8s phase always runs one Spark job at a time. Merges and zips run only between phases. Start inside tmux:
#
#   tmux new -s wayang
#   ./collect.sh start --until "2026-12-21 16:00"     # when the final dataset must be ready (or --hours 120)
#   ./collect.sh status                                # any time, from any terminal (also in collect/STATUS.txt)
#   tail -f ../collect/collect.log                     # everything that happens, with times
#   ./collect.sh merge                                 # dataset snapshot now (also automatic, between phases, every 3 h, and at the end)
#   ./collect.sh zip                                   # merge + a dated zip now (also automatic, between phases, every 9 h, and at the end)
#   ./collect.sh stop                                  # stop everything; "start" again continues where it stopped
#
# Lanes (see plan_lanes.py; "./collect.sh plan" shows the plan for this machine without starting):
#   java-N   Wayang's Java platform, 14 operators (the source included), UDF variants of map / filter / flatmap
#   spark-N  Spark local mode, the same operators, local[1..lane CPUs]
#   k8s      Spark on Kubernetes (client mode): N executor pods x C CPUs, shapes take turns, every shape runs the
#            same data configs; per-pod CPU, CPU throttling and memory from the pods' cgroups
# Every lane works through its own share of a fixed random config list (10k..10M rows, keys, selectivity, row width,
# UDFs, heap / GC / CPU settings), so any amount of finished work is an evenly spread sample of the whole space.
# Each config: 2 warm-up runs + warm-up until the JIT is quiet, then 5 measured pairs (up to 15 for cheap operators whose cost is still within the noise; operator plan vs baseline
# plan), with Wayang's own cost estimate stored next to every measurement.
#
# Robust for days: a lane that crashes is restarted (after 1 min; it gives up after 10 failures in a row), a config
# that hangs is killed after 30 min, a stop or a reboot loses at most the configs that were running.
#
# The time limit is when the DATA must be ready (--until or --hours; remembered for restarts): new configs stop 50 min
# before it, configs still running 30 min before it are stopped (only those are lost), and the final merge and
# export finish before it. Each config is written to disk as soon as it ends; the dataset is exported between phases (every 3 h).
#
# Output (default ../collect/):
#   collect.log                     THE log: plan, phases, lane starts / ends / failures, status every 10 min, merges
#   STATUS.txt                      the latest status table
#   data/<platform>/                merged dataset (java, spark, spark-k8s): raw.csv, pairs.csv, operator_costs.csv, ...
#   data/validation.txt             data checks of the merged dataset
#   export/wayang-cost-data.tar.gz  data + logs in one file, refreshed with every merge (scp this one)
#   export/zips/wayang-cost-data-YYYYMMDD-HHMM.zip   the same as a zip, every 9 h (ZIP_EVERY_H) and at the end; all kept
#   data/calibration.txt / .csv     lanes vs alone: the same configs measured alone before the lanes started and by
#                                   their lane under load (same CPUs), see calibration_report.py
#   lanes/<lane>/                   per lane: run.log (every config, with times), runner.out, raw.csv, lane.list
#   lanes/k8s/                      the Kubernetes runs (run-k8s.sh): spark-k8s/raw.csv, k8s.log, lists/
#   plan.txt, plan.json, lists/     the plan and the config lists (kept, so a restart continues the same run)
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CM="$(cd "$HERE/.." && pwd)"

CMD="${1:-help}"; [[ $# -gt 0 ]] && shift
HOURS=""
UNTIL=""
STOP_NEW_MIN=${STOP_NEW_MIN:-50}                      # no new configs in the last 50 min before it ...
HARD_STOP_MIN=${HARD_STOP_MIN:-30}                     # ... configs still running 30 min before are stopped; then the final merge
CPUS=""
MEM_GB=""
PLAN=""
RUN="$CM/collect"
TEST=0
WARMUP=2
REPS=5
MAX_REPS=15   # cheap operators: more pairs while their cost is not yet clear of the noise
MERGE_EVERY_H=3
ZIP_EVERY_H=${ZIP_EVERY_H:-9}   # a dated zip of the dataset, kept (export/zips/), to download during the run
LANES_H=4
K8S_H=2
K8S_SHAPES=""
NO_K8S=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --hours) HOURS="$2"; shift 2 ;;
    --until) UNTIL="$2"; shift 2 ;;
    --cpus) CPUS="$2"; shift 2 ;;
    --mem-gb) MEM_GB="$2"; shift 2 ;;
    --plan) PLAN="$2"; shift 2 ;;
    --out) RUN="$(mkdir -p "$2" && cd "$2" && pwd)"; shift 2 ;;
    --test) TEST=1; shift ;;
    --warmup) WARMUP="$2"; shift 2 ;;
    --reps) REPS="$2"; shift 2 ;;
    --max-reps) MAX_REPS="$2"; shift 2 ;;
    --lanes-hours) LANES_H="$2"; shift 2 ;;
    --k8s-hours) K8S_H="$2"; shift 2 ;;
    --k8s-shapes) K8S_SHAPES="$2"; shift 2 ;;
    --no-k8s) NO_K8S=1; shift ;;
    -h|--help) CMD=help; shift ;;
    *) echo "Unknown option: $1 (./collect.sh help)"; exit 2 ;;
  esac
done
case " ${PROFILER_ARGS:-} " in *" --max-reps "*) ;; *) export PROFILER_ARGS="${PROFILER_ARGS:-} --max-reps $MAX_REPS --max-rep-sec 60" ;; esac

usage() {
  sed -n '2,/^[^#]/p' "$0" | grep '^#' | sed 's/^# \{0,1\}//'
  cat <<EOF

Options (start / plan)
  --until "YYYY-MM-DD HH:MM"   the final dataset must be ready by then (server's clock; remembered for restarts), or
  --hours H                    ... H hours from now
  --cpus LIST                  CPUs to use, e.g. "0-47" (default: all this process may use). On a shared server,
                               leave some for others: e.g. --cpus 0-55
  --mem-gb N                   memory to use (default: 85% of the memory available now)
  --plan "java=10x2 spark=5x8" lanes by hand (lanes x CPUs)
  --lanes-hours H              length of a lanes phase (default $LANES_H)
  --k8s-hours H                length of a Kubernetes phase (default $K8S_H)
  --k8s-shapes "1x4 2x4 4x4"   Kubernetes shapes, executors x CPUs (default: plan_lanes.py's for this machine)
  --no-k8s                     no Kubernetes phase (lanes only)
  --out DIR                    output folder (default $RUN)
EOF
}

mkdir -p "$RUN"
LOG="$RUN/collect.log"
say() { echo "[$(date '+%F %T')] $*" | tee -a "$LOG"; }
now() { date +%s; }
fmt_time() { date -d "@$1" '+%F %T' 2>/dev/null || date -r "$1" '+%F %T'; }
PYTHON="${PYTHON:-python3}"

# ---- the plan: lanes, CPUs, memory ---------------------------------------------------------------------
allowed_cpus() {
  if [[ -n "$CPUS" ]]; then echo "$CPUS"; return; fi
  if command -v taskset >/dev/null; then taskset -pc $$ 2>/dev/null | sed 's/.*: *//' && return; fi
  echo "0-$(( $(nproc 2>/dev/null || sysctl -n hw.ncpu) - 1 ))"
}
mem_budget() {
  if [[ -n "$MEM_GB" ]]; then echo "$MEM_GB"; return; fi
  # --test runs fixed tiny lists (1-2 GB heaps): the plan's sizes do not matter, it must only fit the test lanes.
  if (( TEST )); then echo 40; return; fi
  if [[ -r /proc/meminfo ]]; then awk '/MemAvailable/ {printf "%d", $2 / 1048576 * 0.85}' /proc/meminfo
  else echo $(( $(sysctl -n hw.memsize) / 1073741824 * 6 / 10 )); fi
}
plan_args() {
  local args=(--cpus "$(allowed_cpus)" --mem-gb "$(mem_budget)")
  [[ -n "$PLAN" ]] && args+=(--plan "$PLAN")
  if (( NO_K8S )); then args+=(--k8s-shapes 0); elif [[ -n "$K8S_SHAPES" ]]; then args+=(--k8s-shapes "$K8S_SHAPES"); fi
  printf '%s\n' "${args[@]}"
}
make_plan() {
  local args=() a
  while IFS= read -r a; do args+=("$a"); done < <(plan_args)
  "$PYTHON" "$HERE/plan_lanes.py" "${args[@]}" >"$RUN/plan.json.tmp" || { rm -f "$RUN/plan.json.tmp"; return 1; }
  "$PYTHON" "$HERE/plan_lanes.py" "${args[@]}" --text >"$RUN/plan.txt"
  mv "$RUN/plan.json.tmp" "$RUN/plan.json"
}
lanes_tsv() {  # name platform cpus(comma) mem_gb max_heap
  "$PYTHON" -c '
import json, sys
for l in json.load(open(sys.argv[1]))["lanes"]:
    print("\t".join(str(x) for x in (l["name"], l["platform"], ",".join(map(str, l["cpus"])), l["mem_gb"], l["max_heap_gb"])))
' "$RUN/plan.json"
}
k8s_field() {  # shapes | reserve | cpus | driver_heap | executor_heap_gb | mem_gb   ("" when there is no Kubernetes phase)
  "$PYTHON" -c '
import json, sys
k = json.load(open(sys.argv[1])).get("k8s")
v = k.get(sys.argv[2], "") if k else ""
print(",".join(map(str, v)) if isinstance(v, list) else v)
' "$RUN/plan.json" "$1"
}
has_k8s() { (( ! NO_K8S )) && [[ -s "$RUN/plan.json" && -n "$(k8s_field shapes)" ]]; }

# ---- config lists: one per platform, dealt out to its lanes round-robin ------------------------------------
make_lists() {
  mkdir -p "$RUN/lists"
  local name platform cpus mem heap p count seed
  if (( TEST )); then
    printf '%s\n' "1g:G1:1|map:csv:2|text|20000|0|1000|0.5|8" "1g:G1:2|source|collection|30000|0|1000|0.5|8" \
      "1g:G1:1|filter:cmp:4|text|20000|0|1000|0.01|32" >"$RUN/lists/java.list"
    printf '%s\n' "2g:G1:2|reduceby|text|20000|0|100|0.5|8" "2g:G1:1|source|text|20000|0|1000|0.5|8" \
      "2g:G1:2|map:decimal:4|text|20000|0|1000|0.5|8" >"$RUN/lists/spark.list"
    printf '%s\n' "2g:G1:1x1|reduceby|text|20000|0|100|0.5|8" "2g:G1:2x1|reduceby|text|20000|0|100|0.5|8" >"$RUN/lists/k8s.list"
  fi
  for p in java spark; do
    local lanes=() first=""
    while IFS=$'\t' read -r name platform cpus mem heap; do
      [[ "$platform" == "$p" ]] || continue
      lanes+=("$name"); [[ -n "$first" ]] || first="$cpus $mem $heap"
    done < <(lanes_tsv)
    (( ${#lanes[@]} )) || continue
    if [[ ! -s "$RUN/lists/$p.list" ]]; then
      read -r cpus mem heap <<<"$first"
      # Big enough not to run out in a run of more than a week (a lane that finishes its list stops early).
      count=500000; [[ $p == spark ]] && count=200000
      seed=2; [[ $p == spark ]] && seed=3
      # CPUs of one lane, memory of one lane: every setting in the list fits every lane of this platform
      "$PYTHON" "$HERE/sweep.py" --platform "$p" --cores "$(awk -F, '{print NF}' <<<"$cpus")" --mem-gb "${mem%.*}" \
        --max-heap-gb "$heap" --count "$count" --seed "$seed" >"$RUN/lists/$p.list" 2>>"$LOG" || return 1
    fi
    local i=0 k=${#lanes[@]}
    for name in "${lanes[@]}"; do
      mkdir -p "$RUN/lanes/$name"
      [[ -s "$RUN/lanes/$name/lane.list" ]] || awk -v k="$k" -v i="$i" 'NR % k == i' "$RUN/lists/$p.list" >"$RUN/lanes/$name/lane.list"
      i=$((i + 1))
    done
  done
}

# ---- one lane: runs its runner until the end of the lanes phase, restarts it after a crash ----------------------
lane_done_ids() {  # lane dir -> file with finished config ids
  if [[ -d "$1/spark-k8s" ]]; then echo "$1/spark-k8s/.done_ids"; else echo "$1/.done_ids"; fi
}
count_lines() { [[ -s "$1" ]] && wc -l <"$1" | tr -d ' ' || echo 0; }

run_lane_once() {  # name platform cpus hours
  local name="$1" platform="$2" cpus="$3" hours="$4"
  local L="$RUN/lanes/$name" pin=()
  command -v taskset >/dev/null && pin=(taskset -c "$cpus")
  ${pin[@]+"${pin[@]}"} "$CM/$platform-profiler/run-profiling.sh" --config-list "$L/lane.list" --out "$L" \
    --data-dir "$L/data" --warmup "$WARMUP" --reps "$REPS" --hours "$hours" --ephemeral-inputs --no-analyze \
    --timeout 1800 --tag "lane-$name" >>"$L/runner.out" 2>&1 </dev/null
}

lane_loop() {  # the lane's fields (tab-separated line of lanes_tsv)
  local name platform cpus mem heap
  IFS=$'\t' read -r name platform cpus mem heap <<<"$1"
  local L="$RUN/lanes/$name" fails=0 rc before after left hours t0 batch=0 topped=0
  mkdir -p "$L"
  [[ -s "$L/lane.started" ]] || date +%s >"$L/lane.started"   # first start: for the rate in the status
  [[ -e "$L/list.exhausted" ]] && { say "lane $name: its config space is exhausted: not started"; return; }
  while :; do
    left=$(( $(cat "$RUN/phase_end") - $(now) ))      # end of this lanes phase (never after the deadline)
    (( left > 60 )) || { say "lane $name: end of the lanes phase"; break; }
    hours=$("$PYTHON" -c "print(round($left / 3600, 4))")
    before=$(count_lines "$(lane_done_ids "$L")")
    t0=$(now)
    say "lane $name: start (CPUs $cpus, ${mem} GB)"
    run_lane_once "$name" "$platform" "$cpus" "$hours"
    rc=$?
    after=$(count_lines "$(lane_done_ids "$L")")
    say "lane $name: runner ended (exit $rc) after $(( ($(now) - t0) / 60 )) min: +$((after - before)) configs, $after total"
    if (( rc == 0 && after == before )) && (( $(cat "$RUN/phase_end") - $(now) > 60 )); then
      # List done before the end: a fresh random batch (new seed) so the lane never sits idle. Configs this lane
      # already ran are skipped by their id; if a batch brings nothing new, the space is exhausted for this lane.
      if (( ! TEST && ! topped )); then
        batch=$(( $(ls "$L"/batch-*.list 2>/dev/null | wc -l) + 1 ))
        local seed=$(( 100000 + batch * 1000 + $(cksum <<<"$name" | cut -d' ' -f1) % 1000 ))
        if "$PYTHON" "$HERE/sweep.py" --platform "$platform" --cores "$(awk -F, '{print NF}' <<<"$cpus")" \
             --mem-gb "${mem%.*}" --max-heap-gb "$heap" --count 20000 --seed "$seed" \
             >"$L/batch-$batch.list" 2>>"$LOG" && [[ -s "$L/batch-$batch.list" ]]; then
          mv "$L/lane.list" "$L/lane-done-$batch.list"     # finished list kept; the runner reads only the new one
          cp "$L/batch-$batch.list" "$L/lane.list"
          say "lane $name: its list is done: added a new random batch of $(count_lines "$L/batch-$batch.list") configs (seed $seed)"
          topped=1
          continue
        fi
      fi
      say "lane $name: nothing left to run in its list: lane finished"
      (( TEST )) || touch "$L/list.exhausted"
      break
    fi
    topped=0
    if (( rc != 0 )); then
      fails=$((fails + 1))
      { echo "---- lane $name failure $fails, last lines of runner.out:"; tail -15 "$L/runner.out"; } >>"$LOG"
      if (( fails >= 10 )); then say "lane $name: 10 failures in a row: lane GIVES UP until the next lanes phase (see $L/runner.out)"; break; fi
      sleep 60
    else
      fails=0
    fi
  done
  echo "finished $(date '+%F %T')" >"$L/lane.finished"
}

# ---- one Kubernetes phase: run-k8s.sh alone until the phase ends ------------------------------------------------
k8s_phase() {  # end (epoch)
  local L="$RUN/lanes/k8s" hours args=()
  mkdir -p "$L"
  rm -f "$L/lane.finished"
  [[ -s "$L/lane.started" ]] || date +%s >"$L/lane.started"
  hours=$("$PYTHON" -c "print(round(max(0, $1 - $(now)) / 3600, 4))")
  args=(--hours "$hours" --out "$L" --cpus "$(k8s_field cpus)" --reserve "$(k8s_field reserve)" --mem-gb "$(k8s_field mem_gb)"
        --driver-heap "$(k8s_field driver_heap)" --executor-memory-gb "$(k8s_field executor_heap_gb)" --warmup "$WARMUP" --reps "$REPS")
  if (( TEST )); then args+=(--list "$RUN/lists/k8s.list" --chunk 2 --executor-memory-gb 1); else args+=(--shapes "$(k8s_field shapes)"); fi
  say "k8s phase: run-k8s.sh for ${hours} h (shapes $(k8s_field shapes); the lanes are stopped)"
  "$HERE/run-k8s.sh" "${args[@]}" >>"$L/runner.out" 2>&1 </dev/null
  local rc=$?
  echo "finished $(date '+%F %T')" >"$L/lane.finished"
  say "k8s phase ended (exit $rc): $(count_lines "$L/spark-k8s/.done_ids") configs done in total"
  (( rc == 0 )) || { echo "---- k8s phase failed (exit $rc), last lines of runner.out:"; tail -15 "$L/runner.out"; } >>"$LOG"
  return $rc
}

# ---- calibration: what running the lanes side by side costs ------------------------------------------
# Before the lanes start, the first configs of the first java and spark lane are measured ALONE (nothing else running)
# on that lane's CPUs. The lane then measures the same configs first, on the same CPUs, with all lanes busy. merge_all
# compares the two (calibration_report.py -> data/calibration.txt / .csv): the effect of sharing caches, memory
# bandwidth, disk and power with the other lanes, to report next to results from this data. Once per collection.
CALIB_N=${CALIB_N:-24}   # java configs; spark gets half
calibrate_alone() {
  local C="$RUN/calibration" p line name platform cpus k pin
  for p in java spark; do
    line=$(lanes_tsv | awk -F'\t' -v p="$p" '$2 == p' | head -1)
    [[ -n "$line" ]] || continue
    IFS=$'\t' read -r name platform cpus _ _ <<<"$line"
    mkdir -p "$C/$p"
    if [[ ! -s "$C/$p/lane.list" ]]; then
      k=$CALIB_N; [[ $p == spark ]] && k=$(( (k + 1) / 2 )); (( TEST )) && k=1
      head -n "$k" "$RUN/lanes/$name/lane.list" >"$C/$p/lane.list"
      echo "$name" >"$C/$p/lane.name"
    fi
    (( $(count_lines "$C/$p/.done_ids") >= $(count_lines "$C/$p/lane.list") )) && continue
    [[ -s "$RUN/lanes/$name/.done_ids" ]] && say "calibration ($p): note: lane $name already ran under load before these alone runs"
    pin=(); command -v taskset >/dev/null && pin=(taskset -c "$cpus")
    say "calibration ($p): $(count_lines "$C/$p/lane.list") configs ALONE on the CPUs of lane $name ($cpus), before the lanes start"
    ${pin[@]+"${pin[@]}"} "$CM/$p-profiler/run-profiling.sh" --config-list "$C/$p/lane.list" --out "$C/$p" \
      --data-dir "$C/$p/data" --warmup "$WARMUP" --reps "$REPS" --hours 1 --timeout 1800 --no-analyze --ephemeral-inputs \
      --tag "calibration-alone" >>"$C/$p/runner.out" 2>&1 </dev/null \
      || say "calibration ($p): runner failed (see $C/$p/runner.out); the collection goes on without it"
  done
}

# ---- status ---------------------------------------------------------------------------------------
status_table() {
  "$PYTHON" - "$RUN" <<'PY'
import glob, os, re, sys, time
run = sys.argv[1]
def lines(p):
    try:
        with open(p, errors="replace") as f:
            return f.read().splitlines()
    except OSError:
        return []
now = time.time()
fmt = lambda t: time.strftime('%a %Y-%m-%d %H:%M', time.localtime(t))
try:
    deadline = int(open(os.path.join(run, "deadline")).read())
    ready = int(open(os.path.join(run, "ready_by")).read())
    print(f"data ready by {fmt(ready)}; new configs until {fmt(deadline)} ({max(0, deadline - now) / 3600:.1f} h of collection left)")
except (OSError, ValueError):
    pass
phase = ""
try:
    phase, end = open(os.path.join(run, "phase")).read().split()[:2]
    print(f"phase now: {phase} (until {fmt(int(end))})")
except (OSError, ValueError):
    pass
print(f"{'lane':12} {'state':9} {'done':>6} {'failed':>6} {'list':>7} {'per h':>6}  current config")
totals, shapes = {}, {}
for d in sorted(glob.glob(os.path.join(run, "lanes", "*"))):
    name = os.path.basename(d)
    k8s = name == "k8s"
    sub = os.path.join(d, "spark-k8s") if k8s else d
    done = lines(os.path.join(sub, ".done_ids"))
    log = lines(os.path.join(sub, "run.log"))
    failed = sum(1 for l in log if l.startswith("FAILED "))
    lst = len(lines(os.path.join(d, "k8s.list" if k8s else "lane.list")))
    cur = ""
    for l in reversed(log):
        m = re.search(r"\[(\d+)/(\d+)\] (\S+)", l)
        if m:
            cur = m.group(3)[:70]
            break
    if os.path.exists(os.path.join(d, "list.exhausted")):
        state = "exhausted"
    elif phase and (phase == "k8s") != k8s:
        state = "waiting"
    else:
        state = "ended" if os.path.exists(os.path.join(d, "lane.finished")) else "running"
    try:
        start = int(open(os.path.join(d, "lane.started")).read())
        rate = len(done) / max(0.05, (now - start) / 3600)   # per hour of wall clock, both phases counted
    except (OSError, ValueError):
        rate = 0
    print(f"{name:12} {state:9} {len(done):6} {failed:6} {lst:7} {rate:6.0f}  {cur}")
    plat = "spark-k8s" if k8s else name.rsplit("-", 1)[0]
    t = totals.setdefault(plat, [0, 0])
    t[0] += len(done); t[1] += failed
    if k8s:
        for i in done:
            m = re.search(r"cpu(\d+)x(\d+)", i)
            if m:
                key = f"{m.group(1)}x{m.group(2)}"
                shapes[key] = shapes.get(key, 0) + 1
print("\nper platform (configs done / failed):  " + "   ".join(f"{p} {d}/{f}" for p, (d, f) in sorted(totals.items())))
if shapes:
    print("k8s configs per shape (pods x CPUs): " + "  ".join(f"{k}:{v}" for k, v in sorted(shapes.items(), key=lambda kv: [int(x) for x in kv[0].split('x')])))
PY
  local la mem disk
  la=$(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null || uptime | sed 's/.*averages*: //')
  mem=$(awk '/MemAvailable/ {printf "%.0f GB", $2/1048576}' /proc/meminfo 2>/dev/null)
  disk=$(df -Ph "$RUN" | awk 'NR==2 {print $4}')
  echo "machine: load $la | memory available ${mem:-?} | disk free $disk"
  local others
  others=$(ps -eo user:24,pcpu,comm --sort=-pcpu 2>/dev/null | awk -v me="$(id -un)" 'NR>1 && $1 != me && $2 > 20 {printf "%s %s%% %s; ", $1, $2, $3}' | head -c 300)
  [[ -n "$others" ]] && echo "other users' busy processes: $others"
  [[ -s "$RUN/data/validation.txt" ]] && echo "last validation: $(grep -E 'DATA OK|ERROR' "$RUN/data/validation.txt" | tail -1)"
  [[ -s "$RUN/export/wayang-cost-data.tar.gz" ]] && echo "dataset: $RUN/export/wayang-cost-data.tar.gz ($(du -h "$RUN/export/wayang-cost-data.tar.gz" | cut -f1), $(date -r "$RUN/export/wayang-cost-data.tar.gz" '+%F %T'))"
  return 0
}

# ---- merge + analyze + validate + export -------------------------------------------------------------
merge_all() {
  # One merge at a time (./collect.sh merge / zip by hand while the run merges on its own).
  if command -v flock >/dev/null; then exec 9>"$RUN/.merge.lock"; flock 9; fi
  _merge_all "$@"; local rc=$?
  command -v flock >/dev/null && flock -u 9
  return $rc
}
_merge_all() {
  say "merge: lanes -> $RUN/data"
  "$PYTHON" "$HERE/merge_lanes.py" "$RUN" 2>&1 | tee -a "$LOG"
  local p a raws=()
  for p in java spark spark-k8s; do
    [[ -s "$RUN/data/$p/raw.csv" ]] || continue
    if [[ -s "$RUN/udf_reprobe.csv" ]]; then   # UDF costs measured again (reprobe_udfs.py)
      "$PYTHON" "$HERE/reprobe_udfs.py" apply "$RUN/data/$p/raw.csv" "$RUN/udf_reprobe.csv" 2>&1 | tee -a "$LOG"
    fi
    a="$CM/$p-profiler/analyze.py"; [[ $p == spark-k8s ]] && a="$CM/spark-profiler/analyze.py"
    "$PYTHON" "$a" "$RUN/data/$p/raw.csv" --out "$RUN/data/$p" --quiet >>"$LOG" 2>&1 \
      || say "WARNING: analysis of $p failed (see log)"
    raws+=("$RUN/data/$p/raw.csv")
  done
  (( ${#raws[@]} )) || { say "merge: no data yet"; return 0; }
  "$PYTHON" "$HERE/validate_data.py" "${raws[@]}" >"$RUN/data/validation.txt" 2>&1
  say "validation: $(grep -cE '^ *ERROR +FAIL' "$RUN/data/validation.txt") error checks hit, $(grep -E 'DATA OK|DATA HAS ERRORS' "$RUN/data/validation.txt" | tail -1 | sed 's/^ *//')"
  if [[ -d "$RUN/calibration" ]]; then
    "$PYTHON" "$HERE/calibration_report.py" "$RUN" >"$RUN/data/calibration.txt" 2>&1
    say "calibration: $(head -1 "$RUN/data/calibration.txt" | sed 's/^SUMMARY //')"
  fi
  status_table >"$RUN/STATUS.txt" 2>&1
  local tmp="$RUN/export/tmp"; rm -rf "$tmp"; mkdir -p "$tmp/wayang-cost-data/lane-logs"
  cp -R "$RUN/data/." "$tmp/wayang-cost-data/"
  cp "$LOG" "$RUN/STATUS.txt" "$RUN/plan.txt" "$tmp/wayang-cost-data/" 2>/dev/null
  cp "$RUN/env.txt" "$tmp/wayang-cost-data/" 2>/dev/null
  local d
  for d in "$RUN"/lanes/*; do
    [[ -d "$d" ]] || continue
    cp "$d/run.log" "$tmp/wayang-cost-data/lane-logs/$(basename "$d").run.log" 2>/dev/null
    cp "$d/spark-k8s/run.log" "$tmp/wayang-cost-data/lane-logs/$(basename "$d").run.log" 2>/dev/null
    cp "$d/k8s.log" "$tmp/wayang-cost-data/lane-logs/" 2>/dev/null
  done
  tar -czf "$RUN/export/out.tgz" -C "$tmp" wayang-cost-data && mv "$RUN/export/out.tgz" "$RUN/export/wayang-cost-data.tar.gz"
  say "export: $RUN/export/wayang-cost-data.tar.gz ($(du -h "$RUN/export/wayang-cost-data.tar.gz" | cut -f1))"
  if [[ "${1:-}" == zip ]]; then
    local z="$RUN/export/zips/wayang-cost-data-$(date '+%Y%m%d-%H%M').zip"
    mkdir -p "$RUN/export/zips"
    if "$PYTHON" - "$tmp" "$z.part" <<'PY2'
import os, sys, zipfile
src, dst = sys.argv[1], sys.argv[2]
with zipfile.ZipFile(dst, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as z:
    for root, _, files in os.walk(src):
        for f in sorted(files):
            full = os.path.join(root, f)
            z.write(full, os.path.relpath(full, src))
PY2
    then mv "$z.part" "$z"; date +%s >"$RUN/export/.last_zip"
         say "zip: $z ($(du -h "$z" | cut -f1)) - download it with scp while the run goes on"
    else rm -f "$z.part"; say "WARNING: zip failed (the tar.gz export is fine)"; fi
  fi
  rm -rf "$tmp"
}
zip_due() { (( $(now) - $(cat "$RUN/export/.last_zip" 2>/dev/null || echo "$ZIP_START") >= ZIP_EVERY_H * 3600 )); }

# ---- process control ----------------------------------------------------------------------------------
descendants() { local c; for c in $(pgrep -P "$1" 2>/dev/null); do echo "$c"; descendants "$c"; done; }
kill_tree() {  # pid...: TERM to all of them and their descendants, KILL after 15 s
  local all=() p
  for p in "$@"; do all+=("$p" $(descendants "$p")); done
  (( ${#all[@]} )) || return 0
  kill -TERM "${all[@]}" 2>/dev/null
  for _ in $(seq 1 15); do
    local alive=0; for p in "${all[@]}"; do kill -0 "$p" 2>/dev/null && alive=1; done
    (( alive )) || return 0; sleep 1
  done
  kill -KILL "${all[@]}" 2>/dev/null; return 0
}
delete_pods() {  # executor pods left by a stopped Kubernetes phase
  has_k8s || return 0
  ${KUBECTL:-kubectl} delete pods -n "${K8S_NAMESPACE:-wayang-prof}" -l app=wayangprof --wait=true --timeout=120s >/dev/null 2>&1 || true
}
kill_leftovers() {  # processes and pods of this run left over from a crash
  local p pids=()
  for p in $(pgrep -u "$(id -u)" -f "$RUN/(lanes|calibration)/" 2>/dev/null); do  # calibration: stop before the lanes start
    [[ "$p" == "$$" ]] && continue
    pids+=("$p")
  done
  if (( ${#pids[@]} )); then
    say "stopping ${#pids[@]} leftover processes of an earlier run of this collection"
    kill_tree "${pids[@]}"
  fi
  delete_pods
}

# ---- the phases -------------------------------------------------------------------------------------------
PIDS=()
hard_stop_due() { (( ! TEST && $(now) >= READY_BY - HARD_STOP_MIN * 60 )); }
wait_or_stop() {  # waits for PIDS (lanes, or the k8s runner); status every 10 min; stops them at the hard stop
  local alive p
  while :; do
    alive=0
    for p in "${PIDS[@]}"; do kill -0 "$p" 2>/dev/null && alive=1; done
    (( alive )) || return 0
    if hard_stop_due; then
      say "$HARD_STOP_MIN min before the data must be ready: stopping the configs still running (only those are lost)"
      kill_tree "${PIDS[@]}"; delete_pods
      return 1
    fi
    sleep 30 & wait $!     # (wait, not sleep: a stop request is handled at once)
    TICK=$((TICK + 1))
    if (( TICK % 20 == 0 )) || (( TEST && TICK % 4 == 0 )); then
      status_table >"$RUN/STATUS.txt" 2>&1
      { echo "---- status $(date '+%F %T')"; cat "$RUN/STATUS.txt"; } >>"$LOG"
    fi
  done
}
# Merges and zips run only BETWEEN phases, never while a config is being measured (they read and compress large
# files: disk, memory bandwidth). A due merge / zip waits for the end of the running phase (at most a few hours).
between_phases() {
  if zip_due; then merge_all zip; LAST_MERGE=$(now); mkdir -p "$RUN/export"; date +%s >"$RUN/export/.last_zip"
  elif (( $(now) - LAST_MERGE >= MERGE_EVERY_H * 3600 )); then merge_all; LAST_MERGE=$(now); fi
}
phase_end() {  # hours -> end of a phase starting now, never after the deadline
  local e
  e=$("$PYTHON" -c "import time; print(int(time.time() + float('$1') * 3600))")
  (( e > $(cat "$RUN/deadline") )) && e=$(cat "$RUN/deadline")
  echo "$e"
}
lanes_phase() {
  local end line
  end=$(phase_end "$LANES_H")
  echo "$end" >"$RUN/phase_end"; echo "lanes $end" >"$RUN/phase"
  rm -f "$RUN"/lanes/*/lane.finished
  say "---- lanes phase until $(fmt_time "$end") ($(lanes_tsv | wc -l | tr -d ' ') lanes at once)"
  PIDS=()
  while IFS= read -r line; do
    lane_loop "$line" 2>>"$LOG" &     # a lane's own errors go to the log too
    PIDS+=($!)
    sleep 3       # lanes start a few seconds apart (no stampede of JVM starts)
  done < <(lanes_tsv)
  echo "${PIDS[*]}" >"$RUN/lane.pids"
  wait_or_stop
}
run_k8s_phase() {
  local end
  end=$(phase_end "$K8S_H")
  echo "$end" >"$RUN/phase_end"; echo "k8s $end" >"$RUN/phase"
  say "---- k8s phase until $(fmt_time "$end") (alone)"
  ( k8s_phase "$end" ) &
  PIDS=($!)
  echo "${PIDS[*]}" >"$RUN/lane.pids"
  wait_or_stop
}

# ---- start -----------------------------------------------------------------------------------------
start_cmd() {
  # shellcheck source=env.sh
  source "$HERE/env.sh"
  env_ok || { env_report; echo "Something is missing: run ./prepare.sh first (with internet)."; exit 1; }
  if [[ -s "$RUN/collect.pid" ]] && kill -0 "$(cat "$RUN/collect.pid")" 2>/dev/null; then
    echo "already running (pid $(cat "$RUN/collect.pid")); ./collect.sh status"; exit 1
  fi
  (( TEST )) || [[ -s "$CM/.deps/TEST_PASSED" ]] || say "WARNING: ./test.sh has not passed on this machine yet"
  trap '' HUP          # survives a closed terminal even outside tmux (the JVMs keep SIGHUP ignored too)
  echo $$ >"$RUN/collect.pid"
  { echo "started $(date '+%F %T') on $(hostname) ($(uname -srm))"; env_report; } >"$RUN/env.txt"
  say "================ collect start (pid $$) ================"
  cat "$RUN/env.txt" | tee -a "$LOG" >/dev/null

  # ready_by: when the final dataset must exist. deadline: when the lanes stop starting new configs.
  local t=""
  if [[ -n "$HOURS" ]]; then
    t=$("$PYTHON" -c "import time; print(int(time.time() + float('$HOURS') * 3600))")
  elif [[ -n "$UNTIL" ]]; then
    t=$(date -d "$UNTIL" +%s 2>/dev/null || date -j -f '%Y-%m-%d %H:%M' "$UNTIL" +%s 2>/dev/null) || { say "cannot read --until '$UNTIL' (use \"YYYY-MM-DD HH:MM\")"; rm -f "$RUN/collect.pid"; exit 2; }
  elif [[ ! -s "$RUN/ready_by" ]]; then
    say "say when the data must be ready: --until \"YYYY-MM-DD HH:MM\" or --hours H"; rm -f "$RUN/collect.pid"; exit 2
  fi
  [[ -n "$t" ]] && echo "$t" >"$RUN/ready_by"
  READY_BY=$(cat "$RUN/ready_by")
  if (( TEST )); then echo "$READY_BY" >"$RUN/deadline"
  else echo $(( READY_BY - STOP_NEW_MIN * 60 )) >"$RUN/deadline"; fi
  (( $(cat "$RUN/deadline") > $(now) + 600 )) || { say "the data would have to be ready by $(fmt_time "$READY_BY"): too soon (or already past). Use --until with a later time."; rm -f "$RUN/collect.pid"; exit 2; }
  say "data ready by: $(fmt_time "$READY_BY")  |  new configs until $(fmt_time "$(cat "$RUN/deadline")")  ($(( ($(cat "$RUN/deadline") - $(now)) / 3600 )) h of collection)"
  say "server clock now: $(date '+%F %T %Z')  (check this is the time zone you mean)"

  if [[ ! -s "$RUN/plan.json" ]]; then
    (( TEST )) && [[ -z "$PLAN" ]] && PLAN="java=1x2 spark=1x2"
    (( TEST )) && [[ -z "$K8S_SHAPES" ]] && (( ! NO_K8S )) && K8S_SHAPES="1x1 2x1"
    make_plan || { say "could not make a lane plan (see above); use --plan or --cpus"; rm -f "$RUN/collect.pid"; exit 1; }
  else
    say "plan: reusing $RUN/plan.json (same lanes as before; delete it, or use a new --out, for a new plan)"
  fi
  sed 's/^/  /' "$RUN/plan.txt" | tee -a "$LOG"
  if has_k8s && ! ${KUBECTL:-kubectl} get nodes >/dev/null 2>&1; then
    say "WARNING: the plan has a Kubernetes phase but kubectl does not work: the k8s phases will fail and be skipped"
  fi
  make_lists || { say "could not make the config lists"; rm -f "$RUN/collect.pid"; exit 1; }
  kill_leftovers
  # A raw.csv line cut by a crash or power loss: drop it (its config runs again).
  local f
  for f in "$RUN"/lanes/*/raw.csv "$RUN"/lanes/*/spark-k8s/raw.csv; do
    [[ -s "$f" ]] || continue
    if [[ -n "$(tail -c1 "$f" | tr -d '\n')" ]]; then
      "$PYTHON" -c "
import sys; p=sys.argv[1]; b=open(p,'rb').read(); c=b.rfind(b'\n')+1; open(p,'r+b').truncate(c)" "$f"
      rm -f "$(dirname "$f")/.done_ids"
      say "repaired a cut last line in $f"
    fi
  done

  # Housekeeping CPUs (plan_lanes.py): this script, and so the merges and the status, run there, never on a lane's
  # CPUs. Lanes leave this mask: run_lane_once pins each runner with taskset, run-k8s.sh pins the driver.
  local hk
  hk=$("$PYTHON" -c "import json, sys; print(','.join(map(str, json.load(open(sys.argv[1])).get('housekeeping_cpus', []))))" "$RUN/plan.json")
  if [[ -n "$hk" ]] && command -v taskset >/dev/null; then
    taskset -cp "$hk" $$ >/dev/null && say "housekeeping (this script, merges, status) pinned to CPUs $hk"
  fi
  # The lanes run at the same time on purpose: the runners skip their one-profiler-at-a-time lock
  # (../common/measure-gate.sh), and every row records the CPU other processes used on its lane's CPUs.
  local n_lanes
  n_lanes=$(lanes_tsv | wc -l | tr -d ' ')
  export WAYANGPROF_LANES="$n_lanes"
  (( TEST )) && export WAYANGPROF_ALLOW_BATTERY=1
  if (( n_lanes > 1 )); then
    # RAPL counts the whole CPU package, i.e. every lane at once: per lane it would be meaningless. (The k8s phase
    # runs alone but its pods are not the only users of the package either: the driver, Kubernetes itself.)
    export JAVA_EXTRA="${JAVA_EXTRA:-} -Dwayangprof.raplPath=/nonexistent/rapl-off-while-lanes-share-the-package"
    say "energy (RAPL) not recorded: $n_lanes lanes share the CPU package"
  fi
  # Wayang's cost settings measured on this machine (server-info.sh -> measure-wayang-params.sh): Wayang's estimates
  # then use this machine's clock and disk speed instead of Wayang's defaults. The copy in RUN is kept, so a restart
  # uses the same settings as the rows already collected. Every row records the settings used (wayang_cpu_mhz, ...).
  if [[ ! -s "$RUN/wayang.properties" && -s "$HERE/wayang-server.properties" ]]; then
    cp "$HERE/wayang-server.properties" "$RUN/wayang.properties"
  fi
  if [[ -s "$RUN/wayang.properties" ]]; then
    export JAVA_EXTRA="${JAVA_EXTRA:-} -Dwayang.configuration=file://$RUN/wayang.properties"
    say "Wayang cost settings of this machine: $RUN/wayang.properties ($(grep -E '^wayang\.(java|spark)\.cpu\.mhz' "$RUN/wayang.properties" | tr -s ' ' | paste -sd ' ' -))"
  else
    say "Wayang cost settings: Wayang's defaults (no $HERE/wayang-server.properties: run ./server-info.sh first)"
  fi
  # One lane: every config already runs alone, there is nothing to compare.
  (( n_lanes > 1 )) && calibrate_alone

  trap 'say "stop requested: stopping everything"; kill_tree ${PIDS[@]+"${PIDS[@]}"}; delete_pods; rm -f "$RUN/collect.pid" "$RUN/phase"; say "stopped"; exit 143' TERM INT
  LAST_MERGE=$(now)
  ZIP_START=$(now)      # first zip ZIP_EVERY_H after the start (a restart keeps the time of the last zip)
  TICK=0
  local k8s_fails=0 early=0 t0
  # Phases take turns. A restart continues with the phase that was running (its remaining time counts from now).
  local next=lanes
  [[ "$(cut -d' ' -f1 "$RUN/phase" 2>/dev/null)" == k8s ]] && has_k8s && next=k8s
  while (( $(cat "$RUN/deadline") - $(now) > 300 )); do
    t0=$(now)
    if [[ $next == lanes ]]; then
      lanes_phase || break
      has_k8s && next=k8s
    else
      if run_k8s_phase; then k8s_fails=0; else
        hard_stop_due && break
        k8s_fails=$((k8s_fails + 1))
        say "k8s phase failed ($k8s_fails in a row; see $RUN/lanes/k8s/runner.out)"
        if (( k8s_fails >= 3 )); then say "k8s phases failed 3 times in a row: no more Kubernetes phases in this collection"; NO_K8S=1; fi
      fi
      next=lanes
    fi
    # A phase that ends well before its time has nothing left to run; two such phases in a row: everything is done.
    if (( $(now) < $(cat "$RUN/phase_end") - 120 )); then early=$((early + 1)); else early=0; fi
    if (( early >= 2 )) || { (( early >= 1 )) && ! has_k8s; }; then
      (( TEST )) || say "every config list is finished: the collection ends early"
      break
    fi
    (( TEST )) && [[ $next == lanes ]] && break      # --test: one lanes phase and one k8s phase
    between_phases
  done
  rm -f "$RUN/phase"
  say "collection ended"
  merge_all zip
  status_table >"$RUN/STATUS.txt" 2>&1
  { echo "---- final status $(date '+%F %T')"; cat "$RUN/STATUS.txt"; } >>"$LOG"
  rm -f "$RUN/collect.pid"
  say "================ collect finished. Dataset: $RUN/export/wayang-cost-data.tar.gz ================"
}

stop_cmd() {
  if [[ -s "$RUN/collect.pid" ]] && kill -0 "$(cat "$RUN/collect.pid")" 2>/dev/null; then
    kill -TERM "$(cat "$RUN/collect.pid")"
    echo "stopping (the lanes get 15 s to finish cleanly)..."
    for _ in $(seq 1 60); do [[ -s "$RUN/collect.pid" ]] || break; sleep 1; done
  else
    echo "not running"
  fi
  kill_leftovers
  echo "stopped. Finished configs are kept; ./collect.sh start continues."
}

case "$CMD" in
  start) start_cmd ;;
  status)
    if [[ -s "$RUN/collect.pid" ]] && kill -0 "$(cat "$RUN/collect.pid")" 2>/dev/null; then echo "collect: running (pid $(cat "$RUN/collect.pid"))"
    else echo "collect: not running"; fi
    status_table ;;
  merge) merge_all ;;
  zip) ZIP_START=0; merge_all zip ;;
  stop) stop_cmd ;;
  plan)
    args=(); while IFS= read -r a; do args+=("$a"); done < <(plan_args)
    "$PYTHON" "$HERE/plan_lanes.py" "${args[@]}" --text ;;
  help|-h|--help) usage ;;
  *) echo "Unknown command: $CMD"; usage; exit 2 ;;
esac

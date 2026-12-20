#!/usr/bin/env bash
# Collects real resource usage of Wayang Spark operators, for training the ML cost model.
#
# Spark runs in local mode: a single-node cluster where the driver and one executor share one JVM and
# the executor runs one task thread per core. No cluster or Spark install is needed.
#
# For every (resource setting x operator x input size x parameter) it starts one JVM that runs
#   baseline : source -> parse -> sink
#   operator : source -> parse -> OPERATOR -> sink
# in alternating pairs after warm-up runs and appends every run to raw.csv. analyze.py then subtracts
# the baseline from the operator run of each pair to get the operator's own cost.
#
# Examples
#   ./run-profiling.sh --dry-run                       # show what would run
#   ./run-profiling.sh --profile quick                 # smoke test
#   ./run-profiling.sh                                 # default grid
#   ./run-profiling.sh --profile full                  # large grid, many hours
#   ./run-profiling.sh --ops "filter sort join" --rows "100000 1000000"
#   ./run-profiling.sh --resources "4g:G1:all 4g:G1:4 4g:G1:1"
#   ./run-profiling.sh --add-estimates                 # add Wayang's estimates to rows already in raw.csv
#
# Every row also gets Wayang's own estimate for the same plan (wayang_est_* columns: CPU cycles, disk,
# network, RAM, time, cost), read from Wayang's optimizer. Nothing is measured for those columns.
#
# A resource setting is HEAP:GC:CORES
#   HEAP   JVM heap (-Xms and -Xmx), e.g. 2g, 4g, 8g. Driver and executor share it in local mode.
#   GC     G1 | Parallel | Serial | Z   (garbage collector)
#   CORES  Spark task threads, local[CORES] (also limits the JVM to that many CPUs), or "all" = local[*]
#          or NxC = a standalone cluster of N executors with C cores each (needs --master; the driver
#          gets HEAP and GC, every executor --executor-memory). See ../server/run-cluster.sh.
# Wayang uses 2 x CORES (cluster: 2 x N x C) partitions for shuffles (reduceby, groupby, join, sort, distinct).
#
# The run can be stopped and restarted: configs already in raw.csv are skipped (use --no-resume to redo).
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../common/measure-gate.sh
source "$HERE/../common/measure-gate.sh"  # waits for mains power and for other profilers before each config
ROOT="$(cd "$HERE/../.." && pwd)"

# ---------------------------------------------------------------------------------------------
# Defaults (override with flags or environment variables)
# ---------------------------------------------------------------------------------------------
WAYANG_SRC="${WAYANG_SRC:-$ROOT/wayang}"
DEFAULT_DIST="$WAYANG_SRC/wayang-assembly/target/apache-wayang-assembly-1.1.2-SNAPSHOT-dist/wayang-1.1.2-SNAPSHOT"
WAYANG_HOME="${WAYANG_HOME:-$DEFAULT_DIST}"
# WAYANG_HOME must be the built distribution (it has jars/ and libs/), not the source folder.
[[ -d "$WAYANG_HOME/jars" ]] || WAYANG_HOME="$DEFAULT_DIST"
if [[ -z "${JAVA_HOME:-}" && -d /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home ]]; then
  JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
fi
export JAVA_HOME
JAVA="${JAVA_HOME:+$JAVA_HOME/bin/}java"
JAVAC="${JAVA_HOME:+$JAVA_HOME/bin/}javac"
PYTHON="${PYTHON:-python3}"

PROFILE="default"
OUT_DIR="$HERE/results"
DATA_DIR="$HERE/../java-profiler/data"   # same input files as the Java profiler
OPS=""
SOURCES=""
ROWS=""
RESOURCES=""
WARMUP=""
REPS=""
TIMEOUT_S=1800          # per JVM run
MAX_OUT_ROWS=20000000   # skip join/cartesian configs that would produce more output rows than this
DRY_RUN=0
RESUME=1
ADD_ESTIMATES=0
CONFIG_LIST=""
HOURS=""
ANALYZE=1
EPHEMERAL=0
COLD=0
TAG=""
JAVA_EXTRA="${JAVA_EXTRA:-}"
MASTER="${SPARK_MASTER_URL:-}"   # spark://host:port, for NxC resources
EXEC_MEM="4g"                    # heap of each executor, for NxC resources
JAVA_PREFIX="${JAVA_PREFIX:-}"   # put before the driver's java command, e.g. "taskset -c 0-3"

usage() {
  sed -n '2,/^[^#]/p' "$0" | grep '^#' | sed 's/^# \{0,1\}//'
  cat <<EOF

Options
  --profile quick|default|full   size of the grid (default: default)
  --ops "a b c"                  operators to run (default: all)
                                 source map filter flatmap reduceby groupby globalreduce count distinct sort textsink join union cartesian
                                 a UDF op is written op:udf:work, e.g. map:csv:4 (udf: plain csv date regex split burn)
  --sources "text collection"    text = read a CSV file (includes disk I/O); collection = in-memory input
  --rows "N N N"                 input sizes
  --resources "HEAP:GC:CORES ..." resource settings
  --warmup N / --reps N          warm-up runs (not recorded) / measured pairs per config
  --out DIR                      where raw.csv, run.log and the analysis go (default: results/)
  --data-dir DIR                 input files (default: ../java-profiler/data, shared with the Java profiler)
  --timeout SEC                  stop one JVM run after SEC seconds (default: $TIMEOUT_S)
  --cold                         empty the OS file cache before each measured run (needs passwordless sudo)
  --tag TEXT                     free text stored with every row
  --no-resume                    run configs again even if raw.csv already has them
  --dry-run                      only print the configs
  --add-estimates                measure nothing: add Wayang's estimates (wayang_* columns) to every row
                                 already in raw.csv, then redo the analysis
  --config-list FILE             run the configs in FILE (one per line: HEAP:GC:CPUS|op|source|rows|right_rows|keys|sel|words,
                                 e.g. from ../server/sweep.py) instead of the built-in grid
  --hours H                      stop starting new configs after H hours (the running one finishes)
  --ephemeral-inputs             delete each generated input file after its config (long sweeps: saves disk)
  --no-analyze                   do not run analyze.py at the end
  --master URL                   spark://HOST:PORT (standalone) or k8s://https://HOST:PORT (Kubernetes, client mode)
                                 for NxC resources
  --executor-memory M            heap of each executor in cluster mode (default: $EXEC_MEM)
Environment: PROFILER_ARGS (extra profiler arguments, e.g. "--work 20000"), WAYANG_HOME, WAYANG_SRC, JAVA_HOME, SPARK_JARS (classpath of Spark 3.5 jars, optional),
             HOST_LABEL (machine label for the host column), JAVA_EXTRA (more JVM flags), PYTHON,
             SPARK_MASTER_URL (same as --master), JAVA_PREFIX (command before the driver's java, e.g. taskset -c 0-3)
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --profile) PROFILE="$2"; shift 2 ;;
    --ops) OPS="$2"; shift 2 ;;
    --sources) SOURCES="$2"; shift 2 ;;
    --rows) ROWS="$2"; shift 2 ;;
    --resources) RESOURCES="$2"; shift 2 ;;
    --warmup) WARMUP="$2"; shift 2 ;;
    --reps) REPS="$2"; shift 2 ;;
    --out) OUT_DIR="$2"; shift 2 ;;
    --data-dir) DATA_DIR="$2"; shift 2 ;;
    --timeout) TIMEOUT_S="$2"; shift 2 ;;
    --cold) COLD=1; shift ;;
    --tag) TAG="$2"; shift 2 ;;
    --no-resume) RESUME=0; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    --add-estimates) ADD_ESTIMATES=1; shift ;;
    --config-list) CONFIG_LIST="$2"; shift 2 ;;
    --hours) HOURS="$2"; shift 2 ;;
    --ephemeral-inputs) EPHEMERAL=1; shift ;;
    --no-analyze) ANALYZE=0; shift ;;
    --master) MASTER="$2"; shift 2 ;;
    --executor-memory) EXEC_MEM="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1"; usage; exit 2 ;;
  esac
done

# ---------------------------------------------------------------------------------------------
# Grids: the same as the Java profiler, so both datasets cover the same configs.
# Selectivities are written the way Java prints doubles (1.0, not 1) so resume can match them.
# ---------------------------------------------------------------------------------------------
ALL_OPS="source map filter flatmap reduceby groupby globalreduce count distinct sort textsink join union cartesian"
case "$PROFILE" in
  quick)
    D_ROWS="10000 100000"
    D_RES="2g:G1:all"
    D_SOURCES="text"
    D_WARMUP=2; D_REPS=3
    SELS="0.1 0.5 1.0"
    KEYS="10 1000"
    WORDS="8"
    FLATMAP_WORDS="2 8"
    CART_LEFT="1000"; CART_RIGHT="10 100"
    JOIN_FANOUT="1"
    ;;
  default)
    D_ROWS="10000 100000 1000000"
    D_RES="4g:G1:all"
    D_SOURCES="text"
    D_WARMUP=3; D_REPS=7
    SELS="0.01 0.1 0.5 0.9 1.0"
    KEYS="10 1000 100000"
    WORDS="8"
    FLATMAP_WORDS="2 8 32"
    CART_LEFT="1000 10000"; CART_RIGHT="10 100 1000"
    JOIN_FANOUT="1 10"
    ;;
  full)
    D_ROWS="10000 50000 100000 500000 1000000 3000000"
    D_RES="4g:G1:all 4g:G1:4 4g:G1:2 4g:G1:1 8g:G1:all 4g:Parallel:all"
    D_SOURCES="text collection"
    D_WARMUP=3; D_REPS=9
    SELS="0.01 0.05 0.1 0.25 0.5 0.75 0.9 1.0"
    KEYS="1 10 100 1000 10000 100000 1000000"
    WORDS="2 8 32"
    FLATMAP_WORDS="1 2 4 8 16 32 64"
    CART_LEFT="1000 10000 100000"; CART_RIGHT="10 100 1000"
    JOIN_FANOUT="1 2 10 100"
    ;;
  *) echo "Unknown profile: $PROFILE (use quick, default or full)"; exit 2 ;;
esac
OPS="${OPS:-$ALL_OPS}"
ROWS="${ROWS:-$D_ROWS}"
RESOURCES="${RESOURCES:-$D_RES}"
SOURCES="${SOURCES:-$D_SOURCES}"
WARMUP="${WARMUP:-$D_WARMUP}"
REPS="${REPS:-$D_REPS}"

RAW="$OUT_DIR/raw.csv"
LOG="$OUT_DIR/run.log"
BUILD="$HERE/build"
OS="$(uname -s)"

# ---------------------------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------------------------
say() { echo "[$(date +%H:%M:%S)] $*"; }

heap_bytes() { # 512m / 4g -> bytes
  local v="${1%[gGmMkK]}" u="${1: -1}"
  case "$u" in g|G) echo $((v * 1024 * 1024 * 1024)) ;; m|M) echo $((v * 1024 * 1024)) ;;
               k|K) echo $((v * 1024)) ;; *) echo "$1" ;; esac
}

resource_label() { # 4g:G1:all -> heap4g-G1-cpuall
  IFS=: read -r h g c <<<"$1"
  echo "heap${h}-${g}-cpu${c}"
}

resource_cores() { # 4g:G1:all -> all
  IFS=: read -r _ _ c <<<"$1"
  echo "${c:-all}"
}

is_cluster() { # 4g:G1:2x6 -> true
  IFS=: read -r _ _ c <<<"$1"
  [[ "$c" =~ ^[1-9][0-9]*x[1-9][0-9]*$ ]]
}

resource_flags() { # 4g:G1:4 -> JVM flags (of the driver, in cluster mode)
  IFS=: read -r h g c <<<"$1"
  local f="-Xms$h -Xmx$h"
  case "$g" in
    G1) f="$f -XX:+UseG1GC" ;;
    Parallel) f="$f -XX:+UseParallelGC" ;;
    Serial) f="$f -XX:+UseSerialGC" ;;
    Z) f="$f -XX:+UseZGC" ;;
    *) echo "Unknown GC '$g' in resource '$1'" >&2; return 1 ;;
  esac
  if is_cluster "$1"; then
    [[ -n "$MASTER" ]] || { echo "resource '$1' is a cluster (NxC): --master spark://HOST:PORT is needed" >&2; return 1; }
  elif [[ "$c" != "all" ]]; then
    [[ "$c" =~ ^[1-9][0-9]*$ ]] || { echo "CORES must be a number, all or NxC in resource '$1'" >&2; return 1; }
    f="$f -XX:ActiveProcessorCount=$c"
  fi
  echo "$f"
}

# Must match Cfg.configId() in SparkOperatorProfiler.java.
config_id() { # resource op source rows right_rows keys sel words   (op may be an op spec op:udf:work)
  local base="${2%%:*}"
  local s="-"; [[ "$base" == "filter" ]] && s="$7"
  local rr=0; [[ "$base" == "join" || "$base" == "union" || "$base" == "cartesian" ]] && rr="$5"
  echo "$1|$2|$3|r$4|rr$rr|k$6|s$s|w$8"
}

# Rough memory need of operators that hold their whole input, used to skip runs that cannot fit the heap.
fits_heap() { # op rows right_rows words heap_bytes
  local per=$((120 + $4 * 14)) need=0
  case "$1" in
    sort|groupby|globalreduce) need=$(( $2 * per * 3 )) ;;
    join|cartesian) need=$(( $3 * per * 3 )) ;;
    *) need=0 ;;
  esac
  (( need < $5 * 6 / 10 ))
}

cpu_model() {
  if [[ "$OS" == "Darwin" ]]; then sysctl -n machdep.cpu.brand_string 2>/dev/null
  else
    m=$(grep -m1 "model name" /proc/cpuinfo 2>/dev/null | cut -d: -f2 | sed 's/^ *//')
    [[ -z "$m" ]] && m=$(lscpu 2>/dev/null | grep -m1 "Model name" | cut -d: -f2 | sed 's/^ *//')  # ARM servers
    echo "$m"
  fi
}

cold_cmd() {
  if [[ "$OS" == "Darwin" ]]; then echo "sudo -n purge"
  else echo "sync && echo 3 | sudo -n tee /proc/sys/vm/drop_caches >/dev/null"; fi
}

# Runs a command with a time limit (macOS has no `timeout`).
with_timeout() {
  local secs="$1"; shift
  if ! command -v perl >/dev/null && command -v timeout >/dev/null; then  # Linux without perl
    timeout -k 5 "$secs" "$@"; return $?
  fi
  perl -e 'my $s = shift; my $pid = fork(); if ($pid == 0) { exec @ARGV or exit 127 }
           local $SIG{ALRM} = sub { kill "TERM", $pid; sleep 2; kill "KILL", $pid; exit 124 };
           alarm $s; waitpid($pid, 0); exit($? >> 8)' "$secs" "$@"
}

# The input files are committed zipped. Unzip the one a config needs; if there is no zip either,
# the profiler generates it (same seed, same contents).
ensure_input() { # rows keys words seed
  local name="rows-$1_keys-$2_words-$3_seed-$4"
  if [[ ! -f "$DATA_DIR/$name.csv" && -f "$DATA_DIR/$name.zip" ]]; then
    unzip -q -o "$DATA_DIR/$name.zip" -d "$DATA_DIR"
  fi
}

# ---------------------------------------------------------------------------------------------
# Build the config list
# ---------------------------------------------------------------------------------------------
# Each entry: resource|op|source|rows|right_rows|keys|sel|words
CONFIGS=()
SKIPPED=0
add() { CONFIGS+=("$*"); }

for res in $RESOURCES; do
  hb=$(heap_bytes "${res%%:*}")
  is_cluster "$res" && hb=$(heap_bytes "$EXEC_MEM")  # the data is held by the executors
  for src in $SOURCES; do
    for op in $OPS; do
      for n in $ROWS; do
        case "$op" in
          filter)
            for s in $SELS; do add "$res|$op|$src|$n|0|1000|$s|8"; done ;;
          flatmap)
            for w in $FLATMAP_WORDS; do add "$res|$op|$src|$n|0|1000|0.5|$w"; done ;;
          reduceby|groupby|distinct)
            for k in $KEYS; do
              (( k > n )) && continue
              if fits_heap "$op" "$n" 0 8 "$hb"; then add "$res|$op|$src|$n|0|$k|0.5|8"; else SKIPPED=$((SKIPPED+1)); fi
            done ;;
          join)
            # keys = rows / fanout, so each left row matches about `fanout` right rows.
            for f in $JOIN_FANOUT; do
              k=$(( n / f )); (( k < 1 )) && k=1
              out=$(( n * n / k ))
              if (( out > MAX_OUT_ROWS )) || ! fits_heap join "$n" "$n" 8 "$hb"; then SKIPPED=$((SKIPPED+1)); continue; fi
              add "$res|$op|$src|$n|$n|$k|0.5|8"
            done ;;
          union)
            add "$res|$op|$src|$n|$n|1000|0.5|8" ;;
          source)  # the source itself: N rows vs 1 row (row width matters: words)
            for w in $WORDS; do add "$res|$op|$src|$n|0|1000|0.5|$w"; done ;;
          cartesian)
            ;; # own grid below
          *)
            for w in $WORDS; do
              if fits_heap "$op" "$n" 0 "$w" "$hb"; then add "$res|$op|$src|$n|0|1000|0.5|$w"; else SKIPPED=$((SKIPPED+1)); fi
            done ;;
        esac
      done
      if [[ "$op" == "cartesian" ]]; then
        for l in $CART_LEFT; do for r in $CART_RIGHT; do
          if (( l * r > MAX_OUT_ROWS )); then SKIPPED=$((SKIPPED+1)); continue; fi
          add "$res|$op|$src|$l|$r|1000|0.5|8"
        done; done
      fi
    done
  done
done

if [[ -n "$CONFIG_LIST" ]]; then  # a prepared list replaces the grid
  [[ -f "$CONFIG_LIST" ]] || { echo "Config list not found: $CONFIG_LIST"; exit 1; }
  CONFIGS=(); SKIPPED=0
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ -z "$line" || "$line" == \#* ]] && continue
    CONFIGS+=("$line")
  done <"$CONFIG_LIST"
fi
TOTAL=${#CONFIGS[@]}
(( TOTAL > 0 )) || { echo "No configs to run (check --ops / --rows)."; exit 1; }
say "profile=$PROFILE  configs=$TOTAL  skipped(too big)=$SKIPPED  warmup=$WARMUP reps=$REPS"
say "resources: $RESOURCES"
say "sources:   $SOURCES"
say "rows:      $ROWS"
say "operators: $OPS"

if (( DRY_RUN )); then
  printf '%s\n' "${CONFIGS[@]}" | column -t -s '|' -N "RESOURCE,OP,SOURCE,ROWS,RIGHT_ROWS,KEYS,SEL,WORDS" 2>/dev/null \
    || printf '%s\n' "${CONFIGS[@]}"
  exit 0
fi

# ---------------------------------------------------------------------------------------------
# Checks and build
# ---------------------------------------------------------------------------------------------
[[ -d "$WAYANG_HOME/jars" ]] || { echo "Wayang distribution not found at $WAYANG_HOME"
  echo "Build it: cd $WAYANG_SRC && ./mvnw clean package -pl :wayang-assembly -Pdistribution -DskipTests"; exit 1; }
command -v "$JAVA" >/dev/null || { echo "java not found (set JAVA_HOME)"; exit 1; }
JV=$("$JAVA" -version 2>&1 | head -1 | sed -E 's/.*version "([0-9]+).*/\1/')
(( JV >= 14 )) || { echo "Java 14 or newer is needed (found $JV)"; exit 1; }

mkdir -p "$OUT_DIR" "$DATA_DIR" "$BUILD"
# A cluster on this machine listens on 127.0.0.1 only; the driver must then also use that address.
if [[ "$MASTER" == spark://127.0.0.1:* || "$MASTER" == spark://localhost:* ]]; then export SPARK_LOCAL_IP=127.0.0.1; fi

# Spark itself is not in the Wayang distribution. Use the exact Spark version Wayang was built
# against (3.5.x, from the local Maven cache), found once with Maven and saved in build/.
SPARK_CP_FILE="$BUILD/spark-classpath.txt"
if [[ -n "${SPARK_JARS:-}" ]]; then
  SPARK_CP="$SPARK_JARS"
else
  if [[ ! -s "$SPARK_CP_FILE" ]]; then
    say "finding the Spark jars with Maven (only the first time)"
    [[ -x "$WAYANG_SRC/mvnw" ]] || { echo "Wayang source not found at $WAYANG_SRC (set WAYANG_SRC, or SPARK_JARS)"; exit 1; }
    ( cd "$WAYANG_SRC" && ./mvnw -q org.apache.maven.plugins:maven-dependency-plugin:3.6.1:build-classpath \
        -pl wayang-platforms/wayang-spark -Dmdep.outputFile="$SPARK_CP_FILE.tmp" ) || { echo "Maven failed"; exit 1; }
    # Wayang's own jars come from the distribution; keep only third-party jars.
    tr ':' '\n' <"$SPARK_CP_FILE.tmp" | grep -v '/org/apache/wayang/' | paste -sd: - >"$SPARK_CP_FILE"
    rm -f "$SPARK_CP_FILE.tmp"
  fi
  SPARK_CP="$(cat "$SPARK_CP_FILE")"
fi
CP="$BUILD:$WAYANG_HOME/jars/*:$WAYANG_HOME/libs/*:$SPARK_CP"

# The UDF cost probe is compiled in from the Wayang source (the distribution may predate it).
# common/java/ has the current copies of both files (the Wayang checkout on a server can be older).
[[ -n "${UDF_PROBE_SRC:-}" || ! -f "$HERE/../common/java/UdfCostProbe.java" ]] || UDF_PROBE_SRC="$HERE/../common/java/UdfCostProbe.java"
UDF_PROBE_SRC="${UDF_PROBE_SRC:-${WAYANG_SRC:-$HERE/../../wayang}/wayang-commons/wayang-core/src/main/java/org/apache/wayang/core/optimizer/costs/learned/UdfCostProbe.java}"
[[ -f "$UDF_PROBE_SRC" ]] || { echo "UdfCostProbe.java not found at $UDF_PROBE_SRC (set UDF_PROBE_SRC)"; exit 1; }
# The static UDF analysis (UdfStaticAnalysis, reads a function's bytecode) is compiled in the same way. It is newer
# than the pushed Wayang branch, so Cost-Model/common/java/ carries a copy (refreshed by make-bundle.sh).
UDF_STATIC_SRC="${UDF_STATIC_SRC:-$(dirname "$UDF_PROBE_SRC")/UdfStaticAnalysis.java}"
[[ -f "$UDF_STATIC_SRC" ]] || UDF_STATIC_SRC="$HERE/../common/java/UdfStaticAnalysis.java"
[[ -f "$UDF_STATIC_SRC" ]] || { echo "UdfStaticAnalysis.java not found (set UDF_STATIC_SRC)"; exit 1; }
if [[ ! -f "$BUILD/wayangprof/SparkOperatorProfiler.class" || "$HERE/src/wayangprof/SparkOperatorProfiler.java" -nt "$BUILD/wayangprof/SparkOperatorProfiler.class" || "$UDF_PROBE_SRC" -nt "$BUILD/wayangprof/SparkOperatorProfiler.class" || "$UDF_STATIC_SRC" -nt "$BUILD/wayangprof/SparkOperatorProfiler.class" ]]; then
  say "compiling the profiler"
  "$JAVAC" -nowarn -d "$BUILD" -cp "$WAYANG_HOME/jars/*:$WAYANG_HOME/libs/*:$SPARK_CP" "$HERE/src/wayangprof/SparkOperatorProfiler.java" "$UDF_PROBE_SRC" "$UDF_STATIC_SRC" || exit 1
fi

# Spark on Java 17 needs access to some JDK internals.
OPENS=""
for p in java.lang java.lang.invoke java.lang.reflect java.io java.net java.nio java.util java.util.concurrent \
         java.util.concurrent.atomic sun.nio.ch sun.nio.cs sun.security.action sun.util.calendar; do
  OPENS="$OPENS --add-opens=java.base/$p=ALL-UNNAMED"
done

PIDRUSAGE=""
if [[ "$OS" == "Darwin" ]]; then
  if [[ ! -x "$HERE/native/pidrusage" || "$HERE/native/pidrusage.c" -nt "$HERE/native/pidrusage" ]]; then
    say "compiling the macOS counter helper"
    cc -O2 -o "$HERE/native/pidrusage" "$HERE/native/pidrusage.c" || exit 1
  fi
  PIDRUSAGE="$HERE/native/pidrusage"
fi

COLD_ARGS=()
if (( COLD )); then
  if sudo -n true 2>/dev/null; then COLD_ARGS=(--cold-cmd "$(cold_cmd)")
  else say "WARNING: --cold needs passwordless sudo; running with a warm file cache instead."; fi
fi

# ---------------------------------------------------------------------------------------------
# --add-estimates: Wayang's estimates for the rows already in raw.csv (only the optimizer runs, not Spark)
# ---------------------------------------------------------------------------------------------
if (( ADD_ESTIMATES )); then
  [[ -s "$RAW" ]] || { echo "No $RAW to add estimates to."; exit 1; }
  EST="$OUT_DIR/wayang_estimates.csv"
  rm -f "$EST"
  echo "==== $(date)  --add-estimates" >>"$LOG"
  say "computing Wayang's estimates for the configs in $RAW"
  FAILED=0
  while IFS='|' read -r op src n rr k s w label cores; do
    EST_UDF=()   # op spec op:udf:work (UDF family) -> --op op --udf udf --work work
    if [[ "$op" == *:* ]]; then IFS=: read -r op e_udf e_work <<<"$op"; EST_UDF=(--udf "$e_udf" --work "${e_work:-1}"); fi
    right=$n; (( rr > 0 )) && right=$rr
    if [[ "$src" == "text" ]]; then
      ensure_input "$n" "$k" "$w" 42
      [[ "$op" == "join" || "$op" == "union" || "$op" == "cartesian" ]] && ensure_input "$right" "$k" "$w" 43
    fi
    # cores = the task threads of the measured run (shuffle_partitions / 2); Wayang's Spark estimate uses it.
    # shellcheck disable=SC2086
    "$JAVA" $OPENS $JAVA_EXTRA -Dlog4j.configurationFile="file://$HERE/log4j2-quiet.xml" -cp "$CP" wayangprof.SparkOperatorProfiler \
      --op "$op" ${EST_UDF[@]+"${EST_UDF[@]}"} --source "$src" --rows "$n" --right-rows "$right" --keys "$k" --sel "$s" --words "$w" \
      --cores "${cores:-all}" --data-dir "$DATA_DIR" --resource "$label" --estimate-only --out "$EST" </dev/null >>"$LOG" 2>&1 \
      || { FAILED=$((FAILED + 1)); say "   FAILED $label|$op|$src|r$n (see $LOG)"; }
  done < <("$PYTHON" "$HERE/wayang_estimates.py" configs "$RAW")
  (( FAILED == 0 )) || { say "$FAILED configs failed; raw.csv not changed"; exit 1; }
  "$PYTHON" "$HERE/wayang_estimates.py" merge "$RAW" "$EST" || exit 1
  rm -f "$EST"  # everything in it is now in raw.csv
  "$PYTHON" "$HERE/analyze.py" "$RAW" --out "$OUT_DIR"
  exit 0
fi

CPU_MODEL="$(cpu_model)"
# Stored in the "host" column. The machine model (e.g. Mac16,7) instead of the computer's name, which often
# contains the owner's name. Set HOST_LABEL to choose another label.
if [[ -z "${HOST_LABEL:-}" ]]; then
  if [[ "$OS" == "Darwin" ]]; then HOST_LABEL="$(sysctl -n hw.model 2>/dev/null)"; else HOST_LABEL="$(uname -m)-$(nproc 2>/dev/null)cpu"; fi
fi
{
  echo "==== $(date)  profile=$PROFILE  configs=$TOTAL"
  echo "os=$(uname -sr)  cpu=$CPU_MODEL"
  "$JAVA" -version 2>&1
} >>"$LOG"

# ---------------------------------------------------------------------------------------------
# Run
# ---------------------------------------------------------------------------------------------
START=$(date +%s)
DEADLINE=""
[[ -n "$HOURS" ]] && DEADLINE=$(( START + $("$PYTHON" -c "print(int(float('$HOURS') * 3600))") ))
# Finished config ids, read once (scanning raw.csv for every config gets slow when it holds 100k+ rows).
DONE_IDS="$OUT_DIR/.done_ids"
if (( RESUME )) && [[ -s "$RAW" ]]; then
  "$PYTHON" - "$RAW" >"$DONE_IDS" <<'PY'
import csv, sys
with open(sys.argv[1], newline="") as f:
    print("\n".join(sorted({r["config_id"] for r in csv.DictReader(f)})))
PY
else
  : >"$DONE_IDS"
fi
DONE=0; FAILED=0; RESUMED=0; RETRY=0
for entry in "${CONFIGS[@]}"; do
  IFS='|' read -r res op src n rr k s w <<<"$entry"
  DONE=$((DONE + 1))
  # op spec op:udf:work -> --op op --udf udf --work work
  UDF_ARGS=()
  if [[ "$op" == *:* ]]; then
    IFS=: read -r op_base op_udf op_work <<<"$op"
    UDF_ARGS=(--udf "$op_udf" --work "${op_work:-1}")
  else
    op_base="$op"
  fi
  if [[ -n "$DEADLINE" ]] && (( $(date +%s) >= DEADLINE )); then
    say "time limit of ${HOURS} h reached; stopping (rerun to continue)"
    break
  fi
  label=$(resource_label "$res")
  id=$(config_id "$label" "$op" "$src" "$n" "$rr" "$k" "$s" "$w")

  if (( RESUME )) && grep -qxF "$id" "$DONE_IDS"; then
    RESUMED=$((RESUMED + 1))
    continue
  fi

  elapsed=$(( $(date +%s) - START ))
  ran=$(( DONE - RESUMED - 1 ))
  eta="?"; (( ran > 0 )) && eta="$(( elapsed * (TOTAL - DONE + 1) / ran / 60 ))min"
  say "[$DONE/$TOTAL] $id   (eta $eta)"
  gate_enter  # mains power, no other profiler measuring (../common/measure-gate.sh)

  flags=$(resource_flags "$res") || exit 2
  if is_cluster "$res"; then
    IFS=: read -r _ _ shape <<<"$res"
    core_args=(--master "$MASTER" --executors "${shape%x*}" --executor-cores "${shape#*x}" --executor-memory "$EXEC_MEM")
  else
    core_args=(--cores "$(resource_cores "$res")")
  fi
  right=$n; (( rr > 0 )) && right=$rr
  if [[ "$src" == "text" ]]; then
    ensure_input "$n" "$k" "$w" 42
    [[ "$op_base" == "join" || "$op_base" == "union" || "$op_base" == "cartesian" ]] && ensure_input "$right" "$k" "$w" 43
  fi
  # shellcheck disable=SC2086
  with_timeout "$TIMEOUT_S" $JAVA_PREFIX "$JAVA" $flags $OPENS $JAVA_EXTRA \
    -Dlog4j.configurationFile="file://$HERE/log4j2-quiet.xml" \
    -Dspark.local.dir="$OUT_DIR/tmp/spark" \
    -Dwayangprof.cpu="$CPU_MODEL" -Dwayangprof.host="$HOST_LABEL" \
    -cp "$CP" wayangprof.SparkOperatorProfiler \
    --op "$op_base" ${UDF_ARGS[@]+"${UDF_ARGS[@]}"} --source "$src" --rows "$n" --right-rows "$right" --keys "$k" --sel "$s" --words "$w" \
    "${core_args[@]}" --warmup "$WARMUP" --reps "$REPS" \
    --data-dir "$DATA_DIR" --out "$RAW" --tmp-dir "$OUT_DIR/tmp" \
    ${PIDRUSAGE:+--pidrusage "$PIDRUSAGE"} ${COLD_ARGS[@]+"${COLD_ARGS[@]}"} \
    --resource "$label" --tag "$TAG" ${PROFILER_ARGS:-} \
    >>"$LOG" 2>&1
  rc=$?
  gate_leave
  (( rc == 0 )) && echo "$id" >>"$DONE_IDS"
  if (( EPHEMERAL )); then
    rm -f "$DATA_DIR/rows-${n}_keys-${k}_words-${w}_seed-42.csv" "$DATA_DIR/rows-${right}_keys-${k}_words-${w}_seed-43.csv"
  fi
  if (( rc == 75 )); then  # the cluster did not give the asked executors: not the config's fault, try again later
    RETRY=$((RETRY + 1))
    say "   NOT RUN (cluster shape not available), will be retried; see $LOG"
    echo "RETRY $id (cluster shape not available)" >>"$LOG"
  elif (( rc != 0 )); then
    FAILED=$((FAILED + 1))
    why="exit $rc"; (( rc == 124 )) && why="timeout after ${TIMEOUT_S}s"
    grep -q "OutOfMemoryError" <(tail -50 "$LOG") && why="out of memory"
    say "   FAILED ($why), see $LOG"
    echo "FAILED $id ($why)" >>"$LOG"
  fi
done

say "finished in $(( ($(date +%s) - START) / 60 )) min: $((DONE - RESUMED - FAILED - RETRY)) ok, $FAILED failed, $RETRY to retry, $RESUMED already done"
rm -rf "$OUT_DIR/tmp"

# ---------------------------------------------------------------------------------------------
# Subtract baselines
# ---------------------------------------------------------------------------------------------
if (( ANALYZE )) && [[ -f "$RAW" ]]; then
  "$PYTHON" "$HERE/analyze.py" "$RAW" --out "$OUT_DIR"
fi

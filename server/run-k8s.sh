#!/usr/bin/env bash
# Spark-on-Kubernetes profiling (client mode) on this machine's single-node Kubernetes (e.g. k3s): executor pods of
# N executors x C CPUs, one cluster shape at a time, until a time limit. collect.sh runs it in its Kubernetes phases;
# it can also run alone:
#
#   ./run-k8s.sh --check                         # ~5 min: a 2-pod cluster, one config, CPU self-test
#   ./run-k8s.sh --hours 4 --out ../collect/lanes/k8s
#
# Client mode: the profiler JVM on the host is the Spark driver (pinned with taskset to the first --reserve CPUs).
# Spark starts N executor pods with exactly C CPUs (request = limit, so the pod's cgroup enforces it) and the same
# executor heap for every shape. The profiler reads each pod's CPU time, CPU throttling and memory from its cgroup
# (executors_cgroup_* columns): resource use per executor that the standalone cluster could not separate.
#
# Correctness rules:
#   - one shape at a time; never next to the java / spark lanes (pods cannot be pinned with taskset: they would
#     share CPUs with the lanes). collect.sh stops the lanes first;
#   - every shape runs the same data configs with the same executor heap, so shapes compare directly;
#   - shapes take turns in chunks, so a run that stops early still covers every shape evenly;
#   - a config checks that it really got N pods (else exit 75: retried later, not recorded);
#   - spark.shuffle.readHostLocalDisk=false: shuffle between pods counts as network bytes.
#   - spark.rpc.message.maxSize=1024 (MB, default 128): a collection source is sent inside the tasks, and Wayang splits
#     it into only 2 x (CPUs per pod) partitions, so a large collection exceeds the default and the job fails.
#
# Pods see the host's files at the same paths (hostPath volumes): Wayang's jars, the profiler classes, the input
# files and the sink. They run as the host user, so the files they write belong to that user, and the driver can
# read their /proc entries. The image: k8s/build-image.sh (k8s/image.txt).
#
# Output (--out, default ../collect/lanes/k8s): spark-k8s/ (raw.csv, run.log), lists/, k8s.log, executor.yaml.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"

HOURS=4
CHUNK=10
WARMUP=2
REPS=5
MAX_REPS=15
SEED=1
COUNT=10000
OUT="$REPO/collect/lanes/k8s"
CHECK=0
SHAPES=""
RESERVE=4
EXEC_MEM_GB=""
DRIVER_HEAP=8g
CPU_LIST=""
MEM_GB=""
GIVEN_LIST=""
NAMESPACE="${K8S_NAMESPACE:-wayang-prof}"
IMAGE=""
DRIVER_PORT=7078
EXECUTOR_WAIT=300
KUBECTL="${KUBECTL:-kubectl}"

usage() { sed -n '2,/^[^#]/p' "$0" | grep '^#' | sed 's/^# \{0,1\}//'; cat <<EOF

Options
  --hours H              time limit (default $HOURS)
  --shapes "NxC ..."     cluster shapes (default: plan_lanes.py's for this machine)
  --reserve N            CPUs for the driver (default $RESERVE)
  --executor-memory-gb G heap of every executor pod, the same for all shapes (default: fits the largest shape, max 8)
  --driver-heap H        heap of the driver (profiler JVM) (default $DRIVER_HEAP)
  --chunk N              configs per shape before the next shape (default $CHUNK)
  --count N              data configs in the list (each runs on every shape) (default $COUNT)
  --warmup N / --reps N  warm-up / measured pairs per config (default $WARMUP / $REPS)
  --max-reps N           cheap operators: up to N pairs while the cost is within the noise (default $MAX_REPS)
  --seed N               seed of the config list; keep it when restarting (default $SEED)
  --cpus LIST            CPUs of this run, e.g. "0-61" (the driver gets the first --reserve) (default: all)
  --mem-gb N             memory to plan for (default: 85% of available)
  --namespace NS         Kubernetes namespace (default $NAMESPACE; created if missing)
  --image NAME           executor image (default: k8s/image.txt from k8s/build-image.sh)
  --driver-port P        driver RPC port; P+1 = its block manager (default $DRIVER_PORT)
  --out DIR              output folder (default $OUT)
  --list FILE            run this config list (lines DRIVERHEAP:G1:NxC|op|...) instead of a random one
  --check                only test that everything works
Environment: KUBECTL (default kubectl), KUBECONFIG
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --hours) HOURS="$2"; shift 2 ;;
    --shapes) SHAPES="$2"; shift 2 ;;
    --reserve) RESERVE="$2"; shift 2 ;;
    --executor-memory-gb) EXEC_MEM_GB="$2"; shift 2 ;;
    --driver-heap) DRIVER_HEAP="$2"; shift 2 ;;
    --chunk) CHUNK="$2"; shift 2 ;;
    --count) COUNT="$2"; shift 2 ;;
    --warmup) WARMUP="$2"; shift 2 ;;
    --reps) REPS="$2"; shift 2 ;;
    --max-reps) MAX_REPS="$2"; shift 2 ;;
    --seed) SEED="$2"; shift 2 ;;
    --cpus) CPU_LIST="$2"; shift 2 ;;
    --mem-gb) MEM_GB="$2"; shift 2 ;;
    --namespace) NAMESPACE="$2"; shift 2 ;;
    --image) IMAGE="$2"; shift 2 ;;
    --driver-port) DRIVER_PORT="$2"; shift 2 ;;
    --out) OUT="$2"; shift 2 ;;
    --list) GIVEN_LIST="$(cd "$(dirname "$2")" && pwd)/$(basename "$2")"; shift 2 ;;
    --check) CHECK=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1"; usage; exit 2 ;;
  esac
done

mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"
LOG="$OUT/k8s.log"
say() { echo "[$(date '+%F %T')] $*" | tee -a "$LOG"; }
fail() { say "ERROR: $*"; exit 1; }

# shellcheck source=env.sh
source "$HERE/env.sh"
[[ "$(uname -s)" == Linux ]] || fail "run-k8s.sh needs Linux (the pods' cgroups and /proc are read from the host)"
JAVA="${JAVA_HOME:+$JAVA_HOME/bin/}java"
command -v "$JAVA" >/dev/null || fail "java not found (./prepare.sh)"
[[ -n "${WAYANG_HOME:-}" ]] || fail "Wayang not found (./prepare.sh)"

# ---- Kubernetes ----------------------------------------------------------------------------------------------
# A campus proxy in the environment would send kubectl's and Spark's calls to the local API server through the
# proxy. This script needs no internet (the image is already loaded on the node), so drop the proxy settings.
unset http_proxy https_proxy HTTP_PROXY HTTPS_PROXY all_proxy ALL_PROXY
k() { $KUBECTL "$@"; }
k get nodes >/dev/null 2>&1 || fail "'$KUBECTL get nodes' fails: is Kubernetes running and ~/.kube/config set?
       k3s: mkdir -p ~/.kube && sudo cp /etc/rancher/k3s/k3s.yaml ~/.kube/config && sudo chown \$(id -u):\$(id -g) ~/.kube/config"
NODES=$(k get nodes -o name | wc -l | tr -d ' ')
(( NODES == 1 )) || fail "$NODES Kubernetes nodes: this script is for a single-node cluster (pods mount host paths)"
API=$(k config view --minify -o jsonpath='{.clusters[0].cluster.server}')
[[ -n "$API" ]] || fail "no API server in the kubeconfig"
MASTER="k8s://$API"
NODE_IP=$(k get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}' | awk '{print $1}')
[[ -n "$NODE_IP" ]] || fail "could not read the node's InternalIP"
ALLOC_CPU=$(k get nodes -o jsonpath='{.items[0].status.allocatable.cpu}')
case "$ALLOC_CPU" in *m) ALLOC_CPU=$(( ${ALLOC_CPU%m} / 1000 )) ;; esac
k get namespace "$NAMESPACE" >/dev/null 2>&1 || k create namespace "$NAMESPACE" >/dev/null || fail "could not create namespace $NAMESPACE"
k auth can-i create pods -n "$NAMESPACE" >/dev/null 2>&1 || fail "this kubeconfig may not create pods in namespace $NAMESPACE"
# The Spark driver's own login: a service-account token for this namespace. k3s gives the user a client certificate
# with an EC key, which Spark's Kubernetes client (fabric8) can only read with BouncyCastle on the classpath; a token
# needs nothing extra and works offline. kubectl in this script keeps the user's kubeconfig.
DRIVER_KUBECONFIG="$OUT/driver-kubeconfig"
k apply -n "$NAMESPACE" -f - >/dev/null <<EOF || fail "could not create the service account for the Spark driver"
apiVersion: v1
kind: ServiceAccount
metadata: {name: wayangprof-driver}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: wayangprof-driver}
rules:
  - apiGroups: [""]
    resources: [pods, pods/log, services, configmaps, persistentvolumeclaims, secrets]
    verbs: ["*"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: wayangprof-driver}
subjects: [{kind: ServiceAccount, name: wayangprof-driver, namespace: $NAMESPACE}]
roleRef: {kind: Role, name: wayangprof-driver, apiGroup: rbac.authorization.k8s.io}
---
apiVersion: v1
kind: Secret
metadata:
  name: wayangprof-driver-token
  annotations: {kubernetes.io/service-account.name: wayangprof-driver}
type: kubernetes.io/service-account-token
EOF
TOKEN=""
for _ in $(seq 1 30); do
  TOKEN=$(k get secret wayangprof-driver-token -n "$NAMESPACE" -o jsonpath='{.data.token}' 2>/dev/null | base64 -d 2>/dev/null)
  [[ -n "$TOKEN" ]] && break; sleep 1
done
[[ -n "$TOKEN" ]] || fail "the service-account token for the Spark driver was not issued"
CA=$(k config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}')
[[ -n "$CA" ]] || fail "no certificate-authority-data in the kubeconfig"
( umask 077; cat >"$DRIVER_KUBECONFIG" <<EOF
apiVersion: v1
kind: Config
clusters: [{name: local, cluster: {server: "$API", certificate-authority-data: "$CA"}}]
users: [{name: wayangprof-driver, user: {token: "$TOKEN"}}]
contexts: [{name: wayangprof, context: {cluster: local, user: wayangprof-driver, namespace: "$NAMESPACE"}}]
current-context: wayangprof
EOF
)
unset TOKEN
KUBECONFIG="$DRIVER_KUBECONFIG" $KUBECTL auth can-i create pods -n "$NAMESPACE" >/dev/null 2>&1 \
  || fail "the Spark driver's service account may not create pods (kubeconfig $DRIVER_KUBECONFIG)"
[[ -n "$IMAGE" ]] || IMAGE=$(cat "$HERE/k8s/image.txt" 2>/dev/null || true)
[[ -n "$IMAGE" ]] || fail "no executor image: run ./k8s/build-image.sh (or pass --image)"
ls "$HERE"/k8s/driver-jars/spark-kubernetes_*.jar >/dev/null 2>&1 || fail "k8s/driver-jars/ is missing: run ./k8s/build-image.sh"
# The driver: its Spark jars plus the Kubernetes jars (the same as in the image).
export SPARK_JARS="${SPARK_JARS:-$(tr -d '\n' <"$CM_DIR/spark-profiler/build/spark-classpath.txt" 2>/dev/null)}:$HERE/k8s/driver-jars/*"

# ---- CPUs, shapes, memory --------------------------------------------------------------------------------------
[[ -n "$CPU_LIST" ]] || CPU_LIST="0-$(( $(nproc) - 1 ))"
read -r -a CPUS_ARR <<<"$("$PYTHON" -c '
import sys
out = []
for part in sys.argv[1].split(","):
    a, _, b = part.partition("-")
    out += list(range(int(a), int(b or a) + 1))
print(" ".join(map(str, out)))' "$CPU_LIST")"
CORES=${#CPUS_ARR[@]}
DRIVER_CPUS=$(IFS=,; echo "${CPUS_ARR[*]:0:$RESERVE}")
[[ -n "$MEM_GB" ]] || MEM_GB=$(awk '/MemAvailable/ {printf "%d", $2 / 1048576 * 0.85}' /proc/meminfo)
if [[ -n "$GIVEN_LIST" ]]; then
  [[ -s "$GIVEN_LIST" ]] || fail "--list $GIVEN_LIST is empty or missing"
  SHAPES=$(cut -d'|' -f1 "$GIVEN_LIST" | cut -d: -f3 | awk '!seen[$0]++' | xargs)
  DRIVER_HEAP=$(head -1 "$GIVEN_LIST" | cut -d: -f1)
fi
if [[ -z "$SHAPES" ]]; then
  SHAPES=$("$PYTHON" -c "
import json, subprocess, sys
p = json.loads(subprocess.run([sys.executable, '$HERE/plan_lanes.py', '--cpus', '$CPU_LIST', '--mem-gb', '$MEM_GB',
                               '--housekeeping', '0', '--k8s-reserve', '$RESERVE'], capture_output=True, text=True).stdout)
print(p.get('k8s', {}).get('shapes', ''))")
fi
(( CHECK )) && { SHAPES="2x$(( CORES - RESERVE >= 4 ? 2 : 1 ))"; DRIVER_HEAP=2g; }
[[ -n "$SHAPES" ]] || fail "no shapes (too few CPUs?)"
USABLE=$(( CORES - RESERVE ))
(( ALLOC_CPU < USABLE )) && USABLE=$ALLOC_CPU
NMAX=0
for s in $SHAPES; do
  [[ "$s" =~ ^([1-9][0-9]*)x([1-9][0-9]*)$ ]] || fail "bad shape '$s' (use NxC, e.g. 4x4)"
  n=${BASH_REMATCH[1]}; c=${BASH_REMATCH[2]}
  (( n * c <= USABLE )) || fail "shape $s needs $((n * c)) CPUs; Kubernetes can give $ALLOC_CPU, this run has $CORES minus $RESERVE for the driver"
  (( n > NMAX )) && NMAX=$n
done
DRIVER_GB=${DRIVER_HEAP%[gG]}
if [[ -z "$EXEC_MEM_GB" ]]; then
  EXEC_MEM_GB=$("$PYTHON" -c "print(max(0, min(8, int(($MEM_GB * 0.75 - $DRIVER_GB - 2) / ($NMAX * 1.3)))))")
  (( CHECK )) && EXEC_MEM_GB=1
fi
(( EXEC_MEM_GB >= 1 )) || fail "not enough memory ($MEM_GB GB) for $NMAX executor pods next to a $DRIVER_HEAP driver"

# ---- pod template, host paths, Spark settings -----------------------------------------------------------------
# Paths the pods must see at the same place: Wayang's jars, the profiler classes, this run's inputs, sink and temp.
MOUNTS=$("$PYTHON" - "$WAYANG_HOME" "$CM_DIR/spark-profiler/build" "$OUT" "$BUNDLE_DIR" <<'PY'
import os, sys
paths = sorted({os.path.realpath(p) for p in sys.argv[1:] if os.path.isdir(p)}, key=len)
keep = []
for p in paths:
    if not any(p == q or p.startswith(q + os.sep) for q in keep):
        keep.append(p)
print(" ".join(keep))
PY
)
cat >"$OUT/executor.yaml" <<EOF
apiVersion: v1
kind: Pod
metadata:
  labels:
    app: wayangprof
spec:
  securityContext:
    runAsUser: $(id -u)
    runAsGroup: $(id -g)
    fsGroup: $(id -g)
  containers:
    - name: spark-executor
      # The image's work dir (/opt/spark/work-dir) belongs to its own user (185); the pod runs as the host user, and
      # Spark copies the jars the driver adds (Wayang's) into the work dir: use /tmp (writable for every user).
      workingDir: /tmp
      env:
        - name: HOME
          value: /tmp
EOF
SPARK_K8S=(
  -Dspark.kubernetes.namespace="$NAMESPACE"
  -Dspark.kubernetes.container.image="$IMAGE"
  -Dspark.kubernetes.container.image.pullPolicy=IfNotPresent
  -Dspark.kubernetes.executor.podTemplateFile="$OUT/executor.yaml"
  -Dspark.kubernetes.executor.label.app=wayangprof
  -Dspark.driver.host="$NODE_IP"
  -Dspark.driver.bindAddress=0.0.0.0
  -Dspark.driver.port="$DRIVER_PORT"
  -Dspark.driver.blockManager.port="$((DRIVER_PORT + 1))"
  -Dspark.shuffle.readHostLocalDisk=false
  -Dspark.rpc.message.maxSize=1024
)
i=0
for m in $MOUNTS; do
  SPARK_K8S+=(-Dspark.kubernetes.executor.volumes.hostPath.wp$i.mount.path="$m"
              -Dspark.kubernetes.executor.volumes.hostPath.wp$i.options.path="$m"
              -Dspark.kubernetes.executor.volumes.hostPath.wp$i.mount.readOnly=false)
  i=$((i + 1))
done
export JAVA_EXTRA="${JAVA_EXTRA:-} ${SPARK_K8S[*]}"

delete_pods() {
  k delete pods -n "$NAMESPACE" -l app=wayangprof --wait=true --timeout=120s >/dev/null 2>&1 || true
}
cleanup() { delete_pods; }
trap cleanup EXIT
trap 'exit 130' INT TERM

run_chunk() {  # list-file out-dir hours tag
  local list="$1" out="$2" hours="$3" tag="$4"
  KUBECONFIG="$DRIVER_KUBECONFIG" JAVA_PREFIX="taskset -c $DRIVER_CPUS" "$REPO/spark-profiler/run-profiling.sh" --config-list "$list" --hours "$hours" \
    --warmup "$WARMUP" --reps "$REPS" --out "$out" --data-dir "$OUT/data" --ephemeral-inputs --no-analyze \
    --tag "$tag" --timeout 1800 --master "$MASTER" --executor-memory "${EXEC_MEM_GB}g" >>"$out-runner.log" 2>&1
}
export PROFILER_ARGS="${PROFILER_ARGS:-} --executor-wait-sec $EXECUTOR_WAIT"
case " $PROFILER_ARGS " in *" --max-reps "*) ;; *) PROFILER_ARGS="$PROFILER_ARGS --max-reps $MAX_REPS --max-rep-sec 60" ;; esac

say "kubernetes: $MASTER, node $NODE_IP ($ALLOC_CPU CPUs allocatable), namespace $NAMESPACE, image $IMAGE"
say "shapes: $SHAPES | executor heap ${EXEC_MEM_GB}g | driver heap $DRIVER_HEAP on CPUs $DRIVER_CPUS | host paths in pods: $MOUNTS"
delete_pods

# ---- --check -------------------------------------------------------------------------------------------------
if (( CHECK )); then
  C="$OUT/check"; rm -rf "$C"; mkdir -p "$C"
  echo "2g:G1:$SHAPES|reduceby|text|200000|0|1000|0.5|8" >"$C/one.list"
  echo "2g:G1:$SHAPES|burn|text|20000|0|1000|0.5|8" >"$C/burn.list"
  say "check: $SHAPES pods; one shuffle config, then the CPU self-test (burn = fixed work per row)"
  ok=1
  run_chunk "$C/one.list" "$C/spark" 1 check || ok=0
  PROFILER_ARGS="$PROFILER_ARGS --work 20000" run_chunk "$C/burn.list" "$C/selftest" 1 selftest || ok=0
  (( ok )) || { tail -40 "$C"/*-runner.log "$C"/spark/run.log 2>/dev/null; k get pods -n "$NAMESPACE" 2>&1 | tail -5
                fail "a check run failed (logs in $C; pods: $KUBECTL get pods -n $NAMESPACE; events: $KUBECTL get events -n $NAMESPACE)"; }
  "$PYTHON" - "$C" "${SHAPES%x*}" "${SHAPES#*x}" <<'PY' | tee -a "$LOG"
import csv, statistics, sys
c, n, cores = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
ok = True
def flag(good, text):
    global ok
    ok &= bool(good)
    print(f"  {'ok  ' if good else 'FAIL'}  {text}")
rows = list(csv.DictReader(open(f"{c}/spark/raw.csv")))
op = [r for r in rows if r["plan"] == "operator"]
f = lambda r, k: float(r.get(k) or "nan")
flag(all(r["deploy_mode"] == "kubernetes-client" and r["executors"] == str(n) for r in rows), f"ran on Kubernetes with {n} executor pods")
flag(all(r.get("k8s_executor_limit_cores") == str(cores) for r in rows), f"pod CPU limit = {cores}")
flag(all(f(r, "executors_used") == n for r in op), f"all pods ran tasks (executors_used = {sorted({r['executors_used'] for r in op})})")
flag(all(f(r, "executors_cgroup_cpu_ns") > 0 for r in rows), "pod CPU read from the pods' cgroups (executors_cgroup_cpu_ns)")
flag(all(f(r, "executors_process_cpu_ns") > 0 for r in rows), "executor processes found in /proc (executors_process_cpu_ns)")
flag(all(f(r, "shuffle_read_remote_bytes") > 0 for r in op), f"shuffle between pods counted as network: {[r['network_bytes'] for r in op]}")
flag(all(f(r, "out_rows") == 1000 for r in op), "reduceby output = number of keys (1000)")
raw = list(csv.DictReader(open(f"{c}/selftest/raw.csv")))
by = {}
for r in raw:
    by.setdefault(r["pair"], {})[r["plan"]] = (f(r, "task_cpu_ns"), f(r, "executors_cgroup_cpu_ns"))
burn = statistics.median(d["operator"][0] - d["baseline"][0] for d in by.values())
cg = statistics.median(d["operator"][1] - d["baseline"][1] for d in by.values())
r = raw[0]
expected = f(r, "burn_calibrated_ns_per_row") * f(r, "rows")
flag(0.9 <= burn / expected <= 1.25, f"burn: task CPU {burn/1e6:.0f} ms vs expected {expected/1e6:.0f} ms = {burn/expected:.0%} (90-125%)")
flag(0.9 <= cg / burn <= 1.3, f"burn: pod cgroup CPU {cg/1e6:.0f} ms vs task CPU {burn/1e6:.0f} ms = {cg/burn:.0%} (90-130%)")
print("K8S CHECK PASSED" if ok else "K8S CHECK FAILED")
PY
  "$PYTHON" "$HERE/validate_data.py" "$C/spark/raw.csv" | tee -a "$LOG"
  rm -rf "$C/data"
  grep -q "K8S CHECK PASSED" "$LOG" && exit 0 || exit 1
fi

# ---- the long run ----------------------------------------------------------------------------------------------
mkdir -p "$OUT/lists" "$OUT/spark-k8s"
if [[ -n "$GIVEN_LIST" && ! -s "$OUT/k8s.list" ]]; then
  cp "$GIVEN_LIST" "$OUT/k8s.list"
elif [[ ! -s "$OUT/k8s.list" ]]; then
  "$PYTHON" "$HERE/sweep.py" --platform spark-k8s --shapes "$SHAPES" --driver-heap "$DRIVER_HEAP" \
    --executor-memory-gb "$EXEC_MEM_GB" --count "$COUNT" --seed "$SEED" >"$OUT/k8s.list" 2>>"$LOG" || fail "sweep.py failed"
fi
# A longer list than the one this run folder started with (COUNT raised): add the new data configs at the end. The
# sweep is deterministic, so the old list must be exactly the start of the new one; otherwise the old one is kept.
if [[ -z "$GIVEN_LIST" ]] && (( $(wc -l <"$OUT/k8s.list") < COUNT * $(wc -w <<<"$SHAPES") )) && [[ "$(cat "$OUT/.list_count" 2>/dev/null)" != "$COUNT" ]]; then
  n_old=$(wc -l <"$OUT/k8s.list")
  if "$PYTHON" "$HERE/sweep.py" --platform spark-k8s --shapes "$SHAPES" --driver-heap "$DRIVER_HEAP" \
       --executor-memory-gb "$EXEC_MEM_GB" --count "$COUNT" --seed "$SEED" >"$OUT/k8s.list.new" 2>>"$LOG" \
     && (( $(wc -l <"$OUT/k8s.list.new") > n_old )) && head -n "$n_old" "$OUT/k8s.list.new" | cmp -s - "$OUT/k8s.list"; then
    mv "$OUT/k8s.list.new" "$OUT/k8s.list"; rm -f "$OUT"/lists/*.list "$OUT/.thin_shapes"
    say "config list extended: $((n_old)) -> $(wc -l <"$OUT/k8s.list" | tr -d ' ') entries"
  else
    rm -f "$OUT/k8s.list.new"; say "config list not extended (other settings than before): the old list is kept"
  fi
  echo "$COUNT" >"$OUT/.list_count"
fi
for s in $SHAPES; do
  [[ -s "$OUT/lists/$s.list" ]] || grep -F ":$s|" "$OUT/k8s.list" >"$OUT/lists/$s.list"
  [[ -s "$OUT/lists/$s.list" ]] || fail "shape $s is not in $OUT/k8s.list (use the same --shapes as before, or a new --out)"
done
# New data configs run on SHAPES_PER_CONFIG shapes instead of all (more different data configs in the same time).
# Once per run folder; configs already started keep all shapes (thin_shapes.py).
SHAPES_PER_CONFIG=${SHAPES_PER_CONFIG:-3}
if [[ -z "$GIVEN_LIST" && ! -e "$OUT/.thin_shapes" ]] && (( $(wc -w <<<"$SHAPES") > SHAPES_PER_CONFIG )); then
  msg=$("$PYTHON" "$HERE/thin_shapes.py" "$OUT/k8s.list" "$OUT/lists" "$OUT/spark-k8s/.done_ids" "$SHAPES_PER_CONFIG") \
    || fail "thin_shapes.py failed"
  say "$msg"; echo "$SHAPES_PER_CONFIG" >"$OUT/.thin_shapes"
fi
EXEC_MEM_FILE="$OUT/.executor_memory_gb"
if [[ -s "$EXEC_MEM_FILE" && "$(cat "$EXEC_MEM_FILE")" != "$EXEC_MEM_GB" ]]; then
  say "executor heap kept at $(cat "$EXEC_MEM_FILE")g (the value this run started with), not ${EXEC_MEM_GB}g"
  EXEC_MEM_GB=$(cat "$EXEC_MEM_FILE")
fi
echo "$EXEC_MEM_GB" >"$EXEC_MEM_FILE"

# Once per run folder: collections that failed on the old 128 MB message limit (logged as timeouts) are tried again.
if [[ -s "$OUT/spark-k8s/run.log" && ! -e "$OUT/.rpc_retry" ]]; then
  say "retrying $(grep -c '^FAILED .*|collection|.*(timeout' "$OUT/spark-k8s/run.log") collection configs that failed on the 128 MB message limit"
  sed -i.bak '/^FAILED .*|collection|.*(timeout/s/^FAILED /OLD-FAILED /' "$OUT/spark-k8s/run.log" && rm -f "$OUT/spark-k8s/run.log.bak"
fi
touch "$OUT/.rpc_retry"

say "start: $HOURS h, chunks of $CHUNK configs per shape, $WARMUP warm-up + $REPS pairs per config"
START=$(date +%s)
DEADLINE=$(( START + $("$PYTHON" -c "print(int(float('$HOURS') * 3600))") ))
ROUND=$(cat "$OUT/.round" 2>/dev/null || echo 0)
read -r -a SHAPE_ARR <<<"$SHAPES"
while (( $(date +%s) < DEADLINE )); do
  ROUND=$((ROUND + 1)); echo "$ROUND" >"$OUT/.round"
  ran=0
  k_n=${#SHAPE_ARR[@]}
  for j in $(seq 0 $((k_n - 1))); do
    s=${SHAPE_ARR[$(( (j + ROUND - 1) % k_n ))]}     # the starting shape rotates every round
    left=$(( DEADLINE - $(date +%s) )); (( left > 0 )) || break
    chunk="$OUT/lists/$s.chunk"
    "$PYTHON" "$HERE/next_chunk.py" "$OUT/lists/$s.list" "$OUT/spark-k8s/.done_ids" "$OUT/spark-k8s/run.log" "$CHUNK" >"$chunk"
    [[ -s "$chunk" ]] || continue
    ran=1
    before=$( [[ -s "$OUT/spark-k8s/.done_ids" ]] && wc -l <"$OUT/spark-k8s/.done_ids" || echo 0 )
    run_chunk "$chunk" "$OUT/spark-k8s" "$("$PYTHON" -c "print(round($left / 3600, 4))")" k8s
    delete_pods
    after=$( [[ -s "$OUT/spark-k8s/.done_ids" ]] && wc -l <"$OUT/spark-k8s/.done_ids" || echo 0 )
    failed=$(grep -c "^FAILED " "$OUT/spark-k8s/run.log" 2>/dev/null); failed=${failed:-0}
    retry=$(grep -c "^RETRY " "$OUT/spark-k8s/run.log" 2>/dev/null); retry=${retry:-0}
    say "round $ROUND shape $s: +$((after - before)) configs (total $after done, $failed failed, $retry pod-start retries)"
  done
  (( ran )) || { say "all configs in the lists are done"; break; }
done
say "k8s phase ended after $(( ($(date +%s) - START) / 60 )) min"

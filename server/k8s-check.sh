#!/usr/bin/env bash
# Checks Kubernetes and Spark on it end to end, before anything else runs. ~10-15 min. Run it with the internet on
# (if the executor image or the Spark/Wayang files are missing, it runs ./prepare.sh first, which downloads them).
#
#   ./k8s-check.sh
#   ./k8s-check.sh --out /data/$USER/k8s-check      # where the test files go (default ../k8s-check)
#
#   1. cluster      kubectl reaches k3s, one Ready node, CPUs / memory it can give, pods allowed in the namespace
#   2. files        Java 17, Wayang, Spark jars, the executor image loaded in k3s (else ./prepare.sh --no-model)
#   3. plain pod    the executor image starts offline (no download), gets exactly the CPUs it asked for (cgroup
#                   limit), runs as your user, and writes to a host folder (how the pods see the inputs and the sink)
#   4. Spark        run-k8s.sh --check: Spark driver on this machine + 2 executor pods, a shuffle job, pod CPU and
#                   memory from the pods' cgroups, shuffle between pods counted as network bytes, CPU self-test,
#                   data validation
#   5. shapes       the same shuffle job on 1 pod and on 2 pods: 1 pod must send nothing over the network, 2 pods must,
#                   and the output must be identical
# Ends with "K8S + SPARK END TO END: PASSED" or "FAILED" and the step that failed. Log: OUT/k8s-check.log
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CM="$(cd "$HERE/.." && pwd)"
OUT="$CM/k8s-check"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --out) OUT="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^[^#]/p' "$0" | grep '^#' | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown option: $1"; exit 2 ;;
  esac
done
mkdir -p "$OUT" && OUT="$(cd "$OUT" && pwd)"
LOG="$OUT/k8s-check.log"; : >"$LOG"
exec > >(tee -a "$LOG") 2>&1
say()  { echo "[$(date '+%T')] $*"; }
ok()   { echo "  ok    $*"; }
FAILED=""
bad()  { echo "  FAIL  $*"; FAILED="${FAILED:-$STEP}"; }
stop() { echo; echo "K8S + SPARK END TO END: FAILED at step $STEP (log: $LOG)"; exit 1; }
# shellcheck source=env.sh
source "$HERE/env.sh"
KC="${KUBECTL:-kubectl}"
NS="${K8S_NAMESPACE:-wayang-prof}"
k() { ( unset http_proxy https_proxy HTTP_PROXY HTTPS_PROXY all_proxy ALL_PROXY; $KC "$@" ); }   # the cluster is local
[[ "$(uname -s)" == Linux ]] || { echo "needs Linux (the server)"; exit 1; }

# ---- 1. cluster ------------------------------------------------------------------------------------------------
STEP=1; say "1/5 cluster"
command -v "$KC" >/dev/null || { bad "kubectl not found"; stop; }
k get nodes >/dev/null 2>&1 || { bad "'kubectl get nodes' fails. k3s running? (sudo systemctl status k3s)  kubeconfig? (mkdir -p ~/.kube && sudo cp /etc/rancher/k3s/k3s.yaml ~/.kube/config && sudo chown \$(id -u):\$(id -g) ~/.kube/config)"; stop; }
nodes=$(k get nodes --no-headers | wc -l | tr -d ' '); ready=$(k get nodes --no-headers | awk '$2 == "Ready"' | wc -l | tr -d ' ')
(( nodes == 1 && ready == 1 )) && ok "1 node, Ready: $(k get nodes -o jsonpath='{.items[0].metadata.name} {.items[0].status.nodeInfo.kubeletVersion} {.items[0].status.nodeInfo.containerRuntimeVersion}')" \
  || { bad "$nodes nodes, $ready Ready (needs exactly one Ready node)"; stop; }
ok "allocatable: $(k get nodes -o jsonpath='{.items[0].status.allocatable.cpu}') CPUs, $(k get nodes -o jsonpath='{.items[0].status.allocatable.memory}') memory (machine: $(nproc) CPUs)"
NODE_IP=$(k get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}' | awk '{print $1}')
[[ -n "$NODE_IP" ]] && ok "node IP $NODE_IP (the Spark driver listens there)" || bad "no node InternalIP"
k get namespace "$NS" >/dev/null 2>&1 || k create namespace "$NS" >/dev/null || bad "cannot create namespace $NS"
k auth can-i create pods -n "$NS" >/dev/null 2>&1 && ok "may create pods in namespace $NS" || bad "may not create pods in $NS"
[[ -z "$FAILED" ]] || stop

# ---- 2. files: Java, Wayang, Spark jars, executor image -----------------------------------------------------------
STEP=2; say "2/5 Java, Wayang, Spark jars, executor image"
image_loaded() {
  local img; img=$(cat "$HERE/k8s/image.txt" 2>/dev/null); [[ -n "$img" ]] || return 1
  local short="${img#docker.io/library/}"
  k get nodes -o jsonpath='{.items[0].status.images[*].names}' | tr ' ,' '\n\n' | tr -d '[]"' \
    | sed 's#^docker.io/library/##' | grep -qxF "$short"
}
spark_ok() { [[ -n "${SPARK_JARS:-}" || -s "$CM/spark-profiler/build/spark-classpath.txt" ]]; }
if ! { env_ok && spark_ok && [[ -s "$HERE/k8s/image.txt" ]] && ls "$HERE"/k8s/driver-jars/spark-kubernetes_*.jar >/dev/null 2>&1 \
       && [[ -f "$CM/spark-profiler/build/wayangprof/SparkOperatorProfiler.class" ]]; }; then
  say "something is missing: running ./prepare.sh --no-model (needs the internet; may ask for the sudo password)"
  "$HERE/prepare.sh" --no-model || { bad "prepare.sh failed (see $CM/prepare.log)"; stop; }
  source "$HERE/env.sh"
fi
env_ok && ok "Java $JAVA_HOME, Wayang $WAYANG_HOME" || bad "Java / Wayang missing"
spark_ok && ok "Spark jars" || bad "Spark jars missing"
IMG=$(cat "$HERE/k8s/image.txt" 2>/dev/null)
# The node's image list is refreshed by Kubernetes with a delay: wait for it (step 3 then starts a pod from it).
listed=0
for _ in $(seq 1 12); do image_loaded && { listed=1; break; }; sleep 10; done
if [[ -z "$IMG" ]]; then bad "no executor image (k8s/image.txt): ./k8s/build-image.sh"
elif (( listed )); then ok "executor image $IMG is loaded in k3s"
else echo "  note  $IMG not in the node's image list yet (it is refreshed with a delay); step 3 starts a pod from it"; fi
[[ -z "$FAILED" ]] || stop

# ---- 3. a plain pod: image offline, CPU limit, user, host folder -------------------------------------------------
STEP=3; say "3/5 plain pod with the executor image (2 CPUs, your user, a host folder)"
HP="$OUT/hostpath"; rm -rf "$HP"; mkdir -p "$HP"
POD=wayangprof-podcheck
k delete pod "$POD" -n "$NS" --ignore-not-found --wait=true >/dev/null 2>&1
cat >"$OUT/pod.yaml" <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $POD, labels: {app: wayangprof}}
spec:
  restartPolicy: Never
  securityContext: {runAsUser: $(id -u), runAsGroup: $(id -g)}
  containers:
    - name: c
      image: $IMG
      imagePullPolicy: Never
      command: ["/bin/bash", "-c"]
      args:
        - |
          {
          echo "uid=\$(id -u)"
          if [ -f /sys/fs/cgroup/cpu.max ]; then echo "cpu.max=\$(cat /sys/fs/cgroup/cpu.max)";
          else echo "cpu.max=\$(cat /sys/fs/cgroup/cpu/cpu.cfs_quota_us) \$(cat /sys/fs/cgroup/cpu/cpu.cfs_period_us)"; fi
          echo "java=\$(java -version 2>&1 | head -1)"
          echo "spark_jars=\$(ls /opt/spark/jars | wc -l)"
          } >$HP/pod-out.txt 2>&1
          echo hello >$HP/from-pod.txt
      resources:
        requests: {cpu: "2", memory: 512Mi}
        limits: {cpu: "2", memory: 512Mi}
      volumeMounts: [{name: hp, mountPath: $HP}]
  volumes: [{name: hp, hostPath: {path: $HP}}]
EOF
k apply -n "$NS" -f "$OUT/pod.yaml" >/dev/null || { bad "could not create the pod"; stop; }
phase=""
for _ in $(seq 1 90); do
  phase=$(k get pod "$POD" -n "$NS" -o jsonpath='{.status.phase}' 2>/dev/null)
  [[ "$phase" == Succeeded || "$phase" == Failed ]] && break
  sleep 2
done
# The pod's output comes through the host folder, not kubectl logs (that goes API server -> kubelet, which a proxy
# set for k3s itself can break; the collection never needs it).
plog=$(cat "$HP/pod-out.txt" 2>/dev/null); echo "$plog" | sed 's/^/        pod: /'
if [[ "$phase" != Succeeded ]]; then
  bad "pod ended as '${phase:-not started}'"
  k describe pod "$POD" -n "$NS" | sed -n '/Events:/,$p' | tail -8 | sed 's/^/        /'
  echo "        (ErrImageNeverPull = the image is not in k3s: ./k8s/build-image.sh)"
  stop
fi
ok "the image started without any download (imagePullPolicy Never)"
grep -q "uid=$(id -u)" <<<"$plog" && ok "runs as your user ($(id -u))" || bad "pod did not run as uid $(id -u)"
grep -qE "cpu.max=200000 100000" <<<"$plog" && ok "CPU limit 2 enforced by the pod's cgroup" || bad "CPU limit not 2 CPUs in the cgroup ($(grep cpu.max <<<"$plog"))"
grep -q "java=.*\"17" <<<"$plog" && ok "Java 17 in the image" || bad "image Java is not 17"
[[ "$(cat "$HP/from-pod.txt" 2>/dev/null)" == hello && "$(stat -c %u "$HP/from-pod.txt")" == "$(id -u)" ]] \
  && ok "pod wrote to the host folder, file owned by you" || bad "pod could not write to the host folder $HP"
k delete pod "$POD" -n "$NS" --wait=false >/dev/null 2>&1
[[ -z "$FAILED" ]] || stop

# ---- 4. Spark on Kubernetes: run-k8s.sh --check -----------------------------------------------------------------
STEP=4; say "4/5 Spark on Kubernetes (run-k8s.sh --check, ~5 min)"
if "$HERE/run-k8s.sh" --check --out "$OUT/spark" >"$OUT/spark.txt" 2>&1; then
  grep -E "^  (ok|FAIL)|K8S CHECK|DATA OK|DATA HAS" "$OUT/spark.txt"
  ok "Spark driver + executor pods, shuffle, pod cgroups, self-test, validation"
else
  echo "        ---- last lines of run-k8s.sh:"; tail -25 "$OUT/spark.txt" | sed 's/^/        /'
  for f in "$OUT"/spark/check/spark/run.log "$OUT"/spark/check/selftest/run.log; do
    [[ -s "$f" ]] && { echo "        ---- error in $f:"; grep -vE '^\s*at |^\s*\.\.\. [0-9]+ more' "$f" | grep -iE 'exception|error|caused by|FAILED' | tail -12 | sed 's/^/        /'; }
  done
  for f in "$OUT"/spark/check/*-runner.log; do
    [[ -s "$f" ]] && { echo "        ---- last lines of $f:"; grep -vE '^\s*at ' "$f" | tail -25 | sed 's/^/        /'; }
  done
  echo "        ---- pods:"; k get pods -n "$NS" 2>&1 | tail -6 | sed 's/^/        /'
  echo "        ---- events:"; k get events -n "$NS" --sort-by=.lastTimestamp 2>&1 | tail -8 | sed 's/^/        /'
  bad "run-k8s.sh --check failed (full output: $OUT/spark.txt; pods: kubectl get pods -n $NS; events: kubectl get events -n $NS)"
  stop
fi

# ---- 5. 1 pod vs 2 pods: network bytes and output ---------------------------------------------------------------
STEP=5; say "5/5 the same shuffle job on 1 pod and on 2 pods (~3 min)"
rm -rf "$OUT/shapes"; mkdir -p "$OUT/shapes"
printf '%s\n' "2g:G1:1x2|reduceby|text|300000|0|5000|0.5|8" "2g:G1:2x2|reduceby|text|300000|0|5000|0.5|8" >"$OUT/shapes.list"
"$HERE/run-k8s.sh" --list "$OUT/shapes.list" --hours 0.3 --chunk 1 --warmup 1 --reps 2 --max-reps 2 \
  --executor-memory-gb 1 --out "$OUT/shapes" >"$OUT/shapes.txt" 2>&1
raw="$OUT/shapes/spark-k8s/raw.csv"
if [[ ! -s "$raw" ]]; then
  tail -20 "$OUT/shapes.txt"; bad "no data from the 1-pod / 2-pod runs (see $OUT/shapes.txt, $OUT/shapes/spark-k8s/run.log)"; stop
fi
"$PYTHON" - "$raw" <<'PY' || FAILED=5
import csv, sys
rows = [r for r in csv.DictReader(open(sys.argv[1])) if r["plan"] == "operator"]
f = lambda r, k: float(r.get(k) or 0)
by = {}
for r in rows:
    by.setdefault(r["executors"], []).append(r)
good = True
def check(cond, text):
    global good
    good &= bool(cond)
    print(f"  {'ok  ' if cond else 'FAIL'}  {text}")
check(set(by) == {"1", "2"}, f"ran on 1 pod and on 2 pods (got {sorted(by)})")
if set(by) == {"1", "2"}:
    one, two = by["1"], by["2"]
    check(all(f(r, "executors_used") == 1 for r in one) and all(f(r, "executors_used") == 2 for r in two),
          "every pod ran tasks")
    check(all(f(r, "shuffle_read_remote_bytes") == 0 for r in one),
          f"1 pod: no network bytes ({[int(f(r, 'shuffle_read_remote_bytes')) for r in one]})")
    check(all(f(r, "shuffle_read_remote_bytes") > 0 for r in two),
          f"2 pods: shuffle between pods counted as network ({[int(f(r, 'shuffle_read_remote_bytes')) for r in two]} bytes)")
    outs = {r["out_rows"] for r in one + two}
    check(len(outs) == 1, f"same output on both ({sorted(outs)} rows)")
    check(all(f(r, "executors_cgroup_cpu_ns") > 0 for r in one + two), "pod CPU read from the cgroups on both")
sys.exit(0 if good else 1)
PY
[[ -z "$FAILED" ]] || stop
rm -rf "$OUT/spark/check/data" "$OUT/shapes/data" "$HP"

echo
echo "K8S + SPARK END TO END: PASSED (log: $LOG)"
echo "next: ./start.sh --until \"YYYY-MM-DD HH:MM\" --out /data/\$USER/collect"

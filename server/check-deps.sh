#!/usr/bin/env bash
# Checks, offline, that everything the collection needs is on this machine (after ./prepare.sh), so the internet
# can be disconnected. start.sh runs it; it can also run alone:
#
#   ./check-deps.sh              # all checks
#   ./check-deps.sh --no-k8s     # without the Kubernetes checks
#   ./check-deps.sh --out DIR    # the collection folder (free disk is checked there; default ../collect)
#
# FAIL = the collection would break (fix it first); WARN = it runs, with less data or a caveat.
# Ends with "DEPENDENCIES OK" (exit 0) or "DEPENDENCIES MISSING" (exit 1).
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CM="$(cd "$HERE/.." && pwd)"
K8S=1
OUT="$CM/collect"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --no-k8s) K8S=0; shift ;;
    --out) OUT="$2"; shift 2 ;;
    -h|--help) sed -n '2,/^[^#]/p' "$0" | grep '^#' | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown option: $1"; exit 2 ;;
  esac
done
# shellcheck source=env.sh
source "$HERE/env.sh"
FAILS=0; WARNS=0
ok()   { printf '  ok    %s\n' "$*"; }
bad()  { printf '  FAIL  %s\n' "$*"; FAILS=$((FAILS + 1)); }
warn() { printf '  WARN  %s\n' "$*"; WARNS=$((WARNS + 1)); }
mtime() { stat -c %Y "$1" 2>/dev/null || stat -f %m "$1"; }

echo "== system"
[[ "$(uname -s)" == Linux ]] && ok "Linux ($(uname -r))" || bad "not Linux: the collection reads /proc, cgroups and taskset"
(( BASH_VERSINFO[0] >= 4 )) && ok "bash $BASH_VERSION" || bad "bash $BASH_VERSION: needs 4 or newer"
_m=0
for c in awk perl tar gzip stat nproc pgrep flock setsid nohup sed grep cut sort xargs date df; do
  command -v "$c" >/dev/null || { bad "command '$c' not found"; _m=1; }
done
(( _m )) || ok "shell tools (awk perl tar gzip stat nproc pgrep flock setsid nohup ...)"
command -v taskset >/dev/null && ok "taskset (lanes pinned to their own CPUs)" \
  || bad "taskset not found (package util-linux): the lanes would share CPUs"
CPUS=$(nproc 2>/dev/null || echo 0); MEM=$(awk '/MemTotal/ {printf "%d", $2 / 1048576}' /proc/meminfo 2>/dev/null)
ok "$CPUS CPUs, ${MEM:-?} GB memory"
l1=$(cut -d" " -f1 /proc/loadavg 2>/dev/null || echo 0)
awk -v l="$l1" -v c="$CPUS" 'BEGIN { exit !(l > 2) }' \
  && warn "load average $l1 now: other users are busy (the os_* columns record it per run; calibration measures lanes vs alone)" \
  || ok "load average $l1"

echo "== disk"
mkdir -p "$OUT" 2>/dev/null
free_gb=$(df -Pk "$OUT" 2>/dev/null | awk 'NR == 2 {printf "%d", $4 / 1048576}')
if [[ -z "$free_gb" ]]; then bad "cannot read the free space of $OUT"
elif (( free_gb < 10 )); then bad "$free_gb GB free where the data goes ($OUT): need >= 10 GB (use --out /data/\$USER/collect)"
elif (( free_gb < 40 )); then warn "$free_gb GB free where the data goes ($OUT); a multi-day run with zips every 9 h may need ~20-40 GB"
else ok "$free_gb GB free in $OUT"; fi
tmp_gb=$(df -Pk "${TMPDIR:-/tmp}" 2>/dev/null | awk 'NR == 2 {printf "%d", $4 / 1048576}')
[[ -n "$tmp_gb" ]] && (( tmp_gb < 2 )) && warn "only $tmp_gb GB free in ${TMPDIR:-/tmp} (the JVMs write small temp files there)"

echo "== Java"
if [[ -n "${JAVA_HOME:-}" && -x "$JAVA_HOME/bin/java" && -x "$JAVA_HOME/bin/javac" ]]; then
  v=$(java_major "$JAVA_HOME/bin/java")
  (( v == 17 )) && ok "Java $v: $JAVA_HOME" || warn "Java $v at $JAVA_HOME (profiled and tested with 17)"
else bad "no Java 17 JDK (java + javac): ./prepare.sh"; fi

echo "== Wayang"
if [[ -n "${WAYANG_HOME:-}" ]]; then
  for m in core basic java spark; do
    ls "$WAYANG_HOME"/jars/wayang-$m-*.jar >/dev/null 2>&1 || bad "wayang-$m jar missing in $WAYANG_HOME/jars"
  done
  ls "$WAYANG_HOME"/libs/asm-*.jar >/dev/null 2>&1 || bad "ASM missing in $WAYANG_HOME/libs (the static UDF analysis needs it)"
  ok "Wayang: $WAYANG_HOME"
  src="$(cd "$WAYANG_HOME/../../../.." 2>/dev/null && pwd)"
  if [[ -d "$src/.git" ]]; then
    c=$(git -C "$src" log -1 --format=%ct 2>/dev/null || echo 0)
    (( c <= $(mtime "$WAYANG_HOME/jars") )) && ok "built after the last commit of $src ($(git -C "$src" rev-parse --abbrev-ref HEAD 2>/dev/null) $(git -C "$src" log -1 --format=%h 2>/dev/null))" \
      || bad "the Wayang build is older than the source's last commit: ./prepare.sh rebuilds it"
  fi
else bad "Wayang not found: ./prepare.sh"; fi

echo "== Spark jars (all local: Spark local mode and the Kubernetes driver)"
cpf="$CM/spark-profiler/build/spark-classpath.txt"
if [[ -n "${SPARK_JARS:-}" ]]; then
  ls ${SPARK_JARS%/\*}/spark-core_2.12-3.5.*.jar >/dev/null 2>&1 && ok "Spark jars: $SPARK_JARS" || bad "no spark-core 3.5 in $SPARK_JARS"
elif [[ -s "$cpf" ]]; then
  n=0; miss=0; first=""
  while IFS= read -r j; do
    [[ -n "$j" ]] || continue; n=$((n + 1))
    [[ -e "$j" ]] || { miss=$((miss + 1)); [[ -n "$first" ]] || first="$j"; }
  done < <(tr ':' '\n' <"$cpf")
  if (( miss )); then bad "$miss of $n Spark jars in spark-classpath.txt are not on disk (e.g. $first): ./prepare.sh with internet"
  else ok "$n Spark jars from Maven (~/.m2), all on disk"; fi
  grep -q "spark-core_2.12-3.5" "$cpf" || bad "spark-core 3.5 not in spark-classpath.txt"
else bad "no Spark jars: ./prepare.sh"; fi

echo "== profilers (compiled)"
for p in java spark; do
  P="$(tr '[:lower:]' '[:upper:]' <<<"${p:0:1}")${p:1}"
  cls="$CM/$p-profiler/build/wayangprof/${P}OperatorProfiler.class"
  srcf="$CM/$p-profiler/src/wayangprof/${P}OperatorProfiler.java"
  if [[ ! -f "$cls" ]]; then bad "$p profiler not compiled: ./prepare.sh"
  elif (( $(mtime "$srcf") > $(mtime "$cls") )); then warn "$p profiler source is newer than its classes (run-profiling.sh recompiles it; fine offline)"
  else ok "$p profiler compiled"; fi
  ls "$CM/$p-profiler/build/org/apache/wayang/core/optimizer/costs/learned/UdfStaticAnalysis"*.class >/dev/null 2>&1 \
    || bad "$p profiler: static UDF analysis not compiled (./prepare.sh)"
done

echo "== Python"
if command -v "$PYTHON" >/dev/null; then
  "$PYTHON" -c 'import sys; sys.exit(sys.version_info < (3, 8))' && ok "$("$PYTHON" --version 2>&1)" || bad "$("$PYTHON" --version 2>&1): needs 3.8+"
  "$PYTHON" -c 'import argparse, csv, glob, io, json, math, os, random, statistics, subprocess, sys, zipfile, collections' 2>/dev/null \
    && ok "Python modules for the scripts (standard library only)" || bad "Python standard modules missing"
else bad "python3 not found"; fi
if [[ -x "$CM/.deps/venv/bin/python" ]] && "$CM/.deps/venv/bin/python" -c "import torch, numpy" 2>/dev/null; then
  ok "model packages (numpy, torch) in .deps/venv"
else warn "no numpy/torch in .deps/venv: only needed to train on this server (./prepare.sh without --no-model)"; fi

echo "== energy"
[[ -r /sys/class/powercap/intel-rapl:0/energy_uj ]] && ok "RAPL energy counter readable" \
  || warn "RAPL not readable: no energy column (sudo chmod a+r /sys/class/powercap/intel-rapl:*/energy_uj; optional)"

if (( K8S )); then
  echo "== Kubernetes"
  kc="${KUBECTL:-kubectl}"
  unset http_proxy https_proxy HTTP_PROXY HTTPS_PROXY all_proxy ALL_PROXY
  if ! command -v "$kc" >/dev/null; then bad "kubectl not found (or --no-k8s)"
  elif ! $kc get nodes >/dev/null 2>&1; then bad "'$kc get nodes' fails: k3s not running or ~/.kube/config missing (or --no-k8s)"
  else
    nodes=$($kc get nodes --no-headers 2>/dev/null | wc -l | tr -d ' ')
    ready=$($kc get nodes --no-headers 2>/dev/null | awk '$2 == "Ready"' | wc -l | tr -d ' ')
    (( nodes == 1 && ready == 1 )) && ok "1 node, Ready ($($kc get nodes -o jsonpath='{.items[0].status.nodeInfo.kubeletVersion}'))" \
      || bad "$nodes nodes, $ready Ready: run-k8s.sh needs exactly one Ready node"
    img=$(cat "$HERE/k8s/image.txt" 2>/dev/null)
    if [[ -z "$img" ]]; then bad "no executor image (k8s/image.txt): ./prepare.sh (builds and loads it)"
    elif $kc get nodes -o jsonpath='{.items[0].status.images[*].names}' 2>/dev/null | tr ' ' '\n' | tr -d '[]"' | tr ',' '\n' | grep -q "${img#localhost/}\$"; then
      ok "executor image $img is loaded in the cluster (no registry or internet needed)"
    else warn "executor image $img not in the node's image list (refreshed with a delay; ./k8s-check.sh step 3 tests it for real)"; fi
    ls "$HERE"/k8s/driver-jars/spark-kubernetes_*.jar >/dev/null 2>&1 && ok "driver's Kubernetes jars (k8s/driver-jars)" \
      || bad "k8s/driver-jars missing: ./prepare.sh"
    ns="${K8S_NAMESPACE:-wayang-prof}"
    if $kc get namespace "$ns" >/dev/null 2>&1 || $kc auth can-i create namespaces >/dev/null 2>&1; then
      $kc auth can-i create pods -n "$ns" >/dev/null 2>&1 && ok "may create pods in namespace $ns" || bad "this kubeconfig may not create pods in $ns"
    else bad "namespace $ns missing and this kubeconfig may not create it"; fi
    ip=$($kc get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}' 2>/dev/null | awk '{print $1}')
    [[ -n "$ip" ]] && ok "node IP $ip (the Spark driver listens there: keep this network interface up when going offline)"
  fi
fi

echo "== running after logout"
if command -v loginctl >/dev/null; then
  kup=$(loginctl show-user "$USER" -p KillUserProcesses --value 2>/dev/null)
  [[ -z "$kup" ]] && kup=$(grep -E '^\s*KillUserProcesses\s*=' /etc/systemd/logind.conf /etc/systemd/logind.conf.d/*.conf 2>/dev/null | tail -1 | cut -d= -f2 | tr -d ' ')
  linger=$(loginctl show-user "$USER" -p Linger --value 2>/dev/null)
  if [[ "$kup" == yes && "$linger" != yes ]]; then
    bad "systemd kills your processes at logout (KillUserProcesses=yes): sudo loginctl enable-linger $USER"
  else ok "processes survive logout (KillUserProcesses=${kup:-no}, linger=${linger:-no})"; fi
else ok "no systemd-logind: detached processes survive logout"; fi

echo
if (( FAILS )); then echo "DEPENDENCIES MISSING: $FAILS failed, $WARNS warnings"; exit 1; fi
echo "DEPENDENCIES OK ($WARNS warnings): everything is local, the internet can be disconnected"

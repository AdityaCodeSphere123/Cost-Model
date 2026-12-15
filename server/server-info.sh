#!/usr/bin/env bash
# Records every detail of this server that the paper needs (hardware, OS, Kubernetes, software versions, the
# collection settings), measures the speeds behind Wayang's cost settings, and writes them to
# server/wayang-server.properties, which collect.sh then gives Wayang (so its estimates use this machine's numbers).
# Linux, no sudo. Run it before start.sh, while nothing else of ours is running.
#
#   ./server-info.sh                   ~5 min  -> ~/server-info/server-info.txt (+ .tar.gz with the raw files)
#   ./server-info.sh --interference    + ~2 h, in the background: are measurements the same when 14 Java jobs run
#                                      side by side as when one runs alone? (16 configs alone, then the same 16
#                                      with 14 lanes busy)
#                                      -> ~/server-info/interference.txt
#
# Send back ~/server-info/server-info.txt (and interference.txt). No passwords or keys are recorded.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CM="$(cd "$HERE/.." && pwd)"
[[ "${1:-}" == -h || "${1:-}" == --help ]] && { sed -n '2,/^[^#]/p' "$0" | grep '^#' | sed 's/^# \{0,1\}//'; exit 0; }
INTERF=0; [[ "${1:-}" == --interference ]] && INTERF=1
[[ "$(uname -s)" == Linux ]] || { echo "Linux only"; exit 1; }
if (( INTERF )) && [[ -z "${SERVER_INFO_DETACHED:-}" ]]; then   # hours long: detach, so closing ssh does not stop it
  SERVER_INFO_DETACHED=1 setsid nohup "$0" --interference >"$HOME/server-info.log" 2>&1 </dev/null &
  echo "running in the background (closing ssh is fine): tail -f ~/server-info.log"
  exit 0
fi
for p in $(pgrep -f "collect.sh start|run-k8s.sh|run-server.sh" 2>/dev/null); do
  echo "A profiling run is active: stop it first (./collect.sh stop --out DIR, or kill PID):"; ps -o pid=,etime=,args= -p "$p" | cut -c1-200; exit 1
done
# shellcheck source=env.sh
source "$HERE/env.sh"
OUT="$HOME/server-info"
mkdir -p "$OUT/raw"
R="$OUT/raw"
TXT="$OUT/server-info.txt"
JAVA="${JAVA_HOME:+$JAVA_HOME/bin/}java"
KC="${KUBECTL:-kubectl}"
sec() { echo; echo "==================== $* ===================="; }
run() {  # run <title> <command...>: output to the report (and errors, so missing tools show)
  echo "---- $1"; shift
  timeout 60 "$@" 2>&1 | sed 's/^/  /'
}
sysf() { local v; v=$(cat "$1" 2>/dev/null) && echo "  $1 = $v" || echo "  $1 = (not readable)"; }

{
echo "server-info.sh  $(date '+%F %T %Z')"

sec "MACHINE AND OS"
run "hostname" hostname
run "os" cat /etc/os-release
run "kernel" uname -a
run "kernel command line (isolcpus, mitigations, ...)" cat /proc/cmdline
run "uptime / load" uptime
echo "---- logged-in sessions: $(who | wc -l) ($(who | awk '{print $1}' | sort -u | wc -l) users)"
run "virtualization" bash -c 'systemd-detect-virt 2>/dev/null || echo unknown'
run "vendor / model" bash -c 'for f in sys_vendor product_name product_version bios_version bios_date; do printf "%s: %s\n" $f "$(cat /sys/class/dmi/id/$f 2>/dev/null)"; done'

sec "CPU"
run "lscpu" lscpu
run "per CPU (core, socket, NUMA node, max MHz)" lscpu -e
run "NUMA" bash -c 'command -v numactl >/dev/null && numactl -H || ls -d /sys/devices/system/node/node*'
run "caches" bash -c 'for c in /sys/devices/system/cpu/cpu0/cache/index*; do echo "L$(cat $c/level) $(cat $c/type): $(cat $c/size), shared by CPUs $(cat $c/shared_cpu_list)"; done'
echo "---- frequency scaling"
sysf /sys/devices/system/cpu/cpu0/cpufreq/scaling_driver
sysf /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor
echo "  governors of all CPUs: $(cat /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor 2>/dev/null | sort | uniq -c | tr -s ' ' | tr '\n' ';')"
sysf /sys/devices/system/cpu/cpu0/cpufreq/cpuinfo_min_freq
sysf /sys/devices/system/cpu/cpu0/cpufreq/cpuinfo_max_freq
sysf /sys/devices/system/cpu/cpu0/cpufreq/energy_performance_preference
sysf /sys/devices/system/cpu/intel_pstate/no_turbo
sysf /sys/devices/system/cpu/intel_pstate/status
sysf /sys/devices/system/cpu/cpufreq/boost
sysf /sys/devices/system/cpu/smt/active
run "CPU vulnerabilities / mitigations" grep -r . /sys/devices/system/cpu/vulnerabilities/
echo "---- energy counters (RAPL)"
for d in /sys/class/powercap/intel-rapl:*; do
  [[ -e "$d/name" ]] || continue
  echo "  $d $(cat "$d/name"): energy_uj $( [[ -r $d/energy_uj ]] && echo readable || echo NOT readable)"
done

sec "MEMORY"
run "free" free -g
run "meminfo" head -20 /proc/meminfo
run "memory blocks" bash -c 'command -v lsmem >/dev/null && lsmem --summary || echo "lsmem not found"'
echo "---- memory settings"
sysf /sys/kernel/mm/transparent_hugepage/enabled
sysf /sys/kernel/mm/transparent_hugepage/defrag
sysf /proc/sys/vm/swappiness
sysf /proc/sys/vm/overcommit_memory
sysf /proc/sys/kernel/numa_balancing
run "swap" swapon --show

sec "DISKS"
run "home folder file system" df -hT "$HOME"
run "temp folder file system" df -hT /tmp
run "block devices (ROTA 0 = SSD)" lsblk -o NAME,SIZE,ROTA,TYPE,TRAN,MODEL,FSTYPE,MOUNTPOINT
run "I/O scheduler" bash -c 'for f in /sys/block/*/queue/scheduler; do echo "$f: $(cat $f)"; done'

sec "NETWORK"
run "interfaces" ip -br addr
run "links" ip -br link

sec "CGROUPS"
run "cgroup file system" stat -fc %T /sys/fs/cgroup
sysf /sys/fs/cgroup/cgroup.controllers
run "this shell's cgroup" cat /proc/self/cgroup

sec "KUBERNETES"
run "k3s version" bash -c 'command -v k3s >/dev/null && k3s --version || echo "k3s not on PATH"'
run "kubectl version" "$KC" version
run "nodes" "$KC" get nodes -o wide
run "node: capacity, allocatable, conditions, info" bash -c "$KC describe node | sed -n '/^Labels/,/^Events/p'"
run "node annotations (flannel backend, pod CIDR)" "$KC" get nodes -o jsonpath='{range .items[*]}{.spec.podCIDR}{"  "}{.metadata.annotations}{"\n"}{end}'
run "kubelet config (CPU manager policy, reserved CPUs)" bash -c "node=\$($KC get nodes -o jsonpath='{.items[0].metadata.name}'); $KC get --raw /api/v1/nodes/\$node/proxy/configz 2>&1 | head -c 6000; echo"
run "k3s config" bash -c 'cat /etc/rancher/k3s/config.yaml 2>&1 | grep -vi "token"'
run "k3s service environment (proxy)" bash -c 'cat /etc/systemd/system/k3s.service.env 2>&1 | sed -E "s#(://)[^@/]*@#\1***@#"'
run "container runtime" "$KC" get nodes -o jsonpath='{.items[0].status.nodeInfo}'
run "images on the node" bash -c "$KC get nodes -o jsonpath='{range .items[0].status.images[*]}{.names}{\"  \"}{.sizeBytes}{\"\n\"}{end}' | grep -i wayang"
run "our namespace" "$KC" get all -n "${K8S_NAMESPACE:-wayang-prof}"
run "podman" bash -c 'command -v podman >/dev/null && podman --version || echo "podman not found"'

sec "SOFTWARE"
run "java" "$JAVA" -version
run "java home" echo "${JAVA_HOME:-MISSING}"
run "JVM default heap and GC" bash -c "\"$JAVA\" -XX:+PrintFlagsFinal -version 2>/dev/null | grep -E ' (MaxHeapSize|UseG1GC|UseParallelGC|ParallelGCThreads|ConcGCThreads|ActiveProcessorCount) '"
run "python" "$PYTHON" --version
run "wayang build" echo "${WAYANG_HOME:-MISSING}"
run "wayang jars" bash -c "ls \"$WAYANG_HOME\"/jars | grep -E '^wayang-(core|basic|java|spark)'"
run "wayang source: branch and commit" bash -c "git -C \"${WAYANG_SRC:-$HOME/wayang}\" log -1 --format='%H %ad %s' --date=iso && git -C \"${WAYANG_SRC:-$HOME/wayang}\" rev-parse --abbrev-ref HEAD && git -C \"${WAYANG_SRC:-$HOME/wayang}\" status --short | head -20"
run "Cost-Model: commit" bash -c "git -C \"$CM\" log -1 --format='%H %ad %s' --date=iso && git -C \"$CM\" status --short | head -20"
run "spark (driver jars)" bash -c "ls \"$HERE\"/k8s/driver-jars 2>/dev/null | grep -E '^spark-(core|kubernetes)' || echo '${SPARK_JARS:-}'"
run "executor image" cat "$HERE/k8s/image.txt"
run "Dockerfile base" grep -E '^(ARG|FROM)' "$HERE/k8s/Dockerfile"

sec "COLLECTION SETTINGS (as start.sh would run them)"
run "plan: one job at a time" "$HERE/collect.sh" plan --plan "java=1x2"
run "plan: 14 Java lanes side by side" "$HERE/collect.sh" plan --plan "java=14x2"
run "profiler defaults (warm-up, pairs, timeouts)" bash -c "grep -nE '^(WARMUP|REPS|MAX_REPS|CHUNK|RESERVE|DRIVER_HEAP|EXECUTOR_WAIT|COUNT)=' \"$HERE/run-k8s.sh\"; grep -nE '^[A-Z_]+=\\\$\\{[A-Z_]+:-[0-9]' \"$HERE/collect.sh\" | head -20"
run "Spark settings on Kubernetes (run-k8s.sh)" bash -c "grep -n -- '-Dspark\\.' \"$HERE/run-k8s.sh\" | sed 's/^ *//'"
run "Spark settings set by the profiler (SparkOperatorProfiler.java)" bash -c "grep -n '\"spark\\.[a-zA-Z.]*\"' \"$CM/spark-profiler/src/wayangprof/SparkOperatorProfiler.java\" | sed 's/^ *//' | cut -c1-220"
run "one measured Kubernetes row from k8s-check (every column the collection records)" bash -c "f=\$(find \"$CM\"/k8s-check -name raw.csv -size +0 -path '*spark*' 2>/dev/null | xargs -r ls -t 2>/dev/null | head -1); [[ -n \$f ]] && \"$PYTHON\" -c 'import csv,sys; r=list(csv.DictReader(open(sys.argv[1]))); [print(f\"{k} = {v}\") for k,v in r[-1].items()]' \$f || echo 'no k8s-check run found'"
run "executor pod template (last k8s run)" bash -c "f=\$(ls -t \"$CM\"/k8s-check/spark/executor.yaml \"$HOME\"/collect*/lanes/k8s/executor.yaml 2>/dev/null | head -1); [[ -n \$f ]] && { echo \$f; cat \$f; } || echo 'none yet'"
run "Wayang cost settings: Wayang's defaults" bash -c "for j in \"$WAYANG_HOME\"/jars/wayang-java-*.jar \"$WAYANG_HOME\"/jars/wayang-spark_*.jar \"$WAYANG_HOME\"/jars/wayang-spark-*.jar; do [[ -f \$j ]] && unzip -p \"\$j\" 'wayang-*-defaults.properties' 2>/dev/null | grep -E 'cpu.mhz|cores|machines|ms-per-mb|costs.per-ms'; done | sort -u"

sec "OTHER LOAD ON THE MACHINE (shared server)"
run "top CPU users (no user names)" bash -c 'ps -eo pcpu,pmem,etime,comm --sort=-pcpu | head -15'
run "memory in use" free -g
run "load over 10 s" bash -c 'vmstat 1 10'
} >"$TXT" 2>&1
echo "system details: $TXT"

echo "measuring the speeds for Wayang's cost settings (~2 min; briefly loads all CPUs)..."
{
  sec "WAYANG COST SETTINGS MEASURED ON THIS MACHINE (measure-wayang-params.sh)"
  "$HERE/measure-wayang-params.sh" "$HOME" "$HERE/wayang-server.properties" 2>&1
} | tee -a "$TXT"

if (( INTERF )); then
  I="$HOME/interference-test"
  echo
  N=16
  echo "interference test: $N Java configs alone, then the same $N with 14 lanes busy (~2 h, log: $I/collect.log)"
  rm -rf "$I"
  CALIB_N=$N "$HERE/collect.sh" start --out "$I" --plan "java=14x2" --no-k8s --hours 4 >"$OUT/raw/interference.out" 2>&1 &
  CPID=$!
  # Stop as soon as lane java-1 has measured the calibration configs again under load (its list starts with them).
  while kill -0 "$CPID" 2>/dev/null; do
    sleep 60
    alone=$(wc -l <"$I/calibration/java/.done_ids" 2>/dev/null || echo 0)
    loaded=$(wc -l <"$I/lanes/java-1/.done_ids" 2>/dev/null || echo 0)
    echo "[$(date '+%T')] alone $alone/$N, with 14 lanes $loaded/$N"
    if (( alone >= N && loaded >= N )); then
      "$HERE/collect.sh" stop --out "$I" >/dev/null 2>&1
      "$HERE/collect.sh" merge --out "$I" >>"$OUT/raw/interference.out" 2>&1
      break
    fi
  done
  wait "$CPID" 2>/dev/null
  {
    echo "interference test $(date '+%F %T'): $I"
    cat "$I/data/calibration.txt" 2>/dev/null || echo "no calibration report (see $I/collect.log)"
  } >"$OUT/interference.txt"
  cp "$I/data/calibration.csv" "$OUT/raw/" 2>/dev/null
  cat "$OUT/interference.txt"
fi

cp "$HERE/wayang-server.properties" "$R/" 2>/dev/null
tar -czf "$OUT.tar.gz" -C "$(dirname "$OUT")" "$(basename "$OUT")"
echo
echo "DONE. Send back: $TXT$( ((INTERF)) && echo " and $OUT/interference.txt")   (all of it: $OUT.tar.gz)"
echo "Wayang settings for the collection: $HERE/wayang-server.properties (collect.sh uses it automatically)"

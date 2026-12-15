#!/usr/bin/env bash
# Measures the machine numbers that Wayang's cost settings stand for, and prints a wayang.properties block for this
# machine. Linux only. About 2 minutes. Needs no sudo. (server-info.sh runs it and saves the result.)
#
#   ./measure-wayang-params.sh [DATA_DIR] [PROPS_OUT]
#     DATA_DIR   where the input files live (default: $HOME), for the disk speed
#     PROPS_OUT  also write the block to this file (collect.sh uses server/wayang-server.properties if it exists)
#
# Wayang turns its CPU-cycle and byte estimates into time like this:
#   ms = cycles / (cores * mhz * 1000) + disk_MB * hdfs.ms-per-mb + net_MB * network.ms-per-mb
# so mhz should be the clock the cores really run at during a measurement, and ms-per-mb the real read speed of
# where the input lives. The collection runs one job at a time: a Java job keeps 1 core busy, a Kubernetes shape up to
# 16 executor CPUs + the driver, so: java mhz = clock with 1 core busy, spark mhz = clock with half the cores busy.
set -u
DIR="${1:-$HOME}"
PROPS_OUT="${2:-}"
T="$DIR/.wp-measure"
mkdir -p "$T" || { echo "cannot write to $DIR"; exit 1; }
NCPU=$(nproc)
PHYS=$(lscpu -p=CORE 2>/dev/null | grep -v '^#' | sort -u | wc -l)

avg_mhz() {  # average "cpu MHz" over all CPUs from /proc/cpuinfo
  awk -F: '/^cpu MHz/{s+=$2; n++} END{ if(n) printf "%.0f", s/n }' /proc/cpuinfo
}
top_mhz() {  # average of the n fastest CPUs (the busy ones)
  awk -F: '/^cpu MHz/{print $2+0}' /proc/cpuinfo | sort -n | tail -"$1" | awk '{s+=$1} END{printf "%.0f", s/NR}'
}
load() {  # load <n> : n busy loops, prints their pids
  for ((i=0;i<$1;i++)); do ( while :; do :; done ) >/dev/null 2>&1 </dev/null & echo $!; done
}
stop_load() { kill $1 2>/dev/null; wait 2>/dev/null; sleep 2; }

echo "== CPU"
echo "model:     $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2-)"
echo "cpus:      $NCPU logical, $PHYS physical cores"
echo "governor:  $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
echo "no_turbo:  $(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo unknown)"
echo "max MHz:   $(awk '{printf "%.0f", $1/1000}' /sys/devices/system/cpu/cpu0/cpufreq/cpuinfo_max_freq 2>/dev/null || echo unknown)"
echo "load now:  $(cut -d' ' -f1-3 /proc/loadavg)  (other users' load changes the clock)"
echo "idle MHz:  $(avg_mhz)"

P=$(load 1); sleep 6; ONE=$(top_mhz 1); stop_load "$P"
echo "1 core busy:      ${ONE} MHz      <- wayang.java.cpu.mhz (one Java job at a time)"
P=$(load $((NCPU/2))); sleep 8; HALF=$(top_mhz $((NCPU/2))); stop_load "$P"
echo "half cores busy:  ${HALF} MHz      <- wayang.spark.cpu.mhz (one Kubernetes shape at a time)"
P=$(load "$NCPU"); sleep 8; ALL=$(avg_mhz); stop_load "$P"
echo "all cores busy:   ${ALL} MHz"

echo
echo "== Disk ($DIR)"
F="$T/f"
W=$(dd if=/dev/zero of="$F" bs=16M count=256 oflag=direct 2>&1 | awk '/copied/{print $(NF-1), $NF}')
echo "write 4 GiB, direct:   $W"
R=$(dd if="$F" of=/dev/null bs=16M iflag=direct 2>&1 | awk '/copied/{print $(NF-1), $NF}')
echo "read 4 GiB, direct:    $R   (cold read from disk)"
dd if="$F" of=/dev/null bs=16M 2>/dev/null
C=$(dd if="$F" of=/dev/null bs=16M 2>&1 | awk '/copied/{print $(NF-1), $NF}')
echo "read 4 GiB, cached:    $C   (warm: file already in RAM; the collection re-reads its inputs, so they are warm)"
rm -f "$F"
to_ms_per_mb() { awk -v v="$1" -v u="$2" 'BEGIN{ m = (u ~ /^GB/) ? 1000 : (u ~ /^MB/) ? 1 : (u ~ /^kB/) ? 0.001 : 0; if (m*v>0) printf "%.3f", 1000/(v*m); else print "?" }'; }
COLD=$(to_ms_per_mb $R); WARM=$(to_ms_per_mb $C)

echo
echo "== Network (single machine: shuffle between pods goes over the pod network inside this machine)"
NET=""
if command -v iperf3 >/dev/null; then
  iperf3 -s -1 -p 5299 >/dev/null 2>&1 & sleep 1
  BPS=$(iperf3 -c 127.0.0.1 -p 5299 -t 3 -J 2>/dev/null | awk -F: '/"bits_per_second"/{v=$2} END{gsub(/[ ,]/,"",v); print v}')
  [[ -n "$BPS" ]] && NET=$(awk -v b="$BPS" 'BEGIN{printf "%.3f", 1000/(b/8/1e6)}')
fi
if [[ -z "$NET" ]] && command -v python3 >/dev/null; then   # TCP over loopback with Python, single stream, 2 GiB
  BPS=$(python3 - <<'PY'
import socket, threading, time
N = 2 << 30; buf = b"\0" * (1 << 20)
srv = socket.socket(); srv.bind(("127.0.0.1", 0)); srv.listen(1); port = srv.getsockname()[1]
def recv():
    c, _ = srv.accept(); got = 0
    while got < N:
        d = c.recv(1 << 20)
        if not d: break
        got += len(d)
    c.close()
t = threading.Thread(target=recv); t.start()
s = socket.create_connection(("127.0.0.1", port)); t0 = time.time(); sent = 0
while sent < N: s.sendall(buf); sent += len(buf)
s.close(); t.join(); print(int(N * 8 / (time.time() - t0)))
PY
)
  [[ -n "$BPS" ]] && NET=$(awk -v b="$BPS" 'BEGIN{printf "%.3f", 1000/(b/8/1e6)}')
fi
if [[ -n "$NET" ]]; then echo "loopback TCP: $(awk -v b="$BPS" 'BEGIN{printf "%.1f Gbit/s", b/1e9}')  ($NET ms per MB)"
else echo "network: not measured (no iperf3, no python3): Wayang's default 8.6 ms per MB"; NET=8.6; fi
rmdir "$T" 2>/dev/null

BLOCK=$(cat <<EOF
# measured $(date '+%F %H:%M') on $(hostname) by measure-wayang-params.sh
# java: one job at a time (1 core busy); spark: one Kubernetes shape at a time (half the cores busy).
# wayang.spark.machines / cores-per-machine are set per run by the profiler (executors x executor CPUs).
wayang.java.cpu.mhz = ${ONE}
wayang.java.cores = 1
wayang.java.hdfs.ms-per-mb = ${WARM}
wayang.spark.cpu.mhz = ${HALF}
wayang.spark.hdfs.ms-per-mb = ${WARM}
wayang.spark.network.ms-per-mb = ${NET}
# cold input (first read from disk) instead of cached: hdfs.ms-per-mb = ${COLD}; all cores busy: ${ALL} MHz
EOF
)
echo
echo "== wayang.properties for this machine"
echo "$BLOCK"
if [[ -n "$PROPS_OUT" ]]; then
  if [[ -z "$ONE" || -z "$HALF" || -z "$WARM" || "$WARM" == "?" ]]; then
    echo "NOT written to $PROPS_OUT: a value could not be measured"; exit 1
  fi
  echo "$BLOCK" >"$PROPS_OUT" && echo "written to $PROPS_OUT"
fi

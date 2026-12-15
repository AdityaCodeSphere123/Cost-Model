#!/usr/bin/env bash
# Measures the machine numbers that Wayang's cost settings stand for, and prints a
# wayang.properties block. Linux only. Takes about 2 minutes. Needs no sudo.
#
#   ./measure-wayang-params.sh [DATA_DIR]     DATA_DIR: where input files live (default /data/$USER)
#
# Wayang turns its CPU-cycle and byte estimates into time like this:
#   ms = cycles / (cores * mhz * 1000) + disk_MB * hdfs.ms-per-mb + net_MB * network.ms-per-mb
# so mhz should be the clock the cores really run at under load, and ms-per-mb the real
# read speed of where the input lives.
set -u
DIR="${1:-/data/$USER}"
mkdir -p "$DIR/.wp-measure" || { echo "cannot write to $DIR"; exit 1; }
T="$DIR/.wp-measure"
NCPU=$(nproc)
PHYS=$(lscpu -p=CORE 2>/dev/null | grep -v '^#' | sort -u | wc -l)

avg_mhz() {  # average "cpu MHz" over the given CPU list from /proc/cpuinfo
  awk -v want=" $1 " -F: '/^processor/{p=$2+0} /^cpu MHz/{ if (want==" all " || index(want," "p" ")) {s+=$2; n++} } END{ if(n) printf "%.0f", s/n }' /proc/cpuinfo
}
load() {  # load <n> : n busy loops, prints their pids
  for ((i=0;i<$1;i++)); do ( while :; do :; done ) & echo $!; done
}

echo "== CPU"
echo "model:     $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2-)"
echo "cpus:      $NCPU logical, $PHYS physical cores"
echo "governor:  $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
echo "no_turbo:  $(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo unknown)"
echo "load now:  $(cut -d' ' -f1-3 /proc/loadavg)  (other users' load lowers the all-core clock)"
echo "idle MHz:  $(avg_mhz all)"

PIDS=$(load 1); sleep 5; ONE=$(avg_mhz all); ONE_MAX=$(awk -F: '/^cpu MHz/{if($2>m)m=$2} END{printf "%.0f",m}' /proc/cpuinfo); kill $PIDS 2>/dev/null; wait 2>/dev/null
echo "1 core busy:      busiest core ${ONE_MAX} MHz"
PIDS=$(load $((NCPU/2))); sleep 8; HALF=$(awk -F: '/^cpu MHz/{print $2+0}' /proc/cpuinfo | sort -n | tail -$((NCPU/2)) | awk '{s+=$1} END{printf "%.0f", s/NR}'); kill $PIDS 2>/dev/null; wait 2>/dev/null
echo "half cores busy:  busy cores ${HALF} MHz"
PIDS=$(load $NCPU); sleep 8; ALL=$(avg_mhz all); kill $PIDS 2>/dev/null; wait 2>/dev/null
echo "all cores busy:   ${ALL} MHz   <- use for wayang.*.cpu.mhz (collection keeps most cores busy)"

echo
echo "== Disk ($DIR)"
F="$T/f"
W=$(dd if=/dev/zero of="$F" bs=16M count=256 oflag=direct 2>&1 | awk '/copied/{print $(NF-1), $NF}')
echo "write 4 GiB, direct:   $W"
R=$(dd if="$F" of=/dev/null bs=16M iflag=direct 2>&1 | awk '/copied/{print $(NF-1), $NF}')
echo "read 4 GiB, direct:    $R   (cold read from disk)"
dd if="$F" of=/dev/null bs=16M 2>/dev/null
C=$(dd if="$F" of=/dev/null bs=16M 2>&1 | awk '/copied/{print $(NF-1), $NF}')
echo "read 4 GiB, cached:    $C   (warm: file already in RAM)"
rm -f "$F"
to_ms_per_mb() { awk -v v="$1" -v u="$2" 'BEGIN{ m = (u ~ /^GB/) ? 1000 : (u ~ /^MB/) ? 1 : (u ~ /^kB/) ? 0.001 : 0; if (m*v>0) printf "%.3f", 1000/(v*m); else print "?" }'; }
COLD=$(to_ms_per_mb $R); WARM=$(to_ms_per_mb $C)

echo
echo "== Loopback (single machine: Spark shuffle never leaves the box)"
NET="?"
if command -v iperf3 >/dev/null; then
  iperf3 -s -1 -p 5299 >/dev/null 2>&1 & sleep 1
  BPS=$(iperf3 -c 127.0.0.1 -p 5299 -t 3 -J 2>/dev/null | awk -F: '/"bits_per_second"/{v=$2} END{gsub(/[ ,]/,"",v); print v}')
  [[ -n "$BPS" ]] && NET=$(awk -v b="$BPS" 'BEGIN{printf "%.3f", 1000/(b/8/1e6)}')
  echo "loopback: $(awk -v b="$BPS" 'BEGIN{printf "%.1f Gbit/s", b/1e9}')"
else
  echo "iperf3 not installed; leaving network.ms-per-mb at Wayang's default"
fi
rmdir "$T" 2>/dev/null

echo
echo "== wayang.properties for this machine"
cat <<EOF
# measured $(date '+%F %H:%M') on $(hostname)
wayang.java.cpu.mhz = ${ALL}
wayang.java.cores = 1
wayang.java.hdfs.ms-per-mb = ${WARM}
wayang.spark.cpu.mhz = ${ALL}
wayang.spark.machines = 1
wayang.spark.cores-per-machine = <cores you give Spark: ${PHYS} physical, ${NCPU} with hyperthreads>
wayang.spark.hdfs.ms-per-mb = ${WARM}
wayang.spark.network.ms-per-mb = ${NET/\?/8.6}
# cold input (first read from the /data disks) instead of cached: hdfs.ms-per-mb = ${COLD}
EOF

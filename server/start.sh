#!/usr/bin/env bash
# The one command on the server: installs everything (needs the internet), checks every dependency, then runs the
# test and the collection in the background, detached from the terminal: close ssh and it keeps going.
#
#   ./start.sh --until "2026-12-21 16:00" --out /data/$USER/collect
#   ./start.sh --until "2026-12-21 16:00" --out /data/$USER/collect --no-k8s      # lanes only
#
#   1. install  (foreground, ONLINE)  ./prepare.sh: Java 17, Wayang build, Spark jars, the Kubernetes executor image
#               (may ask for the sudo password once, to load it into k3s), Python packages, compiles the profilers
#   2. check    (foreground, offline) ./check-deps.sh: every tool, jar, image and setting the run needs; stops here
#               if something is missing
#   -> from here on nothing needs the internet: disconnect it whenever you like (keep the network interface up,
#      Kubernetes and the Spark driver use this machine's IP)
#   3. test     (background) ./test.sh, ~20 min: every part on small jobs; the collection starts only if it passes
#   4. collect  (background) ./collect.sh start until --until; between phases: a merged dataset every 3 h, a dated zip every 9 h
#               (OUT/export/zips/) and at the end
#
# Options: --until "YYYY-MM-DD HH:MM" or --hours H (when the data must be ready; required), --out DIR (default
# ../collect; use /data/$USER/...), --no-k8s, --skip-prepare (already installed; offline), --skip-test, and any other
# collect.sh start option (passed on, e.g. --lanes-hours 4 --k8s-hours 2).
#
# Afterwards (ssh in again any time):
#   tail -f ../start.log                           test + start of the collection
#   ./collect.sh status --out DIR                  progress per lane, configs per hour
#   tail -f DIR/collect.log                        the collection's log
#   ./collect.sh zip --out DIR                     a zip right now (DIR/export/zips/)
#   ./collect.sh stop --out DIR                    stop (finished configs are kept; ./collect.sh start continues)
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CM="$(cd "$HERE/.." && pwd)"
OUT="$CM/collect"
K8S=1
PREPARE=1
TEST=1
WHEN=()
PASS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --until|--hours) WHEN=("$1" "$2"); shift 2 ;;
    --out) OUT="$2"; shift 2 ;;
    --no-k8s) K8S=0; shift ;;
    --skip-prepare) PREPARE=0; shift ;;
    --skip-test) TEST=0; shift ;;
    -h|--help) sed -n '2,/^[^#]/p' "$0" | grep '^#' | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) PASS+=("$1"); shift ;;
  esac
done
say() { echo "[$(date '+%F %T')] $*"; }
fail() { say "ERROR: $*"; exit 1; }
(( ${#WHEN[@]} )) || fail 'say when the data must be ready: --until "YYYY-MM-DD HH:MM" (or --hours H)'
mkdir -p "$OUT" || fail "cannot create $OUT"
OUT="$(cd "$OUT" && pwd)"
if [[ -s "$OUT/collect.pid" ]] && kill -0 "$(cat "$OUT/collect.pid")" 2>/dev/null; then
  fail "a collection is already running in $OUT (pid $(cat "$OUT/collect.pid")): ./collect.sh status --out $OUT"
fi
if [[ -s "$CM/.start.pid" ]] && kill -0 "$(cat "$CM/.start.pid")" 2>/dev/null; then
  fail "start.sh is already running in the background (pid $(cat "$CM/.start.pid")): tail -f $CM/start.log"
fi
K8S_OPT=(); (( K8S )) || K8S_OPT=(--no-k8s)

# ---- 1. install (online) ---------------------------------------------------------------------------------------
if (( PREPARE )); then
  say "1/4 install (online): ./prepare.sh ${K8S_OPT[*]:-}"
  "$HERE/prepare.sh" ${K8S_OPT[@]+"${K8S_OPT[@]}"} || fail "prepare.sh failed (see $CM/prepare.log); fix it and run start.sh again"
else
  say "1/4 install: skipped (--skip-prepare)"
fi

# ---- 2. check every dependency (offline) -----------------------------------------------------------------------
say "2/4 dependency check"
"$HERE/check-deps.sh" ${K8S_OPT[@]+"${K8S_OPT[@]}"} --out "$OUT" || fail "dependencies missing (FAIL lines above): fix them, then ./start.sh again (--skip-prepare if prepare.sh has run)"
if [[ ! -s "$HERE/wayang-server.properties" && ! -s "$OUT/wayang.properties" ]]; then
  echo "NOTE: no wayang-server.properties: Wayang's estimates will use Wayang's default settings, not this machine's."
  echo "      For this machine's settings: Ctrl-C now, run ./server-info.sh (~5 min), then ./start.sh again. Continuing in 30 s."
  sleep 30
fi
say "everything is installed and local: the internet can be disconnected from now on"

# ---- 3 + 4. test and collection, detached ----------------------------------------------------------------------
BG_LOG="$CM/start.log"
q() { printf '%q ' "$@"; }
TEST_CMD="true"
(( TEST )) && TEST_CMD="$(q "$HERE/test.sh" ${K8S_OPT[@]+"${K8S_OPT[@]}"})"
COLLECT_CMD="$(q "$HERE/collect.sh" start --out "$OUT" "${WHEN[@]}" ${K8S_OPT[@]+"${K8S_OPT[@]}"} ${PASS[@]+"${PASS[@]}"})"
cat >"$CM/.start-bg.sh" <<EOF
#!/usr/bin/env bash
# written by start.sh: the detached part (test, then collection)
cd $(q "$HERE")
# offline from here: no proxy (a proxy that is logged out or gone would block kubectl's calls to the local cluster)
unset http_proxy https_proxy HTTP_PROXY HTTPS_PROXY all_proxy ALL_PROXY
echo "[\$(date '+%F %T')] 3/4 test: $TEST_CMD"
if ! $TEST_CMD; then
  echo "[\$(date '+%F %T')] TEST FAILED: the collection was NOT started (see $CM/test-run/test.log)"
  rm -f $(q "$CM/.start.pid"); exit 1
fi
echo "[\$(date '+%F %T')] 4/4 collection: $COLLECT_CMD"
$COLLECT_CMD
rc=\$?
echo "[\$(date '+%F %T')] collection ended (exit \$rc). Dataset: $OUT/export/ (zips in $OUT/export/zips/)"
rm -f $(q "$CM/.start.pid")
EOF
chmod +x "$CM/.start-bg.sh"
: >"$BG_LOG"
# setsid: a new session without a terminal, so closing ssh (SIGHUP) does not reach it; all output goes to the log.
setsid nohup "$CM/.start-bg.sh" >>"$BG_LOG" 2>&1 </dev/null &
echo $! >"$CM/.start.pid"
sleep 5
kill -0 "$(cat "$CM/.start.pid")" 2>/dev/null || { cat "$BG_LOG"; fail "the background run stopped at once (log above)"; }
say "running in the background (pid $(cat "$CM/.start.pid")), detached: you can close ssh now"
cat <<EOF

  test + start      tail -f $BG_LOG          ($( (( TEST )) && echo "~20 min test first, then the collection" || echo "no test") )
  status            $HERE/collect.sh status --out $OUT
  collection log    tail -f $OUT/collect.log
  zip now           $HERE/collect.sh zip --out $OUT       (automatic every 9 h: $OUT/export/zips/)
  download          scp SERVER:$OUT/export/zips/<newest>.zip .
  stop              $HERE/collect.sh stop --out $OUT

EOF

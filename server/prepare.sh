#!/usr/bin/env bash
# Step 1 on the server, the ONLY step that needs the internet. No root needed. Afterwards everything runs offline.
#
#   ./prepare.sh                 # ~5-20 min (depends on what is missing); log: ../prepare.log
#   ./prepare.sh --no-model      # skip the Python packages for training (torch, numpy)
#   ./prepare.sh --no-k8s        # skip the Kubernetes image (lanes only)
#
# What it does (each part only if it is missing; everything goes into Cost-Model/.deps/, nothing system-wide):
#   1. Java 17 JDK          (bundle's own, an installed one, or Eclipse Temurin 17 downloaded; SHA-256 checked)
#   2. Wayang               (bundle's own jars, $WAYANG_HOME, or the Wayang source next to Cost-Model built with
#                            its Maven wrapper: ../wayang -> wayang-assembly/target/...-dist)
#   3. Spark 3.5.7 jars     (bundle's own, or spark-3.5.7-bin-hadoop3 from apache.org; SHA-512 checked)
#   4. Kubernetes image     if kubectl reaches this machine's Kubernetes: builds the Spark executor image and loads
#                            it into the cluster (k8s/build-image.sh; needs docker, podman or nerdctl, and sudo for
#                            k3s / microk8s). Skipped with --no-k8s, or when kubectl does not work.
#   5. Python packages      for training the model (venv .deps/venv: numpy + CPU torch), unless --no-model
#   6. compiles the two profilers
# Then: ./test.sh (offline; ~20 min), then ./collect.sh start (offline; days).
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CM="$(cd "$HERE/.." && pwd)"
MODEL=1
K8S=1
SPARK_VERSION=3.5.7
while [[ $# -gt 0 ]]; do
  case "$1" in
    --no-model) MODEL=0; shift ;;
    --no-k8s) K8S=0; shift ;;
    -h|--help) sed -n '2,/^[^#]/p' "$0" | grep '^#' | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown option: $1"; exit 2 ;;
  esac
done
LOG="$CM/prepare.log"
exec > >(tee -a "$LOG") 2>&1
say() { echo "[$(date '+%F %T')] $*"; }
fail() { say "ERROR: $*"; say "prepare FAILED (full log: $LOG)"; exit 1; }
DEPS="$CM/.deps"; mkdir -p "$DEPS"
# Behind a proxy (e.g. the campus proxy in http_proxy / https_proxy): curl, pip and podman use those variables;
# Maven does not, so it gets the same proxy as Java options. Local addresses (k3s' API server, this machine) must
# not go through the proxy, or kubectl would not reach the cluster and the Kubernetes image would be skipped.
_px="${https_proxy:-${HTTPS_PROXY:-${http_proxy:-${HTTP_PROXY:-}}}}"
if [[ -n "$_px" ]]; then
  _hp="${_px#*://}"; _hp="${_hp##*@}"; _hp="${_hp%%/*}"
  _h="${_hp%:*}"; _p="${_hp##*:}"; [[ "$_p" == "$_hp" ]] && _p=80
  _local="localhost,127.0.0.1,::1,10.0.0.0/8,.svc,.cluster.local,$(hostname),$(hostname -I 2>/dev/null | tr ' ' ',' | sed 's/,*$//')"
  export no_proxy="${no_proxy:+$no_proxy,}$_local" NO_PROXY="${NO_PROXY:+$NO_PROXY,}$_local"
  case "${MAVEN_OPTS:-}" in *proxyHost*) ;; *)
    export MAVEN_OPTS="${MAVEN_OPTS:-} -Dhttp.proxyHost=$_h -Dhttp.proxyPort=$_p -Dhttps.proxyHost=$_h -Dhttps.proxyPort=$_p -Dhttp.nonProxyHosts=localhost|127.*|10.*" ;;
  esac
  say "proxy $_h:$_p (also for Maven); local addresses bypass it"
fi
unset _px _hp _h _p _local
command -v curl >/dev/null || fail "curl is needed for the downloads"
command -v python3 >/dev/null || fail "python3 is needed"
case "$(uname -m)" in x86_64|amd64) ARCH=x64 ;; aarch64|arm64) ARCH=aarch64 ;; *) fail "unsupported CPU $(uname -m)" ;; esac
[[ "$(uname -s)" == Linux ]] || say "NOTE: not Linux: downloads are skipped where they would be Linux binaries"
say "prepare on $(hostname): $(uname -srm), $(nproc 2>/dev/null || sysctl -n hw.ncpu) CPUs, $(awk '/MemTotal/ {printf "%.0f GB RAM", $2/1048576}' /proc/meminfo 2>/dev/null)"
say "free disk in $CM: $(df -Ph "$CM" | awk 'NR==2 {print $4}')"
curl -sfI --max-time 15 https://repo1.maven.org/maven2/ >/dev/null || say "WARNING: repo1.maven.org not reachable: downloads may fail (proxy? set https_proxy)"

# shellcheck source=env.sh
source "$HERE/env.sh"

# ---- 1. Java 17 -----------------------------------------------------------------------------------
if [[ -z "${JAVA_HOME:-}" && "$(uname -s)" == Linux ]]; then
  say "Java 17: none found, downloading Eclipse Temurin 17 ($ARCH)"
  meta=$(curl -sf --max-time 60 "https://api.adoptium.net/v3/assets/latest/17/hotspot?architecture=$ARCH&image_type=jdk&os=linux&vendor=eclipse") \
    || fail "could not reach api.adoptium.net"
  read -r link sum name < <(python3 -c 'import json,sys; b=json.load(sys.stdin)[0]["binary"]["package"]; print(b["link"], b["checksum"], b["name"])' <<<"$meta")
  curl -sfL --retry 3 --max-time 1800 -o "$DEPS/$name" "$link" || fail "JDK download failed"
  [[ "$(sha256sum "$DEPS/$name" | cut -d' ' -f1)" == "$sum" ]] || { rm -f "$DEPS/$name"; fail "JDK checksum mismatch (deleted; run again)"; }
  rm -rf "$DEPS/jdk"; mkdir -p "$DEPS/jdk"
  tar -xzf "$DEPS/$name" -C "$DEPS/jdk" --strip-components=1 && rm -f "$DEPS/$name"
  source "$HERE/env.sh"
fi
[[ -n "${JAVA_HOME:-}" ]] || fail "no Java 17 JDK"
say "Java: $JAVA_HOME ($("$JAVA_HOME/bin/java" -version 2>&1 | head -1))"

# ---- 2. Wayang --------------------------------------------------------------------------------------
# A distribution built from the source folder is rebuilt when the source is newer (a pulled / merged branch,
# edited files): an old build would profile the old Wayang code.
if [[ -n "${WAYANG_HOME:-}" && -z "${WAYANG_SRC_SKIP_CHECK:-}" ]]; then
  _src="$(cd "$WAYANG_HOME/../../../.." 2>/dev/null && pwd)"
  _jar=$(ls "$WAYANG_HOME"/jars/wayang-core-*.jar 2>/dev/null | head -1)
  if [[ -n "$_jar" && -x "$_src/mvnw" && -d "$_src/.git" ]]; then
    _built=$(stat -c %Y "$WAYANG_HOME/jars" 2>/dev/null || stat -f %m "$WAYANG_HOME/jars")   # unpack time (jar times are fixed)
    _commit=$(git -C "$_src" log -1 --format=%ct 2>/dev/null || echo 0)
    _edited=0
    while IFS= read -r f; do
      [[ -f "$_src/$f" ]] || continue
      _t=$(stat -c %Y "$_src/$f" 2>/dev/null || stat -f %m "$_src/$f")
      (( _t > _built )) && { _edited=1; break; }
    done < <(git -C "$_src" status --porcelain --untracked-files=all -- '*.java' '*.scala' '*.xml' '*.properties' 2>/dev/null | cut -c4-)
    if (( _commit > _built || _edited )); then
      say "Wayang: the source in $_src is newer than its build ($(date -d @"$_built" '+%F %T' 2>/dev/null || date -r "$_built" '+%F %T')): rebuilding"
      WAYANG_SRC="$_src"; unset WAYANG_HOME
    fi
  fi
fi
if [[ -z "${WAYANG_HOME:-}" ]]; then
  SRC=""
  for d in "${WAYANG_SRC:-}" "$CM/../wayang" "$HOME/wayang" "$HOME/incubator-wayang"; do
    [[ -n "$d" && -x "$d/mvnw" && -d "$d/wayang-assembly" ]] && { SRC="$(cd "$d" && pwd)"; break; }
  done
  [[ -n "$SRC" ]] || fail "Wayang not found: copy the bundle (it has Wayang's jars), or set WAYANG_HOME=<built dist with jars/ libs/>,
       or WAYANG_SRC=<Wayang source folder> to build it here"
  say "Wayang: building the distribution from $SRC (Maven downloads its dependencies now; 10-30 min)"
  # Progress: one line per Maven module ("[12/60] wayang-core"); the full Maven output goes to ../wayang-build.log.
  ( cd "$SRC" && JAVA_HOME="$JAVA_HOME" ./mvnw -B clean package -pl :wayang-assembly -am -Pdistribution -DskipTests \
      >"$CM/wayang-build.log" 2>&1 ) &
  _mvn=$!
  _seen=""
  while kill -0 "$_mvn" 2>/dev/null; do
    sleep 15
    _l=$(grep -E 'Building .* \[[0-9]+/[0-9]+\]' "$CM/wayang-build.log" 2>/dev/null | tail -1 | sed -E 's/.*Building (.*) \[([0-9]+\/[0-9]+)\].*/[\2] \1/' | tr -s ' ')
    [[ -n "$_l" && "$_l" != "$_seen" ]] && { say "  Maven $_l"; _seen="$_l"; }
  done
  wait "$_mvn" || { grep -E 'ERROR|BUILD FAILURE' "$CM/wayang-build.log" | head -20; fail "Wayang build failed (full output: $CM/wayang-build.log)"; }
  say "  Maven: BUILD SUCCESS"
  source "$HERE/env.sh"
  [[ -n "${WAYANG_HOME:-}" ]] || fail "Wayang was built but its distribution was not found under $SRC/wayang-assembly/target"
fi
say "Wayang: $WAYANG_HOME ($(ls "$WAYANG_HOME"/jars/wayang-core-*.jar | xargs -n1 basename))"

# ---- 3. Spark jars ---------------------------------------------------------------------------------
# With the Wayang source here, take Spark's jars from Maven (the ones Wayang was built with; usually already in ~/.m2).
_src="${WAYANG_SRC:-$CM/../wayang}"
if [[ -z "${SPARK_JARS:-}" && ! -s "$CM/spark-profiler/build/spark-classpath.txt" && -x "$_src/mvnw" ]]; then
  say "Spark jars: from Maven in $_src"
  mkdir -p "$CM/spark-profiler/build"
  _cpf="$CM/spark-profiler/build/spark-classpath.txt"
  if ( cd "$_src" && JAVA_HOME="$JAVA_HOME" ./mvnw -q org.apache.maven.plugins:maven-dependency-plugin:3.6.1:build-classpath \
         -pl wayang-platforms/wayang-spark -Dmdep.outputFile="$_cpf.tmp" ); then
    tr ':' '\n' <"$_cpf.tmp" | grep -v '/org/apache/wayang/' | paste -sd: - >"$_cpf"
  else
    say "WARNING: Maven could not list the Spark jars: downloading Spark instead"
  fi
  rm -f "$_cpf.tmp"
fi
unset _src _cpf
if [[ -z "${SPARK_JARS:-}" && ! -s "$CM/spark-profiler/build/spark-classpath.txt" ]]; then
  name="spark-$SPARK_VERSION-bin-hadoop3"
  say "Spark: downloading $name.tgz (~400 MB)"
  got=""
  for base in "https://dlcdn.apache.org/spark" "https://archive.apache.org/dist/spark"; do
    if curl -fsSL --retry 3 --max-time 3600 -o "$DEPS/$name.tgz" "$base/spark-$SPARK_VERSION/$name.tgz" \
       && curl -fsSL --retry 3 --max-time 60 -o "$DEPS/$name.tgz.sha512" "$base/spark-$SPARK_VERSION/$name.tgz.sha512"; then
      got=1; break
    fi
  done
  [[ -n "$got" ]] || fail "could not download Spark $SPARK_VERSION"
  want=$(sed 's/^[^:]*: //' "$DEPS/$name.tgz.sha512" | tr -d ' \n' | grep -oiE '[0-9a-f]{128}' | head -1 | tr 'A-F' 'a-f')
  [[ -n "$want" && "$want" == "$(sha512sum "$DEPS/$name.tgz" | cut -d' ' -f1)" ]] || { rm -f "$DEPS/$name.tgz"*; fail "Spark checksum mismatch (deleted; run again)"; }
  rm -rf "$DEPS/spark"; mkdir -p "$DEPS/spark"
  tar -xzf "$DEPS/$name.tgz" -C "$DEPS/spark" --strip-components=1 && rm -f "$DEPS/$name.tgz"*
  source "$HERE/env.sh"
  [[ -n "${SPARK_JARS:-}" ]] || fail "Spark extracted but spark-core_2.12-$SPARK_VERSION.jar not found in $DEPS/spark/jars"
fi
say "Spark jars: ${SPARK_JARS:-from Maven (spark-profiler/build/spark-classpath.txt)}"

# ---- 4. Kubernetes executor image ----------------------------------------------------------------------
if (( K8S )); then
  if ${KUBECTL:-kubectl} get nodes >/dev/null 2>&1; then
    say "Kubernetes: $(${KUBECTL:-kubectl} get nodes -o jsonpath='{.items[0].status.nodeInfo.kubeletVersion}'): building the executor image"
    "$HERE/k8s/build-image.sh" || fail "the Kubernetes executor image could not be built or loaded (see above; --no-k8s to skip)"
  else
    say "Kubernetes: kubectl does not reach a cluster: no image built (the k8s phase will be skipped; see README, Kubernetes)"
  fi
fi

# ---- 5. Python packages for the model -----------------------------------------------------------------
if (( MODEL )); then
  if [[ -x "$DEPS/venv/bin/python" ]] && "$DEPS/venv/bin/python" -c "import torch, numpy" 2>/dev/null; then
    say "model packages: already in $DEPS/venv"
  else
    say "model packages: venv $DEPS/venv with numpy and torch (CPU build, ~200 MB)"
    if python3 -m venv "$DEPS/venv" 2>/dev/null; then
      "$DEPS/venv/bin/pip" install -q --upgrade pip >/dev/null 2>&1
      "$DEPS/venv/bin/pip" install -q numpy || say "WARNING: numpy install failed"
      "$DEPS/venv/bin/pip" install -q torch --index-url https://download.pytorch.org/whl/cpu \
        || "$DEPS/venv/bin/pip" install -q torch || say "WARNING: torch install failed (training needs it)"
      "$DEPS/venv/bin/python" -c "import torch, numpy; print('  torch', torch.__version__, 'numpy', numpy.__version__)" \
        || say "WARNING: model packages incomplete"
    else
      say "WARNING: python3 -m venv not available (python3-venv); install numpy + torch yourself for training"
    fi
  fi
fi

# ---- 6. compile the profilers --------------------------------------------------------------------------
JAVAC="$JAVA_HOME/bin/javac"
WCP="$WAYANG_HOME/jars/*:$WAYANG_HOME/libs/*"
SPARK_CP="${SPARK_JARS:-$(cat "$CM/spark-profiler/build/spark-classpath.txt" 2>/dev/null)}"
UDF_PROBE_SRC="$CM/common/java/UdfCostProbe.java"   # the current copies; Wayang's checkout can be older
[[ -f "$UDF_PROBE_SRC" ]] || UDF_PROBE_SRC="${WAYANG_SRC:-$CM/../wayang}/wayang-commons/wayang-core/src/main/java/org/apache/wayang/core/optimizer/costs/learned/UdfCostProbe.java"
[[ -f "$UDF_PROBE_SRC" ]] || fail "UdfCostProbe.java not found at $UDF_PROBE_SRC (rebuild the bundle with make-bundle.sh)"
UDF_STATIC_SRC="$(dirname "$UDF_PROBE_SRC")/UdfStaticAnalysis.java"
[[ -f "$UDF_STATIC_SRC" ]] || UDF_STATIC_SRC="$CM/common/java/UdfStaticAnalysis.java"
[[ -f "$UDF_STATIC_SRC" ]] || fail "UdfStaticAnalysis.java not found (rebuild the code package with make-bundle.sh)"
for p in java spark; do
  P="$(tr '[:lower:]' '[:upper:]' <<<"${p:0:1}")${p:1}"
  mkdir -p "$CM/$p-profiler/build"
  cp="$WCP"; [[ $p == spark ]] && cp="$WCP:$SPARK_CP"
  "$JAVAC" -nowarn -d "$CM/$p-profiler/build" -cp "$cp" "$CM/$p-profiler/src/wayangprof/${P}OperatorProfiler.java" "$UDF_PROBE_SRC" "$UDF_STATIC_SRC" \
    || fail "$p profiler does not compile against this Wayang ($WAYANG_HOME): use the bundle's Wayang jars"
  say "compiled: $p profiler"
done

{ echo "prepared $(date '+%F %T') on $(hostname)"; env_report; } >"$DEPS/READY"
say "environment:"; env_report
say "prepare DONE. Everything needed is local now; the internet can be disconnected."
say "next: ./test.sh   (~20 min, checks every part on small operators per platform)"

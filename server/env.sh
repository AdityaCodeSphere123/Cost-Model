# Sourced by prepare.sh, test.sh, collect.sh and run-k8s.sh: finds Java 17, Wayang and the Spark jars, and exports
# JAVA_HOME, WAYANG_HOME, SPARK_JARS, PYTHON for every runner. Nothing here downloads anything.
#
# Search order (first found wins):
#   Java 17     bundle jdk/linux-<arch>  >  Cost-Model/.deps/jdk (prepare.sh)  >  $JAVA_HOME  >  /usr/lib/jvm/java-17*  >  java on PATH
#   Wayang      $WAYANG_HOME  >  bundle wayang/  >  ${WAYANG_SRC:-../wayang}/wayang-assembly/target/*-dist/wayang-*  >  .deps/wayang-home
#   Spark jars  $SPARK_JARS  >  bundle spark-jars/  >  .deps/spark/jars (prepare.sh)  >  $SPARK_HOME/jars  >  /opt/spark/jars
#   Kubernetes  kubectl ($KUBECTL) and the executor image (k8s/image.txt, k8s/build-image.sh): only for the k8s phase
CM_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUNDLE_DIR="$(cd "$CM_DIR/.." && pwd)"
DEPS="$CM_DIR/.deps"
export PYTHON="${PYTHON:-python3}"
# The Wayang source (for building Wayang and the UDF probe sources): $WAYANG_SRC, else next to Cost-Model, else in
# the home folder (a Cost-Model cloned anywhere still finds ~/wayang).
if [[ -z "${WAYANG_SRC:-}" ]]; then
  for d in "$CM_DIR/../wayang" "$HOME/wayang" "$HOME/incubator-wayang"; do
    [[ -x "$d/mvnw" && -d "$d/wayang-assembly" ]] && { WAYANG_SRC="$(cd "$d" && pwd)"; export WAYANG_SRC; break; }
  done
fi
# k3s' kubectl prefers the root-only /etc/rancher/k3s/k3s.yaml unless KUBECONFIG is set: use the user's copy.
[[ -z "${KUBECONFIG:-}" && -r "$HOME/.kube/config" ]] && export KUBECONFIG="$HOME/.kube/config"
case "$(uname -m)" in x86_64|amd64) ENV_ARCH=x64 ;; aarch64|arm64) ENV_ARCH=aarch64 ;; *) ENV_ARCH=other ;; esac

java_major() { "$1" -version 2>&1 | head -1 | sed -E 's/.*version "([0-9]+).*/\1/'; }
_jh=""
for d in "$BUNDLE_DIR/jdk/linux-$ENV_ARCH" "$DEPS/jdk" "${JAVA_HOME:-}" /usr/lib/jvm/java-17-openjdk* /usr/lib/jvm/java-17 /usr/lib/jvm/temurin-17* \
         /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home; do
  [[ -n "$d" && -x "$d/bin/java" && -x "$d/bin/javac" ]] || continue
  [[ "$(uname -s)" == Linux || "$d" != "$BUNDLE_DIR/jdk/"* ]] || continue
  (( $(java_major "$d/bin/java") >= 17 )) 2>/dev/null || continue
  _jh="$d"; break
done
if [[ -z "$_jh" ]] && command -v javac >/dev/null; then
  _jh="$(cd "$(dirname "$(readlink -f "$(command -v javac)" 2>/dev/null || command -v javac)")/.." && pwd)"
fi
[[ -n "$_jh" ]] && export JAVA_HOME="$_jh"
unset _jh

_wh=""
for d in "${WAYANG_HOME:-}" "$BUNDLE_DIR/wayang" $(ls -d "${WAYANG_SRC:-$CM_DIR/../wayang}"/wayang-assembly/target/*-dist/wayang-* 2>/dev/null) "$DEPS/wayang-home"; do
  [[ -n "$d" && -d "$d/jars" ]] && ls "$d"/jars/wayang-core-*.jar >/dev/null 2>&1 && { _wh="$(cd "$d" && pwd)"; break; }
done
[[ -n "$_wh" ]] && export WAYANG_HOME="$_wh"
unset _wh

if [[ -z "${SPARK_JARS:-}" ]]; then
  for d in "$BUNDLE_DIR/spark-jars" "$DEPS/spark/jars" "${SPARK_HOME:+$SPARK_HOME/jars}" /opt/spark/jars; do
    # Wayang is built against Spark 3.5 / Scala 2.12: other versions are skipped.
    [[ -n "$d" ]] && ls "$d"/spark-core_2.12-3.5.*.jar >/dev/null 2>&1 && { export SPARK_JARS="$d/*"; break; }
  done
fi


env_report() {  # one line per component, "MISSING" where something is not found
  local j="${JAVA_HOME:+$JAVA_HOME/bin/}java"
  echo "  java       : $( [[ -n "${JAVA_HOME:-}" ]] && echo "$JAVA_HOME ($("$j" -version 2>&1 | head -1))" || echo MISSING)"
  echo "  wayang     : ${WAYANG_HOME:-MISSING}$( [[ -n "${WAYANG_HOME:-}" ]] && echo " ($(ls "$WAYANG_HOME"/jars/wayang-core-*.jar | xargs -n1 basename))")"
  if [[ -n "${SPARK_JARS:-}" ]]; then
    echo "  spark jars : $SPARK_JARS ($(ls ${SPARK_JARS%/\*}/spark-core_2.12-*.jar | xargs -n1 basename))"
  elif [[ -s "$CM_DIR/spark-profiler/build/spark-classpath.txt" ]]; then
    echo "  spark jars : from Maven (spark-profiler/build/spark-classpath.txt)"
  else
    echo "  spark jars : MISSING"
  fi
  local kc="${KUBECTL:-kubectl}" img
  img=$(cat "$CM_DIR/server/k8s/image.txt" 2>/dev/null)
  if $kc get nodes >/dev/null 2>&1; then
    echo "  kubernetes : $($kc get nodes -o jsonpath='{.items[0].status.nodeInfo.kubeletVersion}' 2>/dev/null), image ${img:-MISSING (k8s/build-image.sh)}"
  else
    echo "  kubernetes : not reachable with $kc (only needed for the k8s phase)"
  fi
  echo "  python     : $(command -v "$PYTHON" || echo MISSING) ($("$PYTHON" --version 2>&1))"
  echo "  taskset    : $(command -v taskset || echo "not found (lanes are not pinned to their CPUs)")"
}
env_ok() {
  [[ -n "${JAVA_HOME:-}" && -n "${WAYANG_HOME:-}" ]] && command -v "$PYTHON" >/dev/null \
    && { [[ -n "${SPARK_JARS:-}" ]] || [[ -s "$CM_DIR/spark-profiler/build/spark-classpath.txt" ]]; }
}

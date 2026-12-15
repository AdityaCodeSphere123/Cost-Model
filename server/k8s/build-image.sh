#!/usr/bin/env bash
# Builds the executor image for Spark on Kubernetes (Dockerfile next to this script) and loads it into this
# machine's Kubernetes. Run once on the server, with internet (prepare.sh calls it when kubectl works):
#
#   ./k8s/build-image.sh               # build + load (finds docker / podman / nerdctl and k3s / microk8s / kind / minikube)
#   ./k8s/build-image.sh --no-load     # only build
#
# What it does:
#   1. pulls docker.io/apache/spark:<driver's Spark version>-scala2.12-java17-ubuntu and checks its Spark version matches the driver's jars;
#   2. image jars = the driver's Spark jars (bundle spark-jars/) + the base image's jars the driver does not have
#      (spark-kubernetes, the Kubernetes client); those extra jars are also copied to k8s/driver-jars/, which run-k8s.sh
#      puts on the driver's classpath: driver and executors then run the very same jars;
#   3. builds wayang-prof-spark:<version>-<hash of the jar list> and writes the name to k8s/image.txt;
#   4. loads it into the cluster's container runtime (pods use it with pullPolicy IfNotPresent, no registry).
# Environment: BUILDER (docker | podman | nerdctl), LOAD_CMD (own load command; gets the image tar on stdin), KUBECTL.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVER="$(cd "$HERE/.." && pwd)"
LOAD=1
[[ "${1:-}" == "--no-load" ]] && LOAD=0
say() { echo "[$(date '+%F %T')] build-image: $*"; }
fail() { say "ERROR: $*"; exit 1; }

# shellcheck source=../env.sh
source "$SERVER/env.sh"
KUBECTL="${KUBECTL:-kubectl}"

# ---- the driver's Spark jars ------------------------------------------------------------------------------
DRIVER_JARS=()
if [[ -n "${SPARK_JARS:-}" ]]; then
  for e in ${SPARK_JARS//:/ }; do for j in $e; do [[ "$j" == *.jar && -f "$j" ]] && DRIVER_JARS+=("$j"); done; done
elif [[ -s "$CM_DIR/spark-profiler/build/spark-classpath.txt" ]]; then
  IFS=: read -r -a DRIVER_JARS <"$CM_DIR/spark-profiler/build/spark-classpath.txt"
fi
(( ${#DRIVER_JARS[@]} > 10 )) || fail "the driver's Spark jars were not found (bundle spark-jars/ or SPARK_JARS)"
# The base image has the same Spark version as the driver's jars (Wayang's pom decides it, e.g. 3.5.8).
SPARK_DRIVER_V=$(printf '%s\n' "${DRIVER_JARS[@]}" | sed -n 's#.*/spark-core_2\.12-\([0-9][0-9.]*\)\.jar$#\1#p' | head -1)
[[ -n "$SPARK_DRIVER_V" ]] || fail "spark-core_2.12 is not among the driver's jars"
BASE="${BASE_IMAGE:-docker.io/apache/spark:${SPARK_DRIVER_V}-scala2.12-java17-ubuntu}"
say "driver Spark $SPARK_DRIVER_V -> base image $BASE"

# ---- container tool ---------------------------------------------------------------------------------------
B="${BUILDER:-}"
if [[ -z "$B" ]]; then
  for t in docker podman nerdctl; do command -v "$t" >/dev/null && { B="$t"; break; }; done
fi
[[ -n "$B" ]] || fail "no docker, podman or nerdctl: install one (e.g. sudo apt-get install -y podman)"
SUDO=""
if ! $B info >/dev/null 2>&1; then
  if sudo -n $B info >/dev/null 2>&1 || sudo $B info >/dev/null 2>&1; then SUDO="sudo"; else fail "$B does not work ($B info failed)"; fi
fi
B="$SUDO $B"
say "container tool: $B"

# ---- base image and its jars --------------------------------------------------------------------------------
STAGE="$(mktemp -d "${TMPDIR:-/tmp}/wayang-image.XXXXXX")"
trap 'rm -rf "$STAGE"' EXIT
say "pulling $BASE"
$B pull "$BASE" >/dev/null || fail "could not pull $BASE (internet?)"
cid=$($B create "$BASE")
$B cp "$cid:/opt/spark/jars" "$STAGE/base-jars" >/dev/null
$B rm "$cid" >/dev/null
mkdir -p "$STAGE/ctx/jars"
cp "$HERE/Dockerfile" "$STAGE/ctx/"
for j in "${DRIVER_JARS[@]}"; do cp "$j" "$STAGE/ctx/jars/"; done
rm -rf "$HERE/driver-jars"; mkdir -p "$HERE/driver-jars"
"$PYTHON" - "$STAGE/base-jars" "$STAGE/ctx/jars" "$HERE/driver-jars" <<'PY' || fail "the base image's Spark does not match the driver's"
import os, re, shutil, sys
base, ctx, extra = sys.argv[1:4]
def artifact(name):  # spark-core_2.12-3.5.7.jar -> spark-core_2.12
    m = re.match(r"^(.*?)-\d[\w.\-]*\.jar$", name)
    return m.group(1) if m else name[:-4]
def version(d, a):
    for f in os.listdir(d):
        if artifact(f) == a:
            return f[len(a) + 1:-4]
have = {artifact(f) for f in os.listdir(ctx) if f.endswith(".jar")}
vb, vd = version(base, "spark-core_2.12"), version(ctx, "spark-core_2.12")
if vb != vd:
    sys.exit(f"base image Spark {vb}, driver Spark {vd}: set BASE_IMAGE to docker.io/apache/spark:{vd}-scala2.12-java17-ubuntu")
added = []
for f in sorted(os.listdir(base)):
    if f.endswith(".jar") and artifact(f) not in have:
        shutil.copy(os.path.join(base, f), ctx)
        shutil.copy(os.path.join(base, f), extra)
        added.append(f)
if not any(f.startswith("spark-kubernetes_") for f in added + os.listdir(ctx)):
    sys.exit("spark-kubernetes jar not found in the base image")
print(f"Spark {vd}: {len(have)} driver jars + {len(added)} from the base image (spark-kubernetes, Kubernetes client)")
PY
HASH=$(ls "$STAGE/ctx/jars" | sort | cksum | cut -d' ' -f1)
SPARK_V=$(ls "$STAGE/ctx/jars" | sed -n 's/^spark-core_2.12-\(.*\)\.jar$/\1/p')
# Full name: podman would store a short name as localhost/..., while the pods ask for docker.io/library/... (what
# Kubernetes makes of a short name); then the pods would try to download the image and fail. The full name is the
# same in the builder, in the cluster and in the pods.
TAG="docker.io/library/wayang-prof-spark:${SPARK_V}-${HASH}"
say "building $TAG"
$B build --build-arg "BASE=$BASE" -t "$TAG" "$STAGE/ctx" >/dev/null || fail "$B build failed"
echo "$TAG" >"$HERE/image.txt"
say "built $TAG (name in $HERE/image.txt)"
(( LOAD )) || exit 0

# ---- load into the cluster's container runtime ------------------------------------------------------------------
if [[ -n "${LOAD_CMD:-}" ]]; then
  $B save "$TAG" | bash -c "$LOAD_CMD"
  say "loaded with LOAD_CMD"; exit 0
fi
node=$($KUBECTL get nodes -o jsonpath='{.items[0].status.nodeInfo.kubeletVersion} {.items[0].status.nodeInfo.containerRuntimeVersion} {.items[0].metadata.name}' 2>/dev/null) \
  || fail "kubectl get nodes failed: is Kubernetes running, and ~/.kube/config set? (see README, Kubernetes)"
say "node: $node"
case "$node" in
  *k3s*)
    $B save "$TAG" | sudo k3s ctr images import - >/dev/null && say "loaded into k3s" ;;
  *microk8s*|*" "*microk8s*)
    $B save "$TAG" | sudo microk8s ctr image import - >/dev/null && say "loaded into microk8s" ;;
  *kind-control-plane*|*kind*)
    kind load docker-image "$TAG" >/dev/null && say "loaded into kind" ;;
  *minikube*)
    minikube image load "$TAG" && say "loaded into minikube" ;;
  *docker://*)
    say "the node runs on Docker: the image is already there" ;;
  *)
    if command -v k3s >/dev/null; then
      $B save "$TAG" | sudo k3s ctr images import - >/dev/null && say "loaded into k3s"
    elif command -v ctr >/dev/null; then
      $B save "$TAG" | sudo ctr -n k8s.io images import - >/dev/null && say "loaded into containerd (namespace k8s.io)"
    else
      fail "do not know how to load the image into this cluster ($node): set LOAD_CMD, e.g. LOAD_CMD='sudo ctr -n k8s.io images import -'"
    fi ;;
esac

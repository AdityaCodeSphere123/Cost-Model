# Collecting the cost data on the Linux server

Collects the training data for the cost model on one Linux machine: Wayang's Java platform, Spark local mode and
Spark on Kubernetes, with Wayang's own estimate stored next to every measurement. Only `prepare.sh` needs the
internet; nothing needs root except the one-time Kubernetes setup below.

```bash
# on the server (internet on). Wayang: your source folder on branch multi-objective-cost-k8s-profiling, pulled;
# found as ../wayang next to Cost-Model, or ~/wayang, or set WAYANG_SRC=<folder>
cd ~
git clone https://github.com/AdityaCodeSphere123/Cost-Model.git && cd Cost-Model/server   # later: git pull
./server-info.sh    # ~5 min: every server detail for the paper -> ~/server-info/server-info.txt, and this
                    # machine's Wayang cost settings -> wayang-server.properties (the collection uses them)
./k8s-check.sh      # then, ~10-15 min: Kubernetes + Spark on it end to end -> must end with PASSED
./start.sh --until "2026-12-23 09:00" --out ~/collect --plan "java=1x2" --lanes-hours 3 --k8s-hours 3
```

`--plan "java=1x2"`: one job at a time on the whole machine (one Java lane, no Spark local lane; Spark runs only on
Kubernetes, one job at a time). Merges and zips run only between phases, never during a measurement.

`start.sh` does everything:
1. installs (`prepare.sh`, online; may ask for the sudo password once to load the Kubernetes image);
2. checks every dependency (`check-deps.sh`); stops if one is missing. After this the internet can be disconnected
   (keep the network interface up: Kubernetes and the Spark driver use the machine's IP);
3. runs the ~20 min test (`test.sh`) and then the collection (`collect.sh start`) in the background, detached:
   closing ssh does not stop it. The collection starts only if the test passes.

Later (ssh in any time): `tail -f ../start.log`, `./collect.sh status --out ~/collect`,
`tail -f ~/collect/collect.log`. A dated zip of the dataset is written (between phases) every 9 h and at the end to
`~/collect/export/zips/` (`./collect.sh zip --out ...` makes one now, but it runs next to a measurement: prefer the automatic ones); download the newest with scp.
Stop: `./collect.sh stop --out ~/collect` (finished configs are kept).

## What `collect.sh` does

Two phases take turns until the deadline:

| Phase | Default length | What runs |
|---|---|---|
| lanes | 4 h (`--lanes-hours`) | all `java-N` and `spark-N` lanes at once, each pinned with `taskset` to its own CPUs |
| k8s | 2 h (`--k8s-hours`) | `run-k8s.sh` **alone**: Spark on Kubernetes, executor pods of N x C CPUs, one shape at a time |

Pods cannot be pinned with `taskset`, so they never run next to the lanes; the k8s phase starts only after every lane
has stopped. `./collect.sh plan` prints the plan for the machine, e.g. on 32 CPUs / 120 GB:

```
java-1..7   2 CPUs each, heaps up to 4g
spark-1..2  8 CPUs each (local[1..8]), heaps up to 8g
kubernetes phase: shapes 1x2 2x2 1x8 2x4 4x2 8x1 8x2; executor heap 7g each, driver 8g on 4 CPUs
```

Set by hand with `--plan "java=6x2 spark=2x8"`, `--k8s-shapes "1x4 2x4 4x4"`, or no Kubernetes with `--no-k8s`.
Two CPUs are kept for `collect.sh` itself and the merges.

**Configs.** One random list per platform: 14 operators (the source included) in turn; 10k to 10M rows (log scale;
in-memory collections up to 2M); keys, selectivity, row width; half of the map / filter / flatmap configs run a UDF
(`csv`, `date`, `regex`, `split` or `burn`, 1 to 16 times per row); heap 2–32 GB, G1 / Parallel / Serial, 1..lane
CPUs. The Kubernetes list has every data config once per shape, so shapes compare directly. The lists are longer
than the run, so the finished part is an even sample.

**Per config.** A fresh JVM; 2 warm-up runs, then more warm-up rounds until the JIT compiler is quiet (< 5% of the
run, at most 15 rounds / 60 s; recorded in `warmup_jit_*`); then 5 measured pairs of operator plan vs baseline plan.

**The source operator** (`source`) is measured like the others: the operator plan reads N rows, the baseline reads 1
row through the same plan, so the difference is the cost of reading N - 1 rows (text file: read + split; collection:
iterate the in-memory list).

**Time limit.** `--until` is when the dataset must be ready: new configs stop 50 min before, running ones are
stopped 30 min before, then the final merge and export. Each config is saved the moment it ends.

**Unattended.** A crashed lane restarts after 1 min (gives up for the phase after 10 failures in a row); a hung
config is killed after 30 min; three failed k8s phases in a row switch Kubernetes off for the run; `stop`, a crash or
a reboot loses only the running configs, and `./collect.sh start` continues with the same plan, lists and deadline.

**Lanes share caches, memory bandwidth and disk.** Before the first lanes phase, a few configs are measured alone on
a lane's CPUs; the lane then measures them again under load. `data/calibration.txt` gives the ratio. Runs where
something else used the lane's CPUs are flagged (`quiet_ok = 0`) and left out of `operator_costs.csv`. Energy is
not recorded (RAPL counts the whole CPU package).

## Kubernetes (single node, once)

Needs a working single-node Kubernetes (k3s, microk8s, kind or minikube) on the server and, for building the image,
docker, podman or nerdctl. For k3s:

```bash
# install k3s (needs sudo). Keep its images and pod data off a full root disk with --data-dir.
curl -sfL https://get.k3s.io | sudo INSTALL_K3S_EXEC="--data-dir /data/k3s --disable traefik" sh -
mkdir -p ~/.kube && sudo cp /etc/rancher/k3s/k3s.yaml ~/.kube/config && sudo chown $(id -u):$(id -g) ~/.kube/config
kubectl get nodes                        # must list the one node as Ready
sudo apt-get install -y podman           # if there is no docker / podman / nerdctl
./k8s/build-image.sh                     # prepare.sh runs it too; needs internet and sudo (k3s ctr import)
./run-k8s.sh --check                     # ~4 min, must end with K8S CHECK PASSED
```

How it runs (client mode): the profiler JVM on the host is the Spark driver, pinned to the first 4 CPUs. For every
config Spark starts N executor pods in namespace `wayang-prof` with exactly C CPUs (request = limit) and the same
executor heap for every shape. The pods:

- use the image `wayang-prof-spark:3.5.7-...` (`k8s/Dockerfile`): the official `docker.io/apache/spark:3.5.7-scala2.12-java17-ubuntu`
  with its jars replaced by the driver's own Spark jars, so driver and executors run identical classes;
- see Wayang's jars, the profiler classes, the inputs and the output folder at the same paths (hostPath volumes);
- run as your user, so their files are yours and the driver can read their `/proc` entries;
- reach the driver at the node's IP, ports 7078–7079. With a firewall: `sudo ufw allow from 10.42.0.0/16 to any port 7078:7079 proto tcp`
  (10.42.0.0/16 is k3s' pod network).

New columns: `executors_cgroup_cpu_ns` (CPU of all pods, from their cgroups), `executors_cgroup_throttled_ns` /
`_nr_throttled` (time the CPU limit held a pod back), `executors_cgroup_memory_bytes`, `k8s_executor_limit_cores`,
`deploy_mode = kubernetes-client`.

Optional, for cleaner numbers: give pods their own cores with the kubelet's static CPU manager. k3s:
`/etc/rancher/k3s/config.yaml` with `kubelet-arg: ["cpu-manager-policy=static", "reserved-cpus=<driver CPUs>"]`
(the driver CPUs are printed in `lanes/k8s/k8s.log`), then `sudo rm <data-dir>/agent/kubelet/cpu_manager_state` (default data dir /var/lib/rancher/k3s)
and `sudo systemctl restart k3s`. Our pods are "Guaranteed" (integer CPUs, request = limit), so each gets dedicated cores.

Known Wayang behaviour on Kubernetes: Wayang sets shuffle partitions to 2 x `spark.executor.cores` (= 2 x C), not
2 x N x C, so a large N does not get more partitions (`shuffle_partitions` column).

## Files to look at

| File | |
|---|---|
| `collect/collect.log` | the log: plan, phases, lane starts / ends / failures, status every 10 min, merges |
| `collect/STATUS.txt` | configs done / failed per lane, configs per Kubernetes shape, current phase |
| `collect/data/<java, spark, spark-k8s>/` | merged data: `raw.csv`, `pairs.csv`, `operator_costs.csv`, `baseline_costs.csv` |
| `collect/data/validation.txt` | data checks (must say DATA OK) |
| `collect/export/wayang-cost-data.tar.gz` | all of the above + logs, in one file |
| `collect/lanes/<lane>/run.log`, `collect/lanes/k8s/k8s.log` | every config with times, and why one failed |

## Scripts

| File | What it does |
|---|---|
| `make-bundle.sh` | on the Mac: packs everything into `dist/cost-model-server.tar.gz` |
| `prepare.sh` | server step 1, online: Java 17, Wayang, Spark 3.5.7 jars, Kubernetes image, model packages, compiles |
| `test.sh` | server step 2: single-node check, Kubernetes check, a short collect run, Wayang estimates |
| `collect.sh` | server step 3: the collection (phases, lanes, merges) |
| `run-k8s.sh`, `k8s/` | Spark on Kubernetes: runner, Dockerfile, image build / load |
| `run-server.sh` | `--check`: single-node self-test (used by test.sh); without it, a simple Java + Spark run |
| `setup-vm.sh` | optional, with sudo: installs python3, Java 17, Spark 3.5.7, taskset |
| `sweep.py`, `plan_lanes.py`, `next_chunk.py`, `merge_lanes.py`, `env.sh` | config lists, lane plan, chunks, merge, tool lookup |
| `validate_data.py`, `calibration_report.py` | data checks, lanes-vs-alone report |
| `legacy/run-cluster.sh` | the old Spark standalone cluster runner (replaced by run-k8s.sh) |

## Changes since the November run

- PostgreSQL removed from the pipeline (lanes, lists, checks, setup).
- Spark standalone clusters replaced by Spark on Kubernetes, in its own phase (never next to the lanes).
- The source operator is profiled (text file and in-memory collection), on Java and Spark.
- UDF variants of map / filter / flatmap, with the measured UDF cost per row (`udf`, `work`, `udf_ns_per_row`).
- Warm-up until the JIT is quiet. In the November data, configs with JIT activity during the measured runs were
  about twice as often noisy (pair spread > 25%).
- Rows 10k–10M (was 1k–3M, median 35k); Spark lanes of 8 CPUs (was 4); Kubernetes shapes vary both N and C (the
  November cluster shapes were all N x 1).
- Spark rows: `wall_spark_jobs_ns` (time inside Spark jobs: for collection inputs the driver's serialization, which
  `task_cpu_ns` does not see).
- See `../server-data/FAULTS.md` for what was wrong in the November data.

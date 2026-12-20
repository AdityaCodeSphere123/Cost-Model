package wayangprof;

import com.sun.management.GarbageCollectionNotificationInfo;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.apache.spark.scheduler.SparkListenerStageCompleted;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.wayang.basic.operators.CartesianOperator;
import org.apache.wayang.basic.operators.CollectionSource;
import org.apache.wayang.basic.operators.CountOperator;
import org.apache.wayang.basic.operators.DistinctOperator;
import org.apache.wayang.basic.operators.FilterOperator;
import org.apache.wayang.basic.operators.FlatMapOperator;
import org.apache.wayang.basic.operators.GlobalReduceOperator;
import org.apache.wayang.basic.operators.JoinOperator;
import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.basic.operators.MapOperator;
import org.apache.wayang.basic.operators.MaterializedGroupByOperator;
import org.apache.wayang.basic.operators.ReduceByOperator;
import org.apache.wayang.basic.operators.SortOperator;
import org.apache.wayang.basic.operators.TextFileSink;
import org.apache.wayang.basic.operators.TextFileSource;
import org.apache.wayang.basic.operators.UnionAllOperator;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.Job;
import org.apache.wayang.core.api.WayangContext;
import org.apache.wayang.core.optimizer.OptimizationContext;
import org.apache.wayang.core.optimizer.ProbabilisticDoubleInterval;
import org.apache.wayang.core.optimizer.cardinality.CardinalityEstimate;
import org.apache.wayang.core.optimizer.costs.LoadEstimate;
import org.apache.wayang.core.optimizer.costs.LoadProfile;
import org.apache.wayang.core.optimizer.costs.TimeEstimate;
import org.apache.wayang.core.optimizer.costs.learned.UdfCostProbe;
import org.apache.wayang.core.plan.executionplan.ExecutionPlan;
import org.apache.wayang.core.plan.executionplan.ExecutionTask;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.plan.wayangplan.Operator;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.core.platform.ChannelDescriptor;
import org.apache.wayang.core.platform.ChannelInstance;
import org.apache.wayang.core.platform.lineage.ExecutionLineageNode;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.core.util.Tuple;
import org.apache.wayang.java.channels.CollectionChannel;
import org.apache.wayang.spark.Spark;
import org.apache.wayang.spark.channels.RddChannel;
import org.apache.wayang.spark.execution.SparkContextReference;
import org.apache.wayang.spark.execution.SparkExecutor;
import org.apache.wayang.spark.operators.SparkExecutionOperator;
import org.apache.wayang.spark.platform.SparkPlatform;

import javax.management.NotificationEmitter;
import javax.management.openmbean.CompositeData;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Serializable;
import java.lang.management.ClassLoadingMXBean;
import java.lang.management.CompilationMXBean;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.lang.management.MemoryUsage;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Measures the real resources that one Wayang Spark operator uses, with Spark in local mode
 * (a single-node cluster: driver and executor share one JVM, one task thread per core).
 *
 * <p>Same method as the Java profiler. One JVM run handles one configuration and runs two plans:
 * <pre>
 *   baseline : source -> parse -> sink
 *   operator : source -> parse -> OPERATOR -> sink
 * </pre>
 * alternating (B,O / O,B / ...) after warm-up runs. analyze.py subtracts the baseline from the operator
 * run of each pair.
 *
 * <p>Spark-specific choices:
 * <ul>
 *   <li>One SparkContext is kept for the whole JVM. Wayang closes it after every job by default, which would
 *       put ~2 s of Spark start-up into every run.</li>
 *   <li>The sink is {@link CountingSink}: it runs {@code rdd.count()}, which reads every row on all cores
 *       and sends only a number to the driver. Wayang's LocalCallbackSink pulls every row to the driver one
 *       partition at a time, which would make the sink the bottleneck and serialize the plan.</li>
 *   <li>Besides JVM and OS counters, a SparkListener sums Spark's own task metrics (executor CPU, shuffle
 *       bytes, spill, peak execution memory, ...) over all tasks of the run.</li>
 * </ul>
 *
 * <p>Wayang's own estimates for the same plan (CPU cycles, disk, network, RAM, time, cost) are stored next
 * to the measurements in separate {@code wayang_est_*} columns, see {@link #planInfo}.
 */
public final class SparkOperatorProfiler {

    // ------------------------------------------------------------------------------------------
    // Operator names
    // ------------------------------------------------------------------------------------------

    /** short name -> {Wayang logical operator, Spark execution operator}. */
    static final Map<String, String[]> NAMES = new LinkedHashMap<>();

    static {
        NAMES.put("map", new String[]{"MapOperator", "SparkMapOperator"});
        // Test operators for checking the profiler itself (not in the training grid), see --work:
        // burn = fixed CPU work per row, sleep = idle wait per row (no CPU).
        NAMES.put("burn", new String[]{"MapOperator", "SparkMapOperator"});
        NAMES.put("sleep", new String[]{"MapOperator", "SparkMapOperator"});
        NAMES.put("filter", new String[]{"FilterOperator", "SparkFilterOperator"});
        NAMES.put("flatmap", new String[]{"FlatMapOperator", "SparkFlatMapOperator"});
        NAMES.put("reduceby", new String[]{"ReduceByOperator", "SparkReduceByOperator"});
        NAMES.put("groupby", new String[]{"MaterializedGroupByOperator", "SparkMaterializedGroupByOperator"});
        NAMES.put("globalreduce", new String[]{"GlobalReduceOperator", "SparkGlobalReduceOperator"});
        NAMES.put("count", new String[]{"CountOperator", "SparkCountOperator"});
        NAMES.put("distinct", new String[]{"DistinctOperator", "SparkDistinctOperator"});
        NAMES.put("sort", new String[]{"SortOperator", "SparkSortOperator"});
        NAMES.put("textsink", new String[]{"TextFileSink", "SparkTextFileSink"});
        NAMES.put("join", new String[]{"JoinOperator", "SparkJoinOperator"});
        NAMES.put("union", new String[]{"UnionAllOperator", "SparkUnionAllOperator"});
        NAMES.put("cartesian", new String[]{"CartesianOperator", "SparkCartesianOperator"});
        // The source itself: N rows read by the source vs 1 row (see buildPlans); --source picks text or collection.
        NAMES.put("source", new String[]{"TextFileSource", "SparkTextFileSource"});
    }

    static final Set<String> BINARY = new HashSet<>(Arrays.asList("join", "union", "cartesian"));

    /** Wayang and Spark execution operator of a config (the source operator depends on --source). */
    static String[] names(Cfg c) {
        if (c.op.equals("source") && c.source.equals("collection")) return new String[]{"CollectionSource", "SparkCollectionSource"};
        return NAMES.get(c.op);
    }

    // ------------------------------------------------------------------------------------------
    // Data (identical to the Java profiler, so both read the same files)
    // ------------------------------------------------------------------------------------------

    /**
     * One input record. Lines in the data file look like {@code id,key,value,word word word}.
     *
     * <p>equals/hashCode use only {@code key}, so the output size of {@code distinct} equals the number
     * of distinct keys and is set with --keys. No other operator here uses equals.
     */
    public static final class Row implements Serializable {
        public final long id;
        public final int key;
        public final double value;
        public final String text;

        public Row(long id, int key, double value, String text) {
            this.id = id;
            this.key = key;
            this.value = value;
            this.text = text;
        }

        public static Row parse(String line) {
            int a = line.indexOf(',');
            int b = line.indexOf(',', a + 1);
            int c = line.indexOf(',', b + 1);
            return new Row(
                    Long.parseLong(line, 0, a, 10),
                    Integer.parseInt(line, a + 1, b, 10),
                    Double.parseDouble(line.substring(b + 1, c)),
                    line.substring(c + 1));
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Row && ((Row) o).key == this.key;
        }

        @Override
        public int hashCode() {
            return Integer.hashCode(this.key);
        }

        @Override
        public String toString() {
            return this.id + "," + this.key + "," + this.value + "," + this.text;
        }
    }

    /** Makes the same rows every time for the same (rows, keys, words, seed). */
    static final class DataGen {
        private final String[] vocab;

        DataGen() {
            Random r = new Random(7);
            this.vocab = new String[2000];
            for (int i = 0; i < this.vocab.length; i++) {
                int len = 3 + r.nextInt(8);
                StringBuilder sb = new StringBuilder(len);
                for (int j = 0; j < len; j++) sb.append((char) ('a' + r.nextInt(26)));
                this.vocab[i] = sb.toString();
            }
        }

        String line(long id, Random r, int keys, int words) {
            StringBuilder sb = new StringBuilder(16 + words * 8);
            sb.append(id).append(',').append(r.nextInt(keys)).append(',')
                    .append(Math.round(r.nextDouble() * 1_000_000d) / 100d).append(',');
            for (int w = 0; w < words; w++) {
                if (w > 0) sb.append(' ');
                sb.append(this.vocab[r.nextInt(this.vocab.length)]);
            }
            return sb.toString();
        }

        Path ensureFile(Path dir, long rows, int keys, int words, long seed) throws IOException {
            Files.createDirectories(dir);
            Path p = dir.resolve(String.format("rows-%d_keys-%d_words-%d_seed-%d.csv", rows, keys, words, seed));
            if (Files.exists(p)) return p;
            Path tmp = dir.resolve(p.getFileName() + ".tmp." + ProcessHandle.current().pid());
            Random r = new Random(seed);
            try (BufferedWriter w = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8)) {
                for (long i = 0; i < rows; i++) {
                    w.write(this.line(i, r, keys, words));
                    w.newLine();
                }
            }
            try {
                Files.move(tmp, p);
            } catch (IOException e) { // another run made it first
                Files.deleteIfExists(tmp);
            }
            return p;
        }

        List<Row> inMemory(long rows, int keys, int words, long seed) {
            Random r = new Random(seed);
            List<Row> list = new ArrayList<>((int) rows);
            for (long i = 0; i < rows; i++) list.add(Row.parse(this.line(i, r, keys, words)));
            return list;
        }
    }

    // ------------------------------------------------------------------------------------------
    // JVM probes
    // ------------------------------------------------------------------------------------------

    static final com.sun.management.ThreadMXBean TMX =
            (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
    static final com.sun.management.OperatingSystemMXBean OSMX =
            (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    static final CompilationMXBean JIT = ManagementFactory.getCompilationMXBean();
    static final ClassLoadingMXBean CLS = ManagementFactory.getClassLoadingMXBean();

    /**
     * Marks the moment the first record leaves the source, on whichever Spark task thread gets there
     * first. The "exec" metrics start here, so they leave out Wayang's plan optimization and Spark's job
     * set-up. In local mode the tasks run in this JVM, so a static field is visible to them.
     */
    static final class Tap {
        static final AtomicBoolean fired = new AtomicBoolean();
        static volatile long wallNs, processCpuNs, totalAllocBytes, jitMs, gcMs;
        // Sums over the jobs of one measured run (the union baseline runs two jobs).
        static long sumWall, sumCpu, sumAlloc, sumJit, sumGc;
        static boolean allFired;
        /** OS counters over the same window (first record to job end), summed over the jobs; null = no OS probe. */
        static OsProbe os;
        static volatile OsSnap osAtFire;
        static OsWindow osExec;

        static void resetRun() {
            sumWall = sumCpu = sumAlloc = sumJit = sumGc = 0;
            allFired = true;
            osExec = new OsWindow();
        }

        static void reset() {
            fired.set(false);
            osAtFire = null;
        }

        static void fire() {
            if (!fired.compareAndSet(false, true)) return;
            // OS counters first (~20 us with the helper in --serve mode), so the reading is not inside the timed window.
            if (os != null) osAtFire = os.snapshot();
            wallNs = System.nanoTime();
            processCpuNs = OSMX.getProcessCpuTime();
            totalAllocBytes = TMX.getTotalThreadAllocatedBytes();
            jitMs = jitTotalMs();
            gcMs = gcTotalMs();
        }

        /** Called on the driver right after one job ends. */
        static void endJob() {
            if (!fired.get()) {
                allFired = false;
                return;
            }
            sumWall += System.nanoTime() - wallNs;
            sumCpu += OSMX.getProcessCpuTime() - processCpuNs;
            sumAlloc += TMX.getTotalThreadAllocatedBytes() - totalAllocBytes;
            sumJit += jitTotalMs() - jitMs;
            sumGc += gcTotalMs() - gcMs;
            if (os != null && osAtFire != null) osExec.add(osAtFire, os.snapshot()); // after the clocks above
        }
    }

    static final List<GarbageCollectorMXBean> GCS = ManagementFactory.getGarbageCollectorMXBeans();

    /** JIT compile time of this JVM so far (all compiler threads), ms. */
    /** JIT time inside a run's measured window, in % of its wall_exec_ns (0 when it is at most 1 ms or unknown). */
    static double jitExecPct(Map<String, Object> m) {
        Object j = m.get("jit_compile_exec_ms"), w = m.get("wall_exec_ns");
        if (!(j instanceof Number) || !(w instanceof Number)) return 0;
        double jit = ((Number) j).doubleValue();
        return jit <= 1 ? 0 : 100.0 * jit / Math.max(1.0, ((Number) w).doubleValue() / 1e6);
    }

    static long jitTotalMs() {
        return JIT != null && JIT.isCompilationTimeMonitoringSupported() ? JIT.getTotalCompilationTime() : 0;
    }

    /** GC time of this JVM so far (all collectors), ms. */
    static long gcTotalMs() {
        long t = 0;
        for (GarbageCollectorMXBean gc : GCS) t += Math.max(0, gc.getCollectionTime());
        return t;
    }

    /** Output records counted by the sink (or by the text sink's formatter). */
    static final AtomicLong OUT_ROWS = new AtomicLong();

    /** Largest live heap right after a GC during the measured run, plus the longest GC pause. */
    static final class LiveHeap {
        static volatile boolean measuring;
        static volatile long maxLiveAfterGc;
        static volatile long maxGcPauseMs;
        static final Set<String> heapPools = new HashSet<>();

        static void install() {
            for (MemoryPoolMXBean p : ManagementFactory.getMemoryPoolMXBeans()) {
                if (p.getType() == MemoryType.HEAP) heapPools.add(p.getName());
            }
            for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
                if (!(gc instanceof NotificationEmitter)) continue;
                ((NotificationEmitter) gc).addNotificationListener((n, h) -> {
                    if (!measuring) return;
                    if (!GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION.equals(n.getType())) return;
                    GarbageCollectionNotificationInfo info =
                            GarbageCollectionNotificationInfo.from((CompositeData) n.getUserData());
                    long live = 0;
                    for (Map.Entry<String, MemoryUsage> e : info.getGcInfo().getMemoryUsageAfterGc().entrySet()) {
                        if (heapPools.contains(e.getKey())) live += e.getValue().getUsed();
                    }
                    if (live > maxLiveAfterGc) maxLiveAfterGc = live;
                    long pause = info.getGcInfo().getDuration();
                    if (pause > maxGcPauseMs) maxGcPauseMs = pause;
                }, null, null);
            }
        }
    }

    /**
     * GC-independent name of a collector, so every garbage collector fills the same columns:
     * young (G1 Young Generation, Copy, PS Scavenge), old (G1 Old Generation, MarkSweepCompact, PS MarkSweep),
     * other (for example ZGC Cycles/Pauses).
     */
    static String gcKind(String name) {
        String n = name.toLowerCase();
        if (n.contains("young") || n.equals("copy") || n.contains("scavenge") || n.contains("parnew")) return "young";
        if (n.contains("old") || n.contains("marksweep")) return "old";
        return "other";
    }

    /** GC-independent name of a heap pool: eden, survivor, old (G1 Old Gen, Tenured Gen, PS Old Gen) or other_heap. */
    static String heapPoolKind(String name) {
        String n = name.toLowerCase();
        if (n.contains("eden")) return "eden";
        if (n.contains("survivor")) return "survivor";
        if (n.contains("old") || n.contains("tenured")) return "old";
        return "other_heap";
    }

    /** JVM counters that only grow, read before and after a run. */
    static Map<String, Long> jvmCounters() {
        Map<String, Long> m = new TreeMap<>();
        for (String k : List.of("young", "old", "other")) {
            m.put("gc_" + k + "_count", 0L);
            m.put("gc_" + k + "_ms", 0L);
        }
        long n = 0, t = 0;
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            long cn = Math.max(0, gc.getCollectionCount()), ct = Math.max(0, gc.getCollectionTime());
            m.merge("gc_" + gcKind(gc.getName()) + "_count", cn, Long::sum);
            m.merge("gc_" + gcKind(gc.getName()) + "_ms", ct, Long::sum);
            n += cn;
            t += ct;
        }
        m.put("gc_count", n);
        m.put("gc_time_ms", t);
        if (JIT != null && JIT.isCompilationTimeMonitoringSupported()) m.put("jit_compile_ms", JIT.getTotalCompilationTime());
        m.put("classes_loaded", CLS.getTotalLoadedClassCount());
        m.put("threads_started", TMX.getTotalStartedThreadCount());
        return m;
    }

    static void resetPoolPeaks() {
        for (MemoryPoolMXBean p : ManagementFactory.getMemoryPoolMXBeans()) p.resetPeakUsage();
        TMX.resetPeakThreadCount();
    }

    /** Peak use of every memory pool since the last reset, plus heap and non-heap totals. */
    static Map<String, Long> poolPeaks() {
        Map<String, Long> m = new TreeMap<>();
        for (String k : List.of("eden", "survivor", "old", "other_heap")) m.put("pool_" + k + "_peak_bytes", 0L);
        long heap = 0, nonHeap = 0;
        for (MemoryPoolMXBean p : ManagementFactory.getMemoryPoolMXBeans()) {
            long used = p.getPeakUsage().getUsed();
            if (p.getType() == MemoryType.HEAP) {
                // Heap pools are named after the GC; store them under GC-independent names.
                m.merge("pool_" + heapPoolKind(p.getName()) + "_peak_bytes", used, Long::sum);
                heap += used;
            } else {
                m.put("pool_" + slug(p.getName()) + "_peak_bytes", used); // code cache, metaspace: same for every GC
                nonHeap += used;
            }
        }
        m.put("heap_peak_bytes", heap);
        m.put("nonheap_peak_bytes", nonHeap);
        m.put("heap_committed_bytes", ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getCommitted());
        m.put("threads_peak", (long) TMX.getPeakThreadCount());
        return m;
    }

    static String slug(String s) {
        return s.toLowerCase().replaceAll("[^a-z0-9]+", "_").replaceAll("^_|_$", "");
    }

    // ------------------------------------------------------------------------------------------
    // Spark task metrics
    // ------------------------------------------------------------------------------------------

    /**
     * Sums Spark's own metrics over every task, stage and job of one measured run. Spark reports them
     * on its listener bus, which is asynchronous; {@link #drain} waits until all events have arrived.
     */
    static final class SparkStats extends SparkListener {
        private final Map<String, Long> m = new TreeMap<>();
        /** Launch time (driver clock, epoch ms) of every task of the run, to find each job's first task. */
        private final List<Long> launchTimes = new ArrayList<>();
        /** Submission time (driver clock, epoch ms) of every Spark job of the run. */
        private final List<Long> jobStarts = new ArrayList<>();
        /** Executors that ran at least one task of the run. */
        private final Set<String> executorsUsed = new HashSet<>();

        synchronized void reset() {
            this.m.clear();
            this.launchTimes.clear();
            this.jobStarts.clear();
            this.executorsUsed.clear();
            for (String k : List.of("spark_jobs", "spark_stages", "spark_tasks", "spark_stage_tasks_max",
                    "task_run_ms", "task_run_ms_max", "task_cpu_ns", "task_deserialize_ms", "task_deserialize_cpu_ns",
                    "task_gc_ms", "task_result_bytes", "task_result_serialize_ms", "task_peak_execution_memory_bytes",
                    "task_peak_execution_memory_bytes_max", "spill_memory_bytes", "spill_disk_bytes",
                    "input_bytes", "input_records", "output_bytes", "output_records",
                    "shuffle_write_bytes", "shuffle_write_records", "shuffle_write_time_ns",
                    "shuffle_read_local_bytes", "shuffle_read_remote_bytes", "shuffle_read_remote_to_disk_bytes",
                    "shuffle_read_records", "shuffle_fetch_wait_ms")) {
                this.m.put(k, 0L);
            }
        }

        synchronized Map<String, Long> snapshot() {
            return new TreeMap<>(this.m);
        }

        private void add(String k, long v) {
            this.m.merge(k, v, Long::sum);
        }

        private void max(String k, long v) {
            this.m.merge(k, v, Math::max);
        }

        @Override
        public synchronized void onJobStart(SparkListenerJobStart e) {
            this.add("spark_jobs", 1);
            this.jobStarts.add(e.time());
        }

        @Override
        public synchronized void onStageCompleted(SparkListenerStageCompleted e) {
            this.add("spark_stages", 1);
            this.max("spark_stage_tasks_max", e.stageInfo().numTasks());
        }

        @Override
        public synchronized void onTaskEnd(SparkListenerTaskEnd e) {
            this.add("spark_tasks", 1);
            if (e.taskInfo() != null) {
                this.launchTimes.add(e.taskInfo().launchTime());
                this.executorsUsed.add(e.taskInfo().executorId());
            }
            TaskMetrics t = e.taskMetrics();
            if (t == null) return;
            this.add("task_run_ms", t.executorRunTime());
            this.max("task_run_ms_max", t.executorRunTime());
            this.add("task_cpu_ns", t.executorCpuTime());
            this.add("task_deserialize_ms", t.executorDeserializeTime());
            this.add("task_deserialize_cpu_ns", t.executorDeserializeCpuTime());
            this.add("task_gc_ms", t.jvmGCTime());
            this.add("task_result_bytes", t.resultSize());
            this.add("task_result_serialize_ms", t.resultSerializationTime());
            this.add("task_peak_execution_memory_bytes", t.peakExecutionMemory());
            this.max("task_peak_execution_memory_bytes_max", t.peakExecutionMemory());
            this.add("spill_memory_bytes", t.memoryBytesSpilled());
            this.add("spill_disk_bytes", t.diskBytesSpilled());
            this.add("input_bytes", t.inputMetrics().bytesRead());
            this.add("input_records", t.inputMetrics().recordsRead());
            this.add("output_bytes", t.outputMetrics().bytesWritten());
            this.add("output_records", t.outputMetrics().recordsWritten());
            this.add("shuffle_write_bytes", t.shuffleWriteMetrics().bytesWritten());
            this.add("shuffle_write_records", t.shuffleWriteMetrics().recordsWritten());
            this.add("shuffle_write_time_ns", t.shuffleWriteMetrics().writeTime());
            this.add("shuffle_read_local_bytes", t.shuffleReadMetrics().localBytesRead());
            this.add("shuffle_read_remote_bytes", t.shuffleReadMetrics().remoteBytesRead());
            this.add("shuffle_read_remote_to_disk_bytes", t.shuffleReadMetrics().remoteBytesReadToDisk());
            this.add("shuffle_read_records", t.shuffleReadMetrics().recordsRead());
            this.add("shuffle_fetch_wait_ms", t.shuffleReadMetrics().fetchWaitTime());
        }

        /** Earliest task launch in [fromMs, toMs] (epoch ms), or -1 if no task was launched then. */
        synchronized long firstLaunchBetween(long fromMs, long toMs) {
            long first = Long.MAX_VALUE;
            for (long t : this.launchTimes) if (t >= fromMs && t <= toMs && t < first) first = t;
            return first == Long.MAX_VALUE ? -1 : first;
        }

        /** Earliest Spark job submission in [fromMs, toMs] (epoch ms), or -1. */
        synchronized long firstJobBetween(long fromMs, long toMs) {
            long first = Long.MAX_VALUE;
            for (long t : this.jobStarts) if (t >= fromMs && t <= toMs && t < first) first = t;
            return first == Long.MAX_VALUE ? -1 : first;
        }

        synchronized int executorsUsed() {
            return this.executorsUsed.size();
        }

        /** Waits until Spark has delivered every listener event of the finished jobs; false on timeout. */
        static boolean drain(JavaSparkContext jsc) {
            try {
                jsc.sc().listenerBus().waitUntilEmpty(60_000);
                return true;
            } catch (Exception e) {
                System.err.println("[wayangprof] WARNING: Spark listener events not all delivered: " + e);
                return false;
            }
        }
    }

    // ------------------------------------------------------------------------------------------
    // Sink
    // ------------------------------------------------------------------------------------------

    /**
     * Spark sink that counts its input with {@code rdd.count()}: every partition is read in parallel on
     * the executor threads and only the count goes to the driver. It also accepts a driver-side collection
     * (the output of count and globalreduce) so no extra conversion job is added for those.
     *
     * <p>It is an execution operator placed directly in the plan, so Wayang uses it as it is.
     */
    public static final class CountingSink<T> extends LocalCallbackSink<T> implements SparkExecutionOperator {

        public CountingSink(DataSetType<T> type) {
            super(x -> { }, type);
        }

        @Override
        public Tuple<Collection<ExecutionLineageNode>, Collection<ChannelInstance>> evaluate(
                ChannelInstance[] inputs, ChannelInstance[] outputs, SparkExecutor executor,
                OptimizationContext.OperatorContext operatorContext) {
            ChannelInstance in = inputs[0];
            long n = (in instanceof RddChannel.Instance)
                    ? ((RddChannel.Instance) in).provideRdd().count()
                    : ((CollectionChannel.Instance) in).provideCollection().size();
            OUT_ROWS.addAndGet(n);
            return ExecutionOperator.modelEagerExecution(inputs, outputs, operatorContext);
        }

        @Override
        protected ExecutionOperator createCopy() {
            return new CountingSink<>(this.getType());
        }

        /**
         * Wayang's estimate must describe what this sink really runs: rdd.count() on the executors, only the count
         * goes to the driver. That is exactly SparkCountOperator, so its estimate is used. (localcallbacksink
         * would model collecting every row to the driver: 4000 cycles and 4.5 network bytes per row that are
         * never spent, which made Wayang's operator - baseline estimate negative for operators that drop rows.)
         */
        @Override
        public String getLoadProfileEstimatorConfigurationKey() {
            return LOAD_KEY;
        }

        static final String LOAD_KEY = "wayang.spark.countingsink.load";

        /**
         * Registers the sink's estimate: Wayang's own wayang.spark.count.load (same formula, same numbers), declared
         * with 0 outputs because Wayang checks that an estimate has as many outputs as its operator. Call after the
         * Spark plugin was added (it loads the defaults into the configuration).
         */
        static void registerEstimate(Configuration conf) {
            String count = conf.getStringProperty("wayang.spark.count.load");
            String sink = count.replaceFirst("\"out\"\\s*:\\s*1", "\"out\":0");
            if (sink.equals(count)) throw new IllegalStateException("unexpected wayang.spark.count.load: " + count);
            conf.setProperty(LOAD_KEY, sink);
        }

        @Override
        public List<ChannelDescriptor> getSupportedInputChannels(int index) {
            return Arrays.asList(RddChannel.UNCACHED_DESCRIPTOR, RddChannel.CACHED_DESCRIPTOR, CollectionChannel.DESCRIPTOR);
        }

        @Override
        public List<ChannelDescriptor> getSupportedOutputChannels(int index) {
            throw new UnsupportedOperationException("CountingSink has no outputs.");
        }

        @Override
        public boolean containsAction() {
            return true;
        }
    }

    // ------------------------------------------------------------------------------------------
    // OS probe
    // ------------------------------------------------------------------------------------------

    /** One reading of the OS counters for this process. */
    static final class OsSnap {
        final Map<String, Long> counters = new TreeMap<>(); // only grow: store after - before
        final Map<String, Long> gauges = new TreeMap<>();   // levels: store value after, and the change
    }

    /**
     * OS counters over one measured window. The window can have several pieces (one per job, e.g. the union
     * baseline runs two jobs): counter changes are summed, gauges are taken at the start of the first piece and
     * the end of the last one.
     */
    static final class OsWindow {
        final Map<String, Long> counters = new TreeMap<>();
        Map<String, Long> gaugesBefore, gaugesAfter;
        int pieces;

        void add(OsSnap from, OsSnap to) {
            if (from == null || to == null) return;
            to.counters.forEach((k, v) -> {
                Long before = from.counters.get(k);
                Long d = before == null ? null : v - before;
                if (d != null && d < 0 && k.equals("energy_pkg_nj") && OsProbe.raplRangeNj > 0) d += OsProbe.raplRangeNj;
                if (this.pieces == 0) this.counters.put(k, d);
                else {
                    Long acc = this.counters.get(k);
                    this.counters.put(k, acc == null || d == null ? null : acc + d);
                }
            });
            if (this.gaugesBefore == null) this.gaugesBefore = from.gauges;
            this.gaugesAfter = to.gauges;
            this.pieces++;
        }

        /** Writes os_window, os_<counter> and os_<gauge>_after / _delta. */
        void putInto(Map<String, Object> m, String window) {
            m.put("os_window", window);
            this.counters.forEach((k, v) -> m.put("os_" + k, v));
            if (this.gaugesAfter == null) return;
            this.gaugesAfter.forEach((k, v) -> {
                Long before = this.gaugesBefore.get(k);
                m.put("os_" + k + "_after", v);
                m.put("os_" + k + "_delta", before == null ? null : v - before);
            });
        }
    }

    static final class OsProbe {
        final String helper; // path to pidrusage (macOS), or null
        final long pid = ProcessHandle.current().pid();
        /** Where Linux counters are read (overridable, so the parsing can be tested with sample files). */
        static final String PROC_ROOT = System.getProperty("wayangprof.procRoot", "/proc");
        static final String RAPL_PATH = System.getProperty("wayangprof.raplPath", "/sys/class/powercap/intel-rapl:0/energy_uj");
        /** RAPL's counter wraps around at this value; a negative difference is corrected by adding it. */
        static volatile long raplRangeNj;
        final boolean linux = Files.isReadable(Paths.get(PROC_ROOT, "self", "stat"));
        /**
         * The helper kept running in --serve mode: a reading is a pipe round trip (~20 us) instead of a new process
         * (several ms), so the counters can be read right where the measured work starts and ends. Null: start one
         * helper per reading (older helper without --serve).
         */
        private Process server;
        private BufferedWriter toServer;
        private BufferedReader fromServer;

        OsProbe(String helper) {
            this.helper = (helper != null && new File(helper).canExecute()) ? helper : null;
            if (this.helper != null) this.startServer();
        }

        private void startServer() {
            try {
                Process p = new ProcessBuilder(this.helper, "--serve").redirectError(ProcessBuilder.Redirect.DISCARD).start();
                this.toServer = new BufferedWriter(new java.io.OutputStreamWriter(p.getOutputStream(), StandardCharsets.US_ASCII));
                this.fromServer = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.US_ASCII));
                this.server = p;
                String first = this.ask(this.pid);
                if (first == null || !first.contains("c:user_ns=")) throw new IOException("no answer");
            } catch (IOException e) {
                System.err.println("[wayangprof] pidrusage --serve not available (rebuild native/pidrusage); starting it per reading");
                if (this.server != null) this.server.destroy();
                this.server = null;
            }
        }

        String kind() {
            return this.helper != null ? "macos-proc_pid_rusage" : this.linux ? "linux-procfs" : "none";
        }

        /** One reading of this JVM's own counters. */
        OsSnap snapshot() {
            OsSnap s = new OsSnap();
            if (this.helper != null) this.readMac(this.pid, s);
            else if (this.linux) this.readLinux(s);
            return s;
        }

        /** One reading of another process of the same user (macOS helper only), or null. */
        OsSnap snapshotOf(long otherPid) {
            if (this.helper == null || otherPid <= 0) return null;
            OsSnap s = new OsSnap();
            return this.readMac(otherPid, s) ? s : null;
        }

        private synchronized String ask(long p) throws IOException {
            this.toServer.write(Long.toString(p));
            this.toServer.newLine();
            this.toServer.flush();
            return this.fromServer.readLine();
        }

        private boolean readMac(long p, OsSnap s) {
            try {
                String line = null;
                if (this.server != null) {
                    try {
                        line = this.ask(p);
                    } catch (IOException e) {
                        System.err.println("[wayangprof] pidrusage --serve stopped (" + e + "); starting it per reading");
                        this.server = null;
                    }
                }
                if (this.server == null) {
                    Process proc = new ProcessBuilder(this.helper, Long.toString(p)).redirectErrorStream(true).start();
                    try (BufferedReader r = new BufferedReader(new InputStreamReader(proc.getInputStream()))) {
                        line = r.readLine();
                    }
                    proc.waitFor();
                }
                if (line == null || line.startsWith("error")) return false;
                for (String item : line.trim().split(" ")) {
                    int colon = item.indexOf(':'), eq = item.indexOf('=');
                    if (colon != 1 || eq < 0) continue;
                    String name = item.substring(2, eq);
                    long v = Long.parseLong(item.substring(eq + 1));
                    (item.charAt(0) == 'g' ? s.gauges : s.counters).put(name, v);
                }
                return true;
            } catch (Exception e) {
                System.err.println("pidrusage failed: " + e);
                return false;
            }
        }

        /** "0-3,8,10-11" (Cpus_allowed_list) -> {0,1,2,3,8,10,11}; empty if missing or unreadable. */
        static java.util.Set<Integer> parseCpuList(String list) {
            java.util.Set<Integer> out = new java.util.HashSet<>();
            if (list == null || list.isEmpty()) return out;
            try {
                for (String part : list.split(",")) {
                    String[] ab = part.trim().split("-");
                    int a = Integer.parseInt(ab[0]), b = ab.length > 1 ? Integer.parseInt(ab[1]) : a;
                    for (int i = a; i <= b; i++) out.add(i);
                }
            } catch (NumberFormatException e) {
                out.clear();
            }
            return out;
        }

        private void readLinux(OsSnap s) {
            Path proc = Paths.get(PROC_ROOT);
            try {
                // Disk and syscall counters of this process. Needs task I/O accounting in the kernel, which some
                // VMs and containers lack: then only these columns stay empty.
                Path io = proc.resolve("self/io");
                if (Files.isReadable(io)) {
                    for (String l : Files.readAllLines(io)) {  // rchar, wchar, syscr, syscw, read_bytes, write_bytes, ...
                        String[] kv = l.split(":\\s*");
                        if (kv.length != 2) continue;
                        String name;
                        switch (kv[0]) {
                            case "read_bytes": name = "disk_read_bytes"; break;
                            case "write_bytes": name = "disk_write_bytes"; break;
                            case "rchar": name = "logical_read_bytes"; break;
                            case "wchar": name = "logical_write_bytes"; break;
                            case "syscr": name = "syscalls_read"; break;
                            case "syscw": name = "syscalls_write"; break;
                            default: name = kv[0]; break;
                        }
                        s.counters.put(name, Long.parseLong(kv[1].trim()));
                    }
                }
                // /proc/self/stat after the ")": index 7 minflt, 9 majflt, 11 utime, 12 stime (clock ticks of 10 ms)
                String stat = new String(Files.readAllBytes(proc.resolve("self/stat")), StandardCharsets.UTF_8);
                String[] f = stat.substring(stat.lastIndexOf(')') + 2).trim().split("\\s+");
                s.counters.put("page_faults", Long.parseLong(f[7]));
                s.counters.put("pageins", Long.parseLong(f[9]));
                s.counters.put("user_ns", Long.parseLong(f[11]) * 10_000_000L);
                s.counters.put("system_ns", Long.parseLong(f[12]) * 10_000_000L);
                String allowedList = null;  // CPUs this process may run on (its lane when pinned with taskset)
                for (String l : Files.readAllLines(proc.resolve("self/status"))) {
                    String[] kv = l.split(":\\s*");
                    if (kv.length != 2) continue;
                    String v = kv[1].trim().split("\\s+")[0];
                    switch (kv[0]) {
                        case "Cpus_allowed_list": allowedList = v; break;
                        case "voluntary_ctxt_switches": s.counters.put("context_switches_voluntary", Long.parseLong(v)); break;
                        case "nonvoluntary_ctxt_switches": s.counters.put("context_switches_involuntary", Long.parseLong(v)); break;
                        case "VmRSS": s.gauges.put("resident_bytes", Long.parseLong(v) * 1024); break;
                        case "VmHWM": s.gauges.put("lifetime_max_resident_bytes", Long.parseLong(v) * 1024); break;
                        case "VmSize": s.gauges.put("virtual_bytes", Long.parseLong(v) * 1024); break;
                        case "VmData": s.gauges.put("data_bytes", Long.parseLong(v) * 1024); break;
                        case "Threads": s.gauges.put("threads", Long.parseLong(v)); break;
                        default: break;
                    }
                }
                // Whole machine, from /proc/stat (clock ticks of 10 ms): busy time of all CPUs (sys_busy_ns) and of the
                // CPUs this process may run on (lane_busy_ns, only when pinned to a subset), time waiting for disk, and
                // steal = time the hypervisor gave this VM's CPUs to other VMs. Busy time minus this process's own CPU
                // time is what OTHER processes ran meanwhile: analyze.py turns it into foreign_cpu_cores and flags
                // disturbed runs. Steal > 0 also means the run was disturbed.
                java.util.Set<Integer> allowed = parseCpuList(allowedList);
                long machineCpus = 0, laneCpus = 0, laneBusy = 0;
                for (String l : Files.readAllLines(proc.resolve("stat"))) {
                    if (!l.startsWith("cpu")) continue;
                    String[] c = l.trim().split("\\s+");  // cpuN user nice system idle iowait irq softirq steal ...
                    if (c.length < 8) continue;
                    long busy = (Long.parseLong(c[1]) + Long.parseLong(c[2]) + Long.parseLong(c[3])
                            + Long.parseLong(c[6]) + Long.parseLong(c[7])) * 10_000_000L;
                    if (c[0].equals("cpu")) {
                        s.counters.put("sys_busy_ns", busy);
                        s.counters.put("sys_iowait_ns", Long.parseLong(c[5]) * 10_000_000L);
                        if (c.length > 8) s.counters.put("sys_steal_ns", Long.parseLong(c[8]) * 10_000_000L);
                    } else if (Character.isDigit(c[0].charAt(3))) {
                        machineCpus++;  // cpu0, cpu1, ...: the whole machine, unlike -XX:ActiveProcessorCount
                        if (allowed.contains(Integer.parseInt(c[0].substring(3)))) {
                            laneCpus++;
                            laneBusy += busy;
                        }
                    }
                }
                if (machineCpus > 0) s.gauges.put("sys_cpus", machineCpus);
                if (laneCpus > 0 && laneCpus < machineCpus) {
                    s.counters.put("lane_busy_ns", laneBusy);
                    s.gauges.put("lane_cpus", laneCpus);
                }
                // The same busy time in ns, from /proc/schedstat (7th field of each cpuN line: time tasks ran on that
                // CPU), without /proc/stat's 10 ms ticks, so short runs can be judged too (common/run_checks.py).
                try {
                    long sysRun = 0, laneRun = 0;
                    int n = 0;
                    for (String l : Files.readAllLines(proc.resolve("schedstat"))) {
                        if (!l.startsWith("cpu")) continue;
                        String[] c = l.trim().split("\\s+");
                        if (c.length < 8 || !Character.isDigit(c[0].charAt(3))) continue;
                        long run = Long.parseLong(c[7]);
                        sysRun += run;
                        n++;
                        if (allowed.contains(Integer.parseInt(c[0].substring(3)))) laneRun += run;
                    }
                    if (n == machineCpus && n > 0) {
                        s.counters.put("sys_run_ns", sysRun);
                        if (laneCpus > 0 && laneCpus < machineCpus) s.counters.put("lane_run_ns", laneRun);
                    }
                } catch (Exception e) {
                    // no /proc/schedstat (kernel without schedstats): the tick counters above are used
                }
                // RAPL energy of the whole CPU package (not only this process), if readable.
                Path rapl = Paths.get(RAPL_PATH);
                if (Files.isReadable(rapl)) {
                    s.counters.put("energy_pkg_nj", Long.parseLong(Files.readAllLines(rapl).get(0).trim()) * 1000L);
                    Path range = rapl.resolveSibling("max_energy_range_uj");
                    if (raplRangeNj == 0 && Files.isReadable(range)) {
                        raplRangeNj = Long.parseLong(Files.readAllLines(range).get(0).trim()) * 1000L;
                    }
                }
            } catch (Exception e) {
                System.err.println("procfs read failed: " + e);
            }
        }
    }

    // ------------------------------------------------------------------------------------------
    // Config
    // ------------------------------------------------------------------------------------------

    static final class Cfg {
        String op = "filter";
        String source = "text";          // text | collection
        long rows = 100_000;
        long rightRows = -1;             // binary operators; -1 = same as rows
        int keys = 1000;
        double sel = 0.5;                // filter selectivity
        int words = 8;                   // words per row (flatmap fan-out and row width)
        int warmup = 3;
        int reps = 7;
        int maxReps = 0;                 // adaptive pairs: up to this many while the cost is unclear (0 = off)
        double maxRepSec = 120;          // and at most this long measuring pairs
        String cores = "all";            // Spark task threads: local[N] or local[*]
        Path dataDir = Paths.get("data");
        Path out = Paths.get("raw.csv");
        Path tmpDir = Paths.get(System.getProperty("java.io.tmpdir"));
        String pidrusage = null;
        String coldCmd = null;
        String resource = "default";
        String tag = "";
        boolean estimateOnly = false;    // only write Wayang's estimates for both plans to --out, run nothing
        long work = 1000;                // test operators: burn = loop iterations per row, sleep = microseconds per row
        // Standalone cluster (null = local mode): executors x executor cores, one executor per worker.
        String clusterMaster = null;     // spark://host:port
        int executors = 0;
        int executorCores = 0;
        String executorMemory = "4g";
        // Extra warm-up runs (no measurements) until each plan has read this many input rows, so small
        // configs are measured with JIT-compiled code too. At most maxExtraWarmup runs or 10 s.
        long minWarmupRows = 3_000_000;
        int maxExtraWarmup = 20;
        long spinUpMs = 50;              // CPU spin right before every measured run, see spinUp()
        // JIT-quiet warm-up (see main): more pairs until the JIT time inside the measured window is below
        // jitQuietPct % of wall_exec_ns (local mode; in cluster mode the executors' JIT is not visible here).
        double jitQuietPct = 5;
        int maxJitWarmup = 15;
        long jitWarmupSec = 60;
        String udf = "plain";            // function family of map/filter/flatmap, see rowWork()
        int executorWaitSec = 300;       // cluster / Kubernetes: how long to wait for all executors

        /** op, or op:udf:work for a UDF family, e.g. map:csv:4. */
        String opSpec() {
            return this.udf.equals("plain") ? this.op : this.op + ":" + this.udf + ":" + this.work;
        }

        boolean kubernetes() {
            return this.clusterMaster != null && this.clusterMaster.startsWith("k8s://");
        }

        boolean binary() {
            return BINARY.contains(this.op);
        }

        boolean cluster() {
            return this.clusterMaster != null;
        }

        int coreCount() {
            if (this.cluster()) return this.executors * this.executorCores;
            return this.cores.equals("all") ? Runtime.getRuntime().availableProcessors() : Integer.parseInt(this.cores);
        }

        String master() {
            if (this.cluster()) return this.clusterMaster;
            return this.cores.equals("all") ? "local[*]" : "local[" + this.cores + "]";
        }

        String configId() {
            return String.format("%s|%s|%s|r%d|rr%d|k%d|s%s|w%d", this.resource, this.opSpec(), this.source, this.rows,
                    this.binary() ? this.rightRows : 0, this.keys,
                    this.op.equals("filter") ? Double.toString(this.sel) : "-", this.words);
        }
    }

    static Cfg parseArgs(String[] args) {
        Cfg c = new Cfg();
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            String v = (i + 1 < args.length) ? args[i + 1] : null;
            switch (a) {
                case "--op": c.op = v; i++; break;
                case "--source": c.source = v; i++; break;
                case "--rows": c.rows = Long.parseLong(v); i++; break;
                case "--right-rows": c.rightRows = Long.parseLong(v); i++; break;
                case "--keys": c.keys = Integer.parseInt(v); i++; break;
                case "--sel": c.sel = Double.parseDouble(v); i++; break;
                case "--words": c.words = Integer.parseInt(v); i++; break;
                case "--warmup": c.warmup = Integer.parseInt(v); i++; break;
                case "--reps": c.reps = Integer.parseInt(v); i++; break;
                case "--max-reps": c.maxReps = Integer.parseInt(v); i++; break;
                case "--max-rep-sec": c.maxRepSec = Double.parseDouble(v); i++; break;
                case "--cores": c.cores = v; i++; break;
                case "--data-dir": c.dataDir = Paths.get(v); i++; break;
                case "--out": c.out = Paths.get(v); i++; break;
                case "--tmp-dir": c.tmpDir = Paths.get(v); i++; break;
                case "--pidrusage": c.pidrusage = v; i++; break;
                case "--cold-cmd": c.coldCmd = v; i++; break;
                case "--resource": c.resource = v; i++; break;
                case "--tag": c.tag = v; i++; break;
                case "--estimate-only": c.estimateOnly = true; break;
                case "--work": c.work = Long.parseLong(v); i++; break;
                case "--master": c.clusterMaster = v; i++; break;
                case "--executors": c.executors = Integer.parseInt(v); i++; break;
                case "--executor-cores": c.executorCores = Integer.parseInt(v); i++; break;
                case "--executor-memory": c.executorMemory = v; i++; break;
                case "--min-warmup-rows": c.minWarmupRows = Long.parseLong(v); i++; break;
                case "--max-extra-warmup": c.maxExtraWarmup = Integer.parseInt(v); i++; break;
                case "--spin-up-ms": c.spinUpMs = Long.parseLong(v); i++; break;
                case "--udf": c.udf = v; i++; break;
                case "--jit-quiet-pct": c.jitQuietPct = Double.parseDouble(v); i++; break;
                case "--max-jit-warmup": c.maxJitWarmup = Integer.parseInt(v); i++; break;
                case "--jit-warmup-sec": c.jitWarmupSec = Long.parseLong(v); i++; break;
                case "--executor-wait-sec": c.executorWaitSec = Integer.parseInt(v); i++; break;
                case "-h": case "--help": usage(); System.exit(0); break;
                default: System.err.println("Unknown argument: " + a); usage(); System.exit(2);
            }
        }
        if (!NAMES.containsKey(c.op)) {
            System.err.println("Unknown operator: " + c.op);
            usage();
            System.exit(2);
        }
        if (!c.source.equals("text") && !c.source.equals("collection")) {
            System.err.println("--source must be text or collection");
            System.exit(2);
        }
        if (!c.cores.equals("all") && !c.cores.matches("[1-9][0-9]*")) {
            System.err.println("--cores must be a positive number or all");
            System.exit(2);
        }
        if (c.cluster() && (!(c.clusterMaster.startsWith("spark://") || c.clusterMaster.startsWith("k8s://"))
                || c.executors < 1 || c.executorCores < 1)) {
            System.err.println("--master needs spark://host:port or k8s://https://host:port, --executors N and --executor-cores C");
            System.exit(2);
        }
        if (!UDFS.contains(c.udf)) {
            System.err.println("--udf must be one of " + UDFS);
            System.exit(2);
        }
        if (!c.udf.equals("plain") && !UDF_OPS.contains(c.op)) {
            System.err.println("--udf only applies to " + UDF_OPS);
            System.exit(2);
        }
        if (c.rightRows < 0) c.rightRows = c.rows;
        c.keys = Math.max(1, c.keys);
        return c;
    }

    static void usage() {
        System.err.println("Usage: SparkOperatorProfiler --op <op> [--source text|collection] [--rows N] [--right-rows N]\n"
                + "         [--keys K] [--sel S] [--words W] [--warmup N] [--reps N] [--max-reps N] [--max-rep-sec S] [--cores N|all] [--data-dir D]\n"
                + "         [--out raw.csv] [--tmp-dir D] [--pidrusage path] [--cold-cmd \"sudo -n purge\"]\n"
                + "         [--resource label] [--tag t] [--min-warmup-rows N] [--max-extra-warmup N] [--spin-up-ms 50]\n"
                + "         [--udf plain|csv|date|regex|split|burn --work N]  (map/filter/flatmap UDF family, N repeats)\n"
                + "         [--jit-quiet-pct 5] [--max-jit-warmup 15] [--jit-warmup-sec 60]\n"
                + "         [--master spark://host:port | k8s://https://host:port --executors N --executor-cores C\n"
                + "          --executor-memory 4g [--executor-wait-sec 300]]\n"
                + "                             (standalone cluster / Kubernetes client mode instead of local mode)\n"
                + "         [--estimate-only]   (write only Wayang's estimates for the baseline and operator plan to --out)\n"
                + "Operators: " + NAMES.keySet());
    }

    // ------------------------------------------------------------------------------------------
    // Plans
    // ------------------------------------------------------------------------------------------

    static final class Inputs {
        String leftUrl, rightUrl;            // text mode
        List<Row> leftRows, rightRows;       // collection mode
        long leftBytes, rightBytes;          // size of the input on disk (text) or as text (collection)
        String tinyUrl;                      // op "source": the baseline's 1-row input
        List<Row> tinyRows;
    }

    /** source -> parse/tap. Returns the tap operator; its output 0 carries Rows. */
    static Operator sourceBranch(Cfg c, Inputs in, boolean left) {
        if (c.source.equals("text")) {
            TextFileSource src = new TextFileSource(left ? in.leftUrl : in.rightUrl);
            MapOperator<String, Row> parse = new MapOperator<>(line -> {
                if (!Tap.fired.get()) Tap.fire();
                return Row.parse(line);
            }, String.class, Row.class);
            src.connectTo(0, parse, 0);
            return parse;
        }
        CollectionSource<Row> src = new CollectionSource<>(left ? in.leftRows : in.rightRows, Row.class);
        MapOperator<Row, Row> tap = new MapOperator<>(r -> {
            if (!Tap.fired.get()) Tap.fire();
            return r;
        }, Row.class, Row.class);
        src.connectTo(0, tap, 0);
        return tap;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static Operator countingSink(DataSetType<?> type) {
        return new CountingSink(type);
    }

    // ------------------------------------------------------------------------------------------
    // UDF families: functions that do realistic per-row work, so the data covers cheap and expensive
    // functions. Their cost per row is measured on a sample (UdfCostProbe) and written as udf_ns_per_row.
    // ------------------------------------------------------------------------------------------

    // Families by what the static analysis (UdfStaticAnalysis) calls them, so the data has every kind:
    //   trivial: arith, cmp (math up to 8 terms)   fixed: decimal (math at 16 terms: > 300 instructions)
    //   data-dependent: csv, date, regex, split, burn, substr, concat, lookup; composite (several kinds of calls,
    //   branches, nested loops, collections): record, wordstats
    // arith / cmp / math / decimal are straight-line code (no loop): work = number of unrolled terms (1, 2, 4, 8, 16).
    static final List<String> UDFS = List.of("plain", "csv", "date", "regex", "split", "burn",
            "arith", "cmp", "math", "decimal", "substr", "concat", "lookup", "record", "wordstats",
            "resplit", "numparse", "json", "hash", "format", "editdist", "accum");

    /** A small dimension table for the lookup family (key -> name), like a join with a tiny table inside a UDF. */
    static final int DIM_SIZE = 1000;
    static final java.util.HashMap<Integer, String> DIM = new java.util.HashMap<>();
    static final java.util.HashSet<Integer> DIM_LENGTHS = new java.util.HashSet<>();
    static {
        for (int i = 0; i < DIM_SIZE; i++) DIM.put(i, "name-" + Integer.toString(i * 7919, 36));
        for (int i = 0; i < 400; i += 3) DIM_LENGTHS.add(i);
    }
    static final Set<String> UDF_OPS = Set.of("map", "filter", "flatmap");

    /** Not final, so the JIT cannot prove that a comparison with it is always false and drop the work. */
    static long NEVER = Long.MIN_VALUE;

    static final java.util.regex.Pattern SPLIT_RE = java.util.regex.Pattern.compile("[aeiou]+|\\s+");
    static final java.util.regex.Pattern WORD_RE = java.util.regex.Pattern.compile("([a-e])[a-z]*([aeiou])[a-z]{2,}");

    /** The per-row work of one UDF family. */
    interface RowWork extends java.util.function.ToLongFunction<Row>, Serializable {
    }

    /** yyyy-mm-dd for a number, in 1992-1998 like the TPC-H dates. */
    static String date(long x) {
        long y = 1992 + Math.floorMod(x, 7), m = 1 + Math.floorMod(x / 7, 12), d = 1 + Math.floorMod(x / 84, 28);
        return y + (m < 10 ? "-0" : "-") + m + (d < 10 ? "-0" : "-") + d;
    }

    /**
     * Work of a UDF family, repeated {@code work} times per row; the result depends on the row so it cannot be
     * hoisted. csv: write the row as a |-separated line with a date and parse it back, as a TPC-H parse map does.
     * date: parse a date string and do calendar arithmetic (GregorianCalendar, as the TPC-H examples do). regex: find
     * matching words in the text. split: split the text into words and upper-case them. burn: CPU loop of work x BURN_UNIT
     * iterations (not repeated).
     */
    static RowWork rowWork(String udf, long work) {
        final int n = (int) work;
        switch (udf) {
            case "csv":
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        String line = r.id + "|" + r.key + "|" + r.value + "|" + date(r.id + i) + "|" + r.text;
                        String[] f = line.split("\\|");
                        String[] ymd = f[3].split("-");
                        h += Long.parseLong(f[0]) + Integer.parseInt(f[1]) + (long) Double.parseDouble(f[2])
                                + Integer.parseInt(ymd[0]) * 372 + Integer.parseInt(ymd[1]) * 31 + Integer.parseInt(ymd[2])
                                + f[4].length();
                    }
                    return h;
                };
            case "date":
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        String[] ymd = date(r.id + r.key + i).split("-");
                        java.util.GregorianCalendar cal = new java.util.GregorianCalendar(
                                Integer.parseInt(ymd[0]), Integer.parseInt(ymd[1]) - 1, Integer.parseInt(ymd[2]));
                        cal.add(java.util.Calendar.DAY_OF_MONTH, 90);
                        h += cal.getTimeInMillis();
                    }
                    return h;
                };
            case "regex":
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        java.util.regex.Matcher m = WORD_RE.matcher(r.text);
                        while (m.find()) h += m.end() + i;
                    }
                    return h;
                };
            case "split":
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        for (String w : r.text.split(" ")) h += w.toUpperCase().hashCode();
                    }
                    return h;
                };
            case "burn":
                return r -> {
                    burn(work * BURN_UNIT);   // work 1 .. 16 -> ~0.3 .. 6 us per row, the range of the other families
                    return BURN_SINK ^ r.id;
                };
            case "arith":
                switch (n) {
                    case 1: return r -> { long h = 0; h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 0e-3) * (1.0 + (r.id % 9) * 0.01)); return h; };
                    case 2: return r -> { long h = 0; h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 0e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 1e-3) * (1.0 + (r.id % 9) * 0.01)); return h; };
                    case 4: return r -> { long h = 0; h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 0e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 1e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 2e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 3e-3) * (1.0 + (r.id % 9) * 0.01)); return h; };
                    case 8: return r -> { long h = 0; h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 0e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 1e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 2e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 3e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 4e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 5e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 6e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 7e-3) * (1.0 + (r.id % 9) * 0.01)); return h; };
                    case 16: return r -> { long h = 0; h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 0e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 1e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 2e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 3e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 4e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 5e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 6e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 7e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 8e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 9e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 10e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 11e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 12e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 13e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 14e-3) * (1.0 + (r.id % 9) * 0.01)); h += (long) (r.value * (1.0 - (r.key % 11) * 0.01 + 15e-3) * (1.0 + (r.id % 9) * 0.01)); return h; };
                    default: throw new IllegalArgumentException("arith needs work 1, 2, 4, 8 or 16, not " + n);
                }
            case "cmp":
                switch (n) {
                    case 1: return r -> { long h = 0; h += (((r.key % 13) < 5 && r.value > 0.0) || (r.id & 255) == 0) ? 1 : 0; return h; };
                    case 2: return r -> { long h = 0; h += (((r.key % 13) < 5 && r.value > 0.0) || (r.id & 255) == 0) ? 1 : 0; h += (((r.key % 14) < 6 && r.value > 100.0) || (r.id & 255) == 1) ? 2 : 0; return h; };
                    case 4: return r -> { long h = 0; h += (((r.key % 13) < 5 && r.value > 0.0) || (r.id & 255) == 0) ? 1 : 0; h += (((r.key % 14) < 6 && r.value > 100.0) || (r.id & 255) == 1) ? 2 : 0; h += (((r.key % 15) < 7 && r.value > 200.0) || (r.id & 255) == 2) ? 3 : 0; h += (((r.key % 16) < 8 && r.value > 300.0) || (r.id & 255) == 3) ? 4 : 0; return h; };
                    case 8: return r -> { long h = 0; h += (((r.key % 13) < 5 && r.value > 0.0) || (r.id & 255) == 0) ? 1 : 0; h += (((r.key % 14) < 6 && r.value > 100.0) || (r.id & 255) == 1) ? 2 : 0; h += (((r.key % 15) < 7 && r.value > 200.0) || (r.id & 255) == 2) ? 3 : 0; h += (((r.key % 16) < 8 && r.value > 300.0) || (r.id & 255) == 3) ? 4 : 0; h += (((r.key % 17) < 9 && r.value > 400.0) || (r.id & 255) == 4) ? 5 : 0; h += (((r.key % 18) < 10 && r.value > 500.0) || (r.id & 255) == 5) ? 6 : 0; h += (((r.key % 19) < 11 && r.value > 600.0) || (r.id & 255) == 6) ? 7 : 0; h += (((r.key % 20) < 5 && r.value > 700.0) || (r.id & 255) == 7) ? 8 : 0; return h; };
                    case 16: return r -> { long h = 0; h += (((r.key % 13) < 5 && r.value > 0.0) || (r.id & 255) == 0) ? 1 : 0; h += (((r.key % 14) < 6 && r.value > 100.0) || (r.id & 255) == 1) ? 2 : 0; h += (((r.key % 15) < 7 && r.value > 200.0) || (r.id & 255) == 2) ? 3 : 0; h += (((r.key % 16) < 8 && r.value > 300.0) || (r.id & 255) == 3) ? 4 : 0; h += (((r.key % 17) < 9 && r.value > 400.0) || (r.id & 255) == 4) ? 5 : 0; h += (((r.key % 18) < 10 && r.value > 500.0) || (r.id & 255) == 5) ? 6 : 0; h += (((r.key % 19) < 11 && r.value > 600.0) || (r.id & 255) == 6) ? 7 : 0; h += (((r.key % 20) < 5 && r.value > 700.0) || (r.id & 255) == 7) ? 8 : 0; h += (((r.key % 21) < 6 && r.value > 800.0) || (r.id & 255) == 8) ? 9 : 0; h += (((r.key % 22) < 7 && r.value > 900.0) || (r.id & 255) == 9) ? 10 : 0; h += (((r.key % 23) < 8 && r.value > 1000.0) || (r.id & 255) == 10) ? 11 : 0; h += (((r.key % 24) < 9 && r.value > 1100.0) || (r.id & 255) == 11) ? 12 : 0; h += (((r.key % 25) < 10 && r.value > 1200.0) || (r.id & 255) == 12) ? 13 : 0; h += (((r.key % 26) < 11 && r.value > 1300.0) || (r.id & 255) == 13) ? 14 : 0; h += (((r.key % 27) < 5 && r.value > 1400.0) || (r.id & 255) == 14) ? 15 : 0; h += (((r.key % 28) < 6 && r.value > 1500.0) || (r.id & 255) == 15) ? 16 : 0; return h; };
                    default: throw new IllegalArgumentException("cmp needs work 1, 2, 4, 8 or 16, not " + n);
                }
            case "math":
                switch (n) {
                    case 1: return r -> { long h = 0; h += (long) (Math.sqrt(r.value + 0) * 100.0 + Math.log1p(r.key + 0) * 10.0 + Math.exp(-((r.id + 0) % 7) * 0.1)); return h; };
                    case 2: return r -> { long h = 0; h += (long) (Math.sqrt(r.value + 0) * 100.0 + Math.log1p(r.key + 0) * 10.0 + Math.exp(-((r.id + 0) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 1) * 100.0 + Math.log1p(r.key + 1) * 10.0 + Math.exp(-((r.id + 1) % 7) * 0.1)); return h; };
                    case 4: return r -> { long h = 0; h += (long) (Math.sqrt(r.value + 0) * 100.0 + Math.log1p(r.key + 0) * 10.0 + Math.exp(-((r.id + 0) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 1) * 100.0 + Math.log1p(r.key + 1) * 10.0 + Math.exp(-((r.id + 1) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 2) * 100.0 + Math.log1p(r.key + 2) * 10.0 + Math.exp(-((r.id + 2) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 3) * 100.0 + Math.log1p(r.key + 3) * 10.0 + Math.exp(-((r.id + 3) % 7) * 0.1)); return h; };
                    case 8: return r -> { long h = 0; h += (long) (Math.sqrt(r.value + 0) * 100.0 + Math.log1p(r.key + 0) * 10.0 + Math.exp(-((r.id + 0) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 1) * 100.0 + Math.log1p(r.key + 1) * 10.0 + Math.exp(-((r.id + 1) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 2) * 100.0 + Math.log1p(r.key + 2) * 10.0 + Math.exp(-((r.id + 2) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 3) * 100.0 + Math.log1p(r.key + 3) * 10.0 + Math.exp(-((r.id + 3) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 4) * 100.0 + Math.log1p(r.key + 4) * 10.0 + Math.exp(-((r.id + 4) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 5) * 100.0 + Math.log1p(r.key + 5) * 10.0 + Math.exp(-((r.id + 5) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 6) * 100.0 + Math.log1p(r.key + 6) * 10.0 + Math.exp(-((r.id + 6) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 7) * 100.0 + Math.log1p(r.key + 7) * 10.0 + Math.exp(-((r.id + 7) % 7) * 0.1)); return h; };
                    case 16: return r -> { long h = 0; h += (long) (Math.sqrt(r.value + 0) * 100.0 + Math.log1p(r.key + 0) * 10.0 + Math.exp(-((r.id + 0) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 1) * 100.0 + Math.log1p(r.key + 1) * 10.0 + Math.exp(-((r.id + 1) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 2) * 100.0 + Math.log1p(r.key + 2) * 10.0 + Math.exp(-((r.id + 2) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 3) * 100.0 + Math.log1p(r.key + 3) * 10.0 + Math.exp(-((r.id + 3) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 4) * 100.0 + Math.log1p(r.key + 4) * 10.0 + Math.exp(-((r.id + 4) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 5) * 100.0 + Math.log1p(r.key + 5) * 10.0 + Math.exp(-((r.id + 5) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 6) * 100.0 + Math.log1p(r.key + 6) * 10.0 + Math.exp(-((r.id + 6) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 7) * 100.0 + Math.log1p(r.key + 7) * 10.0 + Math.exp(-((r.id + 7) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 8) * 100.0 + Math.log1p(r.key + 8) * 10.0 + Math.exp(-((r.id + 8) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 9) * 100.0 + Math.log1p(r.key + 9) * 10.0 + Math.exp(-((r.id + 9) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 10) * 100.0 + Math.log1p(r.key + 10) * 10.0 + Math.exp(-((r.id + 10) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 11) * 100.0 + Math.log1p(r.key + 11) * 10.0 + Math.exp(-((r.id + 11) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 12) * 100.0 + Math.log1p(r.key + 12) * 10.0 + Math.exp(-((r.id + 12) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 13) * 100.0 + Math.log1p(r.key + 13) * 10.0 + Math.exp(-((r.id + 13) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 14) * 100.0 + Math.log1p(r.key + 14) * 10.0 + Math.exp(-((r.id + 14) % 7) * 0.1)); h += (long) (Math.sqrt(r.value + 15) * 100.0 + Math.log1p(r.key + 15) * 10.0 + Math.exp(-((r.id + 15) % 7) * 0.1)); return h; };
                    default: throw new IllegalArgumentException("math needs work 1, 2, 4, 8 or 16, not " + n);
                }
            case "decimal":
                switch (n) {
                    case 1: return r -> { long h = 0; h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 0) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); return h; };
                    case 2: return r -> { long h = 0; h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 0) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 1) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); return h; };
                    case 4: return r -> { long h = 0; h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 0) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 1) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 2) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 3) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); return h; };
                    case 8: return r -> { long h = 0; h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 0) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 1) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 2) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 3) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 4) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 5) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 6) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 7) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); return h; };
                    case 16: return r -> { long h = 0; h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 0) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 1) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 2) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 3) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 4) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 5) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 6) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 7) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 8) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 9) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 10) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 11) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 12) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 13) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 14) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); h += java.math.BigDecimal.valueOf(r.value).multiply(java.math.BigDecimal.valueOf(100 - (r.key + 15) % 11, 2)).setScale(2, java.math.RoundingMode.HALF_UP).unscaledValue().longValue(); return h; };
                    default: throw new IllegalArgumentException("decimal needs work 1, 2, 4, 8 or 16, not " + n);
                }
            case "substr":
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        String t = r.text;
                        h += t.indexOf('a', i % 3) + (t.contains("ab") ? 7 : 0) + (t.startsWith("e") ? 3 : 0)
                                + t.substring(t.length() / 2).toLowerCase().length() + i;
                    }
                    return h;
                };
            case "concat":
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        StringBuilder sb = new StringBuilder();
                        sb.append(r.id).append('|').append(r.key).append('|').append(r.value).append('|')
                                .append(r.text).append('|').append(i);
                        h += sb.toString().hashCode();
                    }
                    return h;
                };
            case "lookup":
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        String name = DIM.get((r.key + i) % DIM_SIZE);
                        h += (name == null ? 0 : name.length()) + (DIM_LENGTHS.contains(r.text.length() + i) ? 1 : 0);
                    }
                    return h;
                };
            case "record":
                // A whole TPC-H-style row pipeline in one function: parse a record, money in BigDecimal, a date with
                // calendar arithmetic, branches on a flag and on a regex match, and an output string.
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        String line = r.id + "|" + r.key + "|" + r.value + "|" + (r.key % 11) + "|" + date(r.id + i)
                                + "|" + ((r.id + i) % 3 == 0 ? "R" : "N") + "|" + r.text;
                        String[] f = line.split("\\|");
                        java.math.BigDecimal price = new java.math.BigDecimal(f[2]);
                        java.math.BigDecimal disc = java.math.BigDecimal.valueOf(Integer.parseInt(f[3]), 2);
                        java.math.BigDecimal net = price.multiply(java.math.BigDecimal.ONE.subtract(disc))
                                .setScale(2, java.math.RoundingMode.HALF_UP);
                        String[] ymd = f[4].split("-");
                        java.util.GregorianCalendar cal = new java.util.GregorianCalendar(
                                Integer.parseInt(ymd[0]), Integer.parseInt(ymd[1]) - 1, Integer.parseInt(ymd[2]));
                        cal.add(java.util.Calendar.DAY_OF_MONTH, 90);
                        boolean returned = f[5].equals("R");
                        boolean special = WORD_RE.matcher(f[6]).find();
                        StringBuilder out = new StringBuilder(64);
                        out.append(f[0]).append(',').append(net.toPlainString()).append(',').append(cal.get(java.util.Calendar.YEAR));
                        if (returned && special) out.append(",RS");
                        else if (returned) out.append(",R");
                        else if (special) out.append(",S");
                        h += out.toString().hashCode() + net.signum();
                    }
                    return h;
                };
            case "wordstats":
                // Collection-heavy: count word prefixes in a HashMap, a nested loop over every word's characters
                // (work grows with the text), sort the counts and keep the top 3.
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        java.util.HashMap<String, Integer> counts = new java.util.HashMap<>();
                        for (String w : r.text.split(" ")) {
                            if (w.isEmpty()) continue;
                            counts.merge(w.length() > 3 ? w.substring(0, 3) : w, 1, Integer::sum);
                            int vowels = 0;
                            for (int k = 0; k < w.length(); k++) {
                                char ch = w.charAt(k);
                                if (ch == 'a' || ch == 'e' || ch == 'i' || ch == 'o' || ch == 'u') vowels++;
                            }
                            h += (long) vowels * (i + 1);
                        }
                        java.util.List<java.util.Map.Entry<String, Integer>> top = new java.util.ArrayList<>(counts.entrySet());
                        top.sort(java.util.Map.Entry.<String, Integer>comparingByValue().reversed());
                        for (int k = 0; k < Math.min(3, top.size()); k++) h += (long) top.get(k).getKey().hashCode() * top.get(k).getValue();
                    }
                    return h;
                };
            case "resplit":
                // Regex splitting: split the text on a pattern and aggregate the pieces.
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        for (String p : SPLIT_RE.split(r.text)) h += p.length() * 31L + (p.isEmpty() ? 0 : p.charAt(0)) + i;
                    }
                    return h;
                };
            case "numparse":
                // Number parsing: numbers written as decimal / hex / floating-point strings and parsed back.
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        String a = Long.toString(r.id * 31 + i), b = Integer.toString(r.key), c = Double.toString(r.value + i * 0.25);
                        String x = Long.toHexString(r.id + i);
                        h += Long.parseLong(a) + Integer.parseInt(b) + (long) (Double.parseDouble(c) * 100) + Long.parseLong(x, 16);
                    }
                    return h;
                };
            case "json":
                // Structured parsing: the row as a JSON object, parsed field by field into a map, then typed values.
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        String js = "{\"id\":" + r.id + ",\"key\":" + r.key + ",\"value\":" + r.value + ",\"seq\":" + i
                                + ",\"text\":\"" + r.text + "\"}";
                        java.util.HashMap<String, String> m = new java.util.HashMap<>();
                        int p = 1;
                        while (p < js.length() - 1) {
                            int k0 = js.indexOf('"', p);
                            if (k0 < 0) break;
                            int k1 = js.indexOf('"', k0 + 1), colon = js.indexOf(':', k1), end;
                            String v;
                            if (js.charAt(colon + 1) == '"') {
                                end = js.indexOf('"', colon + 2);
                                v = js.substring(colon + 2, end);
                                end++;
                            } else {
                                end = js.indexOf(',', colon);
                                if (end < 0) end = js.length() - 1;
                                v = js.substring(colon + 1, end);
                            }
                            m.put(js.substring(k0 + 1, k1), v);
                            p = end + 1;
                        }
                        h += Long.parseLong(m.get("id")) + Integer.parseInt(m.get("key")) + (long) Double.parseDouble(m.get("value"))
                                + Integer.parseInt(m.get("seq")) + m.get("text").length();
                    }
                    return h;
                };
            case "hash":
                // Cryptographic hash of the text (SHA-256): heavy library CPU per byte.
                return r -> {
                    long h = 0;
                    try {
                        java.security.MessageDigest md = java.security.MessageDigest.getInstance("SHA-256");
                        byte[] bytes = r.text.getBytes(StandardCharsets.UTF_8);
                        for (int i = 0; i < n; i++) {
                            md.update(bytes);
                            md.update((byte) i);
                            byte[] d = md.digest();
                            h += d[0] + (d[1] << 8) + (d[2] << 16);
                        }
                    } catch (java.security.NoSuchAlgorithmException e) {
                        throw new IllegalStateException(e);
                    }
                    return h;
                };
            case "format":
                // String formatting with widths and precision (String.format: slow, parses the format every call).
                return r -> {
                    long h = 0;
                    for (int i = 0; i < n; i++) {
                        h += String.format("%08d|%5d|%12.3f|%-10s|%d", r.id, r.key, r.value,
                                r.text.length() > 10 ? r.text.substring(0, 10) : r.text, i).hashCode();
                    }
                    return h;
                };
            case "editdist":
                // Edit distance between the text and a word: nested loops, cost = text length x word length.
                return r -> {
                    long h = 0;
                    final String target = "costmodelwayang";
                    final int tl = target.length();
                    String t = r.text;
                    for (int i = 0; i < n; i++) {
                        int[] prev = new int[tl + 1], cur = new int[tl + 1];
                        for (int j = 0; j <= tl; j++) prev[j] = j;
                        for (int a = 1; a <= t.length(); a++) {
                            cur[0] = a;
                            char ca = t.charAt(a - 1);
                            for (int b = 1; b <= tl; b++) {
                                int cost = ca == target.charAt((b - 1 + i) % tl) ? 0 : 1;
                                cur[b] = Math.min(Math.min(cur[b - 1] + 1, prev[b] + 1), prev[b - 1] + cost);
                            }
                            int[] tmp = prev;
                            prev = cur;
                            cur = tmp;
                        }
                        h += prev[tl];
                    }
                    return h;
                };
            case "accum":
                // Complex addition: digit sums and alternating-sign weighted sums over the text (a loop per row).
                return r -> {
                    long h = 0;
                    double s = 0;
                    for (int i = 0; i < n; i++) {
                        for (long x = r.id + i; x > 0; x /= 10) h += x % 10;
                        for (int k = 0; k < r.text.length(); k++) {
                            s += (r.text.charAt(k) - 'a') * (k % 2 == 0 ? 1.5 : -0.5) + r.value * 1e-6;
                        }
                        h += (long) s + r.key;
                    }
                    return h;
                };
            default:
                throw new IllegalArgumentException(udf);
        }
    }

    /** The operator's own function object (what Wayang's optimizer analyses), or null for other operators. */
    static Object rawUdf(Operator op) {
        if (op instanceof MapOperator) return ((MapOperator) op).getFunctionDescriptor().getJavaImplementation();
        if (op instanceof FilterOperator) return ((FilterOperator) op).getPredicateDescriptor().getJavaImplementation();
        if (op instanceof FlatMapOperator) return ((FlatMapOperator) op).getFunctionDescriptor().getJavaImplementation();
        return null;
    }

    static final String[] UDF_CALL_KINDS = {"cheap", "scan", "parse", "regex", "date", "string_build", "collection", "io", "library"};

    /**
     * Static analysis of the operator's function from its bytecode, without running it (UdfStaticAnalysis, as in
     * Wayang's optimizer): kind, instruction / loop / allocation / method counts and library calls by kind. Empty
     * columns for operators without a per-row function.
     */
    static Map<String, Object> udfStatic(Cfg c, Path sink) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("udf_kind", null);
        for (String k : new String[]{"udf_instructions", "udf_loops", "udf_allocations", "udf_methods", "udf_unresolved"}) m.put(k, null);
        for (String k : UDF_CALL_KINDS) m.put("udf_calls_" + k, null);
        m.put("udf_static_ns", null);
        m.put("udf_hash", null);
        if (c.binary() || c.op.equals("source") || !UDF_OPS.contains(c.op)) return m;
        try {
            Object fn = rawUdf(unaryOperator(c, sink));
            if (fn == null) return m;
            org.apache.wayang.core.optimizer.costs.learned.UdfStaticAnalysis.Result res =
                    org.apache.wayang.core.optimizer.costs.learned.UdfStaticAnalysis.analyze(fn);
            m.put("udf_kind", res.kind.name().toLowerCase());
            m.put("udf_instructions", res.instructions);
            m.put("udf_loops", res.loops);
            m.put("udf_allocations", res.allocations);
            m.put("udf_methods", res.methods);
            m.put("udf_unresolved", res.unresolved.size());
            for (String k : UDF_CALL_KINDS) m.put("udf_calls_" + k, 0);
            Map<?, Integer> calls = res.calls;
            for (Map.Entry<?, Integer> e : calls.entrySet()) m.put("udf_calls_" + ((Enum<?>) e.getKey()).name().toLowerCase(), e.getValue());
            m.put("udf_static_ns", Math.round(res.staticNsPerRow() * 100) / 100.0);
            m.put("udf_hash", res.hash);
            System.err.printf("[wayangprof] %s  UDF static: %s, %s%n", c.configId(), m.get("udf_kind"), res.summary());
        } catch (Throwable t) {
            m.put("udf_kind", "error");
            System.err.printf("[wayangprof] %s  UDF static analysis failed: %s%n", c.configId(), t);
        }
        return m;
    }

    /** The per-row function of a map/filter/flatmap operator, as Wayang's Java operator calls it (null for others). */
    static java.util.function.Function<Object, Object> udfOf(Operator op) {
        if (op instanceof MapOperator) {
            return ((MapOperator) op).getFunctionDescriptor().getJavaImplementation();
        }
        if (op instanceof FilterOperator) {
            return UdfCostProbe.ofPredicate(((FilterOperator) op).getPredicateDescriptor().getJavaImplementation());
        }
        if (op instanceof FlatMapOperator) {
            return UdfCostProbe.ofFlatMap(((FlatMapOperator) op).getFunctionDescriptor().getJavaImplementation());
        }
        return null;
    }

    static Operator unaryOperator(Cfg c, Path sinkDir) {
        if (!c.udf.equals("plain")) {
            // typed as the JDK interface so the static analysis follows the call into the family's code
            final java.util.function.ToLongFunction<Row> w = rowWork(c.udf, c.work);
            switch (c.op) {
                case "map":
                    return new MapOperator<Row, Row>(r -> {
                        long h = w.applyAsLong(r);
                        return new Row(r.id, r.key, r.value + (h == NEVER ? 1.0 : 0.0), r.text);
                    }, Row.class, Row.class);
                case "filter": {
                    // & and not &&: the work is done for every row, and the selectivity stays exactly --sel.
                    final int threshold = (int) Math.round(c.sel * c.keys);
                    return new FilterOperator<Row>(r -> (w.applyAsLong(r) != NEVER) & (r.key < threshold), Row.class);
                }
                case "flatmap":
                    return new FlatMapOperator<Row, String>(r -> {
                        long h = w.applyAsLong(r);
                        return h == NEVER ? List.of() : Arrays.asList(r.text.split(" "));
                    }, Row.class, String.class);
                default:
                    throw new IllegalArgumentException(c.op);
            }
        }
        switch (c.op) {
            case "map":
                return new MapOperator<Row, Row>(r -> new Row(r.id, r.key, r.value * 1.0001 + 1.0, r.text), Row.class, Row.class);
            case "burn": {
                final long n = c.work;
                return new MapOperator<Row, Row>(r -> {
                    burn(n);
                    return r;
                }, Row.class, Row.class);
            }
            case "sleep": {
                final long us = c.work;
                return new MapOperator<Row, Row>(r -> {
                    java.util.concurrent.locks.LockSupport.parkNanos(us * 1000);
                    return r;
                }, Row.class, Row.class);
            }
            case "filter": {
                final int threshold = (int) Math.round(c.sel * c.keys); // keys are uniform in [0, keys)
                return new FilterOperator<Row>(r -> r.key < threshold, Row.class);
            }
            case "flatmap":
                return new FlatMapOperator<Row, String>(r -> Arrays.asList(r.text.split(" ")), Row.class, String.class);
            case "reduceby":
                return new ReduceByOperator<Row, Integer>(r -> r.key,
                        (a, b) -> new Row(a.id, a.key, a.value + b.value, a.text), Integer.class, Row.class);
            case "groupby":
                return new MaterializedGroupByOperator<Row, Integer>(r -> r.key, Row.class, Integer.class);
            case "globalreduce":
                return new GlobalReduceOperator<Row>((a, b) -> new Row(a.id, a.key, a.value + b.value, a.text), Row.class);
            case "count":
                return new CountOperator<>(Row.class);
            case "distinct":
                return new DistinctOperator<>(Row.class);
            case "sort":
                return new SortOperator<Row, Double>(r -> r.value, Row.class, Double.class);
            case "textsink":
                return new TextFileSink<Row>(sinkDir.toUri().toString(), r -> {
                    OUT_ROWS.incrementAndGet();
                    return r.toString();
                }, Row.class);
            default:
                throw new IllegalArgumentException(c.op);
        }
    }

    static volatile long BURN_SINK;
    /** Loop iterations per unit of work of the burn UDF family. */
    static final long BURN_UNIT = 256;

    /** Pure CPU work: n rounds of xorshift, no allocation, no memory traffic. */
    /**
     * Keeps {@code threads} CPUs busy for {@code ms} right before a measured run (not measured). The pause in
     * quiesce() lets the cores clock down, and a run that starts at a low clock reads too much CPU time for its
     * first tens of ms: in the data of 2 and 12 Nov 2026, runs with 20-50 ms of CPU averaged 2.3-3.1 GHz on the
     * performance cores, runs over 300 ms ~4.0 GHz. Baseline and operator runs differ in length, so this does
     * not cancel in their difference, and operators in a real job run back to back at full clock.
     */
    static void spinUp(int threads, long ms) {
        if (ms <= 0) return;
        final long end = System.nanoTime() + ms * 1_000_000L;
        List<Thread> helpers = new ArrayList<>();
        for (int i = 1; i < threads; i++) {
            Thread t = new Thread(() -> {
                while (System.nanoTime() < end) burn(10_000);
            }, "wayangprof-spinup-" + i);
            t.setDaemon(true);
            t.start();
            helpers.add(t);
        }
        while (System.nanoTime() < end) burn(10_000);
        for (Thread t : helpers) {
            try {
                t.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static void burn(long n) {
        long x = 88172645463325252L;
        for (long i = 0; i < n; i++) {
            x ^= x << 13;
            x ^= x >>> 7;
            x ^= x << 17;
        }
        BURN_SINK = x;
    }

    /** CPU nanoseconds of one burn(n), measured on this thread after warm-up: the expected cost per row. */
    static double burnCalibration(long n) {
        for (int i = 0; i < 20_000; i++) burn(n);
        long c0 = TMX.getCurrentThreadCpuTime();
        for (int i = 0; i < 20_000; i++) burn(n);
        return (TMX.getCurrentThreadCpuTime() - c0) / 20_000.0;
    }

    /**
     * Wall ns per call of the operator's own function on the first UdfCostProbe.SAMPLE_ROWS input rows, measured
     * exactly as Wayang's optimizer measures it (UdfCostProbe, on the driver); empty for operators without one.
     */
    static Object udfNsPerRow(Cfg c, Inputs in, Path sinkDir) throws IOException {
        if (c.binary() || c.op.equals("source")) return null;
        java.util.function.Function<Object, Object> udf = udfOf(unaryOperator(c, sinkDir));
        if (udf == null) return null;
        List<Row> sample = new ArrayList<>();
        if (in.leftUrl != null) {
            try (BufferedReader br = Files.newBufferedReader(Paths.get(java.net.URI.create(in.leftUrl)))) {
                String line;
                while (sample.size() < UdfCostProbe.SAMPLE_ROWS && (line = br.readLine()) != null) sample.add(Row.parse(line));
            }
        } else {
            sample.addAll(in.leftRows.subList(0, Math.min(UdfCostProbe.SAMPLE_ROWS, in.leftRows.size())));
        }
        double ns = UdfCostProbe.nsPerCall(udf, sample);
        System.err.printf("[wayangprof] %s  UDF cost %.1f ns/row (sample of %d rows)%n", c.configId(), ns, sample.size());
        return Double.isNaN(ns) ? null : ns;
    }

    static Operator binaryOperator(Cfg c) {
        switch (c.op) {
            case "join":
                return new JoinOperator<Row, Row, Integer>(r -> r.key, r -> r.key, Row.class, Row.class, Integer.class);
            case "union":
                return new UnionAllOperator<>(Row.class);
            case "cartesian":
                return new CartesianOperator<>(Row.class, Row.class);
            default:
                throw new IllegalArgumentException(c.op);
        }
    }

    /** What the baseline of this operator is, written to the CSV. */
    static String baselineKind(Cfg c) {
        if (c.op.equals("source")) return "source(1 row)>tap>sink";
        if (!c.binary()) return "source>parse>sink";
        if (c.op.equals("union")) return "2 jobs: left>parse>sink, right>parse>sink";
        return "left>parse,right>parse>UnionAll>sink";
    }

    /**
     * Builds fresh plans (one per job), exactly like the Java profiler. A baseline with two inputs is joined
     * by UnionAll (for join and cartesian) or run as two jobs (for union), because Wayang only optimizes
     * connected plans.
     */
    static List<WayangPlan> buildPlans(Cfg c, Inputs in, boolean baseline, Path sinkDir) {
        if (c.op.equals("source")) {
            // The source operator itself: source (N rows) -> tap -> sink, baseline the same with a 1-row input.
            // For a collection, Spark's parallelize serializes the rows on the driver and ships them inside the tasks:
            // that cost is in wall_total_ns / wall_spark_jobs_ns and process_cpu_ns, not in task_cpu_ns.
            Operator src, tap;
            if (c.source.equals("text")) {
                src = new TextFileSource(baseline ? in.tinyUrl : in.leftUrl);
                tap = new MapOperator<String, String>(line -> {
                    if (!Tap.fired.get()) Tap.fire();
                    return line;
                }, String.class, String.class);
            } else {
                src = new CollectionSource<>(baseline ? in.tinyRows : in.leftRows, Row.class);
                tap = new MapOperator<Row, Row>(r -> {
                    if (!Tap.fired.get()) Tap.fire();
                    return r;
                }, Row.class, Row.class);
            }
            src.connectTo(0, tap, 0);
            Operator sink = countingSink(tap.getOutput(0).getType());
            tap.connectTo(0, sink, 0);
            return List.of(new WayangPlan(sink));
        }
        if (!c.binary()) {
            Operator left = sourceBranch(c, in, true);
            if (baseline) {
                Operator sink = countingSink(left.getOutput(0).getType());
                left.connectTo(0, sink, 0);
                return List.of(new WayangPlan(sink));
            }
            Operator op = unaryOperator(c, sinkDir);
            left.connectTo(0, op, 0);
            if (c.op.equals("textsink")) return List.of(new WayangPlan(op));
            Operator sink = countingSink(op.getOutput(0).getType());
            op.connectTo(0, sink, 0);
            return List.of(new WayangPlan(sink));
        }
        if (baseline && c.op.equals("union")) {
            Operator left = sourceBranch(c, in, true);
            Operator right = sourceBranch(c, in, false);
            Operator s0 = countingSink(left.getOutput(0).getType());
            Operator s1 = countingSink(right.getOutput(0).getType());
            left.connectTo(0, s0, 0);
            right.connectTo(0, s1, 0);
            return List.of(new WayangPlan(s0), new WayangPlan(s1));
        }
        Operator left = sourceBranch(c, in, true);
        Operator right = sourceBranch(c, in, false);
        Operator op = baseline ? new UnionAllOperator<>(Row.class) : binaryOperator(c);
        left.connectTo(0, op, 0);
        right.connectTo(0, op, 1);
        Operator sink = countingSink(op.getOutput(0).getType());
        op.connectTo(0, sink, 0);
        return List.of(new WayangPlan(sink));
    }

    // ------------------------------------------------------------------------------------------
    // Wayang's own estimates
    // ------------------------------------------------------------------------------------------

    /** What Wayang's optimizer picks for a plan and what it predicts the plan will cost. */
    static final class PlanInfo {
        /** Execution operators Wayang picks (including channel conversions), as a count map. */
        final Map<String, Integer> ops = new TreeMap<>();
        /** wayang_est_* columns; empty if Wayang could not estimate every task. */
        final Map<String, Object> est = new LinkedHashMap<>();
    }

    /**
     * Optimizes every job of the plan the way Wayang does before running it, and reads the estimates the
     * optimizer stored for each execution task (regular operators and channel conversions alike):
     * <ul>
     *   <li>load profile: CPU cycles, disk bytes, network bytes, RAM bytes (each a lower..upper interval;
     *       a UDF's nested profile is added to its operator, as Wayang's time converter does), fixed overhead;</li>
     *   <li>the time (ms) and cost Wayang derives from it with the platform's converters;</li>
     *   <li>the estimated number of rows that reach the sink(s).</li>
     * </ul>
     * Values are summed over all tasks and jobs, like the measured columns cover the whole run, so
     * (operator plan - baseline plan) is Wayang's estimate of the operator. Platform start-up time is kept
     * apart in wayang_est_startup_ms. Each profiler plan runs on one platform, so there is only one possible
     * execution plan, and the pick (scalar or vector cost model) cannot change these numbers.
     */
    static PlanInfo planInfo(WayangContext ctx, List<WayangPlan> plans) {
        PlanInfo info = new PlanInfo();
        long[] cpu = new long[2], disk = new long[2], net = new long[2], ram = new long[2], sinkRows = new long[2];
        long overheadMs = 0, startupMs = 0;
        int tasks = 0;
        TimeEstimate time = TimeEstimate.ZERO;
        ProbabilisticDoubleInterval cost = new ProbabilisticDoubleInterval(0d, 0d, 1d);
        List<String> breakdown = new ArrayList<>();
        boolean ok = true;
        for (WayangPlan plan : plans) {
            try {
                Job job = ctx.createJob("explain", plan);
                ExecutionPlan ep = job.buildInitialExecutionPlan();
                OptimizationContext oc = job.getOptimizationContext();
                Set<org.apache.wayang.core.platform.Platform> platforms = new HashSet<>();
                for (ExecutionTask t : ep.collectAllTasks()) {
                    ExecutionOperator op = t.getOperator();
                    String name = op.getClass().getSimpleName();
                    info.ops.merge(name, 1, Integer::sum);
                    OptimizationContext.OperatorContext opCtx = oc == null ? null : oc.getOperatorContext(op);
                    LoadProfile lp = opCtx == null ? null : opCtx.getLoadProfile();
                    if (lp == null) {
                        System.err.println("[wayangprof] Wayang has no estimate for " + name);
                        ok = false;
                        continue;
                    }
                    platforms.add(op.getPlatform());
                    tasks++;
                    long[] c = loadOf(lp, LoadProfile::getCpuUsage), d = loadOf(lp, LoadProfile::getDiskUsage),
                            n = loadOf(lp, LoadProfile::getNetworkUsage), r = loadOf(lp, LoadProfile::getRamUsage);
                    addTo(cpu, c);
                    addTo(disk, d);
                    addTo(net, n);
                    addTo(ram, r);
                    overheadMs += lp.getOverheadMillis();
                    TimeEstimate te = opCtx.getTimeEstimate();
                    time = time.plus(te);
                    cost = cost.plus(opCtx.getCostEstimate());
                    if (op.isSink() && op.getNumInputs() > 0 && opCtx.getInputCardinality(0) != null) {
                        sinkRows[0] += opCtx.getInputCardinality(0).getLowerEstimate();
                        sinkRows[1] += opCtx.getInputCardinality(0).getUpperEstimate();
                    }
                    breakdown.add(String.format("%s in=%s out=%s cpu=%s disk=%s net=%s ms=%s", name,
                            cards(opCtx.getInputCardinalities()), cards(opCtx.getOutputCardinalities()),
                            range(c[0], c[1]), range(d[0], d[1]), range(n[0], n[1]),
                            range(te.getLowerEstimate(), te.getUpperEstimate())));
                }
                for (org.apache.wayang.core.platform.Platform p : platforms) {
                    startupMs += job.getConfiguration().getPlatformStartUpTimeProvider().provideFor(p);
                }
            } catch (Exception e) {
                System.err.println("[wayangprof] could not read the execution plan or its estimates: " + e);
                ok = false;
            }
        }
        if (!ok) return info; // no partial sums: they would look like a cheaper plan
        Map<String, Object> m = info.est;
        m.put("wayang_est_tasks", tasks);
        m.put("wayang_est_cpu_cycles_lower", cpu[0]);
        m.put("wayang_est_cpu_cycles_upper", cpu[1]);
        m.put("wayang_est_disk_bytes_lower", disk[0]);
        m.put("wayang_est_disk_bytes_upper", disk[1]);
        m.put("wayang_est_network_bytes_lower", net[0]);
        m.put("wayang_est_network_bytes_upper", net[1]);
        m.put("wayang_est_ram_bytes_lower", ram[0]);
        m.put("wayang_est_ram_bytes_upper", ram[1]);
        m.put("wayang_est_overhead_ms", overheadMs);
        m.put("wayang_est_time_ms_lower", time.getLowerEstimate());
        m.put("wayang_est_time_ms_upper", time.getUpperEstimate());
        m.put("wayang_est_time_ms_gmean", time.getGeometricMeanEstimate());
        m.put("wayang_est_time_prob", time.getCorrectnessProbability());
        m.put("wayang_est_cost_lower", cost.getLowerEstimate());
        m.put("wayang_est_cost_upper", cost.getUpperEstimate());
        m.put("wayang_est_startup_ms", startupMs);
        m.put("wayang_est_out_rows_lower", sinkRows[0]);
        m.put("wayang_est_out_rows_upper", sinkRows[1]);
        breakdown.sort(null); // tasks come from a set; sort for a stable text
        m.put("wayang_est_breakdown", String.join(" | ", breakdown));
        return info;
    }

    /** One resource of a load profile plus its nested (UDF) profiles, as {lower, upper}. */
    static long[] loadOf(LoadProfile lp, Function<LoadProfile, LoadEstimate> resource) {
        long[] sum = new long[2];
        List<LoadProfile> all = new ArrayList<>();
        all.add(lp);
        all.addAll(lp.getSubprofiles());
        for (LoadProfile p : all) {
            LoadEstimate e = resource.apply(p);
            if (e == null) continue;
            sum[0] += e.getLowerEstimate();
            sum[1] += e.getUpperEstimate();
        }
        return sum;
    }

    static void addTo(long[] acc, long[] v) {
        acc[0] += v[0];
        acc[1] += v[1];
    }

    static String range(long lo, long hi) {
        return lo == hi ? Long.toString(lo) : lo + ".." + hi;
    }

    static String cards(CardinalityEstimate[] cs) {
        if (cs == null || cs.length == 0) return "-";
        return Arrays.stream(cs).map(e -> e == null ? "?" : range(e.getLowerEstimate(), e.getUpperEstimate()))
                .collect(Collectors.joining("+"));
    }

    /** Wayang settings that turn a load profile into time, so the estimates can be reproduced. */
    static Map<String, Object> wayangSettings(Configuration conf) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("wayang_cpu_mhz", conf.getLongProperty("wayang.spark.cpu.mhz"));
        // Wayang divides CPU cycles by machines x cores-per-machine (set to the task threads in main).
        m.put("wayang_cores", conf.getLongProperty("wayang.spark.machines") * conf.getLongProperty("wayang.spark.cores-per-machine"));
        m.put("wayang_disk_ms_per_mb", conf.getDoubleProperty("wayang.spark.hdfs.ms-per-mb"));
        m.put("wayang_network_ms_per_mb", conf.getDoubleProperty("wayang.spark.network.ms-per-mb"));
        m.put("wayang_cost_per_ms", conf.getDoubleProperty("wayang.spark.costs.per-ms"));
        m.put("wayang_cost_model", conf.getOptionalStringProperty("wayang.core.optimizer.cost.model").orElse("default"));
        return m;
    }

    static String joinCounts(Map<String, Integer> m) {
        return m.entrySet().stream()
                .map(e -> e.getValue() == 1 ? e.getKey() : e.getKey() + "x" + e.getValue())
                .collect(Collectors.joining("+"));
    }

    /** Operators in `op` that are not in `base` (multiset difference). */
    static Map<String, Integer> minus(Map<String, Integer> op, Map<String, Integer> base) {
        Map<String, Integer> d = new TreeMap<>();
        op.forEach((k, v) -> {
            int left = v - base.getOrDefault(k, 0);
            if (left > 0) d.put(k, left);
        });
        return d;
    }

    // ------------------------------------------------------------------------------------------
    // Measurement
    // ------------------------------------------------------------------------------------------

    static void quiesce() {
        System.gc();
        System.gc();
        sleep(150);
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static void runCold(Cfg c) {
        if (c.coldCmd == null || !c.source.equals("text")) return;
        try {
            new ProcessBuilder("/bin/sh", "-c", c.coldCmd).inheritIO().start().waitFor();
        } catch (Exception e) {
            System.err.println("cold command failed: " + e);
        }
    }

    static void deleteTree(Path p) throws IOException {
        if (!Files.exists(p)) return;
        try (Stream<Path> s = Files.walk(p)) {
            for (Path x : s.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) Files.deleteIfExists(x);
        }
    }

    /** Runs one plan and returns all its measurements. */
    static Map<String, Object> measure(WayangContext ctx, JavaSparkContext jsc, SparkStats stats, Cfg c, Inputs in,
                                       boolean baseline, OsProbe os, Path sinkDir) throws IOException {
        deleteTree(sinkDir);
        List<WayangPlan> plans = buildPlans(c, in, baseline, sinkDir);
        Tap.resetRun();
        OUT_ROWS.set(0);
        runCold(c);
        quiesce();
        spinUp(c.cluster() ? 1 : c.coreCount(), c.spinUpMs);  // start at full clock, see spinUp()
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("sys_load_avg_1m", OSMX.getSystemLoadAverage());
        m.put("sys_free_memory_bytes", OSMX.getFreeMemorySize());
        resetPoolPeaks();
        LiveHeap.maxLiveAfterGc = 0;
        LiveHeap.maxGcPauseMs = 0;
        SparkStats.drain(jsc);
        stats.reset();
        Map<String, Long> jvm0 = jvmCounters();
        OsSnap os0 = os.snapshot();
        long execCpu0 = Executors.cpuNs();
        long[] cg0 = Executors.cgroupStats();

        LiveHeap.measuring = true;
        long t0 = System.nanoTime();
        long cpu0 = TMX.getCurrentThreadCpuTime();
        long pcpu0 = OSMX.getProcessCpuTime();
        long talloc0 = TMX.getTotalThreadAllocatedBytes();

        // Time window of each job on the driver, in both clocks (task launch times are epoch ms).
        int nJobs = plans.size();
        long[] jobStartNs = new long[nJobs], jobStartMs = new long[nJobs], jobEndNs = new long[nJobs], jobEndMs = new long[nJobs];
        for (int j = 0; j < nJobs; j++) {
            Tap.reset();
            jobStartMs[j] = System.currentTimeMillis();
            jobStartNs[j] = System.nanoTime();
            ctx.execute(c.op + (baseline ? "-baseline" : ""), plans.get(j));
            jobEndNs[j] = System.nanoTime();
            jobEndMs[j] = System.currentTimeMillis();
            Tap.endJob();
        }

        long t1 = System.nanoTime();
        long cpu1 = TMX.getCurrentThreadCpuTime();
        long pcpu1 = OSMX.getProcessCpuTime();
        long talloc1 = TMX.getTotalThreadAllocatedBytes();
        OsSnap os1 = os.snapshot(); // right at the end, before draining Spark's events and the pause below
        Map<String, Long> peaks = poolPeaks();
        long execCpu1 = Executors.cpuNs();
        long[] cg1 = Executors.cgroupStats();
        boolean drained = SparkStats.drain(jsc);
        Map<String, Long> spark = stats.snapshot();
        sleep(50); // let late GC notifications arrive
        LiveHeap.measuring = false;
        Map<String, Long> jvm1 = jvmCounters();

        // Wall time from the first task launch of each job to the job's end (ms resolution at the start).
        // Leaves out Wayang's optimization and Spark's job submission like wall_exec_ns does, but needs no
        // code in the tasks, so it also works when the tasks run in other JVMs (cluster mode).
        Long firstTaskWall = 0L;
        for (int j = 0; j < nJobs && firstTaskWall != null; j++) {
            long first = stats.firstLaunchBetween(jobStartMs[j], jobEndMs[j]);
            if (first < 0) firstTaskWall = null;
            else firstTaskWall += jobEndNs[j] - (jobStartNs[j] + (first - jobStartMs[j]) * 1_000_000L);
        }

        // Wall time from the submission of each Spark job to its end: unlike wall_exec_ns it includes the driver's
        // work before the first task (e.g. serializing a collection source's rows into the tasks), and leaves out
        // Wayang's optimization (which runs before the job is submitted).
        Long jobsWall = 0L;
        for (int j = 0; j < nJobs && jobsWall != null; j++) {
            long first = stats.firstJobBetween(jobStartMs[j], jobEndMs[j]);
            if (first < 0) jobsWall = null;
            else jobsWall += jobEndNs[j] - (jobStartNs[j] + (first - jobStartMs[j]) * 1_000_000L);
        }

        boolean tapped = Tap.allFired;
        long outRows = OUT_ROWS.get();
        // In cluster mode the text sink's formatter runs in the executors, where OUT_ROWS is another JVM's counter.
        if (c.cluster() && !baseline && c.op.equals("textsink")) outRows = spark.getOrDefault("output_records", 0L);
        m.put("out_rows", outRows);
        m.put("out_bytes", Files.exists(sinkDir) ? sizeOf(sinkDir) : 0L);
        m.put("spark_listener_drained", drained ? 1 : 0);  // 0 = Spark's task metrics of this run may be incomplete
        m.put("executors_used", stats.executorsUsed());
        // Time and CPU. "total" = whole execute() call; "exec" = from the first record to the end
        // (cluster mode: from the first task launch, see wall_first_task_ns).
        m.put("wall_total_ns", t1 - t0);
        m.put("jobs", plans.size());
        m.put("wall_exec_ns", c.cluster() ? firstTaskWall : (tapped ? Tap.sumWall : null));
        m.put("wall_first_task_ns", firstTaskWall);
        m.put("wall_spark_jobs_ns", jobsWall);
        // Executor pods / processes, from their cgroups (Kubernetes): exact CPU, time held back by the CPU limit,
        // and memory charged to the pods at the end of the run.
        boolean cg = cg0 != null && cg1 != null;
        m.put("executors_cgroup_cpu_ns", cg ? cg1[0] - cg0[0] : null);
        m.put("executors_cgroup_throttled_ns", cg ? cg1[1] - cg0[1] : null);
        m.put("executors_cgroup_nr_throttled", cg ? cg1[2] - cg0[2] : null);
        m.put("executors_cgroup_memory_bytes", cg ? cg1[3] : null);
        m.put("process_cpu_ns", pcpu1 - pcpu0);
        m.put("process_cpu_exec_ns", tapped ? Tap.sumCpu : null);
        m.put("driver_thread_cpu_ns", cpu1 - cpu0);
        // CPU of all executor JVMs (cluster mode; ProcessHandle, 10 ms ticks on Linux), whole run. They are idle
        // while Wayang optimizes, so this is close to their exec-time CPU, GC and shuffle threads included.
        m.put("executors_process_cpu_ns", execCpu0 >= 0 && execCpu1 >= 0 ? execCpu1 - execCpu0 : null);
        // JIT and GC between the first record and the end (local mode). JIT here means the operator's code was
        // not fully compiled yet; analyze/validate flag such runs.
        m.put("jit_compile_exec_ms", tapped ? Tap.sumJit : null);
        m.put("gc_time_exec_ms", tapped ? Tap.sumGc : null);
        // Memory
        m.put("total_alloc_bytes", talloc1 - talloc0);
        m.put("total_alloc_exec_bytes", tapped ? Tap.sumAlloc : null);
        m.put("live_heap_after_gc_max_bytes", LiveHeap.maxLiveAfterGc);
        m.put("gc_max_pause_ms", LiveHeap.maxGcPauseMs);
        m.putAll(peaks);
        // Spark's own task metrics, summed over all tasks of this run
        m.putAll(spark);
        // JVM counters
        jvm1.forEach((k, v) -> m.put(k, v - jvm0.getOrDefault(k, 0L)));
        // OS counters of this JVM over the exec window (first record to job end, like wall_exec_ns and
        // process_cpu_exec_ns), so they leave out Wayang's optimizer and the JIT/GC work after the run. Window "run"
        // (whole execute() calls) when the tap does not fire in this JVM (cluster mode: the records are read in the executors).
        if (tapped && Tap.osExec.pieces == plans.size()) {
            Tap.osExec.putInto(m, "exec");
        } else {
            OsWindow run = new OsWindow();
            run.add(os0, os1);
            run.putInto(m, "run");
        }
        // Network: shuffle bytes fetched from another executor. 0 in local mode (one block manager). In cluster
        // mode spark.shuffle.readHostLocalDisk is off, so blocks of other executors on the same machine are
        // fetched over TCP and counted here (with it on, Spark reads them from disk and counts them as local).
        m.put("network_bytes", spark.getOrDefault("shuffle_read_remote_bytes", 0L));
        deleteTree(sinkDir);
        return m;
    }

    /** Runs both plans once without measuring anything: extra JIT warm-up for small configs. */
    static void warmRun(WayangContext ctx, Cfg c, Inputs in, boolean baseline, Path sinkDir) throws IOException {
        deleteTree(sinkDir);
        for (WayangPlan plan : buildPlans(c, in, baseline, sinkDir)) {
            Tap.reset();
            ctx.execute(c.op + "-warmup", plan);
        }
        deleteTree(sinkDir);
    }

    /**
     * Executor JVMs of this application (cluster mode), found by their command line. Their CPU time comes from
     * the OS, so it includes every thread of the executor (tasks, GC, JIT, shuffle transfer).
     */
    static final class Executors {
        static List<ProcessHandle> procs = List.of();

        /** Command lines of executor JVMs that did not match this application (printed when the count is wrong). */
        static List<String> others = new ArrayList<>();

        static int find(String appId) {
            // Linux: read /proc/PID/cmdline directly. ProcessHandle.info() is often empty for processes in containers
            // (pods), and it would also match the pod's init process (tini), whose arguments repeat the java command.
            List<ProcessHandle> found = new ArrayList<>();
            others = new ArrayList<>();
            Path proc = Paths.get(OsProbe.PROC_ROOT);
            if (Files.isDirectory(proc)) {
                try (java.nio.file.DirectoryStream<Path> ds = Files.newDirectoryStream(proc)) {
                    for (Path d : ds) {
                        String pid = d.getFileName().toString();
                        if (pid.isEmpty() || !pid.chars().allMatch(Character::isDigit)) continue;
                        String[] argv;
                        try {
                            argv = new String(Files.readAllBytes(d.resolve("cmdline")), StandardCharsets.UTF_8).split("\0");
                        } catch (Exception e) {
                            continue;
                        }
                        if (argv.length == 0 || !(argv[0].equals("java") || argv[0].endsWith("/java"))) continue;
                        String cl = String.join(" ", argv);
                        if (!(cl.contains("CoarseGrainedExecutorBackend") || cl.contains("KubernetesExecutorBackend"))) continue;
                        if (cl.contains(appId)) ProcessHandle.of(Long.parseLong(pid)).ifPresent(found::add);
                        else others.add(cl.length() > 300 ? cl.substring(cl.length() - 300) : cl);
                    }
                } catch (Exception e) {
                    found.clear();
                }
                procs = found;
            } else {
                procs = ProcessHandle.allProcesses()
                        .filter(p -> p.info().commandLine()
                                .map(cl -> (cl.contains("CoarseGrainedExecutorBackend") || cl.contains("KubernetesExecutorBackend"))
                                        && cl.contains(appId)).orElse(false))
                        .collect(Collectors.toList());
            }
            cgroups = new ArrayList<>();
            for (ProcessHandle p : procs) {
                Path cg = cgroupDir(p.pid());
                if (cg != null && !cgroups.contains(cg)) cgroups.add(cg);
            }
            return procs.size();
        }

        /** cgroup v2 folders of the executors (on Kubernetes: one per pod container), empty if not readable. */
        static List<Path> cgroups = List.of();

        static Path cgroupDir(long pid) {
            try {
                for (String l : Files.readAllLines(Paths.get(OsProbe.PROC_ROOT, Long.toString(pid), "cgroup"))) {
                    if (!l.startsWith("0::")) continue;                     // cgroup v2 unified hierarchy
                    Path d = Paths.get("/sys/fs/cgroup", l.substring(3));
                    if (Files.isReadable(d.resolve("cpu.stat"))) return d;
                }
            } catch (Exception e) {
                // not Linux / cgroup v1 / not readable
            }
            return null;
        }

        /**
         * Sum over the executors' cgroups of cpu.stat usage_usec, throttled_usec, nr_throttled (ns, ns, count) and
         * memory.current (bytes), or null. On Kubernetes this is each pod's own CPU time (µs, exact), the time it was
         * held back by its CPU limit, and the memory charged to the pod.
         */
        static long[] cgroupStats() {
            if (cgroups.isEmpty()) return null;
            long[] sum = new long[4];
            for (Path d : cgroups) {
                try {
                    for (String l : Files.readAllLines(d.resolve("cpu.stat"))) {
                        String[] f = l.split(" ");
                        if (f.length != 2) continue;
                        if (f[0].equals("usage_usec")) sum[0] += Long.parseLong(f[1]) * 1000;
                        else if (f[0].equals("throttled_usec")) sum[1] += Long.parseLong(f[1]) * 1000;
                        else if (f[0].equals("nr_throttled")) sum[2] += Long.parseLong(f[1]);
                    }
                    Path mem = d.resolve("memory.current");
                    if (Files.isReadable(mem)) sum[3] += Long.parseLong(Files.readString(mem).trim());
                } catch (Exception e) {
                    return null;
                }
            }
            return sum;
        }

        /**
         * Sum of the executors' CPU time, or -1 if not in cluster mode or not readable. Linux: utime + stime from
         * /proc/PID/stat (10 ms ticks, includes threads that already ended). macOS does not let one process read
         * another's CPU time, so there it stays empty.
         */
        static long cpuNs() {
            if (procs.isEmpty()) return -1;
            long sum = 0;
            for (ProcessHandle p : procs) {
                long ns = -1;
                try {
                    Path stat = Paths.get(OsProbe.PROC_ROOT, Long.toString(p.pid()), "stat");
                    if (Files.isReadable(stat)) {
                        String s = new String(Files.readAllBytes(stat), StandardCharsets.UTF_8);
                        String[] f = s.substring(s.lastIndexOf(')') + 2).trim().split("\\s+");
                        ns = (Long.parseLong(f[11]) + Long.parseLong(f[12])) * 10_000_000L;
                    } else {
                        ns = p.info().totalCpuDuration().map(java.time.Duration::toNanos).orElse(-1L);
                    }
                } catch (Exception e) {
                    ns = -1;
                }
                if (ns < 0) return -1;
                sum += ns;
            }
            return sum;
        }
    }

    /** Waits until the cluster gives exactly the asked shape; exits with 75 (try again later) if it does not. */
    static void waitForExecutors(JavaSparkContext jsc, Cfg c) {
        long deadline = System.currentTimeMillis() + c.executorWaitSec * 1000L;
        int n = 0, slots = 0;
        int wantSlots = Math.max(2, c.coreCount()); // Spark reports at least 2
        while (System.currentTimeMillis() < deadline) {
            n = jsc.sc().statusTracker().getExecutorInfos().length - 1; // minus the driver
            slots = jsc.sc().defaultParallelism();
            if (n >= c.executors && slots >= wantSlots) break;
            sleep(200);
        }
        if (n != c.executors || slots != wantSlots) {
            System.err.printf("[wayangprof] cluster shape mismatch: wanted %d executors x %d cores, got %d executors, %d task slots%n",
                    c.executors, c.executorCores, n, slots);
            System.exit(75);
        }
        int found = Executors.find(jsc.sc().applicationId());
        if (found != c.executors) {
            System.err.printf("[wayangprof] WARNING: found %d executor processes of %s (expected %d); executors_process_cpu_ns stays empty%n",
                    found, jsc.sc().applicationId(), c.executors);
            for (String o : Executors.others) System.err.println("[wayangprof]   other executor JVM: ..." + o);
            Executors.procs = List.of();
        }
    }

    /** Classpath entries the executors need besides Spark: the profiler's classes and Wayang's own jars. */
    static String executorClassPath() {
        return Arrays.stream(System.getProperty("java.class.path").split(File.pathSeparator))
                .filter(e -> {
                    File f = new File(e);
                    return f.isDirectory() || (f.getName().startsWith("wayang-") && f.getName().endsWith(".jar"));
                })
                .map(e -> new File(e).getAbsolutePath())
                .collect(Collectors.joining(File.pathSeparator));
    }

    static void setDefault(String key, String value) {
        if (System.getProperty(key) == null) System.setProperty(key, value);
    }

    /** Extra warm-up pairs so each plan reads at least minWarmupRows rows during warm-up in total. */
    static int extraWarmup(Cfg c) {
        long perRun = c.rows + (c.binary() ? c.rightRows : 0);
        long need = (c.minWarmupRows + perRun - 1) / Math.max(1, perRun) - c.warmup;
        return (int) Math.max(0, Math.min(c.maxExtraWarmup, need));
    }

    static long sizeOf(Path p) throws IOException {
        if (Files.isDirectory(p)) {
            try (Stream<Path> s = Files.walk(p)) {
                // Spark writes part-* files plus _SUCCESS and .crc checksums; count only the data.
                return s.filter(Files::isRegularFile)
                        .filter(f -> f.getFileName().toString().startsWith("part-"))
                        .mapToLong(f -> f.toFile().length()).sum();
            }
        }
        return Files.size(p);
    }

    // ------------------------------------------------------------------------------------------
    // CSV
    // ------------------------------------------------------------------------------------------

    /**
     * Appends rows. If the rows have columns the file does not have yet, the file is rewritten with the
     * new columns added at the end and empty cells in the old rows.
     */
    static void appendCsv(Path out, List<Map<String, Object>> rows) throws IOException {
        if (rows.isEmpty()) return;
        if (out.getParent() != null) Files.createDirectories(out.getParent());
        Set<String> rowKeys = new java.util.LinkedHashSet<>();
        rows.forEach(r -> rowKeys.addAll(r.keySet()));
        List<String> header;
        boolean writeHeader;
        if (Files.exists(out) && Files.size(out) > 0) {
            // Read only the header: raw.csv grows to hundreds of MB on long runs.
            String first;
            try (BufferedReader br = Files.newBufferedReader(out, StandardCharsets.UTF_8)) {
                first = br.readLine();
            }
            header = new ArrayList<>(Arrays.asList(first.split(",", -1)));
            List<String> missing = new ArrayList<>(rowKeys);
            missing.removeAll(header);
            if (!missing.isEmpty()) {  // rare (e.g. a new GC adds columns): rewrite once with the new columns
                String pad = ",".repeat(missing.size());
                header.addAll(missing);
                Path tmp = out.resolveSibling(out.getFileName() + ".tmp");
                try (BufferedReader br = Files.newBufferedReader(out, StandardCharsets.UTF_8);
                     BufferedWriter bw = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8)) {
                    br.readLine();
                    bw.write(String.join(",", header));
                    bw.newLine();
                    for (String line; (line = br.readLine()) != null; ) {
                        bw.write(line + pad);
                        bw.newLine();
                    }
                }
                Files.move(tmp, out, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                System.err.println("[wayangprof] added columns to " + out.getFileName() + ": " + missing);
            }
            writeHeader = false;
        } else {
            header = new ArrayList<>(rowKeys);
            writeHeader = true;
        }
        StringBuilder sb = new StringBuilder();
        if (writeHeader) sb.append(String.join(",", header)).append('\n');
        for (Map<String, Object> r : rows) {
            for (int i = 0; i < header.size(); i++) {
                if (i > 0) sb.append(',');
                Object v = r.get(header.get(i));
                if (v != null) {
                    String s = v.toString();
                    sb.append(s.contains(",") || s.contains("\"") ? "\"" + s.replace("\"", "\"\"") + "\"" : s);
                }
            }
            sb.append('\n');
        }
        Files.write(out, sb.toString().getBytes(StandardCharsets.UTF_8),
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    // ------------------------------------------------------------------------------------------
    // Main
    // ------------------------------------------------------------------------------------------

    public static void main(String[] args) throws Exception {
        // Spark leaves non-daemon threads behind: without this, a failed job would keep the JVM alive until the
        // runner's time limit (30 min) and be logged as a timeout.
        Thread.currentThread().setUncaughtExceptionHandler((t, e) -> {
            System.err.print("Exception in thread \"" + t.getName() + "\" ");
            e.printStackTrace();
            System.exit(1);
        });
        Cfg c = parseArgs(args);
        if (!TMX.isThreadCpuTimeSupported() || !TMX.isThreadAllocatedMemorySupported()) {
            throw new IllegalStateException("This JVM cannot measure thread CPU time or allocation.");
        }
        TMX.setThreadCpuTimeEnabled(true);
        TMX.setThreadAllocatedMemoryEnabled(true);
        LiveHeap.install();
        OsProbe os = new OsProbe(c.pidrusage);
        Tap.os = os.kind().equals("none") ? null : os;

        // Inputs: the same files as the Java profiler. The right input uses another seed.
        DataGen gen = new DataGen();
        Inputs in = new Inputs();
        if (c.source.equals("text")) {
            Path l = gen.ensureFile(c.dataDir, c.rows, c.keys, c.words, 42);
            in.leftUrl = l.toUri().toString();
            in.leftBytes = Files.size(l);
            if (c.binary()) {
                Path r = gen.ensureFile(c.dataDir, c.rightRows, c.keys, c.words, 43);
                in.rightUrl = r.toUri().toString();
                in.rightBytes = Files.size(r);
            }
        } else {
            in.leftRows = gen.inMemory(c.rows, c.keys, c.words, 42);
            in.leftBytes = in.leftRows.stream().mapToLong(x -> x.toString().length() + 1).sum();
            if (c.binary()) {
                in.rightRows = gen.inMemory(c.rightRows, c.keys, c.words, 43);
                in.rightBytes = in.rightRows.stream().mapToLong(x -> x.toString().length() + 1).sum();
            }
        }
        if (c.op.equals("source")) {
            if (c.source.equals("text")) in.tinyUrl = gen.ensureFile(c.dataDir, 1, c.keys, c.words, 42).toUri().toString();
            else in.tinyRows = gen.inMemory(1, c.keys, c.words, 42);
        }

        // Spark in local mode: one machine with `cores` task threads. Wayang uses
        // 2 x machines x cores-per-machine partitions for shuffles (reduceby, groupby, join, sort, distinct).
        int cores = c.coreCount();
        Configuration conf = new Configuration();
        conf.setProperty("spark.master", c.master());
        conf.setProperty("spark.app.name", "wayangprof");
        conf.setProperty("spark.ui.showConsoleProgress", "false");
        conf.setProperty("wayang.spark.machines", Integer.toString(c.cluster() ? c.executors : 1));
        conf.setProperty("wayang.spark.cores-per-machine", Integer.toString(c.cluster() ? c.executorCores : cores));
        setDefault("spark.ui.enabled", "false");
        if (c.cluster()) {
            // Standalone cluster: N workers with C cores each, one executor per worker. spark.executor.cores is
            // deliberately NOT set: Wayang would then use 2 x executor cores shuffle partitions instead of
            // 2 x all cores (SparkExecutor). Settings Wayang does not pass on are read by Spark from -Dspark.*.
            conf.setProperty("spark.executor.memory", c.executorMemory);
            setDefault("spark.cores.max", Integer.toString(cores));
            setDefault("spark.shuffle.readHostLocalDisk", "false");   // same-machine shuffle goes over TCP
            setDefault("spark.scheduler.minRegisteredResourcesRatio", "1.0");
            setDefault("spark.scheduler.maxRegisteredResourcesWaitingTime", "120s");
            setDefault("spark.executor.extraClassPath", executorClassPath());
            setDefault("spark.executor.extraJavaOptions", "-XX:ActiveProcessorCount=" + c.executorCores);
        }
        if (c.kubernetes()) {
            // Spark on Kubernetes, client mode: this JVM is the driver, Spark starts N executor pods with exactly C CPUs
            // (request = limit) and the executor memory. spark.executor.cores must be set here (otherwise every pod gets
            // one task slot), so Wayang uses 2 x C shuffle partitions, not 2 x N x C (SparkExecutor): real Wayang
            // behaviour on Kubernetes, recorded in shuffle_partitions. Image, namespace, pod template (host paths for
            // jars and data, user id), driver host and ports come as -Dspark.kubernetes.* / -Dspark.driver.* (run-k8s.sh).
            setDefault("spark.executor.instances", Integer.toString(c.executors));
            setDefault("spark.executor.cores", Integer.toString(c.executorCores));
            setDefault("spark.kubernetes.executor.request.cores", Integer.toString(c.executorCores));
            setDefault("spark.kubernetes.executor.limit.cores", Integer.toString(c.executorCores));
            setDefault("spark.kubernetes.allocation.batch.size", Integer.toString(Math.max(5, c.executors)));
            setDefault("spark.kubernetes.executor.deleteOnTermination", "true");
            setDefault("spark.scheduler.maxRegisteredResourcesWaitingTime", c.executorWaitSec + "s");
        }
        WayangContext ctx = new WayangContext(conf).withPlugin(Spark.basicPlugin());
        CountingSink.registerEstimate(conf);
        Files.createDirectories(c.tmpDir);
        Path sinkDir = c.tmpDir.resolve("wayangprof-sink-" + ProcessHandle.current().pid());

        // Which Spark operators each plan really runs, and what Wayang estimates each plan costs.
        // Only the optimizer runs here; it does not need the SparkContext.
        PlanInfo baseInfo = planInfo(ctx, buildPlans(c, in, true, sinkDir));
        PlanInfo opInfo = planInfo(ctx, buildPlans(c, in, false, sinkDir));
        Map<String, Integer> baseOps = baseInfo.ops;
        Map<String, Integer> opOps = opInfo.ops;
        Map<String, Object> wayangEnv = wayangSettings(conf);
        if (baseInfo.est.isEmpty() || opInfo.est.isEmpty()) {
            System.err.println("[wayangprof] WARNING: no Wayang estimates for " + c.configId() + "; wayang_est_* stay empty");
        }
        if (c.estimateOnly) {
            List<Map<String, Object>> rows = new ArrayList<>();
            for (boolean baseline : new boolean[]{true, false}) {
                PlanInfo pi = baseline ? baseInfo : opInfo;
                if (pi.est.isEmpty()) continue;
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("config_id", c.configId());
                row.put("plan", baseline ? "baseline" : "operator");
                row.put("plan_execution_operators", joinCounts(pi.ops));
                row.putAll(pi.est);
                row.putAll(wayangEnv);
                rows.add(row);
            }
            appendCsv(c.out, rows);
            System.err.printf("[wayangprof] %s  Wayang estimate: baseline %s ms, operator %s ms%n", c.configId(),
                    baseInfo.est.get("wayang_est_time_ms_gmean"), opInfo.est.get("wayang_est_time_ms_gmean"));
            System.exit(rows.size() == 2 ? 0 : 1);
        }

        // Start Spark once and hold a reference, so Wayang does not close it after every job.
        Job pin = ctx.createJob("wayangprof-start", buildPlans(c, in, true, sinkDir).get(0));
        SparkContextReference sparkRef = SparkPlatform.getInstance().getSparkContext(pin);
        sparkRef.noteObtainedReference();
        JavaSparkContext jsc = sparkRef.get();
        if (c.cluster()) waitForExecutors(jsc, c);
        SparkStats stats = new SparkStats();
        jsc.sc().addSparkListener(stats);
        // Wayang's rule (SparkExecutor): 2 x spark.executor.cores if that is set, else 2 x machines x cores-per-machine.
        int shufflePartitions = jsc.getConf().contains("spark.executor.cores")
                ? 2 * jsc.getConf().getInt("spark.executor.cores", 1) : 2 * cores;
        int inPartitions, rightPartitions = 0;
        if (c.source.equals("text")) {
            inPartitions = jsc.textFile(in.leftUrl).getNumPartitions();
            if (c.binary()) rightPartitions = jsc.textFile(in.rightUrl).getNumPartitions();
        } else {
            inPartitions = shufflePartitions; // Wayang parallelizes collections into this many partitions
            if (c.binary()) rightPartitions = shufflePartitions;
        }

        String added = joinCounts(minus(opOps, baseOps));
        String removed = joinCounts(minus(baseOps, opOps));
        String measured = "+" + added + (removed.isEmpty() ? "" : " -" + removed);
        if (c.op.equals("source")) measured = "+" + names(c)[1] + " x" + (c.rows - 1) + " rows";

        // Fixed facts about this JVM, Spark and machine.
        Map<String, Object> env = new LinkedHashMap<>();
        // A machine label, not the computer's name (set by the runner; falls back to the hostname).
        String host = System.getProperty("wayangprof.host", InetAddress.getLocalHost().getHostName());
        String runId = host + "-" + ProcessHandle.current().pid() + "-" + System.currentTimeMillis();
        env.put("host", host);
        env.put("os_name", System.getProperty("os.name") + " " + System.getProperty("os.version"));
        env.put("os_arch", System.getProperty("os.arch"));
        env.put("cpu_model", System.getProperty("wayangprof.cpu", ""));
        env.put("cpus", Runtime.getRuntime().availableProcessors());
        env.put("machine_memory_bytes", OSMX.getTotalMemorySize());
        env.put("java_version", System.getProperty("java.version"));
        env.put("jvm_args", ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
                .filter(a -> a.startsWith("-X")).collect(Collectors.joining(" ")));
        env.put("gc_name", ManagementFactory.getGarbageCollectorMXBeans().stream()
                .map(GarbageCollectorMXBean::getName).collect(Collectors.joining("+")));
        env.put("max_heap_bytes", Runtime.getRuntime().maxMemory());
        env.put("spark_version", jsc.version());
        env.put("spark_master", jsc.master());
        env.put("deploy_mode", c.kubernetes() ? "kubernetes-client" : c.cluster() ? "standalone-cluster" : "local-single-node");
        env.put("executors", c.cluster() ? c.executors : 1);
        env.put("executor_cores", c.cluster() ? c.executorCores : cores);
        env.put("executor_memory_bytes", c.cluster() ? jsc.getConf().getSizeAsBytes("spark.executor.memory")
                : Runtime.getRuntime().maxMemory());
        env.put("shuffle_host_local_disk", jsc.getConf().get("spark.shuffle.readHostLocalDisk", "true"));
        env.put("wall_exec_from", c.cluster() ? "first_task_launch" : "first_record");
        env.put("task_slots", jsc.sc().defaultParallelism());
        env.put("shuffle_partitions", shufflePartitions);
        env.put("in_partitions", inPartitions);
        env.put("right_in_partitions", rightPartitions);
        env.put("serializer", jsc.getConf().get("spark.serializer", "org.apache.spark.serializer.JavaSerializer"));
        env.put("os_probe", os.kind());
        env.put("spin_up_ms", c.spinUpMs);
        if (c.op.equals("burn")) env.put("burn_calibrated_ns_per_row", burnCalibration(c.work));
        if (c.op.equals("burn") || c.op.equals("sleep") || !c.udf.equals("plain")) env.put("work", c.work);
        env.put("udf", c.udf);
        env.put("udf_ns_per_row", udfNsPerRow(c, in, sinkDir));
        env.putAll(udfStatic(c, sinkDir));
        if (c.kubernetes()) {
            env.put("k8s_executor_request_cores", jsc.getConf().get("spark.kubernetes.executor.request.cores", ""));
            env.put("k8s_executor_limit_cores", jsc.getConf().get("spark.kubernetes.executor.limit.cores", ""));
            env.put("k8s_executor_memory_overhead", jsc.getConf().get("spark.executor.memoryOverhead", ""));
            env.put("k8s_image", jsc.getConf().get("spark.kubernetes.container.image", ""));
            env.put("executors_cgroups_found", Executors.cgroups.size());
        }

        System.err.printf("[wayangprof] %s  master=%s  spark=%s  warmup=%d reps=%d  os_probe=%s  measured=%s%n",
                c.configId(), jsc.master(), jsc.version(), c.warmup, c.reps, os.kind(), measured);

        // Warm-up: let the JIT compile both plans' code and Spark load its classes. Not recorded.
        for (int i = 0; i < c.warmup; i++) {
            measure(ctx, jsc, stats, c, in, true, os, sinkDir);
            measure(ctx, jsc, stats, c, in, false, os, sinkDir);
        }
        // Small inputs: a few warm-up runs are too few rows for the JIT to compile the per-row code, so the
        // measured runs would partly run interpreted. Run both plans more often (cheap: no measuring).
        int extra = 0;
        long warmStart = System.nanoTime();
        for (int want = extraWarmup(c); extra < want && System.nanoTime() - warmStart < 10_000_000_000L; extra++) {
            warmRun(ctx, c, in, true, sinkDir);
            warmRun(ctx, c, in, false, sinkDir);
        }
        // Until the JIT is quiet (local mode): in the server data of Nov 2026, 81% of the measured Spark runs (>= 20 ms)
        // still spent > 10% of their wall time compiling. More (unrecorded) measured pairs while either plan's JIT time
        // inside the measured window is above jitQuietPct % of its wall_exec_ns.
        int jitRounds = 0;
        double jitPct = Double.NaN;
        long jitStart = System.nanoTime();
        while (jitRounds < c.maxJitWarmup && System.nanoTime() - jitStart < c.jitWarmupSec * 1_000_000_000L) {
            jitPct = Math.max(jitExecPct(measure(ctx, jsc, stats, c, in, true, os, sinkDir)),
                    jitExecPct(measure(ctx, jsc, stats, c, in, false, os, sinkDir)));
            jitRounds++;
            if (jitPct < c.jitQuietPct) break;
        }
        env.put("warmup_runs", c.warmup + extra + jitRounds);
        env.put("warmup_jit_rounds", jitRounds);
        env.put("warmup_jit_pct_last", Double.isNaN(jitPct) ? null : Math.round(jitPct * 10) / 10.0);
        env.put("warmup_jit_quiet", jitPct < c.jitQuietPct ? 1 : 0);

        List<Map<String, Object>> rows = new ArrayList<>();
        List<Long> pairDeltas = new ArrayList<>();
        long pairsStart = System.nanoTime();
        for (int pair = 0; pair < c.reps || morePairs(pairDeltas, pair, c, pairsStart); pair++) {
            // Swap the order every other pair so slow drift (heat, background load) hits both plans equally.
            boolean baselineFirst = pair % 2 == 0;
            long[] pairWall = {-1, -1};
            for (int k = 0; k < 2; k++) {
                boolean baseline = (k == 0) == baselineFirst;
                Map<String, Object> m = measure(ctx, jsc, stats, c, in, baseline, os, sinkDir);
                Object wallExec = m.get("wall_exec_ns");
                pairWall[baseline ? 0 : 1] = wallExec instanceof Number ? ((Number) wallExec).longValue() : -1;
                if (k == 1 && pairWall[0] >= 0 && pairWall[1] >= 0) pairDeltas.add(pairWall[1] - pairWall[0]);
                String[] names = names(c);
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("timestamp", Instant.now().toString());
                row.put("run_id", runId);
                row.put("tag", c.tag);
                row.put("resource", c.resource);
                row.put("config_id", c.configId());
                row.put("operator", c.op);
                row.put("wayang_operator", names[0]);
                row.put("spark_execution_operator", names[1]);
                row.put("plan", baseline ? "baseline" : "operator");
                row.put("baseline_plan", baselineKind(c));
                row.put("plan_execution_operators", joinCounts(baseline ? baseOps : opOps));
                row.put("measured_execution_operators", measured);
                row.put("pair", pair);
                row.put("source", c.source);
                row.put("rows", c.rows);
                row.put("right_rows", c.binary() ? c.rightRows : 0);
                row.put("keys", c.keys);
                row.put("sel", c.op.equals("filter") ? c.sel : null);
                row.put("words", c.words);
                row.put("in_bytes", in.leftBytes);
                row.put("right_in_bytes", c.binary() ? in.rightBytes : 0);
                row.putAll(m);
                row.putAll(baseline ? baseInfo.est : opInfo.est); // Wayang's estimate for this plan
                row.putAll(env);
                row.putAll(wayangEnv);
                rows.add(row);
                Object exec = m.get("wall_exec_ns") != null ? m.get("wall_exec_ns") : m.get("wall_total_ns");
                System.err.printf("[wayangprof]   pair %d %-9s exec=%8.1fms cpu=%8.1fms task_cpu=%8.1fms shuffle=%7.1fMB tasks=%d energy=%s out=%d%n",
                        pair, baseline ? "baseline" : c.op, ((Long) exec) / 1e6,
                        ((Long) m.get("process_cpu_ns")) / 1e6,
                        ((Long) m.get("task_cpu_ns")) / 1e6,
                        ((Long) m.get("shuffle_write_bytes")) / 1e6,
                        (Long) m.get("spark_tasks"),
                        m.get("os_energy_nj") == null ? "-" : String.format("%.3fJ", ((Long) m.get("os_energy_nj")) / 1e9),
                        (Long) m.get("out_rows"));
            }
        }
        appendCsv(c.out, rows);
        System.exit(0); // Spark and Wayang leave non-daemon threads behind
    }

    /**
     * Adaptive pairs: after c.reps pairs, measure more while the operator's median wall-time difference is
     * within 3 standard errors of zero (a cheap operator next to a costlier baseline), up to c.maxReps pairs
     * and c.maxRepSec seconds of measuring. Costly operators stop at c.reps as before.
     */
    static boolean morePairs(List<Long> d, int pair, Cfg c, long startNs) {
        if (pair >= c.maxReps || d.size() < 3) return false;
        if ((System.nanoTime() - startNs) / 1e9 > c.maxRepSec) return false;
        double[] s = d.stream().mapToDouble(Long::doubleValue).sorted().toArray();
        double med = quantSorted(s, 0.5), iqr = quantSorted(s, 0.75) - quantSorted(s, 0.25);
        double se = 1.2533 * (iqr / 1.349) / Math.sqrt(s.length);   // standard error of the median
        return Math.abs(med) < 3 * se;
    }

    static double quantSorted(double[] s, double p) {
        double pos = (s.length - 1) * p;
        int lo = (int) Math.floor(pos), hi = (int) Math.ceil(pos);
        return s[lo] + (s[hi] - s[lo]) * (pos - lo);
    }
}

package wayangprof;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.wayang.core.optimizer.costs.learned.UdfCostProbe;

/**
 * Measures only the UDF cost (udf_ns_per_row) and the static analysis of one function, without running any plan; used
 * by server/reprobe_udfs.py. One fresh JVM per function, like the profiler: the JIT sees only this function.
 * Arguments as for JavaOperatorProfiler. Prints "REPROBE name=value ...".
 */
public final class UdfReprobe {
    public static void main(String[] args) throws Exception {
        JavaOperatorProfiler.Cfg c = JavaOperatorProfiler.parseArgs(args);
        Path noSink = Path.of("unused");
        Function<Object, Object> udf = JavaOperatorProfiler.udfOf(JavaOperatorProfiler.unaryOperator(c, noSink));
        // The first rows of the generated input: the same rows for every input size and for text and collection.
        List<?> sample = new JavaOperatorProfiler.DataGen().inMemory(UdfCostProbe.SAMPLE_ROWS, c.keys, c.words, 42);
        double ns = UdfCostProbe.nsPerCall(udf, sample);
        Map<String, Object> st = JavaOperatorProfiler.udfStatic(c, noSink);
        StringBuilder sb = new StringBuilder("REPROBE udf_ns_per_row=" + ns);
        for (String k : new String[]{"udf_kind", "udf_static_ns", "udf_calls_cheap", "udf_calls_library"}) {
            sb.append(' ').append(k).append('=').append(st.get(k) == null ? "" : st.get(k));
        }
        System.out.println(sb);
        System.exit(0);
    }
}

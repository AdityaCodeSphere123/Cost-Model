/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.wayang.core.optimizer.costs.learned;

import java.util.List;
import java.util.function.Function;

/**
 * Measures how expensive a user-defined function is: nanoseconds per call on a small sample of its real input.
 * This is the {@code udf_ns_per_row} feature of the learned cost model.
 *
 * <p>The same code runs in two places, so training and prediction measure the feature identically:
 * the Java profiler ({@code Cost-Model/java-profiler}, which compiles this file into its build) and Wayang's
 * optimizer ({@link UdfSampler}). Depends on the JDK only.</p>
 *
 * <p>Method: time rounds of at least {@value #MIN_ROUND_NS} ns over the sample until the JIT has compiled the
 * function, i.e. until the fastest round has not improved by more than {@value #STABLE_PERCENT}% for
 * {@value #QUIET_NS} ns (at most {@value #MAX_PROBE_NS} ns in all), and return the fastest round's ns per call.
 * A fixed number of warm-up calls is not enough: an expensive function reaches it before C2 has compiled it, and was
 * then measured ~4x too slow. A short quiet time is not enough either: C2 compiles in the background, and the speed
 * stays flat for hundreds of ms until its code is installed (with 20 ms, until Dec 2026, most functions were measured
 * 2-5x too slow on a busy server). Every result is written to a volatile
 * field, so the JIT cannot drop the call.</p>
 */
public final class UdfCostProbe {

    /** Rows of real input the feature is measured on. */
    public static final int SAMPLE_ROWS = 1000;
    static final long MIN_ROUND_NS = 2_000_000L;
    static final int STABLE_PERCENT = 2;
    static final long QUIET_NS = 1_000_000_000L;
    static final long MAX_PROBE_NS = 5_000_000_000L;

    private static volatile Object sink;

    private UdfCostProbe() {
    }

    /**
     * @param udf    the function, applied to each sample element
     * @param sample its real input (e.g. the first {@value #SAMPLE_ROWS} rows)
     * @return nanoseconds (fastest round) per call, or {@code NaN} if the sample is empty or the function throws
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static double nsPerCall(Function udf, List<?> sample) {
        if (udf == null || sample == null || sample.isEmpty()) return Double.NaN;
        final Object[] in = sample.toArray();
        try {
            double best = Double.POSITIVE_INFINITY;
            final long start = System.nanoTime();
            long improvedAt = start;
            while (true) {
                long n = 0;
                final long t0 = System.nanoTime();
                long t1;
                do {
                    for (Object x : in) sink = udf.apply(x);
                    n += in.length;
                    t1 = System.nanoTime();
                } while (t1 - t0 < MIN_ROUND_NS);
                final double perCall = (t1 - t0) / (double) n;
                if (perCall < best * (1 - STABLE_PERCENT / 100d)) improvedAt = t1;
                best = Math.min(best, perCall);
                if (t1 - start >= MAX_PROBE_NS || t1 - improvedAt >= QUIET_NS) return best;
            }
        } catch (RuntimeException e) {
            return Double.NaN;
        }
    }

    /** A filter's predicate as a function (what a filter does per row). */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static Function<Object, Object> ofPredicate(java.util.function.Predicate predicate) {
        return x -> predicate.test(x) ? Boolean.TRUE : Boolean.FALSE;
    }

    /** A flatmap's function including iterating over its output (what a flatmap does per row). */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static Function<Object, Object> ofFlatMap(Function flatMap) {
        return x -> {
            Object last = null;
            for (Object o : (Iterable) flatMap.apply(x)) last = o;
            return last;
        };
    }

    /** The model's input feature: log2(1 + ns per row); 0 when there is no function or it could not be measured. */
    public static double feature(double nsPerRow) {
        return Double.isNaN(nsPerRow) || nsPerRow < 0 ? 0d : Math.log(1 + nsPerRow) / Math.log(2);
    }
}

import org.apache.wayang.api.DataQuantaBuilder;
import org.apache.wayang.api.JavaPlanBuilder;
import org.apache.wayang.apps.tpch.data.LineItemTuple;
import org.apache.wayang.apps.tpch.data.q1.GroupKey;
import org.apache.wayang.apps.tpch.data.q1.ReturnTuple;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.WayangContext;
import org.apache.wayang.java.Java;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * Times Q1 on Wayang's Java platform stage by stage: each prefix of the Q1 pipeline ends in count(), so the
 * difference between consecutive prefixes is the cost of the stage that was added. Same UDFs as TPCHQ1WithPlanBuilder.
 * Args: lineitem URL, repeats.
 */
public class Q1Stages {
    static final String[] NAMES = {"read", "+parse", "+filter", "+project", "+aggregate", "full Q1 (collect)"};

    public static void main(String[] args) {
        final String url = args[0];
        final int repeats = Integer.parseInt(args[1]);
        final int maxShipdate = LineItemTuple.Parser.parseDate("1998-12-01") - 90;
        final WayangContext ctx = new WayangContext(new Configuration()).with(Java.basicPlugin());

        final List<List<Long>> times = new ArrayList<>();
        for (int s = 0; s < NAMES.length; s++) times.add(new ArrayList<>());
        for (int rep = -1; rep < repeats; rep++) {                      // rep -1 = warm-up, not recorded
            for (int s = 0; s < NAMES.length; s++) {
                final long t0 = System.nanoTime();
                final Object out = run(ctx, url, s, maxShipdate);
                final long ms = (System.nanoTime() - t0) / 1_000_000;
                if (rep >= 0) times.get(s).add(ms);
                if (rep == 0) System.out.printf("%-20s result=%s%n", NAMES[s], out);
            }
        }
        System.out.println("\nstage                 median ms   all runs (ms)");
        long prev = 0;
        for (int s = 0; s < NAMES.length; s++) {
            final List<Long> t = new ArrayList<>(times.get(s));
            t.sort(Long::compare);
            final long med = t.get(t.size() / 2);
            System.out.printf("%-20s %9d   %s   (adds %d ms)%n", NAMES[s], med, times.get(s), med - prev);
            prev = med;
        }
    }

    static Object run(WayangContext ctx, String url, int stage, int maxShipdate) {
        final JavaPlanBuilder pb = new JavaPlanBuilder(ctx).withJobName("Q1 stage " + stage)
                .withUdfJarOf(Q1Stages.class);
        DataQuantaBuilder<?, String> dq = pb.readTextFile(url).withName("Load lineitem");
        if (stage == 0) return count(dq);
        DataQuantaBuilder<?, LineItemTuple> parsed = pb.readTextFile(url).withName("Load lineitem")
                .map(line -> new LineItemTuple.Parser().parse(line)).withName("Parse lineitem");
        if (stage == 1) return count(parsed);
        DataQuantaBuilder<?, LineItemTuple> filtered = parsed.filter(t -> t.L_SHIPDATE <= maxShipdate).withName("Filter by shipdate");
        if (stage == 2) return count(filtered);
        DataQuantaBuilder<?, ReturnTuple> projected = filtered.map(t -> new ReturnTuple(
                t.L_RETURNFLAG, t.L_LINESTATUS, t.L_QUANTITY, t.L_EXTENDEDPRICE,
                t.L_EXTENDEDPRICE * (1 - t.L_DISCOUNT), t.L_EXTENDEDPRICE * (1 - t.L_DISCOUNT) * (1 + t.L_TAX),
                t.L_QUANTITY, t.L_EXTENDEDPRICE, t.L_DISCOUNT, 1)).withName("Project attributes");
        if (stage == 3) return count(projected);
        DataQuantaBuilder<?, ReturnTuple> agg = projected.reduceByKey(r -> new GroupKey(r.L_RETURNFLAG, r.L_LINESTATUS),
                (t1, t2) -> {
                    t1.SUM_QTY += t2.SUM_QTY; t1.SUM_BASE_PRICE += t2.SUM_BASE_PRICE;
                    t1.SUM_DISC_PRICE += t2.SUM_DISC_PRICE; t1.SUM_CHARGE += t2.SUM_CHARGE;
                    t1.AVG_QTY += t2.AVG_QTY; t1.AVG_PRICE += t2.AVG_PRICE; t1.AVG_DISC += t2.AVG_DISC;
                    t1.COUNT_ORDER += t2.COUNT_ORDER;
                    return t1;
                }).withName("Aggregate");
        if (stage == 4) return count(agg);
        final Collection<ReturnTuple> res = agg.map(t -> {
            t.AVG_QTY /= t.COUNT_ORDER; t.AVG_PRICE /= t.COUNT_ORDER; t.AVG_DISC /= t.COUNT_ORDER;
            return t;
        }).withName("Finalize aggregation").collect();
        return res.size() + " groups";
    }

    static <T> Object count(DataQuantaBuilder<?, T> dq) {
        return dq.count().collect().iterator().next();
    }
}

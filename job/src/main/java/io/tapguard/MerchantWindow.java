package io.tapguard;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Per-merchant totals. Aggregates on arrival, so a window holds three numbers and not its events.
 *
 * <p>Rows are additive: an event that arrives after its window has closed becomes a small extra row
 * for the same window. Readers sum the rows of a (merchant, window) pair and always get the truth.
 */
final class MerchantWindow {
    static final OutputTag<Tuple4<String, Long, Long, Long>> TOO_LATE =
            new OutputTag<>("window-late", Types.TUPLE(Types.STRING, Types.LONG, Types.LONG, Types.LONG));

    private static final ObjectMapper JSON = new ObjectMapper();

    private MerchantWindow() {}

    static String row(String merchant, long windowStart, long txns, long amount, long alerts) {
        return JSON.createObjectNode().put("merchant_id", merchant).put("window_start_ms", windowStart)
                .put("txns", txns).put("amount_minor", amount).put("alerts", alerts).toString();
    }

    static class Sum implements AggregateFunction<
            Tuple4<String, Long, Long, Long>, Tuple3<Long, Long, Long>, Tuple3<Long, Long, Long>> {
        @Override
        public Tuple3<Long, Long, Long> createAccumulator() {
            return Tuple3.of(0L, 0L, 0L);
        }

        @Override
        public Tuple3<Long, Long, Long> add(Tuple4<String, Long, Long, Long> v, Tuple3<Long, Long, Long> a) {
            return Tuple3.of(a.f0 + 1, a.f1 + v.f2, a.f2 + v.f3);
        }

        @Override
        public Tuple3<Long, Long, Long> getResult(Tuple3<Long, Long, Long> a) {
            return a;
        }

        @Override
        public Tuple3<Long, Long, Long> merge(Tuple3<Long, Long, Long> a, Tuple3<Long, Long, Long> b) {
            return Tuple3.of(a.f0 + b.f0, a.f1 + b.f1, a.f2 + b.f2);
        }
    }

    static class ToJson extends ProcessWindowFunction<Tuple3<Long, Long, Long>, String, String, TimeWindow> {
        @Override
        public void process(String merchant, Context ctx, Iterable<Tuple3<Long, Long, Long>> in, Collector<String> out) {
            Tuple3<Long, Long, Long> a = in.iterator().next();
            out.collect(row(merchant, ctx.window().getStart(), a.f0, a.f1, a.f2));
        }
    }
}

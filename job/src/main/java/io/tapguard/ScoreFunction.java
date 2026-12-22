package io.tapguard;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.metrics.Counter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Runs {@link Scorer} with the card's state kept by Flink. One card is always handled by one thread. */
public class ScoreFunction extends KeyedBroadcastProcessFunction<String, Txn, String, String> {
    static final MapStateDescriptor<String, Rules> RULES =
            new MapStateDescriptor<>("rules", Types.STRING, Types.POJO(Rules.class));
    static final OutputTag<String> LATE = new OutputTag<>("late", Types.STRING);
    /** (merchant, event time, amount, 1 if alerted) for the merchant windows. */
    static final OutputTag<Tuple4<String, Long, Long, Long>> SCORED =
            new OutputTag<>("scored", Types.TUPLE(Types.STRING, Types.LONG, Types.LONG, Types.LONG));

    private static final Rules DEFAULTS = new Rules();
    private static final ObjectMapper JSON = new ObjectMapper();

    private transient ListState<Seen> recentState;
    private transient ValueState<SpendStats> statsState;
    private transient Map<Verdict.Kind, Counter> counters;

    @Override
    public void open(OpenContext context) {
        StateTtlConfig ttl = StateTtlConfig.newBuilder(java.time.Duration.ofDays(30)).build();
        ListStateDescriptor<Seen> recent = new ListStateDescriptor<>("recent", Types.POJO(Seen.class));
        ValueStateDescriptor<SpendStats> stats =
                new ValueStateDescriptor<>("stats", Types.POJO(SpendStats.class));
        recent.enableTimeToLive(ttl);
        stats.enableTimeToLive(ttl);
        recentState = getRuntimeContext().getListState(recent);
        statsState = getRuntimeContext().getState(stats);
        counters = new EnumMap<>(Verdict.Kind.class);
        for (Verdict.Kind k : Verdict.Kind.values()) {
            counters.put(k, getRuntimeContext().getMetricGroup().counter(k.name().toLowerCase()));
        }
    }

    @Override
    public void processElement(Txn t, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        Rules rules = ctx.getBroadcastState(RULES).get("active");
        rules = rules == null ? DEFAULTS : rules;
        List<Seen> recent = new ArrayList<>();
        recentState.get().forEach(recent::add);
        SpendStats stats = statsState.value();
        stats = stats == null ? new SpendStats() : stats;

        Verdict v = Scorer.score(recent, stats, t, rules);
        counters.get(v.kind()).inc();
        switch (v.kind()) {
            case DUPLICATE -> { }
            case LATE -> ctx.output(LATE, JSON.writeValueAsString(t));
            default -> {
                recentState.update(recent);
                statsState.update(stats);
                boolean alert = v.kind() == Verdict.Kind.ALERT;
                ctx.output(SCORED, Tuple4.of(t.merchantId, t.eventTimeMs, t.amountMinor, alert ? 1L : 0L));
                if (alert) {
                    out.collect(toJson(t, v, rules));
                }
            }
        }
    }

    @Override
    public void processBroadcastElement(String raw, Context ctx, Collector<String> out) throws Exception {
        Rules update = Rules.parse(raw);
        BroadcastState<String, Rules> state = ctx.getBroadcastState(RULES);
        Rules active = state.get("active");
        // Replays and reordering must not be able to roll the rules back.
        if (update != null && (active == null || update.version > active.version)) {
            state.put("active", update);
        }
    }

    private static String toJson(Txn t, Verdict v, Rules rules) {
        ObjectNode n = JSON.createObjectNode();
        n.put("txn_id", t.txnId).put("card_token", t.cardToken).put("merchant_id", t.merchantId)
                .put("amount_minor", t.amountMinor).put("decision", v.decision()).put("score", v.score());
        v.reasons().forEach(n.putArray("reasons")::add);
        n.put("rules_version", rules.version).put("event_time_ms", t.eventTimeMs)
                .put("detected_at_ms", System.currentTimeMillis());
        return n.toString();
    }
}

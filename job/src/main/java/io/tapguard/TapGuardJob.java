package io.tapguard;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * <pre>
 * transactions ──parse──► key by card ──score──► alerts
 *                  │            ▲          ├────► transactions.late
 *                  ▼            │          └────► key by merchant ──window──► merchant-stats
 *          transactions.dead   rules (broadcast)
 * </pre>
 */
public final class TapGuardJob {
    static final OutputTag<String> DEAD = new OutputTag<>("dead", Types.STRING);

    private TapGuardJob() {}

    public static void main(String[] argv) throws Exception {
        ParameterTool args = ParameterTool.fromArgs(argv);
        boolean replay = args.has("input");

        Configuration conf = new Configuration();
        conf.setString("execution.checkpointing.interval", args.get("checkpoint-interval", "5s"));
        conf.setString("execution.checkpointing.mode", "EXACTLY_ONCE");
        conf.setString("execution.checkpointing.dir", args.get("checkpoint-dir", "file:///tmp/tapguard-checkpoints"));
        conf.setString("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION");
        conf.setString("execution.checkpointing.incremental", "true");
        conf.setString("state.backend.type", args.get("state-backend", "hashmap"));
        conf.setString("pipeline.generic-types", "false"); // refuse silent fallback to slow Kryo
        // A replay must fail loudly. In production, retry with growing pauses.
        conf.setString("restart-strategy.type", replay ? "none" : "exponential-delay");
        if (args.has("restore")) {
            conf.setString("execution.state-recovery.path", args.get("restore"));
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        if (args.has("parallelism")) {
            env.setParallelism(args.getInt("parallelism"));
        }

        Io io = replay ? new Io.Files(env, args) : new Io.Kafka(env, args.get("brokers", "kafka:9092"));
        build(io, Duration.ofSeconds(args.getInt("merchant-window-s", 60)));
        env.execute("tapguard");
    }

    static void build(Io io, Duration merchantWindow) {
        DataStream<String> raw = io.transactions();
        // Everything before keyBy keeps the parallelism of the source. If it did not, Flink would
        // deal records round-robin to several parsers, and two payments of the same card could
        // overtake each other on the way to the scorer.
        int readers = raw.getParallelism();
        SingleOutputStreamOperator<Txn> txns = raw
                .process(new Parse()).returns(Types.POJO(Txn.class))
                .setParallelism(readers).name("parse").uid("parse");
        SingleOutputStreamOperator<String> alerts = txns
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Txn>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((t, ts) -> t.eventTimeMs)
                        .withIdleness(Duration.ofSeconds(30)))
                .setParallelism(readers)
                .keyBy(t -> t.cardToken)
                .connect(io.rules().broadcast(ScoreFunction.RULES))
                .process(new ScoreFunction()).name("score").uid("score");
        SingleOutputStreamOperator<String> merchants = alerts.getSideOutput(ScoreFunction.SCORED)
                .keyBy(v -> v.f0)
                .window(TumblingEventTimeWindows.of(merchantWindow))
                .sideOutputLateData(MerchantWindow.TOO_LATE)
                .aggregate(new MerchantWindow.Sum(), new MerchantWindow.ToJson())
                .name("merchant windows").uid("merchant-windows");

        long size = merchantWindow.toMillis();
        DataStream<String> corrections = merchants.getSideOutput(MerchantWindow.TOO_LATE)
                .map(v -> MerchantWindow.row(v.f0, v.f1 - Math.floorMod(v.f1, size), 1, v.f2, v.f3))
                .returns(Types.STRING);

        // An alert is keyed by its transaction id downstream, so a repeat is harmless and speed wins.
        // Merchant rows are summed downstream, so a repeat would be counted twice.
        io.write("alerts", alerts, false);
        io.write("transactions.dead", txns.getSideOutput(DEAD), true);
        io.write("transactions.late", alerts.getSideOutput(ScoreFunction.LATE), true);
        io.write("merchant-stats", merchants.union(corrections), true);
    }

    static class Parse extends ProcessFunction<String, Txn> {
        private static final ObjectMapper JSON = new ObjectMapper();

        @Override
        public void processElement(String raw, Context ctx, Collector<Txn> out) {
            Parsed p = Parsed.of(raw);
            if (p.txn != null) {
                out.collect(p.txn);
            } else {
                ctx.output(DEAD, JSON.createObjectNode().put("reason", p.reason).put("raw", raw).toString());
            }
        }
    }
}

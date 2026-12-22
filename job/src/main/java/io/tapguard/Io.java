package io.tapguard;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

/** Where records come from and go to. The operators are the same for Kafka and for a file replay. */
interface Io {
    DataStream<String> transactions();

    DataStream<String> rules();

    /**
     * @param exactlyOnce true hides records from readers until the next checkpoint. That costs up to
     *     one checkpoint interval of delay, so it is only used where a repeated record would do harm.
     */
    void write(String topic, DataStream<String> records, boolean exactlyOnce);

    /** Kafka tables declared in Flink SQL, so the connector is a deployment choice and not a code dependency. */
    class Kafka implements Io {
        private final StreamTableEnvironment tables;
        private final String brokers;

        Kafka(StreamExecutionEnvironment env, String brokers) {
            this.tables = StreamTableEnvironment.create(env);
            this.brokers = brokers;
        }

        private DataStream<String> read(String topic, String start) {
            String table = "src_" + topic;
            tables.executeSql("CREATE TEMPORARY TABLE " + table + " (v STRING) WITH ("
                    + "'connector'='kafka','format'='raw','topic'='" + topic + "',"
                    + "'properties.bootstrap.servers'='" + brokers + "',"
                    + "'properties.group.id'='tapguard',"
                    + "'properties.auto.offset.reset'='earliest',"
                    + "'scan.startup.mode'='" + start + "')");
            return tables.toDataStream(tables.from(table)).map(r -> (String) r.getField(0), Types.STRING)
                    .name("read " + topic);
        }

        @Override
        public DataStream<String> transactions() {
            return read("transactions", "group-offsets");
        }

        @Override
        public DataStream<String> rules() {
            return read("rules", "earliest-offset");
        }

        @Override
        public void write(String topic, DataStream<String> records, boolean exactlyOnce) {
            String table = "sink_" + topic.replace('.', '_').replace('-', '_');
            // The transaction timeout must outlast the longest outage we want to recover
            // from, and stay below the broker's transaction.max.timeout.ms of 15 minutes.
            String delivery = exactlyOnce
                    ? "'sink.delivery-guarantee'='exactly-once',"
                            + "'sink.transactional-id-prefix'='tapguard-" + topic + "',"
                            + "'properties.transaction.timeout.ms'='600000'"
                    : "'sink.delivery-guarantee'='at-least-once'";
            tables.executeSql("CREATE TEMPORARY TABLE " + table + " (v STRING) WITH ("
                    + "'connector'='kafka','format'='raw','topic'='" + topic + "',"
                    + "'properties.bootstrap.servers'='" + brokers + "'," + delivery + ")");
            DataStream<Row> rows = records.map(Row::of, Types.ROW_NAMED(new String[] {"v"}, Types.STRING));
            tables.createStatementSet()
                    .add(tables.fromDataStream(rows, Schema.newBuilder().column("v", "STRING").build())
                            .insertInto(table))
                    .attachAsDataStream();
        }
    }

    /** Replays a recorded stream. */
    class Files implements Io {
        private final StreamExecutionEnvironment env;
        private final ParameterTool args;

        Files(StreamExecutionEnvironment env, ParameterTool args) {
            this.env = env;
            this.args = args;
        }

        @Override
        public DataStream<String> transactions() {
            FileSource<String> src = FileSource
                    .forRecordStreamFormat(new TextLineInputFormat(), new Path(args.getRequired("input"))).build();
            // One reader keeps the recorded arrival order, like a single Kafka partition would.
            return env.fromSource(src, WatermarkStrategy.noWatermarks(), "transactions")
                    .uid("transactions").setParallelism(1);
        }

        @Override
        public DataStream<String> rules() {
            return env.fromData(args.get("rules", "{\"version\":1}"));
        }

        @Override
        public void write(String topic, DataStream<String> records, boolean exactlyOnce) {
            records.sinkTo(FileSink
                            .forRowFormat(new Path(args.getRequired("output"), topic), new SimpleStringEncoder<String>())
                            .withRollingPolicy(OnCheckpointRollingPolicy.build())
                            .withOutputFileConfig(OutputFileConfig.builder().withPartSuffix(".ndjson").build())
                            .build())
                    .name(topic).uid("sink-" + topic);
        }
    }
}

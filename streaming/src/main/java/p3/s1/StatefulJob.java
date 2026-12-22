package p3.s1;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.producer.ProducerRecord;

public final class StatefulJob {
    private StatefulJob() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 9) {
            throw new IllegalArgumentException(
                    "usage: model-lock feature-spec stream-config kafka prefix run-id deployment-id checkpoint-uri predict-url");
        }
        String lockJson = Files.readString(Path.of(args[0]));
        byte[] spec = Files.readAllBytes(Path.of(args[1]));
        JsonNode config = Contracts.JSON.readTree(Files.readString(Path.of(args[2])));
        String bootstrap = args[3];
        String prefix = args[4];
        String runId = args[5];
        String deployment = args[6];
        String checkpointUri = args[7];
        String endpoint = args[8];
        String input = prefix + ".transactions";
        URI uri = URI.create(endpoint);
        if (!"http".equals(uri.getScheme()) || uri.getHost() == null) {
            throw new IllegalArgumentException("invalid internal scorer URL");
        }
        if (!runId.matches("[a-zA-Z0-9][a-zA-Z0-9_-]{0,79}") || deployment.isBlank()) {
            throw new IllegalArgumentException("invalid S2 deployment identity");
        }
        var contracts = new Contracts(lockJson, spec, input);
        boolean scoreHistory = contracts.usesHistory();
        JsonNode lock = Contracts.JSON.readTree(lockJson);
        int deadline = lock.path("deadline_ms").asInt();
        int attempts = lock.path("max_attempts").asInt();
        int capacity = config.path("async_capacity").asInt();
        int interval = config.path("checkpoint_interval_ms").asInt();
        int checkpointTimeout = config.path("checkpoint_timeout_ms").asInt();
        int transactionTimeout = config.path("transaction_timeout_ms").asInt();
        int maxParallelism = config.path("registry_max_parallelism").asInt();
        String historyHash = config.path("history_spec_hash").asText(contracts.historySpecHash());
        boolean enableHistory = scoreHistory || config.path("enable_history").asBoolean(true);
        boolean enableDlq = Boolean.parseBoolean(System.getenv("P3_REPLAY_DLQ"));
        if (scoreHistory && !contracts.historySpecHash().equals(historyHash)) {
            throw new IllegalArgumentException("History A configuration differs from the scoring bundle");
        }
        if (deadline <= 0 || deadline > 1500 || attempts < 1 || attempts > 2 || capacity < 1
                || interval < 500 || checkpointTimeout <= interval || transactionTimeout <= checkpointTimeout
                || maxParallelism < 1 || enableHistory && !historyHash.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("invalid S2 model or state configuration");
        }

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.setMaxParallelism(maxParallelism);
        env.enableCheckpointing(interval, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(checkpointTimeout);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(250);
        env.getCheckpointConfig().setCheckpointStorage(checkpointUri);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(8, Time.seconds(2)));

        var source = KafkaSource.<Tuple4<String, Integer, Long, byte[]>>builder()
                .setBootstrapServers(bootstrap).setTopics(input).setGroupId(prefix + ".ingress")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setProperty("isolation.level", "read_committed")
                .setDeserializer(new StreamingJob.Envelope()).build();
        var received = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka transactions")
                .uid("p3-kafka-transactions-v1");
        var gate = received.keyBy(event -> runId).process(new IntakeGate(lockJson, spec, input, runId))
                .name("Validate and deduplicate transactions").uid("p3-intake-gate-v1");
        DataStream<HistoryEvent> scoringInput = gate;
        SingleOutputStreamOperator<HistoryEvent> history = null;
        if (enableHistory) {
            // The arrival guard decides lateness. This periodic watermark drives state cleanup.
            var timed = gate.assignTimestampsAndWatermarks(WatermarkStrategy
                    .<HistoryEvent>forBoundedOutOfOrderness(Duration.ofSeconds(IntakeGate.LATENESS_SECONDS))
                    .withTimestampAssigner((event, previous) -> event.dt * 1000)
                    .withIdleness(Duration.ofSeconds(30))).uid("p3-history-clock-v1");
            history = timed.keyBy(event -> event.proxy)
                    .process(new HistoryOperator(input, runId, historyHash, config.path("emit_history").asBoolean(),
                            scoreHistory))
                    .name("Point-in-time History A").uid("p3-history-a-v1");
            scoringInput = history;
        }
        SingleOutputStreamOperator<Tuple3<Boolean, String, String>> scores;
        if (scoreHistory) {
            scores = AsyncDataStream.unorderedWait(scoringInput,
                    new AsyncScoring<>(lockJson, spec, input, endpoint, deadline, attempts, event -> event),
                    deadline, TimeUnit.MILLISECONDS, capacity)
                    .name("Score with transaction history").uid("p3-capacity-history-async-v1");
        } else {
            var raw = scoringInput.map(event -> event.raw)
                    .returns(TypeInformation.of(new TypeHint<Tuple4<String, Integer, Long, byte[]>>() {}))
                    .name("B2 Snapshot input").uid("p3-b2-raw-v1");
            scores = AsyncDataStream.unorderedWait(raw,
                    new AsyncScoring<>(lockJson, spec, input, endpoint, deadline, attempts, HistoryEvent::fromRaw),
                    deadline, TimeUnit.MILLISECONDS, capacity)
                    .name("B2 shadow score").uid("p3-b2-async-v1");
        }
        var scored = scores.map(IntakeGate::route)
                .returns(TypeInformation.of(new TypeHint<Tuple3<String, String, String>>() {}))
                .uid("p3-b2-outcome-v1");
        Properties producer = new Properties();
        producer.setProperty("transaction.timeout.ms", String.valueOf(transactionTimeout));
        var sink = KafkaSink.<Tuple3<String, String, String>>builder().setBootstrapServers(bootstrap)
                .setKafkaProducerConfig(producer).setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix(deployment + "-outcomes")
                .setRecordSerializer((record, context, timestamp) -> new ProducerRecord<>(
                        prefix + "." + record.f0, Contracts.utf8(record.f1), Contracts.utf8(record.f2))).build();
        var outcomes = scored.union(gate.getSideOutput(IntakeGate.TERMINAL));
        if (history != null && config.path("emit_history").asBoolean()) {
            outcomes = outcomes.union(history.getSideOutput(HistoryOperator.WITNESSES));
        }
        if (enableDlq) {
            outcomes = outcomes.map(StatefulJob::routeDlq)
                    .returns(TypeInformation.of(new TypeHint<Tuple3<String, String, String>>() {}))
                    .name("Route invalid and deferred occurrences to DLQ").uid("p3-live-dlq-v1");
        }
        outcomes.sinkTo(sink).name("Commit Kafka outcomes").uid("p3-transactional-outcomes-v1");
        env.execute(enableDlq ? "Fraud Detection Pipeline"
                : "IEEE-CIS Pipeline " + (enableHistory ? "S2" : "S1") + " B2 Shadow " + runId);
    }

    private static Tuple3<String, String, String> routeDlq(Tuple3<String, String, String> record)
            throws java.io.IOException {
        boolean reject = "diagnostics".equals(record.f0) || ("decisions".equals(record.f0)
                && !"SCORED".equals(Contracts.JSON.readTree(record.f2).path("decision_status").asText()));
        return reject ? Tuple3.of("dlq", record.f1, record.f2) : record;
    }
}

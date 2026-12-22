package p3.s1;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;

public final class StreamingJob {
    private StreamingJob() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 7) {
            throw new IllegalArgumentException("usage: lock spec kafka transactions decisions diagnostics predict-url");
        }
        String lockJson = Files.readString(Path.of(args[0]));
        byte[] spec = Files.readAllBytes(Path.of(args[1]));
        String bootstrap = args[2];
        String transactions = args[3];
        String decisions = args[4];
        String diagnostics = args[5];
        String endpoint = args[6];
        URI scoringUri = URI.create(endpoint);
        if (!"http".equals(scoringUri.getScheme()) || scoringUri.getHost() == null) {
            throw new IllegalArgumentException("S1 requires an internal HTTP scorer URL");
        }
        if (new Contracts(lockJson, spec, transactions).usesHistory()) {
            throw new IllegalArgumentException("History scoring requires StatefulJob");
        }
        JsonNode lock = Contracts.JSON.readTree(lockJson);
        int deadline = lock.path("deadline_ms").asInt();
        int attempts = lock.path("max_attempts").asInt();
        int capacity = lock.path("async_capacity").asInt();
        if (deadline <= 0 || deadline > 1500 || attempts < 1 || attempts > 2 || capacity < 1) {
            throw new IllegalArgumentException("invalid S1 async limits");
        }

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        var source = KafkaSource.<Tuple4<String, Integer, Long, byte[]>>builder()
                .setBootstrapServers(bootstrap).setTopics(transactions).setGroupId(transactions + ".s1")
                .setStartingOffsets(OffsetsInitializer.earliest()).setDeserializer(new Envelope()).build();
        var raw = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka transactions");
        var outcomes = AsyncDataStream.unorderedWait(raw,
                new AsyncScoring<>(lockJson, spec, transactions, endpoint, deadline, attempts, HistoryEvent::fromRaw),
                deadline, TimeUnit.MILLISECONDS, capacity).name("Snapshot and batch-1 score");
        var sink = KafkaSink.<Tuple3<Boolean, String, String>>builder()
                .setBootstrapServers(bootstrap).setDeliveryGuarantee(DeliveryGuarantee.NONE)
                .setRecordSerializer((record, context, timestamp) -> new ProducerRecord<>(
                        record.f0 ? diagnostics : decisions, Contracts.utf8(record.f1), Contracts.utf8(record.f2)))
                .build();
        outcomes.sinkTo(sink).name("Kafka terminal outcomes");
        env.execute("IEEE-CIS S1 B2 Shadow");
    }

    static final class Envelope
            implements KafkaRecordDeserializationSchema<Tuple4<String, Integer, Long, byte[]>> {
        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record,
                                Collector<Tuple4<String, Integer, Long, byte[]>> output) {
            byte[] key = record.key();
            output.collect(Tuple4.of(
                    key == null ? "" : new String(key, StandardCharsets.UTF_8),
                    record.partition(), record.offset(), record.value() == null ? new byte[0] : record.value()));
        }

        @Override
        public TypeInformation<Tuple4<String, Integer, Long, byte[]>> getProducedType() {
            return TypeInformation.of(new TypeHint<>() {});
        }
    }
}

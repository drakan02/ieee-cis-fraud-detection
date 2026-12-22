package p3.s1;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class AnalyticsConsumer {
    private static final String[] BUSINESS_FIELDS = {
        "schema_version", "dataset_id", "run_id", "event_id", "decision_id", "revision", "source_split",
        "transaction_id", "transaction_dt", "event_time_ms", "model_version", "bundle_manifest_hash",
        "feature_spec_hash", "feature_order_hash", "policy_version", "score_semantics", "score",
        "fraud_probability", "feature_vector_sha256", "action", "decision_status", "reason_codes"
    };

    private AnalyticsConsumer() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            throw new IllegalArgumentException("usage: kafka topic-prefix clickhouse-url");
        }
        String prefix = args[1];
        String user = System.getenv().getOrDefault("S2_CLICKHOUSE_USER", "p3");
        String password = System.getenv().getOrDefault("S2_CLICKHOUSE_PASSWORD", "");
        var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        URI insert = URI.create(args[2] + "/?query=" + URLEncoder.encode(
                "INSERT INTO p3.decisions_raw FORMAT JSONEachRow", StandardCharsets.UTF_8));
        var consumerProperties = consumerProperties(args[0], prefix + ".analytics");
        consumerProperties.put("max.poll.records", "500");
        try (var kafka = new KafkaConsumer<String, String>(consumerProperties);
             var dlq = new KafkaProducer<String, String>(producerProperties(args[0]))) {
            kafka.subscribe(Set.of(prefix + ".decisions"));
            long backoff = 250L;
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> batch = kafka.poll(Duration.ofMillis(250));
                if (batch.isEmpty()) {
                    continue;
                }
                try {
                    writeBatch(client, insert, user, password, dlq, prefix + ".analytics-dlq", batch);
                    var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
                    for (var partition : batch.partitions()) {
                        var records = batch.records(partition);
                        offsets.put(partition, new OffsetAndMetadata(records.get(records.size() - 1).offset() + 1));
                    }
                    kafka.commitSync(offsets);
                    backoff = 250L;
                } catch (Exception failure) {
                    if (failure instanceof InterruptedException) {
                        throw failure;
                    }
                    // Retry from the first occurrence of each local partition batch.
                    System.err.println("analytics retry " + failure.getClass().getSimpleName());
                    for (var partition : batch.partitions()) {
                        if (kafka.assignment().contains(partition)) {
                            kafka.seek(partition, batch.records(partition).get(0).offset());
                        }
                    }
                    Thread.sleep(backoff);
                    backoff = Math.min(5000, backoff * 2);
                }
            }
        }
    }

    private static void writeBatch(HttpClient client, URI insert, String user, String password,
                                   KafkaProducer<String, String> dlq,
                                   String dlqTopic, ConsumerRecords<String, String> batch) throws Exception {
        StringBuilder request = new StringBuilder();
        for (var entry : batch) {
            ObjectNode row = storage(entry);
            if (row == null) {
                String occurrence = entry.topic() + ":" + entry.partition() + ":" + entry.offset();
                String payload = Contracts.JSON.createObjectNode().put("schema_version", "p3.analytics-dlq.v1")
                        .put("occurrence_id", occurrence).put("reason_code", "INVALID_DECISION")
                        .put("payload_sha256", Contracts.digest(Contracts.utf8(
                                entry.value() == null ? "" : entry.value()))).toString();
                dlq.send(new ProducerRecord<>(dlqTopic, occurrence, payload)).get(10, TimeUnit.SECONDS);
                continue;
            }
            request.append(row.toString()).append('\n');
        }
        if (request.length() == 0) {
            return;
        }
        var response = client.send(HttpRequest.newBuilder(insert).timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/x-ndjson")
                .header("X-ClickHouse-User", user).header("X-ClickHouse-Key", password)
                .POST(HttpRequest.BodyPublishers.ofString(request.toString())).build(),
                HttpResponse.BodyHandlers.discarding());
        if (response.statusCode() != 200) {
            throw new IOException("ClickHouse HTTP status " + response.statusCode());
        }
    }

    private static ObjectNode storage(ConsumerRecord<String, String> entry) {
        if (entry.value() == null) {
            return null;
        }
        JsonNode payload;
        try {
            payload = Contracts.JSON.readTree(entry.value());
        } catch (IOException ignored) {
            return null;
        }
        if (payload == null || !payload.isObject() || !"p3.decision.v1".equals(payload.path("schema_version").asText())
                || !Contracts.DATASET.equals(payload.path("dataset_id").asText())
                || !payload.path("run_id").isTextual() || !payload.path("event_id").isTextual()
                || !payload.path("decision_id").asText().matches("[a-f0-9]{64}")
                || !payload.path("decision_id").asText().equals(entry.key())
                || !payload.path("revision").isIntegralNumber() || !payload.path("revision").canConvertToInt()
                || payload.path("revision").intValue() < 0 || !payload.path("reason_codes").isArray()
                || !Set.of("SCORED", "DEFER").contains(payload.path("decision_status").asText())) {
            return null;
        }
        ObjectNode business = Contracts.JSON.createObjectNode();
        for (String field : BUSINESS_FIELDS) {
            if (!payload.has(field)) {
                return null;
            }
            business.set(field, payload.get(field));
        }
        return Contracts.JSON.createObjectNode().put("dataset_id", payload.path("dataset_id").asText())
                .put("run_id", payload.path("run_id").asText()).put("decision_id", entry.key())
                .put("event_id", payload.path("event_id").asText()).put("revision", payload.path("revision").intValue())
                .put("fingerprint", Contracts.digest(Contracts.utf8(business.toString())))
                .put("kafka_topic", entry.topic()).put("kafka_partition", entry.partition())
                .put("kafka_offset", entry.offset()).put("payload", entry.value());
    }

    static Properties consumerProperties(String bootstrap, String group) {
        var result = new Properties();
        result.put("bootstrap.servers", bootstrap);
        result.put("group.id", group);
        result.put("enable.auto.commit", "false");
        result.put("auto.offset.reset", "earliest");
        result.put("isolation.level", "read_committed");
        result.put("key.deserializer", StringDeserializer.class.getName());
        result.put("value.deserializer", StringDeserializer.class.getName());
        return result;
    }

    static Properties producerProperties(String bootstrap) {
        var result = new Properties();
        result.put("bootstrap.servers", bootstrap);
        result.put("acks", "all");
        result.put("key.serializer", StringSerializer.class.getName());
        result.put("value.serializer", StringSerializer.class.getName());
        return result;
    }
}

package p3.s1;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Set;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;

final class Contracts {
    static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    static final String DATASET = "ieee-cis-2019";
    static final long REPLAY_EPOCH_MS = 1_514_764_800_000L;
    static final int MAX_WIRE_BYTES = 65_536;
    static final String[] VERSION_FIELDS = {
        "model_version", "bundle_manifest_hash", "feature_spec_hash", "feature_order_hash"
    };
    private static final Set<String> RAW_FIELDS = Set.of(
            "schema_version", "dataset_id", "run_id", "event_id", "source_split", "transaction_id",
            "transaction_dt", "event_time_ms", "source_sequence", "identity_present", "attributes");

    private final JsonNode lock;
    private final JsonNode items;
    private final String historySpecHash;
    private final Set<String> attributes = new HashSet<>();
    private final String inputTopic;

    Contracts(String lockJson, byte[] specBytes, String inputTopic) throws IOException {
        this.inputTopic = inputTopic;
        lock = JSON.readTree(lockJson);
        JsonNode spec = JSON.readTree(specBytes);
        items = spec.path("features");
        historySpecHash = "capacity_history".equals(spec.path("profile").asText())
                ? spec.path("history_spec_hash").asText() : "";
        if ("capacity_history".equals(spec.path("profile").asText()) && !historySpecHash.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("invalid History A spec hash");
        }
        ArrayNode order = JSON.createArrayNode();
        for (JsonNode item : items) {
            order.add(item.path("name").asText());
            item.path("source_columns").forEach(column -> attributes.add(column.asText()));
        }
        attributes.removeAll(Set.of("transaction_dt", "transaction_id", "identity_present"));
        if (!items.isArray() || items.isEmpty()
                || !digest(specBytes).equals(lock.path("feature_spec_file_sha256").asText())
                || !digest(utf8(order.toString())).equals(lock.path("feature_order_hash").asText())
                || !spec.path("spec_hash").equals(lock.path("feature_spec_hash"))
                || !"p3.shadow.v1".equals(lock.path("policy_version").asText())
                || !"ranking_score".equals(lock.path("score_semantics").asText())) {
            throw new IllegalArgumentException("invalid S1 model lock or feature spec");
        }
    }

    JsonNode transaction(Tuple4<String, Integer, Long, byte[]> raw) {
        if (raw.f3 == null || raw.f3.length > MAX_WIRE_BYTES) {
            return null;
        }
        try {
            return JSON.readTree(raw.f3);
        } catch (IOException ex) {
            return null;
        }
    }

    boolean logicalId(JsonNode row) {
        if (row == null || !row.isObject() || !"p3.transaction.v1".equals(row.path("schema_version").asText())
                || !DATASET.equals(row.path("dataset_id").asText())
                || !row.path("run_id").isTextual()
                || !row.path("run_id").asText().matches("[a-zA-Z0-9][a-zA-Z0-9_-]{0,79}")
                || !Set.of("train", "test").contains(row.path("source_split").asText())
                || !nonnegativeLong(row.path("transaction_id")) || row.path("transaction_id").asLong() == 0) {
            return false;
        }
        return (DATASET + ":" + row.path("source_split").asText() + ":" + row.path("transaction_id").asLong())
                .equals(row.path("event_id").asText());
    }

    boolean usesHistory() {
        return !historySpecHash.isEmpty();
    }

    String historySpecHash() {
        return historySpecHash;
    }

    ObjectNode features(JsonNode row, String kafkaKey) {
        return features(row, kafkaKey, null);
    }

    ObjectNode features(JsonNode row, String kafkaKey, HistoryEvent event) {
        JsonNode dt = row.path("transaction_dt");
        JsonNode time = row.path("event_time_ms");
        JsonNode identity = row.path("identity_present");
        JsonNode attrs = row.path("attributes");
        if (!fieldNames(row).equals(RAW_FIELDS) || !row.path("event_id").asText().equals(kafkaKey)
                || !nonnegativeLong(dt) || dt.asLong() > (Long.MAX_VALUE - REPLAY_EPOCH_MS) / 1000
                || !nonnegativeLong(time) || time.asLong() != REPLAY_EPOCH_MS + dt.asLong() * 1000
                || !nonnegativeLong(row.path("source_sequence")) || !identity.isBoolean()
                || !attrs.isObject() || !fieldNames(attrs).equals(attributes)) {
            throw new InvalidTransaction("TRANSACTION_CONTRACT");
        }

        JsonNode amountNode = attrs.path("TransactionAmt");
        if (!amountNode.isNumber() || !Double.isFinite(amountNode.asDouble())
                || amountNode.asDouble() < 0 || amountNode.asDouble() > Float.MAX_VALUE) {
            throw new InvalidTransaction("INVALID_AMOUNT");
        }
        ObjectNode feature = JSON.createObjectNode().put("schema_version", "p3.feature.v1");
        identityFields(feature, row);
        copyVersions(feature, lock);
        feature.putNull("state_version").put("history_policy", "NONE")
                .put("warmup_status", "NOT_APPLICABLE").putNull("entity_proxy");
        if (usesHistory() && event != null) {
            if (event.history == null) {
                throw new IllegalStateException("History A must run before scoring");
            }
            feature.put("state_version", "p3.history-a.state.v1").put("history_policy", "STREAM_PRIOR_ONLY");
            if (event.proxy.isEmpty()) {
                feature.put("warmup_status", "MISSING_PROXY");
            } else {
                feature.put("warmup_status", event.hasPriorHistory ? "AVAILABLE" : "NO_PRIOR_EVENTS");
                feature.put("entity_proxy", event.proxy);
            }
        }
        ArrayNode values = feature.putArray("values");
        ArrayNode mask = feature.putArray("missing_mask");
        int historyIndex = 0;
        for (JsonNode item : items) {
            JsonNode sources = item.path("source_columns");
            JsonNode source = attrs.path(sources.get(0).asText());
            switch (item.path("transform").asText()) {
                case "count_null_or_nan" -> {
                    int missing = 0;
                    for (JsonNode column : sources) {
                        if (attrs.path(column.asText()).isNull()) {
                            missing++;
                        }
                    }
                    values.add(missing);
                }
                case "cast_float32" -> {
                    if (source.isNull()) {
                        values.addNull();
                    } else if (source.isNumber() && Double.isFinite(source.asDouble())
                            && Math.abs(source.asDouble()) <= Float.MAX_VALUE) {
                        values.add(source.floatValue());
                    } else {
                        throw new InvalidTransaction("FEATURE_DTYPE");
                    }
                }
                case "preserve_utf8" -> {
                    if (source.isTextual() || source.isNull()) {
                        values.add(source);
                    } else {
                        throw new InvalidTransaction("FEATURE_DTYPE");
                    }
                }
                case "numeric_category_as_ieee754_roundtrip_utf8" -> {
                    double code = source.asDouble();
                    // IEEE-CIS uses integral codes in these six nullable float64 source columns.
                    if (source.isNull()) {
                        values.addNull();
                    } else if (source.isNumber() && Math.abs(code) <= 9_007_199_254_740_991L
                            && code == Math.rint(code)) {
                        values.add(Long.toString((long) code));
                    } else {
                        throw new InvalidTransaction("FEATURE_CATEGORY_CODE");
                    }
                }
                case "boolean_to_float32" -> values.add(identity.asBoolean() ? 1 : 0);
                case "floor_dt_div_86400" -> values.add((float) (dt.asLong() / 86_400));
                case "dt_mod_86400" -> values.add((float) (dt.asLong() % 86_400));
                case "history_a_value" -> {
                    if (event == null) {
                        continue;
                    }
                    float value = event.history[historyIndex++];
                    if (Float.isNaN(value)) {
                        values.addNull();
                    } else {
                        values.add(value);
                    }
                }
                case "floor_dt_minus_raw_days" -> {
                    if (source.isNull()) {
                        values.addNull();
                    } else {
                        values.add((float) Math.floor(dt.asLong() / 86_400.0 - source.doubleValue()));
                    }
                }
                case "raw_amount_fraction" -> {
                    if (source.isNull()) {
                        values.addNull();
                    } else {
                        double amount = source.doubleValue();
                        values.add((float) (amount - Math.floor(amount)));
                    }
                }
                case "weekday_since_2018_01_01" -> values.add((float) (dt.asLong() / 86_400 % 7));
                default -> throw new IllegalStateException("unsupported Snapshot transform");
            }
            mask.add(values.get(values.size() - 1).isNull());
        }
        return feature;
    }

    static String vectorHash(JsonNode values) {
        try {
            MessageDigest hash = MessageDigest.getInstance("SHA-256");
            ByteBuffer buffer = ByteBuffer.allocate(4);
            for (JsonNode value : values) {
                hash.update((byte) (value.isNull() ? 0 : 1));
                if (value.isTextual()) {
                    byte[] bytes = utf8(value.asText());
                    hash.update(buffer.putInt(0, bytes.length).array());
                    hash.update(bytes);
                } else if (value.isNumber()) {
                    hash.update(buffer.putFloat(0, value.floatValue()).array());
                }
            }
            return HexFormat.of().formatHex(hash.digest());
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    boolean validScore(JsonNode score, JsonNode request) {
        if (score == null || !"p3.score.v1".equals(score.path("schema_version").asText())
                || !request.path("event_id").equals(score.path("event_id"))
                || !lock.path("score_semantics").equals(score.path("score_semantics"))
                || !score.path("fraud_probability").isNull()
                || !vectorHash(request.path("values")).equals(score.path("feature_vector_sha256").asText())) {
            return false;
        }
        for (String name : VERSION_FIELDS) {
            if (!lock.path(name).equals(score.path(name))) {
                return false;
            }
        }
        JsonNode value = score.path("score");
        return value.isNumber() && value.asDouble() >= 0 && value.asDouble() <= 1;
    }

    Tuple3<Boolean, String, String> diagnostic(Tuple4<String, Integer, Long, byte[]> raw,
                                                JsonNode row, long receivedMs) {
        return diagnostic(raw, row, receivedMs, "INVALID_TRANSACTION_IDENTITY");
    }

    Tuple3<Boolean, String, String> diagnostic(Tuple4<String, Integer, Long, byte[]> raw,
                                               JsonNode row, long receivedMs, String reason) {
        ObjectNode payload = JSON.createObjectNode().put("schema_version", "p3.diagnostic.v1");
        String occurrence = inputTopic + ":" + raw.f1 + ":" + raw.f2;
        payload.put("occurrence_id", occurrence).put("stage", "TRANSACTION_VALIDATION")
                .put("reason_code", reason);
        for (String key : Set.of("run_id", "event_id")) {
            JsonNode field = row == null ? null : row.get(key);
            payload.set(key, field != null && field.isTextual() && field.asText().length() <= 128
                    ? field : JSON.nullNode());
        }
        coordinate(payload, raw);
        payload.put("payload_sha256", digest(raw.f3 == null ? new byte[0] : raw.f3))
                .put("received_at_ms", receivedMs).put("decided_at_ms", System.currentTimeMillis());
        return Tuple3.of(true, occurrence, payload.toString());
    }

    Tuple3<Boolean, String, String> decision(Tuple4<String, Integer, Long, byte[]> raw, JsonNode row,
                                            JsonNode score, String reason, int attempts, long receivedMs) {
        return decision(raw, row, score, reason, attempts, receivedMs, receivedMs, 0L);
    }

    Tuple3<Boolean, String, String> decision(Tuple4<String, Integer, Long, byte[]> raw, JsonNode row,
                                            JsonNode score, String reason, int attempts, long receivedMs,
                                            long intakeMs, long rpcStartMs) {
        ObjectNode output = JSON.createObjectNode().put("schema_version", "p3.decision.v1");
        output.put("timing_version", 1).put("intake_at_ms", intakeMs);
        if (rpcStartMs > 0) {
            output.put("scoring_started_at_ms", receivedMs).put("rpc_started_at_ms", rpcStartMs);
        }
        identityFields(output, row);
        output.set("source_split", row.path("source_split"));
        for (String key : Set.of("transaction_id", "transaction_dt", "event_time_ms", "source_sequence")) {
            JsonNode value = row.path(key);
            output.set(key, nonnegativeLong(value) ? value : JSON.nullNode());
        }
        copyVersions(output, lock);
        String policy = lock.path("policy_version").asText();
        ArrayNode key = JSON.createArrayNode().add(DATASET).add(row.path("run_id").asText())
                .add(row.path("event_id").asText()).add(lock.path("model_version").asText()).add(policy);
        String decisionId = digest(utf8(key.toString()));
        output.put("decision_id", decisionId).put("revision", 0).put("policy_version", policy);
        coordinate(output, raw);
        boolean scored = score != null;
        output.put("score_semantics", lock.path("score_semantics").asText())
                .set("score", scored ? score.path("score") : JSON.nullNode());
        output.set("feature_vector_sha256", scored ? score.path("feature_vector_sha256") : JSON.nullNode());
        output.putNull("fraud_probability").put("action", scored ? "SHADOW" : "DEFER")
                .put("decision_status", scored ? "SCORED" : "DEFER").put("attempts", attempts)
                .put("received_at_ms", receivedMs).put("decided_at_ms", System.currentTimeMillis())
                .putArray("reason_codes").add(reason);
        return Tuple3.of(false, decisionId, output.toString());
    }

    private void coordinate(ObjectNode payload, Tuple4<String, Integer, Long, byte[]> raw) {
        payload.putObject("source").put("topic", inputTopic).put("partition", raw.f1).put("offset", raw.f2);
    }

    private static void identityFields(ObjectNode target, JsonNode row) {
        for (String key : Set.of("dataset_id", "run_id", "event_id")) {
            target.set(key, row.path(key));
        }
    }

    private static void copyVersions(ObjectNode target, JsonNode source) {
        for (String key : VERSION_FIELDS) {
            target.set(key, source.path(key));
        }
    }

    private static boolean nonnegativeLong(JsonNode value) {
        return value.isIntegralNumber() && value.canConvertToLong() && value.asLong() >= 0;
    }

    private static Set<String> fieldNames(JsonNode node) {
        Set<String> names = new HashSet<>();
        node.fieldNames().forEachRemaining(names::add);
        return names;
    }

    static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    static String digest(byte[] value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    static final class InvalidTransaction extends RuntimeException {
        InvalidTransaction(String reason) {
            super(reason);
        }
    }
}

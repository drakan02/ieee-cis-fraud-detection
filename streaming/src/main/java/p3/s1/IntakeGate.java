package p3.s1;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.TreeMap;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

final class IntakeGate extends KeyedProcessFunction<
        String, Tuple4<String, Integer, Long, byte[]>, HistoryEvent> {
    static final OutputTag<Tuple3<String, String, String>> TERMINAL = new OutputTag<>("intake-terminal") {};
    static final long LATENESS_SECONDS = 3_600;
    private final String lock;
    private final byte[] spec;
    private final String topic;
    private final String runId;

    private transient Contracts contracts;
    private transient MapState<String, String> seen;
    private transient ValueState<Long> watermark;

    IntakeGate(String lock, byte[] spec, String topic, String runId) {
        this.lock = lock;
        this.spec = spec;
        this.topic = topic;
        this.runId = runId;
    }

    @Override
    public void open(OpenContext context) throws IOException {
        contracts = new Contracts(lock, spec, topic);
        seen = getRuntimeContext().getMapState(new MapStateDescriptor<>(
                "p3-intake-fingerprints-v1", String.class, String.class));
        watermark = getRuntimeContext().getState(new ValueStateDescriptor<>(
                "p3-intake-watermark-seconds-v1", Long.class));
    }

    @Override
    public void processElement(Tuple4<String, Integer, Long, byte[]> raw, Context context,
                               Collector<HistoryEvent> output) throws Exception {
        long received = System.currentTimeMillis();
        JsonNode row = contracts.transaction(raw);
        if (row != null && "p3.invalid-csv.v1".equals(row.path("schema_version").asText())) {
            String reason = row.path("reason_code").asText();
            if (!runId.equals(row.path("run_id").asText())) {
                reason = "RUN_MISMATCH";
            } else if (!reason.matches("CSV_[A-Z_]{1,40}")) {
                reason = "CSV_INVALID_RECORD";
            }
            context.output(TERMINAL, route(contracts.diagnostic(raw, row, received, reason)));
            return;
        }
        if (!contracts.logicalId(row)) {
            context.output(TERMINAL, route(contracts.diagnostic(raw, row, received)));
            return;
        }
        if (!runId.equals(row.path("run_id").asText())) {
            context.output(TERMINAL, route(contracts.diagnostic(raw, row, received, "RUN_MISMATCH")));
            return;
        }
        String id = row.path("event_id").asText();
        String fingerprint = fingerprint(row);
        String prior = seen.get(id);
        if (prior != null) {
            String reason = prior.equals(fingerprint) ? "DUPLICATE" : "FINGERPRINT_CONFLICT";
            context.output(TERMINAL, route(contracts.diagnostic(raw, row, received, reason)));
            return;
        }

        try {
            contracts.features(row, raw.f0);
        } catch (Contracts.InvalidTransaction ex) {
            // A mismatched Kafka key is an invalid occurrence. It must not consume the real event ID.
            if (!id.equals(raw.f0)) {
                context.output(TERMINAL, route(contracts.diagnostic(raw, row, received, "KEY_MISMATCH")));
            } else {
                seen.put(id, fingerprint);
                context.output(TERMINAL, route(contracts.decision(raw, row, null, ex.getMessage(), 0, received)));
            }
            return;
        }

        seen.put(id, fingerprint);
        long dt = row.path("transaction_dt").longValue();
        Long before = watermark.value();
        if (before != null && dt <= before) {
            context.output(TERMINAL, route(contracts.decision(raw, row, null, "DEFER_TOO_LATE", 0, received)));
            return;
        }
        long next = dt - LATENESS_SECONDS;
        if (before == null || next > before) {
            watermark.update(next);
        }

        JsonNode attrs = row.path("attributes");
        HistoryEvent event = new HistoryEvent();
        event.eventId = id;
        event.intakeAtMs = received;
        event.raw = raw;
        event.dt = dt;
        event.transactionId = row.path("transaction_id").longValue();
        event.proxy = proxy(attrs);
        event.amount = attrs.get("TransactionAmt").isNull() ? Double.NaN : attrs.get("TransactionAmt").doubleValue();
        event.priorWatermark = before;
        output.collect(event);
    }

    private static String proxy(JsonNode attrs) {
        JsonNode card = attrs.get("card1");
        JsonNode address = attrs.get("addr1");
        if (card.isNull() || address.isNull()) {
            return "";
        }
        return Contracts.digest(Contracts.utf8(Contracts.JSON.createArrayNode()
                .add((long) card.doubleValue()).add((long) address.doubleValue()).toString()));
    }

    private static String fingerprint(JsonNode row) {
        ObjectNode values = Contracts.JSON.createObjectNode();
        for (String field : new String[]{"event_id", "transaction_dt", "identity_present", "attributes"}) {
            JsonNode value = row.get(field);
            if (value != null) {
                values.set(field, canonical(value));
            }
        }
        return Contracts.digest(Contracts.utf8(values.toString()));
    }

    private static JsonNode canonical(JsonNode value) {
        if (value.isObject()) {
            var fields = new TreeMap<String, JsonNode>();
            value.fields().forEachRemaining(entry -> fields.put(entry.getKey(), canonical(entry.getValue())));
            return Contracts.JSON.createObjectNode().setAll(fields);
        }
        if (value.isNumber() && Double.isFinite(value.asDouble())) {
            return Contracts.JSON.getNodeFactory().numberNode(value.decimalValue().stripTrailingZeros());
        }
        return value;
    }

    static Tuple3<String, String, String> route(Tuple3<Boolean, String, String> terminal) {
        return Tuple3.of(terminal.f0 ? "diagnostics" : "decisions", terminal.f1, terminal.f2);
    }
}

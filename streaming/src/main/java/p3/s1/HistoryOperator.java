package p3.s1;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.typeutils.TupleTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

final class HistoryOperator extends KeyedProcessFunction<String, HistoryEvent, HistoryEvent> {
    static final OutputTag<Tuple3<String, String, String>> WITNESSES = new OutputTag<>("history-witnesses") {};
    private static final int[] WINDOWS = {3_600, 86_400, 604_800};
    private static final String[] METRICS = {
        "count", "amount_sum", "amount_mean", "amount_std", "gap_seconds", "amount_missing_count"
    };
    private static final int HORIZON = WINDOWS[WINDOWS.length - 1];
    private static final Comparator<Observation> ORDER =
            Comparator.comparingLong(Observation::dt).thenComparingLong(Observation::id);
    private final String transactionTopic;
    private final String runId;
    private final String specHash;
    private final boolean emitWitnesses;
    private final boolean scoreHistory;

    private transient org.apache.flink.metrics.Counter scanned;
    private transient org.apache.flink.metrics.Counter expiryScanned;
    private transient org.apache.flink.metrics.Counter sortNanos;
    private transient int busiest;
    private transient MapState<Long, Tuple2<Long, Double>> byTransaction;

    HistoryOperator(String transactionTopic, String runId, String specHash, boolean emitWitnesses,
                    boolean scoreHistory) {
        this.transactionTopic = transactionTopic;
        this.runId = runId;
        this.specHash = specHash;
        this.emitWitnesses = emitWitnesses;
        this.scoreHistory = scoreHistory;
    }

    @Override
    public void open(OpenContext context) {
        var metrics = getRuntimeContext().getMetricGroup().addGroup("historyA");
        scanned = metrics.counter("rowsScanned");
        expiryScanned = metrics.counter("expirationRowsScanned");
        sortNanos = metrics.counter("sortNanos");
        metrics.gauge("largestWindow", () -> busiest);
        byTransaction = getRuntimeContext().getMapState(new MapStateDescriptor<>(
                "p3-history-a-observations-v1", Types.LONG, new TupleTypeInfo<>(Types.LONG, Types.DOUBLE)));
    }

    @Override
    public void processElement(HistoryEvent event, Context context, Collector<HistoryEvent> output)
            throws Exception {
        List<Observation> prior = new ArrayList<>();
        if (!event.proxy.isEmpty()) {
            for (var entry : byTransaction.entries()) {
                scanned.inc();
                long id = entry.getKey();
                long dt = entry.getValue().f0;
                if (dt >= event.dt - HORIZON && (dt < event.dt || dt == event.dt && id < event.transactionId)) {
                    prior.add(new Observation(dt, id, entry.getValue().f1));
                }
            }
            busiest = Math.max(busiest, prior.size());
            long start = System.nanoTime();
            prior.sort(ORDER);
            sortNanos.inc(System.nanoTime() - start);
            byTransaction.put(event.transactionId, Tuple2.of(event.dt, event.amount));
            long expiry = (event.dt + HORIZON) * 1000;
            context.timerService().registerEventTimeTimer(expiry);
        }
        if (emitWitnesses || scoreHistory) {
            event.history = new float[WINDOWS.length * METRICS.length];
            int offset = 0;
            for (int window : WINDOWS) {
                double[] summary = event.proxy.isEmpty() ? null : summarize(prior, event.dt, window);
                for (int index = 0; index < METRICS.length; index++) {
                    event.history[offset++] = summary == null ? Float.NaN : (float) summary[index];
                }
            }
            event.hasPriorHistory = !prior.isEmpty();
            if (emitWitnesses) {
                context.output(WITNESSES, witness(event));
            }
        }
        output.collect(event);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext context, Collector<HistoryEvent> output) throws Exception {
        // Inclusive left edge. The next on-time event must have dt > this watermark.
        // MapState's values can be removed safely via Flink's iterator on RocksDB
        // and heap backends by collecting the keys before mutation.
        List<Long> expired = new ArrayList<>();
        for (var entry : byTransaction.entries()) {
            expiryScanned.inc();
            if (entry.getValue().f0 <= timestamp / 1000 - HORIZON) {
                expired.add(entry.getKey());
            }
        }
        for (long id : expired) {
            byTransaction.remove(id);
        }
    }

    private Tuple3<String, String, String> witness(HistoryEvent event) {
        ObjectNode row = Contracts.JSON.createObjectNode().put("schema_version", "p3.history-witness.v1")
                .put("state_version", "p3.history-a.state.v1").put("feature_spec_hash", specHash)
                .put("dataset_id", Contracts.DATASET).put("run_id", runId)
                .put("event_id", event.eventId).put("transaction_dt", event.dt)
                .put("transaction_id", event.transactionId);
        if (event.priorWatermark == null) {
            row.putNull("watermark_before");
        } else {
            row.put("watermark_before", event.priorWatermark);
        }
        if (event.proxy.isEmpty()) {
            row.putNull("entity_proxy");
        } else {
            row.put("entity_proxy", event.proxy);
        }
        row.putObject("source").put("topic", transactionTopic)
                .put("partition", event.raw.f1).put("offset", event.raw.f2);
        ObjectNode values = row.putObject("features");
        ObjectNode mask = row.putObject("missing_mask");
        int offset = 0;
        for (int window : WINDOWS) {
            for (String metric : METRICS) {
                String name = "history_" + window + "s_" + metric;
                float value = event.history[offset++];
                boolean missing = Float.isNaN(value);
                mask.put(name, missing);
                if (missing) {
                    values.putNull(name);
                } else {
                    values.put(name, value);
                }
            }
        }
        return Tuple3.of("history", event.eventId, row.toString());
    }

    private static double[] summarize(List<Observation> prior, long now, long width) {
        int count = 0;
        int observed = 0;
        long gap = -1;
        Sum sum = new Sum();
        for (Observation event : prior) {
            if (event.dt() < now - width) {
                continue;
            }
            count++;
            gap = now - event.dt();
            if (!Double.isNaN(event.amount())) {
                observed++;
                sum.add(event.amount());
            }
        }
        double total = sum.value();
        double mean = observed == 0 ? Double.NaN : total / observed;
        Sum squared = new Sum();
        for (Observation event : prior) {
            if (event.dt() >= now - width && !Double.isNaN(event.amount())) {
                double delta = event.amount() - mean;
                squared.add(delta * delta);
            }
        }
        return new double[]{count, total, mean, observed == 0 ? Double.NaN : Math.sqrt(squared.value() / observed),
                gap < 0 ? Double.NaN : gap, count - observed};
    }

    private record Observation(long dt, long id, double amount) {}

    private static final class Sum {
        private double main;
        private double correction;

        void add(double value) {
            double next = main + value;
            correction += Math.abs(main) >= Math.abs(value) ? (main - next) + value : (value - next) + main;
            main = next;
        }

        double value() {
            return main + correction;
        }
    }
}

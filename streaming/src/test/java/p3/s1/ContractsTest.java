package p3.s1;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.Test;
import static org.junit.Assert.*;

public class ContractsTest {
    @Test
    public void vectorMatchesPythonBytes() {
        assertEquals("ec869727d9defee3a48486de6b48ef733e1b35cd89853ec652083134971bd276", Contracts.vectorHash(
                Contracts.JSON.createArrayNode().addNull().add("đx").add(2.5)));
    }

    @Test
    public void rejectBadAmountAndMismatchedVector() throws Exception {
        var spec = Contracts.JSON.createObjectNode().put("spec_hash", "fixture");
        spec.putArray("features").addObject().put("name", "amount").put("transform", "cast_float32")
            .putArray("source_columns").add("TransactionAmt");
        byte[] bytes = Contracts.utf8(spec.toString());
        var lock = Contracts.JSON.createObjectNode().put("feature_spec_file_sha256", Contracts.digest(bytes))
            .put("feature_order_hash", Contracts.digest(Contracts.utf8(Contracts.JSON.createArrayNode().add("amount").toString())))
            .put("feature_spec_hash","fixture").put("model_version","test").put("bundle_manifest_hash","bundle")
            .put("policy_version","p3.shadow.v1").put("score_semantics","ranking_score");
        var contracts = new Contracts(lock.toString(), bytes, "p3.test.transactions");
        var row = Contracts.JSON.createObjectNode().put("schema_version","p3.transaction.v1")
            .put("dataset_id",Contracts.DATASET).put("run_id","test").put("source_split","train")
            .put("event_id","ieee-cis-2019:train:1").put("transaction_id",1).put("transaction_dt",0)
            .put("event_time_ms",1514764800000L).put("source_sequence",0).put("identity_present",false);
        var attrs = row.putObject("attributes").put("TransactionAmt",0);
        String key = row.path("event_id").asText();
        var feature = contracts.features(row,key);
        var score = lock.deepCopy().put("schema_version","p3.score.v1").put("event_id",key).put("score",0.5)
            .putNull("fraud_probability").put("feature_vector_sha256", "f".repeat(64));
        assertFalse(contracts.validScore(score,feature));
        score.put("feature_vector_sha256",Contracts.vectorHash(feature.path("values")));
        assertTrue(contracts.validScore(score,feature));
        for (double value : new double[]{-1, Double.NaN, Double.POSITIVE_INFINITY}) {
            attrs.put("TransactionAmt",value);
            assertThrows(Contracts.InvalidTransaction.class, () -> contracts.features(row,key));
        }
    }

    @Test
    public void restoreHistoryAfterCheckpoint() throws Exception {
        var op = new HistoryOperator("test.transactions","test","a".repeat(64),false,true);
        var resumed = new HistoryOperator("test.transactions","test","a".repeat(64),false,true);
        try (var first = new KeyedOneInputStreamOperatorTestHarness<String, HistoryEvent, HistoryEvent>(
                    new KeyedProcessOperator<>(op), e -> e.proxy, Types.STRING);
             var next = new KeyedOneInputStreamOperatorTestHarness<String, HistoryEvent, HistoryEvent>(
                    new KeyedProcessOperator<>(resumed), e -> e.proxy, Types.STRING)) {
            first.open();
            for (int i = 0; i < 256; i++) {
                HistoryEvent event = new HistoryEvent();
                event.transactionId = i+1;
                event.proxy = "hot";
                event.amount = 1;
                event.dt = 42;
                first.processElement(event, 42000);
            }
            next.initializeState(first.snapshot(1,42000));
            next.open();
            HistoryEvent event = new HistoryEvent();
            event.transactionId = 300;
            event.proxy = "hot";
            event.dt = 42;
            next.processElement(event,42000);
            assertEquals(256, (int) next.extractOutputValues().get(0).history[0]);
        }
    }

    @Test
    public void includesLeftBoundaryAndPriorIdsOnly() throws Exception {
        var op = new HistoryOperator("test.transactions", "test", "a".repeat(64), false, true);
        try (var harness = new KeyedOneInputStreamOperatorTestHarness<String, HistoryEvent, HistoryEvent>(
                new KeyedProcessOperator<>(op), e -> e.proxy, Types.STRING)) {
            harness.open();
            long[] clocks = {10,10,3610,86410,604810,604811};
            for (int i = 0; i < clocks.length; i++) {
                HistoryEvent e = new HistoryEvent();
                e.transactionId = i + 1;
                e.proxy = "proxy";
                e.dt = clocks[i];
                e.amount = 2.5;
                harness.processElement(e, e.dt * 1000);
            }
            var events = harness.extractOutputValues();
            assertEquals(1, (int) events.get(1).history[0]);
            assertEquals(2, (int) events.get(2).history[0]);
            assertEquals(3, (int) events.get(3).history[6]);
            assertEquals(4, (int) events.get(4).history[12]);
            assertEquals(3, (int) events.get(5).history[12]);
        }
    }
}

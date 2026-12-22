package p3.s1;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.Test;
import static org.junit.Assert.*;

/** Invoked by p3.replay_parity with an isolated working directory and the selected release. */
public class ReplayParityIT {
    @Test
    public void emitRequests() throws Exception {
        Path root = Path.of(System.getProperty("p3.parity"));
        byte[] spec = Files.readAllBytes(root.resolve("spec.json"));
        String lock = Files.readString(root.resolve("lock.json"));
        String topic = "p3.parity.transactions";
        Contracts contracts = new Contracts(lock, spec, topic);
        String hash = Contracts.JSON.readTree(spec).path("history_spec_hash").asText();
        for (String split : new String[]{"train", "test"}) {
            var gate = new IntakeGate(lock, spec, topic, "parity");
            var op = new HistoryOperator(topic, "parity", hash, false, true);
            try (var intake = new KeyedOneInputStreamOperatorTestHarness<String, Tuple4<String,Integer,Long,byte[]>, HistoryEvent>(
                         new KeyedProcessOperator<>(gate), e -> "all", Types.STRING);
                 var history = new KeyedOneInputStreamOperatorTestHarness<String, HistoryEvent, HistoryEvent>(
                         new KeyedProcessOperator<>(op), e -> e.proxy, Types.STRING);
                 var input = Files.newBufferedReader(root.resolve(split + ".ndjson"));
                 var output = Files.newBufferedWriter(root.resolve(split + "-features.ndjson"))) {
                intake.open();
                history.open();
                long next = 0;
                for (String line = input.readLine(); line != null; line = input.readLine()) {
                    var row = Contracts.JSON.readTree(line);
                    String id = row.path("event_id").asText();
                    var raw = Tuple4.of(id, 0, next++, Contracts.utf8(line));
                    intake.processElement(raw, next);
                    assertEquals(1, intake.getOutput().size());
                    HistoryEvent event = intake.extractOutputValues().get(0);
                    intake.getOutput().clear();
                    history.processElement(event, event.dt * 1000);
                    var enriched = history.extractOutputValues().get(0);
                    history.getOutput().clear();
                    var feature = contracts.features(row, id, enriched);
                    feature.put("java_hash", Contracts.vectorHash(feature.path("values")));
                    output.write(feature.toString());
                    output.newLine();
                }
            }
        }
    }
}

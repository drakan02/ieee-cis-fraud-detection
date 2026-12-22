package p3.s1;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;

/** Local S2/S3 publisher and committed outcome recorder. */
public final class KafkaProbe {
    private KafkaProbe() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 4 && args[0].equals("send-live")) {
            try (var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
                send(args[1], args[2], input, Path.of(args[3]), 0, 1);
            }
            return;
        }
        if (args.length != 6) {
            throw new IllegalArgumentException(
                    "send kafka topic input.ndjson ack.ndjson rate OR capture kafka prefix counts capture.ndjson timeout-sec"
                            + " OR send-live kafka topic ack.ndjson");
        }
        switch (args[0]) {
            case "send" -> {
                try (var input = Files.newBufferedReader(Path.of(args[3]))) {
                    send(args[1], args[2], input, Path.of(args[4]), Integer.parseInt(args[5]), 128);
                }
            }
            case "capture" -> capture(args[1], args[2], args[3], Path.of(args[4]), Integer.parseInt(args[5]));
            default -> throw new IllegalArgumentException("unknown command");
        }
    }

    private record Receipt(RecordMetadata metadata, long ackAtMs) {}

    private record Send(String key, CompletableFuture<Receipt> ack, long offeredAtMs, long elapsedMs,
                        long scheduleDelayUs) {}

    private static void send(String kafka, String topic, BufferedReader rows, Path output, int rate,
                             int batchSize) throws Exception {
        if (rate < 0) {
            throw new IllegalArgumentException("negative offered rate");
        }
        var props = AnalyticsConsumer.producerProperties(kafka);
        props.put("delivery.timeout.ms", "120000");
        props.put("max.block.ms", "30000");
        try (var producer = new KafkaProducer<String, String>(props);
             BufferedWriter acks = newWriter(output)) {
            var pending = new java.util.ArrayDeque<Send>();
            producer.partitionsFor(topic); // complete metadata lookup before starting the clock
            long started = 0;
            long count = 0;
            for (String line = rows.readLine(); line != null; line = rows.readLine()) {
                var event = Contracts.JSON.readTree(line);
                String key = event.path("event_id").asText();
                // Initializing the parser can take longer than a pacing interval on a cold JVM.
                if (count == 0) started = System.nanoTime();
                if (rate > 0) {
                    long due = started + count * 1_000_000_000L / rate;
                    for (long remaining = due - System.nanoTime(); remaining > 0; remaining = due - System.nanoTime()) {
                        LockSupport.parkNanos(remaining);
                    }
                }
                long elapsed = System.nanoTime() - started;
                long delay = rate > 0 ? Math.max(0, elapsed - count * 1_000_000_000L / rate) : 0;
                long offered = System.currentTimeMillis();
                var result = new CompletableFuture<Receipt>();
                producer.send(new ProducerRecord<>(topic, 0, key, line), (metadata, failure) -> {
                    if (failure == null) {
                        result.complete(new Receipt(metadata, System.currentTimeMillis()));
                    } else {
                        result.completeExceptionally(failure);
                    }
                });
                pending.add(new Send(key, result, offered, elapsed / 1_000_000L, delay / 1000));
                count++;
                if (batchSize == 1 || pending.size() >= 4096 || pending.peek().ack().isDone()) {
                    writeAcks(pending, acks, false);
                }
            }
            writeAcks(pending, acks, true);
        }
    }

    private static void writeAcks(java.util.ArrayDeque<Send> pending, BufferedWriter acks, boolean drain) throws Exception {
        do {
            if (pending.isEmpty()) break;
            Send send = pending.removeFirst();
            // The producer must get a chance to resolve its delivery deadline before the probe gives up.
            Receipt receipt = send.ack().get(125, TimeUnit.SECONDS);
            RecordMetadata ack = receipt.metadata();
            var metadata = Contracts.JSON.createObjectNode().put("key", send.key())
                    .put("partition", ack.partition()).put("offset", ack.offset())
                    .put("offer_elapsed_ms", send.elapsedMs())
                    .put("schedule_delay_us", send.scheduleDelayUs()).put("offered_at_ms", send.offeredAtMs()).put("producer_ack_ms", receipt.ackAtMs());
            acks.write(metadata.toString());
            acks.newLine();
        } while (drain || (!pending.isEmpty() && pending.peek().ack().isDone()));
        acks.flush();
    }

    private static void capture(String kafka, String prefix, String counts, Path output, int seconds) throws Exception {
        var remaining = new LinkedHashMap<TopicPartition, Integer>();
        for (String entry : counts.split(",")) {
            String[] fields = entry.split(":", 2);
            int count = Integer.parseInt(fields[1]);
            if (count < 0 || remaining.put(new TopicPartition(prefix + "." + fields[0], 0), count) != null) {
                throw new IllegalArgumentException("invalid topic counts");
            }
        }
        try (var consumer = new KafkaConsumer<String, String>(
                AnalyticsConsumer.consumerProperties(kafka, "probe-" + UUID.randomUUID()));
             BufferedWriter captured = newWriter(output)) {
            consumer.assign(remaining.keySet());
            consumer.seekToBeginning(remaining.keySet());
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
            long guard = Long.MAX_VALUE;
            while (System.nanoTime() < Math.min(end, guard)) {
                for (var row : consumer.poll(Duration.ofMillis(200))) {
                    TopicPartition partition = new TopicPartition(row.topic(), row.partition());
                    var result = Contracts.JSON.createObjectNode().put("topic", row.topic()).put("key", row.key())
                            .put("partition", row.partition()).put("offset", row.offset())
                            .put("observed_at_ms", System.currentTimeMillis())
                            .set("payload", Contracts.JSON.readTree(row.value()));
                    captured.write(result.toString());
                    captured.newLine();
                    remaining.computeIfPresent(partition, (k, value) -> value - 1);
                }
                captured.flush();
                if (remaining.values().stream().anyMatch(count -> count < 0)) {
                    throw new IllegalStateException("unexpected extra outcome " + remaining);
                }
                if (guard == Long.MAX_VALUE && remaining.values().stream().allMatch(count -> count == 0)) {
                    guard = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
                }
            }
            if (remaining.values().stream().anyMatch(count -> count != 0)) {
                throw new IllegalStateException("expected outcomes missing " + remaining);
            }
        }
    }

    private static BufferedWriter newWriter(Path output) throws Exception {
        return Files.newBufferedWriter(output, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
    }
}

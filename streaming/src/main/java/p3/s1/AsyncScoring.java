package p3.s1;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.util.function.SerializableFunction;

final class AsyncScoring<T> extends RichAsyncFunction<T, Tuple3<Boolean, String, String>> {
    private static final Set<Integer> RETRYABLE = Set.of(429, 502, 503, 504);

    private final String lockJson;
    private final byte[] specBytes;
    private final String topic;
    private final String endpoint;
    private final int deadlineMs;
    private final int maxAttempts;
    private final SerializableFunction<T, HistoryEvent> input;
    private transient Contracts contracts;
    private transient HttpClient client;
    private transient URI predictUri;
    private transient ConcurrentHashMap<Coordinate, Pending> pending;

    AsyncScoring(String lockJson, byte[] specBytes, String topic, String endpoint,
                 int deadlineMs, int maxAttempts, SerializableFunction<T, HistoryEvent> input) {
        this.lockJson = lockJson;
        this.specBytes = specBytes;
        this.topic = topic;
        this.endpoint = endpoint;
        this.deadlineMs = deadlineMs;
        this.maxAttempts = maxAttempts;
        this.input = input;
    }

    @Override
    public void open(OpenContext context) throws IOException {
        contracts = new Contracts(lockJson, specBytes, topic);
        predictUri = URI.create(endpoint);
        client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(deadlineMs)).build();
        pending = new ConcurrentHashMap<>();
    }

    @Override
    public void asyncInvoke(T value, ResultFuture<Tuple3<Boolean, String, String>> output) {
        HistoryEvent event = input.apply(value);
        var raw = event.raw;
        long received = System.currentTimeMillis();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(deadlineMs);
        JsonNode row = contracts.transaction(raw);
        if (!contracts.logicalId(row)) {
            output.complete(List.of(contracts.diagnostic(raw, row, received)));
            return;
        }
        JsonNode feature;
        try {
            feature = contracts.features(row, raw.f0, event);
        } catch (Contracts.InvalidTransaction ex) {
            output.complete(List.of(contracts.decision(raw, row, null, ex.getMessage(), 0, received)));
            return;
        }
        Pending request = new Pending(raw, row, feature, output, received, deadline, event.intakeAtMs);
        pending.put(request.coordinate, request);
        request.send();
    }

    @Override
    public void timeout(T value, ResultFuture<Tuple3<Boolean, String, String>> output) {
        var raw = input.apply(value).raw;
        Pending request = pending.get(new Coordinate(raw.f1, raw.f2));
        if (request != null) {
            request.finish(null, "SCORER_TIMEOUT");
        }
    }

    private record Coordinate(int partition, long offset) {}

    private final class Pending {
        private final Tuple4<String, Integer, Long, byte[]> raw;
        private final JsonNode row;
        private final JsonNode feature;
        private final ResultFuture<Tuple3<Boolean, String, String>> output;
        private final long received;
        private final long deadline;
        private final long intakeAtMs;
        private long rpcStartMs;
        private final Coordinate coordinate;
        private int attempts;
        private boolean done;

        Pending(Tuple4<String, Integer, Long, byte[]> raw, JsonNode row, JsonNode feature,
                ResultFuture<Tuple3<Boolean, String, String>> output, long received, long deadline, long intakeAtMs) {
            this.intakeAtMs = intakeAtMs > 0 ? intakeAtMs : received;
            this.raw = raw;
            this.row = row;
            this.feature = feature;
            this.output = output;
            this.received = received;
            this.deadline = deadline;
            coordinate = new Coordinate(raw.f1, raw.f2);
        }

        synchronized void send() {
            if (done) {
                return;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                finish(null, "SCORER_TIMEOUT");
                return;
            }
            attempts++;
            long attemptBudget = attempts < maxAttempts
                    ? Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(deadlineMs / maxAttempts))
                    : remaining;
            HttpRequest request = HttpRequest.newBuilder(predictUri)
                    .header("Content-Type", "application/json").timeout(Duration.ofNanos(attemptBudget))
                    .POST(HttpRequest.BodyPublishers.ofString(feature.toString())).build();
            if (attempts == 1) {
                rpcStartMs = System.currentTimeMillis();
            }
            client.sendAsync(request, HttpResponse.BodyHandlers.ofString()).whenComplete(this::handle);
        }

        synchronized void handle(HttpResponse<String> response, Throwable failure) {
            if (done) {
                return;
            }
            if (deadline - System.nanoTime() <= 0) {
                finish(null, "SCORER_TIMEOUT");
                return;
            }
            if (failure != null || RETRYABLE.contains(response.statusCode())) {
                if (attempts < maxAttempts) {
                    send();
                    return;
                }
                Throwable cause = failure;
                while (cause != null && cause.getCause() != null) {
                    cause = cause.getCause();
                }
                finish(null, cause instanceof HttpTimeoutException || response != null && response.statusCode() == 504
                        ? "SCORER_TIMEOUT" : "SCORER_UNAVAILABLE");
                return;
            }
            if (response.statusCode() != 200) {
                String reason = switch (response.statusCode()) {
                    case 400, 413, 415, 422 -> "SCORER_FEATURE_CONTRACT";
                    case 404, 409 -> "SCORER_VERSION_MISMATCH";
                    default -> "SCORER_ERROR";
                };
                finish(null, reason);
                return;
            }
            try {
                JsonNode score = response.body().length() <= Contracts.MAX_WIRE_BYTES
                        ? Contracts.JSON.readTree(response.body()) : null;
                if (contracts.validScore(score, feature)) {
                    finish(score, "SHADOW_SCORE_ONLY");
                    return;
                }
            } catch (IOException ignored) {
                // A successful status still requires the full pinned response contract.
            }
            finish(null, "SCORER_INVALID_RESPONSE");
        }

        synchronized void finish(JsonNode score, String reason) {
            if (done) {
                return;
            }
            if (score != null && deadline - System.nanoTime() <= 0) {
                score = null;
                reason = "SCORER_TIMEOUT";
            }
            done = true;
            pending.remove(coordinate, this);
            output.complete(List.of(contracts.decision(raw, row, score, reason, attempts, received, intakeAtMs, rpcStartMs)));
        }
    }
}

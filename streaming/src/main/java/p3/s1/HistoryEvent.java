package p3.s1;

import org.apache.flink.api.java.tuple.Tuple4;

/** A validated Kafka occurrence with the event-time inputs for History A. */
public class HistoryEvent {
    public String eventId;
    public Tuple4<String, Integer, Long, byte[]> raw;
    public String proxy;
    public long dt;
    public long intakeAtMs;
    public long transactionId;
    public double amount;
    public Long priorWatermark;
    public float[] history;
    public boolean hasPriorHistory;

    public HistoryEvent() {}

    static HistoryEvent fromRaw(Tuple4<String, Integer, Long, byte[]> raw) {
        HistoryEvent event = new HistoryEvent();
        event.raw = raw;
        return event;
    }
}

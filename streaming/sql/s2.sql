CREATE DATABASE IF NOT EXISTS p3;
CREATE TABLE IF NOT EXISTS p3.decisions_raw
(
    dataset_id String,
    run_id String,
    decision_id String,
    event_id String,
    revision UInt32,
    fingerprint FixedString(64),
    kafka_topic String,
    kafka_partition UInt32,
    kafka_offset UInt64,
    payload String,
    inserted_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE MergeTree
ORDER BY (dataset_id, run_id, decision_id, revision, kafka_partition, kafka_offset);
CREATE VIEW IF NOT EXISTS p3.decision_conflicts AS
SELECT dataset_id, run_id, decision_id, revision, uniqExact(fingerprint) AS distinct_payloads
FROM p3.decisions_raw
GROUP BY dataset_id, run_id, decision_id, revision
HAVING distinct_payloads > 1;
CREATE VIEW IF NOT EXISTS p3.decisions_canonical AS
SELECT dataset_id, run_id, decision_id, max(stored_revision) AS revision,
       tupleElement(argMax(representative, stored_revision), 1) AS event_id,
       tupleElement(argMax(representative, stored_revision), 2) AS payload,
       tupleElement(argMax(representative, stored_revision), 3) AS kafka_topic,
       tupleElement(argMax(representative, stored_revision), 4) AS kafka_partition,
       tupleElement(argMax(representative, stored_revision), 5) AS kafka_offset
FROM
(
    SELECT dataset_id, run_id, decision_id, revision AS stored_revision,
           argMin(tuple(event_id, payload, kafka_topic, kafka_partition, kafka_offset),
                  tuple(kafka_topic, kafka_partition, kafka_offset, inserted_at, payload)) AS representative
    FROM p3.decisions_raw
    GROUP BY dataset_id, run_id, decision_id, revision
    HAVING uniqExact(fingerprint) = 1
)
GROUP BY dataset_id, run_id, decision_id;

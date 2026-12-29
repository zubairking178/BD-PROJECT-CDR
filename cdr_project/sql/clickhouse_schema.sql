-- Hot tier in ClickHouse (report section 3.2). Rows leave after 30 days.
CREATE TABLE IF NOT EXISTS cdr_hot
(
    cdr_id         UUID,
    calling_msisdn String,
    called_msisdn  String,
    event_ts       DateTime('UTC'),
    duration_sec   UInt32,
    cell_tower_id  LowCardinality(String),
    cause_code     LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toDate(event_ts)
ORDER BY (cell_tower_id, event_ts, calling_msisdn)
TTL event_ts + INTERVAL 30 DAY DELETE;

-- Example query: hourly ASR per tower
SELECT toStartOfHour(event_ts) AS hour,
       cell_tower_id,
       count() AS attempts,
       round(countIf(duration_sec > 0) / count() * 100, 2) AS asr_pct
FROM cdr_hot
GROUP BY hour, cell_tower_id
ORDER BY hour, cell_tower_id;

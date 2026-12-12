-- A misspelt table option (ttl -> tll): Flink would ignore it, the launcher rejects it.
SET 'table.local-time-zone' = 'UTC';
SET 'table.exec.emit.early-fire.enabled' = 'false';
SET 'table.exec.state.tll' = '1 d';
CREATE TEMPORARY TABLE src (`event_id` STRING) WITH ('connector' = 'datagen');
CREATE TEMPORARY TABLE snk (`event_id` STRING) WITH ('connector' = 'blackhole');
INSERT INTO snk SELECT event_id FROM src;

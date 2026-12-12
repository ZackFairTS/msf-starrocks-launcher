-- Regression for script order and hints. The table says latest-offset, so rows only arrive when the
-- OPTIONS hints are honoured; the view v is redefined between the two INSERTs.
SET 'table.local-time-zone' = 'UTC';
SET 'execution.runtime-mode' = 'streaming';
CREATE TEMPORARY TABLE source_table (
  `eventId` STRING,
  `eventName` STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'app-events',
  'properties.bootstrap.servers' = '${secret_values.kafka_servers}',
  'properties.group.id' = 'e2e-regression',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);
CREATE TEMPORARY TABLE sink_a (`event_id` STRING, `event_name` STRING) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://${secret_values.sr_host}:9030',
  'load-url' = '${secret_values.sr_host}:8030',
  'username' = '${secret_values.sr_user}',
  'password' = '${secret_values.sr_password}',
  'database-name' = 'reg', 'table-name' = 'reg_a',
  'sink.buffer-flush.interval-ms' = '2000'
);
CREATE TEMPORARY TABLE sink_b (`event_id` STRING, `event_name` STRING) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://${secret_values.sr_host}:9030',
  'load-url' = '${secret_values.sr_host}:8030',
  'username' = '${secret_values.sr_user}',
  'password' = '${secret_values.sr_password}',
  'database-name' = 'reg', 'table-name' = 'reg_b',
  'sink.buffer-flush.interval-ms' = '2000'
);
CREATE TEMPORARY VIEW v AS
SELECT eventId, eventName FROM source_table /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ WHERE eventName = 'click';
INSERT INTO sink_a SELECT eventId, eventName FROM v;
DROP TEMPORARY VIEW v;
CREATE TEMPORARY VIEW v AS
SELECT eventId, eventName FROM source_table /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ WHERE eventName <> 'click';
INSERT INTO sink_b SELECT eventId, eventName FROM v;

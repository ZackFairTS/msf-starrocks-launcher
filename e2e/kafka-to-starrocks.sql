-- Kafka -> StarRocks SQL job.
CREATE TEMPORARY TABLE source_table (
  `appId` INT,
  `eventId` STRING,
  `eventName` STRING,
  `eventExtra` STRING,
  `serverTime` BIGINT,
  `ts` TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
  'connector' = 'kafka',
  'topic' = 'app-events',
  'properties.bootstrap.servers' = '${secret_values.kafka_servers}',
  'properties.group.id' = 'e2e-kafka2sr',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.fail-on-missing-field' = 'false',
  'json.ignore-parse-errors' = 'true'
);

CREATE TEMPORARY TABLE sink_events (
  `app_id` INT,
  `event_id` STRING,
  `day` DATE,
  `event_name` STRING,
  `event_extra` STRING,
  `server_time` TIMESTAMP(0),
  PRIMARY KEY (`app_id`, `event_id`, `day`) NOT ENFORCED
) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://${secret_values.sr_host}:9030',
  'load-url' = '${secret_values.sr_host}:8030',
  'username' = '${secret_values.sr_user}',
  'password' = '${secret_values.sr_password}',
  'database-name' = 'src',
  'table-name' = 'app_events',
  'sink.buffer-flush.interval-ms' = '2000',
  'sink.properties.format' = 'CSV',
  'sink.properties.column_separator' = '\x02',
  'sink.properties.row_delimiter' = '\x01',
  'sink.max-retries' = '5'
);

-- Duplicate-key (no primary key) table.
CREATE TEMPORARY TABLE sink_clicks (
  `dt` STRING,
  `event_id` STRING,
  `app_id` BIGINT,
  `ts` TIMESTAMP(0)
) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://${secret_values.sr_host}:9030',
  'load-url' = '${secret_values.sr_host}:8030',
  'username' = '${secret_values.sr_user}',
  'password' = '${secret_values.sr_password}',
  'database-name' = 'src',
  'table-name' = 'clicks',
  'sink.buffer-flush.interval-ms' = '2000'
);

INSERT INTO sink_events
SELECT
  16 AS app_id,
  IF(eventId IS NULL, '', eventId) AS event_id,
  TO_DATE(FROM_UNIXTIME(serverTime / 1000)) AS `day`,
  IF(eventName IS NULL, '', eventName) AS event_name,
  eventExtra AS event_extra,
  TO_TIMESTAMP(FROM_UNIXTIME(serverTime / 1000, 'yyyy-MM-dd HH:mm:ss')) AS server_time
FROM source_table;

INSERT INTO sink_clicks
SELECT DATE_FORMAT(ts, 'yyyy-MM-dd') AS dt, eventId AS event_id, 16 AS app_id, CAST(ts AS TIMESTAMP(0)) AS ts
FROM source_table
WHERE eventName = 'click';

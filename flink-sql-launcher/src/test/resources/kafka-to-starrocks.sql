CREATE TEMPORARY TABLE source_table (
  `appId` int,
  `eventId` STRING,
  `day` DATE,
  `eventName` STRING,
  `eventExtra` STRING,
  `serverTime` BIGINT
) WITH (
    'connector' = 'kafka',
    'properties.bootstrap.servers' = '${secret_values.kafka_servers}',
    'topic' = 'app-events',
    'properties.group.id' = 'kafka2sr_app_event',
    'scan.startup.mode' = 'earliest-offset',
    -- 'scan.startup.mode' = 'latest-offset';  a commented-out option, with a semicolon
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true',
    'format' = 'json'
);

/* block comment; ${secret_values.only_in_comment} */
CREATE TEMPORARY TABLE sink_table (
  `app_id` int,
  `event_id` STRING,
  `day` DATE,
  `event_name` STRING,
  `event_extra` STRING,
  PRIMARY KEY (`app_id`,`event_id`,`day`,`event_name`) NOT ENFORCED
) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://sr.example.internal:9030',
  'load-url' = 'sr.example.internal:8030',
  'username' = 'flink_kafka',
  'password' = '${secret_values.sr_password}',
  'database-name' = 'src',
  'table-name' = 'app_events',
  'sink.properties.format' = 'CSV',
  'sink.properties.column_separator' =  '\\x02',
  'sink.properties.row_delimiter' = '\\x01',
  'sink.properties.warehouse' = 'flink',
  'sink.max-retries' = '5'
 );

-- a comment with a quote ' and a semicolon ;
INSERT INTO sink_table
SELECT
    16 as app_id,
    IF(eventId IS NULL, '', eventId) AS event_id,
    `day`,
    IF(eventName IS NULL, '', eventName) AS event_name,
    -- keep the '--' inside the literal below
    REPLACE(eventExtra, '--', ';') AS event_extra
FROM source_table
WHERE (`day` IS NULL OR eventName <> 'a;b')
;

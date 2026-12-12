-- Secret values that are ordinary words ("password", "starrocks") also occur in the placeholder names the
-- scrubber writes and in Flink's list of supported options. The error must still be readable.
CREATE TEMPORARY TABLE src (`event_id` STRING) WITH ('connector' = 'datagen');
CREATE TEMPORARY TABLE sink_a (`event_id` STRING) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://${secret_values.sr_host}:9030',
  'load-url' = '${secret_values.sr_host}:8030',
  'username' = '${secret_values.w_user}',
  'password' = '${secret_values.w_password}',
  'database-name' = 'reg', 'table-name' = 'reg_a',
  'no.such.option' = 'x'
);
INSERT INTO sink_a SELECT event_id FROM src;

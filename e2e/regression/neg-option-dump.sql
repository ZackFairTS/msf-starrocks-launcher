-- An unsupported option makes Flink print the table options, including the URL with credentials.
CREATE TEMPORARY TABLE src (`event_id` STRING) WITH ('connector' = 'datagen');
CREATE TEMPORARY TABLE sink_a (`event_id` STRING) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://${secret_values.sr_host}:9030?user=${secret_values.sr_user}&password=${secret_values.sr_password}',
  'load-url' = '${secret_values.sr_host}:8030',
  'username' = '${secret_values.sr_user}',
  'password' = '${secret_values.sr_password}',
  'database-name' = 'reg', 'table-name' = 'reg_a',
  'no.such.option' = '${secret_values.sr_password}'
);
INSERT INTO sink_a SELECT event_id FROM src;

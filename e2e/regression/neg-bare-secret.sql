-- The quotes around the user placeholder are missing; the parser quotes the token it stops at.
CREATE TEMPORARY TABLE sink_a (`event_id` STRING) WITH (
  'connector' = 'starrocks',
  'username' = ${secret_values.sr_user},
  'password' = '${secret_values.sr_password}'
);
INSERT INTO sink_a SELECT 'x';

-- MySQL-CDC -> StarRocks job written in SQL.
CREATE TEMPORARY TABLE customers_src (
  id INT, name STRING, tier STRING, email STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = '${secret_values.mysql_host}',
  'port' = '${secret_values.mysql_port}',
  'username' = '${secret_values.mysql_user}',
  'password' = '${secret_values.mysql_password}',
  'database-name' = 'app_db',
  'table-name' = 'customers',
  'server-id' = '201-202',
  'server-time-zone' = 'UTC',
  'jdbc.properties.allowPublicKeyRetrieval' = 'true',
  'debezium.database.allowPublicKeyRetrieval' = 'true'
);
CREATE TEMPORARY TABLE customers_sink (
  id INT, name STRING, tier STRING, email STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://${secret_values.sr_host}:9030',
  'load-url' = '${secret_values.sr_host}:8030',
  'username' = '${secret_values.sr_user}',
  'password' = '${secret_values.sr_password}',
  'database-name' = 'src',
  'table-name' = 'customers_sql',
  'sink.buffer-flush.interval-ms' = '2000'
);
INSERT INTO customers_sink SELECT id, name, UPPER(tier), email FROM customers_src;

-- Kafka（MSK）里的订单事件，实时写入 StarRocks 主键表
CREATE TEMPORARY TABLE order_events_src (
  orderId   STRING,
  userId    BIGINT,
  sku       STRING,
  amount    DECIMAL(10, 2),
  status    STRING,
  city      STRING,
  eventTime BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'demo-order-events',
  'properties.bootstrap.servers' = '${secret_values.kafka_servers}',
  'properties.group.id' = 'demo_order_events_to_sr',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

CREATE TEMPORARY TABLE order_events_sink (
  order_id   STRING,
  user_id    BIGINT,
  sku        STRING,
  amount     DECIMAL(10, 2),
  status     STRING,
  city       STRING,
  event_time TIMESTAMP,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://${secret_values.sr_host}:9030',
  'load-url' = '${secret_values.sr_host}:8030',
  'username' = '${secret_values.sr_user}',
  'password' = '${secret_values.sr_password}',
  'database-name' = 'demo',
  'table-name' = 'order_events',
  'sink.properties.format' = 'json',
  'sink.properties.strip_outer_array' = 'true',
  'sink.buffer-flush.interval-ms' = '5000'
);

INSERT INTO order_events_sink
SELECT orderId, userId, sku, amount, status, city,
       TO_TIMESTAMP(FROM_UNIXTIME(eventTime / 1000))
FROM order_events_src;

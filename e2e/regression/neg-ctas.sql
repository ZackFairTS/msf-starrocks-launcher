CREATE TEMPORARY TABLE src (`event_id` STRING) WITH ('connector' = 'datagen');
CREATE TABLE copy WITH ('connector' = 'blackhole') AS SELECT event_id FROM src;
INSERT INTO copy SELECT event_id FROM src;

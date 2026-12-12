USE app_db;
-- 16:10 UTC is the next day at UTC+8
INSERT INTO orders VALUES (4,'2026-12-09 16:10:00',40.00,'stream-4');
UPDATE orders SET amount=22.22, note='updated-2' WHERE id=2;
DELETE FROM orders WHERE id=3;
UPDATE customers SET tier='platinum' WHERE id=1;
-- fix the seed row with real UTF-8 bytes for 東京🚄 (also exercises multibyte text through the binlog)
UPDATE customers SET name=CONVERT(X'E69DB1E4BAACF09F9A84' USING utf8mb4) WHERE id=3;
DELETE FROM customers WHERE id=2;
INSERT INTO customers VALUES (4,'Dora','gold');
ALTER TABLE customers ADD COLUMN email VARCHAR(128) NULL;
INSERT INTO customers VALUES (5,'Eve','silver','eve@example.com');

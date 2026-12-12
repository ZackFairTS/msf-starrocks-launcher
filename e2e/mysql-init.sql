CREATE DATABASE IF NOT EXISTS app_db;
USE app_db;
DROP TABLE IF EXISTS orders; DROP TABLE IF EXISTS customers;
CREATE TABLE orders (id INT PRIMARY KEY, create_time DATETIME NOT NULL, amount DECIMAL(10,2) NOT NULL, note VARCHAR(64) NULL) COMMENT 'orders table';
CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL, tier VARCHAR(16) NOT NULL);
-- 18:30 UTC is already the next day at UTC+8, which the transform must reflect
INSERT INTO orders VALUES (1,'2026-12-08 01:00:00',10.00,'seed-1'),(2,'2026-12-08 18:30:00',20.50,'seed-2'),(3,'2026-12-08 23:59:59',30.00,NULL);
INSERT INTO customers VALUES (1,'Alice','gold'),(2,'Bob','silver'),(3,CONVERT(X'E69DB1E4BAACF09F9A84' USING utf8mb4),'bronze');
DROP USER IF EXISTS 'cdc_reader'@'%';
CREATE USER 'cdc_reader'@'%' IDENTIFIED BY 'My:#''"pw!';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc_reader'@'%';

-- Statements end with a double dollar sign instead of a semicolon, so the stored
-- procedure body can contain semicolons. The test splits on that delimiter.

DROP DATABASE IF EXISTS datahub_test$$

CREATE DATABASE datahub_test$$

CREATE TABLE datahub_test.customers (
    id INT NOT NULL COMMENT 'Surrogate key',
    email VARCHAR(255) NOT NULL COMMENT 'Contact email',
    created_at DATETIME,
    PRIMARY KEY (id)
) COMMENT = 'Customer master data'$$

CREATE TABLE datahub_test.orders (
    id INT NOT NULL,
    customer_id INT NOT NULL,
    order_date DATE NOT NULL,
    amount DECIMAL(10, 2),
    PRIMARY KEY (id, order_date)
) COMMENT = 'Customer orders'
PARTITION BY RANGE COLUMNS(order_date) (
    PARTITION p2023 VALUES LESS THAN ('2024-01-01'),
    PARTITION p2024 VALUES LESS THAN ('2025-01-01'),
    PARTITION pmax VALUES LESS THAN (MAXVALUE)
)$$

CREATE TABLE datahub_test.events (
    id INT NOT NULL,
    event_ts DATETIME NOT NULL,
    payload VARCHAR(100),
    PRIMARY KEY (id, event_ts)
)
PARTITION BY HASH(YEAR(event_ts)) PARTITIONS 4$$

CREATE TABLE datahub_test.metrics (
    id INT NOT NULL,
    region_code INT NOT NULL,
    metric_value DOUBLE,
    PRIMARY KEY (id, region_code)
)
PARTITION BY RANGE(id)
SUBPARTITION BY KEY(region_code) SUBPARTITIONS 2 (
    PARTITION p0 VALUES LESS THAN (1000),
    PARTITION p1 VALUES LESS THAN (MAXVALUE)
)$$

CREATE TABLE datahub_test.customer_summary (
    customer_id INT NOT NULL,
    order_count INT,
    PRIMARY KEY (customer_id)
)$$

CREATE VIEW datahub_test.customer_orders AS
SELECT c.id AS customer_id, c.email, o.amount
FROM datahub_test.customers c
JOIN datahub_test.orders o ON o.customer_id = c.id$$

USE datahub_test$$

CREATE PROCEDURE refresh_customer_summary()
BEGIN
    DELETE FROM customer_summary;
    INSERT INTO customer_summary (customer_id, order_count)
    SELECT customer_id, COUNT(*) FROM orders GROUP BY customer_id;
END$$

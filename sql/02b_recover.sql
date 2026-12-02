-- RECOVERY: give quarantined orders another chance. Runs after silver and before gold, inside the batch transaction.
--
-- Why it exists: an order can arrive BEFORE its customer (the customer file is late). Without this step the order
-- would sit in silver_rejected_orders forever and its revenue would be silently missing from gold.
--
-- The rules, in order:
--   1. every pending order gets attempts + 1 (so we can see orders that keep failing)
--   2. an order is recoverable when its customer exists in silver_customers now
--   3. recoverable orders and their lines are copied into silver (only if not already there: safe to re-run)
--   4. they are marked 'recovered' (never deleted, so there is an audit trail)
-- Gold then picks them up like any other clean order because it inserts every silver order missing from the fact.
UPDATE silver_rejected_orders SET attempts = attempts + 1 WHERE recovery_state = 'pending';

CREATE OR REPLACE TEMP TABLE stg_recoverable AS
SELECT r.order_id FROM silver_rejected_orders r
JOIN silver_customers c USING (customer_id)
WHERE r.recovery_state = 'pending';

INSERT INTO silver_orders
SELECT order_id, customer_id, order_date, status FROM silver_rejected_orders
WHERE order_id IN (SELECT order_id FROM stg_recoverable)
  AND order_id NOT IN (SELECT order_id FROM silver_orders);

INSERT INTO silver_order_items
SELECT * FROM silver_rejected_items
WHERE order_id IN (SELECT order_id FROM stg_recoverable)
  AND order_id NOT IN (SELECT order_id FROM silver_order_items);

UPDATE silver_rejected_orders SET recovery_state = 'recovered', recovered_batch = '{batch}'
WHERE order_id IN (SELECT order_id FROM stg_recoverable);

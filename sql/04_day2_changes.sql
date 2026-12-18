/* =====================================================================
   04_day2_changes.sql
   Run this AFTER the first pipeline run. It acts like one business day:
     - 5 customers move to a new city          -> SCD Type 2 history
     - 3 new customers sign up                  -> new rows
     - 3 products change price                  -> SCD Type 1 overwrite
     - 30 old "shipped" orders become delivered -> updates
     - 20 new orders (with items) are placed    -> new rows
   Every change sets updated_at = now, so the next pipeline run copies
   ONLY these rows.
   ===================================================================== */

/* 1. Five customers move. */
UPDATE sales.customers
SET    city = 'Hyderabad', state = 'Telangana', updated_at = SYSUTCDATETIME()
WHERE  customer_id IN (1, 2, 3, 4, 5);

/* 2. Three new customers. */
INSERT INTO sales.customers (customer_id, customer_name, email, city, state)
VALUES (201, 'Customer 201', 'customer201@example.com', 'Noida',   'Uttar Pradesh'),
       (202, 'Customer 202', 'customer202@example.com', 'Lucknow', 'Uttar Pradesh'),
       (203, 'Customer 203', 'customer203@example.com', 'Indore',  'Madhya Pradesh');

/* 3. Three products get a new price. */
UPDATE sales.products
SET    unit_price = unit_price + 100, updated_at = SYSUTCDATETIME()
WHERE  product_id IN (1, 2, 3);

/* 4. Shipped orders get delivered. */
UPDATE sales.orders
SET    status = 'delivered', updated_at = SYSUTCDATETIME()
WHERE  order_id IN (SELECT TOP (30) order_id
                    FROM   sales.orders
                    WHERE  status = 'shipped'
                    ORDER  BY order_id);

/* 5. Twenty new orders today, including orders by the customers who moved
      and by the new customers. */
INSERT INTO sales.orders (order_id, customer_id, order_date, status)
SELECT 1000 + v.k,
       CASE WHEN v.k <= 5  THEN v.k          -- customers 1-5 (they moved)
            WHEN v.k <= 8  THEN 195 + v.k    -- customers 201-203 (new)
            ELSE v.k * 9 % 200 + 1 END,
       CAST(SYSUTCDATETIME() AS DATE),
       'placed'
FROM (VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10),
             (11),(12),(13),(14),(15),(16),(17),(18),(19),(20)) AS v (k);

INSERT INTO sales.order_items (order_id, item_no, product_id, quantity, unit_price)
SELECT o.order_id, 1, p.product_id, 2, p.unit_price
FROM   sales.orders o
JOIN   sales.products p ON p.product_id = o.order_id % 40 + 1
WHERE  o.order_id > 1000;

/* What the next run should pick up: rows changed in the last hour. */
SELECT 'customers' AS table_name, COUNT(*) AS changed_rows
FROM sales.customers   WHERE updated_at > DATEADD(HOUR, -1, SYSUTCDATETIME())
UNION ALL SELECT 'products',    COUNT(*) FROM sales.products    WHERE updated_at > DATEADD(HOUR, -1, SYSUTCDATETIME())
UNION ALL SELECT 'orders',      COUNT(*) FROM sales.orders      WHERE updated_at > DATEADD(HOUR, -1, SYSUTCDATETIME())
UNION ALL SELECT 'order_items', COUNT(*) FROM sales.order_items WHERE updated_at > DATEADD(HOUR, -1, SYSUTCDATETIME());
/* Expected: customers 8, products 3, orders 50 (30 updated + 20 new), order_items 20 */

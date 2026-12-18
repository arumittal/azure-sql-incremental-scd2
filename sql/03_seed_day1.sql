/* =====================================================================
   03_seed_day1.sql
   Day 1 data: 200 customers, 40 products, 1,000 orders (Jan-Nov 2026)
   and their order items. The numbers are generated with simple maths
   (%, the remainder operator), so every run produces the same data.
   ===================================================================== */

/* A helper list of numbers 1..1000, built from a system table. */
WITH n AS (
    SELECT TOP (1000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i
    FROM sys.all_objects a CROSS JOIN sys.all_objects b
),
cities AS (
    SELECT * FROM (VALUES
        (0, 'Delhi',     'Delhi'),
        (1, 'Mumbai',    'Maharashtra'),
        (2, 'Bengaluru', 'Karnataka'),
        (3, 'Gurugram',  'Haryana'),
        (4, 'Pune',      'Maharashtra'),
        (5, 'Jaipur',    'Rajasthan'),
        (6, 'Kolkata',   'West Bengal'),
        (7, 'Chennai',   'Tamil Nadu')
    ) AS c (city_no, city, state)
)
INSERT INTO sales.customers (customer_id, customer_name, email, city, state)
SELECT n.i,
       CONCAT('Customer ', n.i),
       CONCAT('customer', n.i, '@example.com'),
       c.city,
       c.state
FROM   n
JOIN   cities c ON c.city_no = n.i % 8
WHERE  n.i <= 200;

WITH n AS (
    SELECT TOP (40) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i
    FROM sys.all_objects
),
cats AS (
    SELECT * FROM (VALUES
        (0, 'Electronics'), (1, 'Home'), (2, 'Fashion'), (3, 'Grocery'), (4, 'Sports')
    ) AS c (cat_no, category)
)
INSERT INTO sales.products (product_id, product_name, category, unit_price)
SELECT n.i,
       CONCAT('Product ', n.i),
       cats.category,
       CAST(99 + (n.i * 37) % 1900 AS DECIMAL(10, 2))
FROM   n
JOIN   cats ON cats.cat_no = n.i % 5;

/* 1,000 orders spread over Jan-Nov 2026. */
WITH n AS (
    SELECT TOP (1000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i
    FROM sys.all_objects a CROSS JOIN sys.all_objects b
)
INSERT INTO sales.orders (order_id, customer_id, order_date, status)
SELECT n.i,
       (n.i * 7) % 200 + 1,
       DATEADD(DAY, (n.i * 13) % 334, '2026-01-01'),
       CASE WHEN n.i % 20 = 0 THEN 'cancelled'
            WHEN n.i % 10 = 0 THEN 'shipped'
            ELSE 'delivered' END
FROM   n;

/* 1 to 3 items per order. The item price is copied from the product. */
WITH n AS (
    SELECT TOP (1000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i
    FROM sys.all_objects a CROSS JOIN sys.all_objects b
),
items AS (
    SELECT n.i AS order_id, k.item_no
    FROM   n
    CROSS JOIN (VALUES (1), (2), (3)) AS k (item_no)
    WHERE  k.item_no <= n.i % 3 + 1
)
INSERT INTO sales.order_items (order_id, item_no, product_id, quantity, unit_price)
SELECT it.order_id,
       it.item_no,
       p.product_id,
       (it.order_id + it.item_no) % 4 + 1,
       p.unit_price
FROM   items it
JOIN   sales.products p ON p.product_id = (it.order_id * 3 + it.item_no * 11) % 40 + 1;

/* Quick check: expect 200 / 40 / 1000 / 2000 */
SELECT 'customers' AS table_name, COUNT(*) AS row_count FROM sales.customers
UNION ALL SELECT 'products',    COUNT(*) FROM sales.products
UNION ALL SELECT 'orders',      COUNT(*) FROM sales.orders
UNION ALL SELECT 'order_items', COUNT(*) FROM sales.order_items;

/* =====================================================================
   01_source_tables.sql
   The "application" database that the business uses every day.
   Run this once in the Azure SQL Database (Query editor in the portal).

   Every table has an updated_at column. The application sets it to the
   current time whenever a row is inserted or changed. The pipeline uses
   this column to find only new or changed rows (incremental load).
   ===================================================================== */

/* CREATE SCHEMA must be alone in its batch, so it runs through EXEC.
   That lets this whole file run in one click (no GO needed). */
IF SCHEMA_ID('sales') IS NULL EXEC('CREATE SCHEMA sales');

CREATE TABLE sales.customers (
    customer_id   INT           NOT NULL PRIMARY KEY,
    customer_name NVARCHAR(100) NOT NULL,
    email         NVARCHAR(150) NOT NULL,
    city          NVARCHAR(60)  NOT NULL,
    state         NVARCHAR(60)  NOT NULL,
    updated_at    DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE sales.products (
    product_id   INT            NOT NULL PRIMARY KEY,
    product_name NVARCHAR(100)  NOT NULL,
    category     NVARCHAR(50)   NOT NULL,
    unit_price   DECIMAL(10, 2) NOT NULL,
    updated_at   DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE sales.orders (
    order_id    INT          NOT NULL PRIMARY KEY,
    customer_id INT          NOT NULL REFERENCES sales.customers (customer_id),
    order_date  DATE         NOT NULL,
    status      NVARCHAR(20) NOT NULL,      -- placed / shipped / delivered / cancelled
    updated_at  DATETIME2(3) NOT NULL DEFAULT SYSUTCDATETIME()
);

CREATE TABLE sales.order_items (
    order_id   INT            NOT NULL REFERENCES sales.orders (order_id),
    item_no    INT            NOT NULL,     -- 1, 2, 3 ... inside one order
    product_id INT            NOT NULL REFERENCES sales.products (product_id),
    quantity   INT            NOT NULL,
    unit_price DECIMAL(10, 2) NOT NULL,     -- price at the time of the order
    updated_at DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_order_items PRIMARY KEY (order_id, item_no)
);

/* An index on updated_at makes "WHERE updated_at > last_watermark" fast,
   even when the table grows to millions of rows. */
CREATE INDEX ix_customers_updated_at   ON sales.customers   (updated_at);
CREATE INDEX ix_products_updated_at    ON sales.products    (updated_at);
CREATE INDEX ix_orders_updated_at      ON sales.orders      (updated_at);
CREATE INDEX ix_order_items_updated_at ON sales.order_items (updated_at);

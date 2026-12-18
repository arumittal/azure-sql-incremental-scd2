/* =====================================================================
   02_control_tables.sql
   Control tables for the pipeline. They live in their own schema (etl)
   so they never mix with business data.

   etl.pipeline_config : WHICH tables to load (one row per table).
                         To load a new table, add a row here.
                         The ADF pipeline does not change.
   etl.watermark       : HOW FAR each table has been loaded
                         (the highest updated_at already copied).
   ===================================================================== */

IF SCHEMA_ID('etl') IS NULL EXEC('CREATE SCHEMA etl');

CREATE TABLE etl.pipeline_config (
    table_name       NVARCHAR(128) NOT NULL PRIMARY KEY,
    schema_name      NVARCHAR(128) NOT NULL,
    watermark_column NVARCHAR(128) NOT NULL,
    is_active        BIT           NOT NULL DEFAULT 1
);

CREATE TABLE etl.watermark (
    table_name     NVARCHAR(128) NOT NULL PRIMARY KEY,
    last_watermark DATETIME2(3)  NOT NULL,
    last_run_id    NVARCHAR(100) NULL,
    updated_on     DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME()
);

/* Called by ADF after a table is copied successfully.
   The watermark moves forward ONLY after the copy worked, so a failed
   run is simply picked up again next time and no rows are lost. */
/* CREATE PROCEDURE must also be alone in its batch, so it runs through EXEC. */
EXEC('
CREATE PROCEDURE etl.usp_update_watermark
    @table_name    NVARCHAR(128),
    @new_watermark VARCHAR(30),      -- ISO text, e.g. 2026-12-16T10:15:30.123
    @run_id        NVARCHAR(100)
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE etl.watermark
    SET    last_watermark = CONVERT(DATETIME2(3), @new_watermark, 126),
           last_run_id    = @run_id,
           updated_on     = SYSUTCDATETIME()
    WHERE  table_name = @table_name;
END;
');

/* Register the four tables. */
INSERT INTO etl.pipeline_config (table_name, schema_name, watermark_column, is_active)
VALUES ('customers',   'sales', 'updated_at', 1),
       ('products',    'sales', 'updated_at', 1),
       ('orders',      'sales', 'updated_at', 1),
       ('order_items', 'sales', 'updated_at', 1);

/* Start every watermark in the far past, so the first run copies everything. */
INSERT INTO etl.watermark (table_name, last_watermark)
SELECT table_name, '1900-01-01'
FROM   etl.pipeline_config;

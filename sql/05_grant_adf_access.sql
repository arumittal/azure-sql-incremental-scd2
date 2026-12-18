/* =====================================================================
   05_grant_adf_access.sql
   Lets Azure Data Factory sign in to this database with its managed
   identity (no username or password).

   Run this in the Query editor while signed in as the Microsoft Entra
   admin of the SQL server. The user name in brackets is the name of the
   data factory.
   ===================================================================== */

CREATE USER [adf-retail-aru] FROM EXTERNAL PROVIDER;

ALTER ROLE db_datareader ADD MEMBER [adf-retail-aru];   -- read sales.* and etl.*
GRANT EXECUTE ON SCHEMA::etl TO [adf-retail-aru];       -- run etl.usp_update_watermark

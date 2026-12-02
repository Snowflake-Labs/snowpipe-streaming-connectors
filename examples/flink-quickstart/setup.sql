-- Run once in Snowsight with roles that can create databases, warehouses, roles and users
-- (for example SYSADMIN for database/table/warehouse creation and SECURITYADMIN for role/user setup).
-- Replace only <public key> with the output of the key step in README.md.
-- Plain CREATE statements fail if a name is taken; they never replace an existing object.

CREATE DATABASE FLINK_QUICKSTART_DB;
-- Error logging routes rows that Snowflake rejects while processing them to the table's error
-- table, read with ERROR_TABLE(...) in verify.sql.
CREATE TABLE FLINK_QUICKSTART_DB.PUBLIC.FLINK_QUICKSTART_EVENTS (
    RUN_ID VARCHAR,
    EVENT_ID NUMBER(38, 0),
    EVENT_TYPE VARCHAR,
    PAYLOAD VARIANT
) ERROR_LOGGING = TRUE;

CREATE ROLE FLINK_QUICKSTART_INGEST;
GRANT USAGE ON DATABASE FLINK_QUICKSTART_DB TO ROLE FLINK_QUICKSTART_INGEST;
GRANT USAGE ON SCHEMA FLINK_QUICKSTART_DB.PUBLIC TO ROLE FLINK_QUICKSTART_INGEST;
GRANT INSERT ON TABLE FLINK_QUICKSTART_DB.PUBLIC.FLINK_QUICKSTART_EVENTS
    TO ROLE FLINK_QUICKSTART_INGEST;

-- A service user signs in only with the key pair; it has no password.
CREATE USER FLINK_QUICKSTART_USER
    TYPE = SERVICE
    RSA_PUBLIC_KEY = '<public key>'
    DEFAULT_ROLE = FLINK_QUICKSTART_INGEST;
GRANT ROLE FLINK_QUICKSTART_INGEST TO USER FLINK_QUICKSTART_USER;

-- Ingestion uses no warehouse. verify.sql uses this one, and it suspends itself when idle.
CREATE WAREHOUSE FLINK_QUICKSTART_WH
    WAREHOUSE_SIZE = XSMALL
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE;

-- Copy this value into SNOWFLAKE_URL in quickstart.env.
SELECT 'https://' || LOWER(CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME())
    || '.snowflakecomputing.com' AS snowflake_url;

-- Run as an administrator in your chosen existing development database/schema.
-- Match these identifiers to quickstart.env. The ingest user/key must already exist.
USE DATABASE MY_DB;
USE SCHEMA PUBLIC;

-- Deliberately not CREATE OR REPLACE: do not overwrite an existing table.
CREATE TABLE FLINK_QUICKSTART_EVENTS (
    RUN_ID VARCHAR,
    EVENT_ID NUMBER(38, 0),
    EVENT_TYPE VARCHAR,
    PAYLOAD VARIANT
);

-- Use an existing dedicated ingest role and user. This script creates neither.
GRANT USAGE ON DATABASE MY_DB TO ROLE QUICKSTART_INGEST;
GRANT USAGE ON SCHEMA MY_DB.PUBLIC TO ROLE QUICKSTART_INGEST;
GRANT INSERT ON TABLE MY_DB.PUBLIC.FLINK_QUICKSTART_EVENTS TO ROLE QUICKSTART_INGEST;

-- Verification is separate: use a reader with SELECT and warehouse USAGE in Snowsight.
-- No warehouse is used by the ingest job.

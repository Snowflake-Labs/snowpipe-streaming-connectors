-- Run in Snowsight as the administrator who ran setup.sql, after you have verified the rows.
-- Drops only the objects setup.sql created. If setup.sql failed because a name already
-- existed, delete that object's line here so you do not drop something you did not create.
DROP USER IF EXISTS FLINK_QUICKSTART_USER;
DROP ROLE IF EXISTS FLINK_QUICKSTART_INGEST;
DROP WAREHOUSE IF EXISTS FLINK_QUICKSTART_WH;
DROP DATABASE IF EXISTS FLINK_QUICKSTART_DB;

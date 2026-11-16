-- Run in Snowsight as the administrator who ran setup.sql.
-- Paste the RUN_ID printed by the job. Set quickstart_events to the job's --events value
-- (100000 unless you changed it). For an unbounded run (--events 0) stopped with
-- `flink stop --drain`, leave it at 0: every ID from 1 to the highest delivered ID is expected.
USE WAREHOUSE FLINK_QUICKSTART_WH;
SET quickstart_run_id = 'PASTE_RUN_ID_FROM_JOB_OUTPUT';
SET quickstart_events = 100000;

-- One observation, not a claim of quiescence. Run again if table processing is still catching up.
WITH observed AS (
    SELECT event_id, event_type, payload
    FROM FLINK_QUICKSTART_DB.PUBLIC.FLINK_QUICKSTART_EVENTS
    WHERE run_id = $quickstart_run_id
), bounds AS (
    SELECT IFF($quickstart_events = 0, COALESCE(MAX(event_id), 0), $quickstart_events) AS expected_events
    FROM observed
), checked AS (
    SELECT observed.event_id,
           COALESCE(observed.event_id BETWEEN 1 AND bounds.expected_events, FALSE) AS expected_id,
           EQUAL_NULL(observed.event_type, IFF(MOD(observed.event_id, 2) = 0, 'purchase', 'view'))
             AND EQUAL_NULL(observed.payload:message::STRING, 'hello-' || observed.event_id::STRING)
             AND EQUAL_NULL(observed.payload:sequence, TO_VARIANT(observed.event_id))
             AS payload_matches
    FROM observed CROSS JOIN bounds
), errors AS (
    -- Rows Snowflake rejected for this run; the error table keeps each original row.
    SELECT COUNT(*) AS error_rows
    FROM ERROR_TABLE(FLINK_QUICKSTART_DB.PUBLIC.FLINK_QUICKSTART_EVENTS)
    WHERE error_metadata:service = 'snowpipe_streaming'
      AND TRY_PARSE_JSON(error_data:"$1"::STRING):RUN_ID::STRING = $quickstart_run_id
)
SELECT $quickstart_run_id AS run_id,
       (SELECT expected_events FROM bounds) AS expected_events,
       COUNT(checked.event_id) AS visible_rows,
       (SELECT error_rows FROM errors) AS error_rows,
       COUNT(DISTINCT IFF(expected_id, checked.event_id, NULL)) AS distinct_expected_ids,
       (SELECT expected_events FROM bounds)
         - COUNT(DISTINCT IFF(expected_id, checked.event_id, NULL)) AS missing_ids,
       COUNT_IF(expected_id) - COUNT(DISTINCT IFF(expected_id, checked.event_id, NULL))
         AS duplicate_expected_rows,
       COUNT_IF(NOT expected_id) AS unexpected_rows,
       COUNT_IF(expected_id AND NOT payload_matches) AS payload_mismatches
FROM checked;

-- Expected for a successful run: VISIBLE_ROWS and DISTINCT_EXPECTED_IDS equal EXPECTED_EVENTS,
-- and ERROR_ROWS, MISSING_IDS, UNEXPECTED_ROWS and PAYLOAD_MISMATCHES are 0.
-- DUPLICATE_EXPECTED_ROWS is reported separately: at-least-once delivery may replay rows after a
-- failure; exactly-once delivery should keep it at 0.
-- This run filter does not audit other runs or detect records whose RUN_ID was corrupted.

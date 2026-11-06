-- Run in Snowsight as the administrator who ran setup.sql, with any query warehouse selected.
-- Paste the RUN_ID printed by the job; change nothing else unless you changed setup.sql.
SET quickstart_run_id = 'PASTE_RUN_ID_FROM_JOB_OUTPUT';

-- One observation, not a claim of quiescence. Run again if table processing is still catching up.
WITH expected AS (
    SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) AS event_id
    FROM TABLE(GENERATOR(ROWCOUNT => 10000))
), observed AS (
    SELECT event_id, event_type, payload
    FROM FLINK_QUICKSTART_DB.PUBLIC.FLINK_QUICKSTART_EVENTS
    WHERE run_id = $quickstart_run_id
), checked AS (
    SELECT observed.*,
           expected.event_id AS expected_id,
           expected.event_id IS NOT NULL
             AND EQUAL_NULL(observed.event_type,
                            IFF(MOD(expected.event_id, 2) = 0, 'purchase', 'view'))
             AND EQUAL_NULL(observed.payload:message::STRING, 'hello-' || expected.event_id::STRING)
             AND EQUAL_NULL(observed.payload:sequence, TO_VARIANT(expected.event_id))
             AS payload_matches
    FROM observed
    LEFT JOIN expected ON observed.event_id = expected.event_id
)
SELECT $quickstart_run_id AS run_id,
       10000 AS expected_events,
       COUNT(*) AS visible_rows,
       COUNT(DISTINCT expected_id) AS distinct_expected_ids,
       10000 - COUNT(DISTINCT expected_id) AS missing_ids,
       COUNT(expected_id) - COUNT(DISTINCT expected_id) AS duplicate_expected_rows,
       COALESCE(COUNT_IF(expected_id IS NULL), 0) AS unexpected_rows,
       COALESCE(COUNT_IF(expected_id IS NOT NULL AND NOT payload_matches), 0) AS payload_mismatches
FROM checked;

-- Expected for a fresh successful run: 10000 rows/IDs and zero in the four issue columns.
-- Duplicates are reported separately because elastic delivery is at-least-once.
-- This run filter does not audit other runs or detect records whose RUN_ID was corrupted.

-- JiraPipe Analytics Starter Pack: Time in Status (Hours & Days)
-- Compatible with PostgreSQL, DuckDB (on Parquet/S3), BigQuery, and Snowflake.
-- Uses JiraPipe's reconstructed initial creation rows (is_initial_state = TRUE)
-- so time spent in the initial status is never lost.

WITH status_events AS (
    SELECT
        issue_id,
        issue_key,
        to_string AS status_name,
        changed_at AS entered_at,
        LEAD(changed_at) OVER (
            PARTITION BY issue_id
            ORDER BY changed_at ASC, is_initial_state DESC, history_id ASC
        ) AS exited_at,
        is_initial_state
    FROM issue_field_history
    WHERE field_id = 'status'
      AND to_string IS NOT NULL
)
SELECT
    e.issue_key,
    i.project_key,
    i.issue_type,
    e.status_name,
    e.entered_at,
    COALESCE(e.exited_at, CURRENT_TIMESTAMP) AS exited_or_now_at,
    e.is_initial_state,
    -- DuckDB/Postgres: EXTRACT(EPOCH FROM ...) / 3600.0
    -- BigQuery: TIMESTAMP_DIFF(..., SECOND) / 3600.0
    -- Snowflake: DATEDIFF('second', ..., ...) / 3600.0
    ROUND(
        EXTRACT(EPOCH FROM (COALESCE(e.exited_at, CURRENT_TIMESTAMP) - e.entered_at)) / 3600.0,
        2
    ) AS hours_in_status
FROM status_events AS e
LEFT JOIN issues AS i
    ON i.issue_id = e.issue_id
ORDER BY e.issue_key ASC, e.entered_at ASC;

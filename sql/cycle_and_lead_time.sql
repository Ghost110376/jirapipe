-- JiraPipe Analytics Starter Pack: Cycle Time & Lead Time per Resolved Issue
-- Lead Time: Jira created_at -> resolved_at
-- Cycle Time: First transition into an active progress status -> resolved_at

WITH first_in_progress AS (
    SELECT
        issue_id,
        MIN(changed_at) AS started_at
    FROM issue_field_history
    WHERE field_id = 'status'
      AND LOWER(COALESCE(to_string, '')) IN ('in progress', 'in development', 'doing', 'in review')
    GROUP BY issue_id
)
SELECT
    i.project_key,
    i.issue_key,
    i.issue_type,
    i.priority_name,
    i.assignee_display_name,
    i.created_at,
    f.started_at,
    i.resolved_at,
    ROUND(EXTRACT(EPOCH FROM (i.resolved_at - i.created_at)) / 3600.0, 2) AS lead_time_hours,
    CASE
        WHEN f.started_at IS NOT NULL AND i.resolved_at >= f.started_at
        THEN ROUND(EXTRACT(EPOCH FROM (i.resolved_at - f.started_at)) / 3600.0, 2)
        ELSE NULL
    END AS cycle_time_hours
FROM issues AS i
LEFT JOIN first_in_progress AS f
    ON f.issue_id = i.issue_id
WHERE i.resolved_at IS NOT NULL
ORDER BY i.resolved_at DESC;

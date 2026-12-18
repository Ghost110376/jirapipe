-- JiraPipe Analytics Starter Pack: Jira Service Management (JSM) SLA Compliance

SELECT
    c.sla_name,
    i.project_key,
    COUNT(*) AS total_cycles,
    SUM(CASE WHEN c.is_completed THEN 1 ELSE 0 END) AS completed_cycles,
    SUM(CASE WHEN c.breached THEN 1 ELSE 0 END) AS breached_cycles,
    ROUND(
        100.0 * SUM(CASE WHEN c.is_completed AND NOT c.breached THEN 1 ELSE 0 END)
        / NULLIF(SUM(CASE WHEN c.is_completed THEN 1 ELSE 0 END), 0),
        2
    ) AS compliance_pct,
    ROUND(AVG(c.elapsed_millis) / 60000.0, 2) AS avg_elapsed_minutes,
    ROUND(AVG(c.goal_millis) / 60000.0, 2) AS avg_goal_minutes
FROM jsm_sla_cycles AS c
LEFT JOIN issues AS i
    ON i.issue_id = c.issue_id
GROUP BY c.sla_name, i.project_key
ORDER BY i.project_key ASC, c.sla_name ASC;

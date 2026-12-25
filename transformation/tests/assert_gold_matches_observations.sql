{{ config(tags=['marts_audit']) }}

-- Règle métier fondamentale : pour chaque fenêtre observée, la somme reconstruite en Marts
-- doit coïncider avec observed_total à `audit_tolerance` près.
SELECT
    w.observation_id,
    w.user_id,
    w.window_start,
    w.window_end,
    w.observed_total,
    COALESCE(SUM(f.estimated_activity), 0) AS reconstructed_total,
    ABS(COALESCE(SUM(f.estimated_activity), 0) - w.observed_total) AS abs_error
FROM {{ ref('int_window_observations_deduplicated') }} AS w
LEFT JOIN {{ ref('fct_daily_user_activity') }} AS f
    ON
        w.user_id = f.user_id
        AND f.activity_date BETWEEN w.window_start AND w.window_end
GROUP BY
    w.observation_id,
    w.user_id,
    w.window_start,
    w.window_end,
    w.observed_total
HAVING ABS(COALESCE(SUM(f.estimated_activity), 0) - w.observed_total) > {{ var('audit_tolerance') }}

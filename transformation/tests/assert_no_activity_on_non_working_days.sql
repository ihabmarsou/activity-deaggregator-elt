{{ config(tags=['marts_audit']) }}

-- Règle métier : aucune activité journalière ne peut être non nulle les week-ends
-- et jours fériés français.
SELECT
    f.user_id,
    f.activity_date,
    f.estimated_activity
FROM {{ ref('fct_daily_user_activity') }} AS f
INNER JOIN {{ ref('dim_calendar') }} AS c
    ON f.activity_date = c.calendar_date
WHERE
    NOT c.is_working_day
    AND f.estimated_activity <> 0

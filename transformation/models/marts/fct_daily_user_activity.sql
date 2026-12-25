{{
    config(
        materialized='incremental',
        unique_key='daily_activity_id',
        incremental_strategy='delete+insert'
    )
}}

SELECT
    e.daily_activity_id,
    e.user_id,
    e.activity_date,
    e.estimated_activity,
    e.continuous_estimate,
    e.is_stable,
    c.is_working_day,
    e._loaded_at AS updated_at
FROM {{ ref('stg_solver__daily_estimates') }} AS e
INNER JOIN {{ ref('dim_users') }} AS u
    ON
        e.user_id = u.user_id
        AND e.activity_date BETWEEN u.first_seen_date AND u.last_seen_date
INNER JOIN {{ ref('dim_calendar') }} AS c
    ON e.activity_date = c.calendar_date
{% if is_incremental() %}
WHERE e._loaded_at >= (
    SELECT COALESCE(MAX(updated_at), '1900-01-01'::TIMESTAMPTZ)
    FROM {{ this }}
)
{% endif %}

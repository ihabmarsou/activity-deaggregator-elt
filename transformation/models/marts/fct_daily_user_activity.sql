{{
    config(
        materialized='incremental',
        unique_key='daily_activity_id',
        incremental_strategy='delete+insert'
    )
}}

SELECT
    MD5(s.user_id || '|' || s.activity_date::TEXT) AS daily_activity_id,
    s.user_id,
    s.activity_date,
    s.estimated_activity,
    s.continuous_estimate,
    s.is_stable,
    c.is_working_day,
    s._loaded_at AS updated_at
FROM {{ source('solver', 'daily_reconstructions') }} AS s
INNER JOIN {{ ref('dim_users') }} AS u
    ON
        s.user_id = u.user_id
        AND s.activity_date BETWEEN u.first_seen_date AND u.last_seen_date
INNER JOIN {{ ref('dim_calendar') }} AS c
    ON s.activity_date = c.calendar_date
{% if is_incremental() %}
    WHERE s._loaded_at >= (
        SELECT COALESCE(MAX(prev.updated_at), '1900-01-01'::TIMESTAMPTZ)
        FROM {{ this }} AS prev
    )
{% endif %}

SELECT
    MD5(user_id || '|' || activity_date::TEXT) AS daily_activity_id,
    user_id,
    activity_date,
    estimated_activity,
    continuous_estimate,
    is_stable,
    _loaded_at
FROM {{ source('raw', 'solver_daily_reconstructions') }}

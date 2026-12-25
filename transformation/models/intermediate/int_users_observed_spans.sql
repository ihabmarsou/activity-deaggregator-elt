SELECT
    user_id,
    MIN(window_start) AS first_seen_date,
    MAX(window_end) AS last_seen_date,
    COUNT(*)::INTEGER AS observation_count,
    MAX(_loaded_at) AS last_loaded_at
FROM {{ ref('int_window_observations_deduplicated') }}
GROUP BY user_id

SELECT
    user_id,
    first_seen_date,
    last_seen_date,
    observation_count,
    last_loaded_at AS updated_at
FROM {{ ref('int_users_observed_spans') }}

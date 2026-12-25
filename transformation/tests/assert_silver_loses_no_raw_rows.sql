-- Détecte toute perte silencieuse entre staging et intermediate :
-- chaque clé métier valide de stg_s3__activity_exports doit exister dans
-- int_window_observations_deduplicated.
WITH staging_valid_keys AS (
    SELECT DISTINCT
        user_id,
        window_end_date,
        window_days
    FROM {{ ref('stg_s3__activity_exports') }}
    WHERE is_valid_row
)

SELECT
    s.user_id,
    s.window_end_date,
    s.window_days
FROM staging_valid_keys AS s
LEFT JOIN {{ ref('int_window_observations_deduplicated') }} AS i
    ON
        s.user_id = i.user_id
        AND s.window_end_date = i.window_end
        AND s.window_days = i.window_days
WHERE i.observation_id IS NULL

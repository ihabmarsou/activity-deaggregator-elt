{{
    config(
        materialized='incremental',
        unique_key='observation_id',
        incremental_strategy='delete+insert'
    )
}}

-- Filtre incrémental en ">=" : deux chargements dans la même seconde partagent le même
-- _loaded_at ; retraiter la frontière est sans danger car delete+insert est idempotent.
WITH valid_rows AS (
    SELECT
        raw_row_id,
        user_id,
        window_days,
        window_start_date AS window_start,
        window_end_date AS window_end,
        prompt_count AS observed_total,
        source_uri,
        _loaded_at,
        ROW_NUMBER() OVER (
            PARTITION BY user_id, window_end_date, window_days
            ORDER BY _loaded_at DESC, raw_row_id DESC
        ) AS rn
    FROM {{ ref('stg_s3__activity_exports') }}
    WHERE
        is_valid_row
        AND window_days IN (7, 15, 30)
        AND prompt_count >= 0
        {% if is_incremental() %}
            AND _loaded_at >= (
                SELECT COALESCE(MAX(prev._loaded_at), '1900-01-01'::TIMESTAMPTZ)
                FROM {{ this }} AS prev
            )
        {% endif %}
)

SELECT
    MD5(user_id || '|' || window_start::TEXT || '|' || window_end::TEXT) AS observation_id,
    user_id,
    window_days,
    window_start,
    window_end,
    observed_total,
    source_uri,
    _loaded_at
FROM valid_rows
WHERE rn = 1

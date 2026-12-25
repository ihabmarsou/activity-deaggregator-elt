-- Cohérence interne des fenêtres glissantes dédoublonnées :
-- la durée entre window_start et window_end inclusifs doit égaler window_days.
SELECT
    observation_id,
    user_id,
    window_start,
    window_end,
    window_days
FROM {{ ref('int_window_observations_deduplicated') }}
WHERE (window_end - window_start + 1) <> window_days

{{ config(tags=['marts_audit']) }}

-- Règle métier : aucune estimation journalière ne doit exister en dehors de la plage
-- observée de l'utilisateur (pas d'extrapolation hors bornes).
SELECT
    f.user_id,
    f.activity_date,
    u.first_seen_date,
    u.last_seen_date
FROM {{ ref('fct_daily_user_activity') }} AS f
INNER JOIN {{ ref('dim_users') }} AS u
    ON f.user_id = u.user_id
WHERE
    f.activity_date < u.first_seen_date
    OR f.activity_date > u.last_seen_date

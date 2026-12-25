{% snapshot snap_fct_daily_user_activity %}

{{
    config(
        target_schema='intermediate',
        unique_key="user_id || '|' || activity_date::TEXT",
        strategy='check',
        check_cols=['estimated_activity', 'is_stable']
    )
}}

-- Historisation SCD Type 2 des estimations journalières : permet de tracer toute dérive
-- ultérieure des jours marqués stables (ancrage souple).
SELECT
    user_id,
    activity_date,
    estimated_activity,
    continuous_estimate,
    is_stable,
    _loaded_at
FROM {{ ref('stg_solver__daily_estimates') }}

{% endsnapshot %}

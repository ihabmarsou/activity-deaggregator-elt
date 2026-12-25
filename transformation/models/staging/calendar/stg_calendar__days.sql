SELECT
    calendar_date,
    EXTRACT(DAY FROM calendar_date)::SMALLINT AS day_of_month,
    EXTRACT(MONTH FROM calendar_date)::SMALLINT AS month_number,
    EXTRACT(YEAR FROM calendar_date)::SMALLINT AS year_number,
    is_public_holiday,
    NULLIF(TRIM(holiday_name), '') AS holiday_name,
    _loaded_at
FROM {{ source('raw', 'calendar') }}

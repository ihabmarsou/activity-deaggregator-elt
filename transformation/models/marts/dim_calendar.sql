SELECT
    calendar_date,
    day_of_month,
    month_number,
    year_number,
    season_name,
    is_working_day,
    is_public_holiday,
    holiday_name
FROM {{ ref('int_calendar_days') }}

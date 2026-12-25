SELECT
    calendar_date,
    day_of_month,
    month_number,
    year_number,
    CASE
        WHEN
            (month_number = 3 AND day_of_month >= 21)
            OR month_number IN (4, 5)
            OR (month_number = 6 AND day_of_month <= 20)
            THEN 'Spring'
        WHEN
            (month_number = 6 AND day_of_month >= 21)
            OR month_number IN (7, 8)
            OR (month_number = 9 AND day_of_month <= 22)
            THEN 'Summer'
        WHEN
            (month_number = 9 AND day_of_month >= 23)
            OR month_number IN (10, 11)
            OR (month_number = 12 AND day_of_month <= 20)
            THEN 'Autumn'
        ELSE 'Winter'
    END AS season_name,
    {{ is_french_working_day('calendar_date', 'is_public_holiday') }} AS is_working_day,
    is_public_holiday,
    holiday_name
FROM {{ ref('stg_calendar__days') }}

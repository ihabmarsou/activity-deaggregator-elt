WITH date_spine AS (
    SELECT gs::DATE AS calendar_date
    FROM GENERATE_SERIES(
        '2024-01-01'::DATE,
        (DATE_TRUNC('year', CURRENT_DATE) + INTERVAL '3 years' - INTERVAL '1 day')::DATE,
        INTERVAL '1 day'
    ) AS gs
),

joined AS (
    SELECT
        d.calendar_date,
        EXTRACT(DAY FROM d.calendar_date)::SMALLINT AS day_of_month,
        EXTRACT(MONTH FROM d.calendar_date)::SMALLINT AS month_number,
        EXTRACT(YEAR FROM d.calendar_date)::SMALLINT AS year_number,
        CASE
            WHEN
                (EXTRACT(MONTH FROM d.calendar_date) = 3 AND EXTRACT(DAY FROM d.calendar_date) >= 21)
                OR EXTRACT(MONTH FROM d.calendar_date) IN (4, 5)
                OR (EXTRACT(MONTH FROM d.calendar_date) = 6 AND EXTRACT(DAY FROM d.calendar_date) <= 20)
                THEN 'Spring'
            WHEN
                (EXTRACT(MONTH FROM d.calendar_date) = 6 AND EXTRACT(DAY FROM d.calendar_date) >= 21)
                OR EXTRACT(MONTH FROM d.calendar_date) IN (7, 8)
                OR (EXTRACT(MONTH FROM d.calendar_date) = 9 AND EXTRACT(DAY FROM d.calendar_date) <= 22)
                THEN 'Summer'
            WHEN
                (EXTRACT(MONTH FROM d.calendar_date) = 9 AND EXTRACT(DAY FROM d.calendar_date) >= 23)
                OR EXTRACT(MONTH FROM d.calendar_date) IN (10, 11)
                OR (EXTRACT(MONTH FROM d.calendar_date) = 12 AND EXTRACT(DAY FROM d.calendar_date) <= 20)
                THEN 'Autumn'
            ELSE 'Winter'
        END AS season_name,
        {{ is_french_working_day('d.calendar_date', 'h.holiday_date') }} AS is_working_day,
        (h.holiday_date IS NOT NULL) AS is_public_holiday,
        h.holiday_name
    FROM date_spine AS d
    LEFT JOIN {{ ref('fr_public_holidays') }} AS h
        ON d.calendar_date = h.holiday_date
)

SELECT * FROM joined

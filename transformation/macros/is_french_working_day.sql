{% macro is_french_working_day(date_expr, is_holiday_expr) -%}
    (EXTRACT(ISODOW FROM {{ date_expr }}) < 6 AND NOT COALESCE({{ is_holiday_expr }}, FALSE))
{%- endmacro %}

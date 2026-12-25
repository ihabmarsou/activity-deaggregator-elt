{% macro is_french_working_day(date_expr, holiday_date_expr) -%}
    (EXTRACT(ISODOW FROM {{ date_expr }}) < 6 AND {{ holiday_date_expr }} IS NULL)
{%- endmacro %}

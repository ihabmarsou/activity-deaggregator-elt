WITH source_rows AS (
    SELECT
        id AS raw_row_id,
        user_id_raw,
        prompt_count_raw,
        extra_columns,
        _raw_header,
        _raw_line,
        _line_number,
        _row_column_count,
        _file_name,
        _source_uri,
        _source_etag,
        _loaded_at,
        REGEXP_MATCH(
            _file_name,
            '^csv_(7|15|30)_(\d{4}-\d{2}-\d{2})\.csv$',
            'i'
        ) AS filename_parts,
        ARRAY(
            SELECT TRIM(col)
            FROM UNNEST(
                STRING_TO_ARRAY(
                    LOWER(REGEXP_REPLACE(COALESCE(_raw_header, ''), '^' || CHR(65279), '')),
                    ','
                )
            ) AS col
        ) AS normalized_columns
    FROM {{ source('raw', 's3_activity_exports') }}
),

parsed_fields AS (
    SELECT
        raw_row_id,
        NULLIF(TRIM(user_id_raw), '') AS user_id,
        TRIM(prompt_count_raw) AS prompt_count_text,
        extra_columns,
        _raw_header,
        _raw_line,
        _line_number,
        _row_column_count,
        _file_name,
        _source_uri,
        _source_etag,
        _loaded_at,
        filename_parts[1]::INTEGER AS window_days,
        filename_parts[2]::DATE AS window_end_date,
        ARRAY_POSITION(normalized_columns, 'user_id') AS user_col_pos,
        ARRAY_POSITION(normalized_columns, 'prompt_count') AS count_col_pos
    FROM source_rows
),

format_validated AS (
    SELECT
        *,
        CASE
            WHEN user_col_pos IS NULL OR count_col_pos IS NULL
                THEN 'missing_required_columns'
            WHEN _row_column_count < GREATEST(user_col_pos, count_col_pos)
                THEN 'incomplete_row'
            WHEN user_id IS NULL
                THEN 'missing_user_id'
            WHEN prompt_count_text IS NULL OR prompt_count_text = ''
                THEN 'missing_prompt_count'
            WHEN prompt_count_text ~ '^-\d+$'
                THEN 'negative_prompt_count'
            WHEN NOT (prompt_count_text ~ '^\d+$')
                THEN 'non_integer_prompt_count'
        END AS format_error_reason
    FROM parsed_fields
),

dedup_flagged AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY
                CASE
                    WHEN format_error_reason IS NULL
                        THEN _source_uri || '|' || _source_etag || '|' || user_id
                    ELSE raw_row_id::TEXT
                END
            ORDER BY _line_number ASC, raw_row_id ASC
        ) AS user_in_file_rank
    FROM format_validated
),

final AS (
    SELECT
        raw_row_id,
        _source_uri AS source_uri,
        _source_etag AS source_etag,
        _file_name AS file_name,
        _line_number AS line_number,
        _raw_line AS raw_line,
        user_id,
        CASE
            WHEN format_error_reason IS NULL THEN prompt_count_text::INTEGER
        END AS prompt_count,
        window_days,
        window_end_date,
        (window_end_date - (window_days - 1) * INTERVAL '1 day')::DATE AS window_start_date,
        extra_columns,
        COALESCE(
            format_error_reason,
            CASE
                WHEN user_in_file_rank > 1 THEN 'duplicate_user_id_in_file'
            END
        ) AS rejection_reason,
        (
            format_error_reason IS NULL
            AND user_in_file_rank = 1
        ) AS is_valid_row,
        _loaded_at
    FROM dedup_flagged
)

SELECT * FROM final

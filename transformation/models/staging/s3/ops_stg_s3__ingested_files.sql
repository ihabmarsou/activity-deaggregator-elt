WITH source_data AS (
    SELECT
        source_uri,
        source_etag,
        status,
        rows_loaded,
        file_name,
        raw_header,
        error_reason,
        _loaded_at,
        REGEXP_MATCH(
            file_name,
            '^csv_(7|15|30)_(\d{4}-\d{2}-\d{2})\.csv$',
            'i'
        ) AS filename_parts,
        ARRAY(
            SELECT TRIM(col)
            FROM UNNEST(
                STRING_TO_ARRAY(
                    LOWER(REGEXP_REPLACE(COALESCE(raw_header, ''), '^' || CHR(65279), '')),
                    ','
                )
            ) AS col
        ) AS normalized_columns
    FROM {{ source('raw', 'ops_ingested_files') }}
)

SELECT
    MD5(source_uri || '|' || source_etag) AS ingested_file_id,
    source_uri,
    source_etag,
    status,
    rows_loaded,
    file_name,
    filename_parts[1]::INTEGER AS window_days,
    filename_parts[2]::DATE AS window_end_date,
    raw_header,
    error_reason,
    (
        raw_header IS NOT NULL
        AND ARRAY_POSITION(normalized_columns, 'user_id') IS NOT NULL
        AND ARRAY_POSITION(normalized_columns, 'prompt_count') IS NOT NULL
    ) AS has_required_columns,
    _loaded_at
FROM source_data

WITH file_level_rejects AS (
    SELECT
        MD5(source_uri || '|' || source_etag || '|0') AS rejection_id,
        source_uri,
        source_etag,
        file_name,
        0 AS line_number,
        COALESCE(raw_header, '') AS raw_line,
        COALESCE(
            error_reason,
            'missing_required_columns'
        ) AS rejection_reason,
        _loaded_at AS rejected_at
    FROM {{ ref('ops_stg_s3__ingested_files') }}
    WHERE
        status = 'rejected'
        OR (
            raw_header IS NOT NULL
            AND NOT has_required_columns
            AND rows_loaded = 0
        )
),

row_level_rejects AS (
    SELECT
        MD5(source_uri || '|' || source_etag || '|' || raw_row_id::TEXT) AS rejection_id,
        source_uri,
        source_etag,
        file_name,
        line_number,
        raw_line,
        rejection_reason,
        _loaded_at AS rejected_at
    FROM {{ ref('stg_s3__activity_exports') }}
    WHERE NOT is_valid_row
)

SELECT * FROM file_level_rejects
UNION ALL
SELECT * FROM row_level_rejects
